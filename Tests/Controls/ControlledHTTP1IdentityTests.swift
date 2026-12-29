import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import XCTest

import SwiftMITM

final class ControlledHTTP1IdentityTests: XCTestCase {
    func testIPTunnelPreservesSNIAndAuthenticatesRemappedOrigin() async throws {
        try await checkControlledRoutes(ingress: .explicitConnect)
    }

    func testTransparentTLSKeepsClientConnectedAcrossOriginalAndRemappedRequests() async throws {
        let trusted = try XCTUnwrap(TrustedProxyV2Ingress(trustedPeers: .loopback))
        try await checkControlledRoutes(ingress: .trustedProxyV2(trusted))
    }

    private func checkControlledRoutes(ingress: ProxyIngress) async throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 2)
        let name = "virtual.example"
        let origin = try TLSOriginServer(group: group, bodySize: 7, applicationProtocols: ["http/1.1"], hostname: name)
        let remapped = try TLSOriginServer(group: group, bodySize: 11, applicationProtocols: ["http/1.1"])
        let originalNames = NIOLockedValueBox<[String?]>([])
        let mappedNames = NIOLockedValueBox<[String?]>([])
        let authority = try CertificateAuthority.generate().authority
        let runtime = HTTPControlRuntime(
            configuration: try HTTPControlConfiguration(rules: [], limits: HTTPControlLimits())
        )
        let proxy = ProxyServer(
            certificateAuthority: authority,
            sink: CaptureEvents(),
            group: group,
            upstreamPolicy: .init(additionalTrustRootsPEM: [origin.caCertificatePEM, remapped.caCertificatePEM]),
            egressPolicy: .init(allowInternal: true),
            ingress: ingress,
            controlRuntime: runtime
        )
        do {
            try origin.start { sni in originalNames.withLockedValue { $0.append(sni) } }
            try remapped.start { sni in mappedNames.withLockedValue { $0.append(sni) } }
            try await installRoutes(on: runtime, originalPort: origin.localPort, mappedPort: remapped.localPort)
            let proxyPort = try await proxy.start(port: 0)
            let client = ProxyTestClient(group: group)
            let tunnel = try openTunnel(client, ingress: ingress, proxyPort: proxyPort, originPort: origin.localPort)
            defer { tunnel.close(promise: nil) }
            if case .trustedProxyV2 = ingress {
                try sendProxyV2(on: tunnel, originPort: origin.localPort)
            }
            try checkRequests(
                client,
                on: tunnel,
                name: name,
                originPort: origin.localPort,
                rootPEM: authority.caCertificatePEM
            )
            XCTAssertEqual(originalNames.withLockedValue { $0 }, [name, name, "localhost"])
            XCTAssertEqual(mappedNames.withLockedValue { $0 }, ["localhost"])
            try await proxy.stop()
        } catch {
            try? await proxy.stop()
            origin.stop()
            remapped.stop()
            try? await group.shutdownGracefully()
            throw error
        }
        origin.stop()
        remapped.stop()
        try await group.shutdownGracefully()
    }

    private func installRoutes(on runtime: HTTPControlRuntime, originalPort: Int, mappedPort: Int) async throws {
        let routes = [("/mapped", mappedPort), ("/wrong-name", originalPort)]
        let rules = routes.map { path, port in
            HTTPRule(
                id: path,
                match: HTTPRuleMatch(phase: .request, path: path),
                action: .route(authority: "localhost:\(port)", sensitiveHeaders: [])
            )
        }
        try await runtime.replaceConfiguration(HTTPControlConfiguration(rules: rules, limits: HTTPControlLimits()))
    }

    private func openTunnel(
        _ client: ProxyTestClient,
        ingress: ProxyIngress,
        proxyPort: Int,
        originPort: Int
    ) throws -> Channel {
        if case .trustedProxyV2 = ingress {
            return try boundedWait(ClientBootstrap(group: client.group).connect(host: "127.0.0.1", port: proxyPort))
        }
        return try client.openTunnel(proxyPort: proxyPort, originHost: "127.0.0.1", originPort: originPort)
    }

    private func checkRequests(
        _ client: ProxyTestClient,
        on tunnel: Channel,
        name: String,
        originPort: Int,
        rootPEM: String
    ) throws {
        let tls = try client.installTLS(
            on: tunnel,
            serverHostname: name,
            mitmCACertificatePEM: rootPEM,
            applicationProtocols: ["http/1.1"]
        )
        try boundedWait(tls.installed)
        XCTAssertEqual(try boundedWait(tls.handshake), "http/1.1")
        let wire = WireObservation()
        try boundedWait(tunnel.eventLoop.submit {
            try tunnel.pipeline.syncOperations.addHandler(WireHandler(wire))
        })
        for (path, status, size) in [("/", 200, 7), ("/mapped", 200, 11), ("/wrong-name", 502, 0)] {
            wire.reset()
            let request = "GET \(path) HTTP/1.1\r\nHost: 127.0.0.1:\(originPort)\r\n\r\n"
            try boundedWait(tunnel.writeAndFlush(ByteBuffer(string: request)))
            let end = Array(("\r\n\r\n" + String(repeating: "A", count: size)).utf8)
            let response = try wire.wait { $0.suffix(end.count).elementsEqual(end) }
            XCTAssertTrue(response.starts(with: "HTTP/1.1 \(status) ".utf8))
        }
    }
}
