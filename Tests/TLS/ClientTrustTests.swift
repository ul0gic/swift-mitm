import Foundation
import NIOPosix
import X509
import XCTest

import SwiftMITM

final class ClientTrustTests: XCTestCase {
    func testCurlHTTPAndHTTPSWithRestoredAuthority() async throws {
        let saved = try CertificateAuthority.generate(commonName: "Persisted Proxy Root")
        let authority = try CertificateAuthority(
            privateKeyPEM: saved.privateKeyPEM,
            certificatePEM: saved.certificatePEM
        )
        XCTAssertEqual(authority.caCertificatePEM, saved.certificatePEM)
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 2)
        let clear = try TLSOriginServer(group: group, bodySize: 32, cleartext: true)
        let secure = try TLSOriginServer(group: group, bodySize: 32, applicationProtocols: ["http/1.1"])
        let sink = CaptureEvents()
        let proxy = ProxyServer(
            certificateAuthority: authority,
            sink: sink,
            group: group,
            upstreamPolicy: .init(additionalTrustRootsPEM: [secure.caCertificatePEM]),
            egressPolicy: .init(allowInternal: true),
            ingress: .explicitHTTP
        )
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let certificate = directory.appendingPathComponent("proxy-ca.pem")
        try Data(saved.certificatePEM.utf8).write(to: certificate)
        do {
            try clear.start()
            try secure.start()
            let port = try await proxy.start(port: 0)
            try await assertCurlRequests(
                port: port,
                urls: ["http://localhost:\(clear.localPort)/", "https://localhost:\(secure.localPort)/"],
                certificate: certificate
            )
            try assertCurlCapture(sink)
            try await proxy.stop()
            clear.stop()
            secure.stop()
            try await group.shutdownGracefully()
        } catch {
            try? await proxy.stop()
            clear.stop()
            secure.stop()
            try? await group.shutdownGracefully()
            throw error
        }
    }

    func testURLSessionHTTP11WithKeyOnlyAuthority() async throws {
        let saved = try CertificateAuthority.generate()
        let authority = try CertificateAuthority(privateKeyPEM: saved.privateKeyPEM)
        let original = try Certificate(pemEncoded: saved.certificatePEM)
        let root = try Certificate(pemEncoded: authority.caCertificatePEM)
        XCTAssertNotEqual(root, original)
        XCTAssertEqual(root.publicKey, original.publicKey)
        XCTAssertEqual(root.subject, original.subject)
        XCTAssertEqual(root.issuer, root.subject)
        XCTAssertTrue(root.publicKey.isValidSignature(root.signature, for: root))
        let constraints = try XCTUnwrap(root.extensions.basicConstraints)
        XCTAssertEqual(constraints, .isCertificateAuthority(maxPathLength: 0))
        try await urlSession(authority: authority, protocolName: "http/1.1", version: .http11)
    }

    func testURLSessionHTTP2WithExplicitTrustAndProxy() async throws {
        let authority = try CertificateAuthority.generate().authority
        try await urlSession(authority: authority, protocolName: "h2", version: .http2)
    }

    private func urlSession(
        authority: CertificateAuthority,
        protocolName: String,
        version: HTTPProtocolVersion
    ) async throws {
        let bindAddress = "127.0.0.1"
        let originHost = "swiftmitm.localhost"
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 2)
        let origin = try TLSOriginServer(
            group: group,
            bodySize: 32,
            applicationProtocols: [protocolName],
            hostname: originHost
        )
        let sink = CaptureEvents()
        let proxy = ProxyServer(
            certificateAuthority: authority,
            sink: sink,
            group: group,
            upstreamPolicy: .init(additionalTrustRootsPEM: [origin.caCertificatePEM]),
            egressPolicy: .init(allowInternal: true),
            ingress: .explicitHTTP
        )
        var session: URLSession?
        do {
            try origin.start(bindAddress: bindAddress)
            let port = try await proxy.start(port: 0)
            let client = try trustedURLSession(
                port: port,
                authority: authority,
                originHost: originHost,
                originPort: origin.localPort,
                protocolName: protocolName
            )
            session = client
            try await assertURLSessionBody(client, host: originHost, port: origin.localPort)
            try assertURLSessionCapture(sink, protocolName: protocolName, version: version)
            try assertURLSessionRouting(client)
            client.invalidateAndCancel()
            try await proxy.stop()
            origin.stop()
            try await group.shutdownGracefully()
        } catch {
            reportURLSessionPath(sink)
            session?.invalidateAndCancel()
            try? await proxy.stop()
            origin.stop()
            try? await group.shutdownGracefully()
            throw error
        }
    }

    private func reportURLSessionPath(_ sink: CaptureEvents) {
        let failures = sink.events.compactMap { event -> String? in
            if case let .connectionFailure(failure) = event {
                return "\(failure.reason):\(String(describing: failure.code))"
            }
            return nil
        }
        XCTFail(
            "URLSession path diagnostics: captureEvents=\(sink.events.count), failures=\(Array(failures.prefix(4)))"
        )
    }

    private func assertCurlCapture(_ sink: CaptureEvents) throws {
        let events = try sink.wait { $0.filter {
            if case .responseEnd = $0 {
                true
            } else {
                false
            }
        }
        .count == 2
        }
        let schemes = events.compactMap { event -> String? in
            if case let .requestHead(head) = event {
                head.scheme
            } else {
                nil
            }
        }
        XCTAssertEqual(schemes, ["http", "https"])
    }

    private func assertURLSessionCapture(
        _ sink: CaptureEvents,
        protocolName: String,
        version: HTTPProtocolVersion
    ) throws {
        let events = try sink.wait { $0.contains(where: isResponseEnd) }
        let heads = events.compactMap { event -> CapturedRequestHead? in
            if case let .requestHead(head) = event {
                head
            } else {
                nil
            }
        }
        XCTAssertEqual(heads.count, 1)
        XCTAssertEqual(heads.first?.version, version)
        FileHandle.standardError
            .write(
                Data(
                    ("CLIENT-MATRIX URLSession protocol=\(protocolName) "
                        + "os=\(ProcessInfo.processInfo.operatingSystemVersionString) trusted=true\n").utf8
                )
            )
    }

    private func assertCurlRequests(port: Int, urls: [String], certificate: URL) async throws {
        let directory = certificate.deletingLastPathComponent()
        let version = try await curl(["--version"], in: directory)
        FileHandle.standardError
            .write(
                Data(
                    "CLIENT-MATRIX curl=\(version.output) os=\(ProcessInfo.processInfo.operatingSystemVersionString)\n"
                        .utf8
                )
            )
        for url in urls {
            let result = try await curl([
                "--silent",
                "--show-error",
                "--fail",
                "--noproxy",
                "",
                "--proxy",
                "http://127.0.0.1:\(port)",
                "--cacert",
                certificate.path,
                url
            ], in: directory)
            XCTAssertEqual(result.status, 0, result.error)
            XCTAssertEqual(result.output, String(repeating: "A", count: 32))
        }
    }

    private struct CurlResult {
        let status: Int32
        let output: String
        let error: String
    }

    private enum CurlTimeout: Error {
        case execution
        case termination
    }

    private func curl(_ arguments: [String], in directory: URL) async throws -> CurlResult {
        let transferSeconds = 10
        let graceSeconds = 3
        let output = directory.appendingPathComponent("curl.stdout")
        let diagnostics = directory.appendingPathComponent("curl.stderr")
        try Data().write(to: output)
        try Data().write(to: diagnostics)
        let process = Process()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/curl")
        process.arguments = ["--disable", "--max-time", String(transferSeconds)] + arguments
        process.standardOutput = try FileHandle(forWritingTo: output)
        process.standardError = try FileHandle(forWritingTo: diagnostics)
        let exit = DispatchSemaphore(value: 0)
        process.terminationHandler = { _ in exit.signal() }
        try process.run()
        let status: Int32 = try await withCheckedThrowingContinuation { continuation in
            DispatchQueue.global().async {
                if exit.wait(timeout: .now() + .seconds(transferSeconds + graceSeconds)) == .success {
                    continuation.resume(returning: process.terminationStatus)
                    return
                }
                process.terminate()
                let stopped = exit.wait(timeout: .now() + .seconds(graceSeconds))
                continuation.resume(throwing: stopped == .success ? CurlTimeout.execution : CurlTimeout.termination)
            }
        }
        return CurlResult(
            status: status,
            output: try curlText(output),
            error: try curlText(diagnostics)
        )
    }

    private func curlText(_ file: URL) throws -> String {
        let handle = try FileHandle(forReadingFrom: file)
        let limit = 8192
        let bytes = try handle.read(upToCount: limit + 1) ?? Data()
        guard bytes.count <= limit else { throw FixtureError.exceededByteLimit }
        return try XCTUnwrap(String(data: bytes, encoding: .utf8))
    }
}
