import Foundation
import NIOCore
import NIOHPACK
import NIOHTTP2
import NIOPosix
import XCTest

import SwiftMITM

extension HTTP2StreamingTests {
    func assertGRPCExchange(
        client: HTTP2StreamPeer,
        events: [CaptureEvent],
        requests: [UInt8],
        responses: [UInt8]
    ) {
        XCTAssertEqual(self.dataBytes(client.frames), responses)
        XCTAssertEqual(capturedResponseBytes(events), responses)
        let requestBytes = events.flatMap { event -> [UInt8] in
            if case let .requestBodyChunk(_, bytes, _) = event {
                bytes
            } else {
                []
            }
        }
        XCTAssertEqual(requestBytes, requests)
        let trailers = events.flatMap { event -> [HTTPHeaderField] in
            if case let .responseTrailers(_, headers) = event {
                headers
            } else {
                []
            }
        }
        XCTAssertEqual(trailers.first { $0.name == "grpc-status" }?.value, "0")
        XCTAssertEqual(trailers.first { $0.name == "trailer-bin" }?.value, "//4=")
        XCTAssertFalse(events.contains {
            if case .streamError = $0 {
                true
            } else {
                false
            }
        })
    }

    func requestHeaders(port: Int, path: String = "/rpc/Exchange") -> HPACKHeaders {
        HPACKHeaders([
            (":method", "POST"),
            (":scheme", "https"),
            (":authority", "localhost:\(port)"),
            (":path", path),
            ("content-type", "application/grpc"),
            ("te", "trailers"),
            ("client-bin", "AQI=")
        ])
    }

    func newStream(_ multiplexer: NIOHTTP2Handler.StreamMultiplexer) throws -> HTTP2StreamPeer {
        let observation = HTTP2StreamPeer()
        _ = try boundedWait(multiplexer.createStreamChannel { channel in
            channel.eventLoop.makeCompletedFuture { try channel.pipeline.syncOperations.addHandler(observation) }
        })
        return observation
    }

    func dataBytes(_ frames: [HTTP2Frame.FramePayload]) -> [UInt8] {
        frames.flatMap { frame -> [UInt8] in
            if case let .data(data) = frame, case let .byteBuffer(buffer) = data.data {
                Array(buffer.readableBytesView)
            } else {
                []
            }
        }
    }

    func withHTTP2(
        body: (HTTP2Origin, NIOHTTP2Handler.StreamMultiplexer, CaptureEvents) throws -> Void
    ) async throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 2)
        let origin = try HTTP2Origin(group: group)
        let authority = try CertificateAuthority.generate().authority
        let sink = CaptureEvents()
        let proxy = ProxyServer(
            certificateAuthority: authority,
            sink: sink,
            group: group,
            upstreamPolicy: .init(additionalTrustRootsPEM: [origin.authority.caCertificatePEM]),
            egressPolicy: .init(allowInternal: true),
            captureBodyLimit: 65_536
        )
        var client: Channel?
        do {
            try origin.start()
            let port = try await proxy.start(port: 0)
            let peer = ProxyTestClient(group: group)
            let channel = try peer.openTunnel(proxyPort: port, originHost: "localhost", originPort: origin.port)
            client = channel
            let tls = try peer.installTLS(
                on: channel,
                serverHostname: "localhost",
                mitmCACertificatePEM: authority.caCertificatePEM,
                applicationProtocols: ["h2"],
                configuresHTTP2: true
            )
            try boundedWait(tls.installed)
            XCTAssertEqual(try boundedWait(tls.handshake), "h2")
            let future = try XCTUnwrap(tls.multiplexer)
            let multiplexer = try XCTUnwrap(try boundedWait(future))
            try body(origin, multiplexer, sink)
            await closeWireClient(channel)
            try await proxy.stop()
            origin.stop()
            try await group.shutdownGracefully()
        } catch {
            await closeWireClient(client)
            try? await proxy.stop()
            origin.stop()
            try? await group.shutdownGracefully()
            throw error
        }
    }
}
