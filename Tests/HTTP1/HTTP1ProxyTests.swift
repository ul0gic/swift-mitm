import NIOCore
import XCTest

import SwiftMITM

final class HTTP1ProxyTests: XCTestCase {
    func testConnectForwardsAndCapturesClearHTTPInTheSameWrite() async throws {
        for ingress in [ProxyIngress.explicitConnect, .explicitHTTP] {
            try await withHTTP1Proxy(ingress: ingress) { origin, client, received, sink in
                let authority = "127.0.0.1:\(origin.port)"
                let connect = "CONNECT \(authority) HTTP/1.1\r\nHost: \(authority)\r\n\r\n"
                let request = "GET /page HTTP/1.1\r\nHost: \(authority)\r\n\r\n"
                try boundedWait(client.writeAndFlush(ByteBuffer(string: connect + request)))

                let tunnel = try received.wait { $0.suffix(4) == [13, 10, 13, 10] }
                XCTAssertTrue(tunnel.starts(with: "HTTP/1.1 200 ".utf8))
                XCTAssertEqual(try origin.received.waitForBytes(request.utf8.count), Array(request.utf8))
                let response = Array("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK".utf8)
                try origin.write(response)
                XCTAssertEqual(try received.waitForBytes(tunnel.count + response.count), tunnel + response)

                let events = try sink.wait { $0.contains(where: isResponseEnd) }
                let requests = capturedRequests(events)
                XCTAssertEqual(requests.map(\.scheme), ["http"])
                XCTAssertEqual(requests.map(\.path), ["/page"])
                XCTAssertEqual(capturedResponseEnds(events), requests.map(\.id))
            }
        }
    }

    func testTransparentStreamLimitRefusesAnotherClientAndPreservesActiveResponse() async throws {
        let admission =
            ResourceAdmissionController(configuration: try ResourceAdmissionConfiguration(maximumStreams: 1))
        let ingress = ProxyIngress.trustedProxyV2(try XCTUnwrap(TrustedProxyV2Ingress(trustedPeers: .loopback)))
        try await withHTTP1Proxy(ingress: ingress, admission: admission) { origin, client, received, sink in
            let request = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"
            try boundedWait(client.writeAndFlush(ByteBuffer(string: request)))
            XCTAssertEqual(try origin.received.waitForBytes(request.utf8.count), Array(request.utf8))
            XCTAssertEqual(admission.usage.streams, 1)

            let refused = WireObservation()
            let other = try makeWireClient(
                group: client.eventLoop,
                port: XCTUnwrap(client.remoteAddress?.port),
                observation: refused
            )
            defer { other.close(promise: nil) }
            try sendProxyV2(on: other, originPort: origin.port)
            try boundedWait(other.writeAndFlush(ByteBuffer(string: request)))
            try refused.waitForClose()
            try sink.wait { events in
                events.contains {
                    if case let .connectionFailure(failure) = $0 { return failure.code == .resourceLimit }
                    return false
                }
            }
            XCTAssertEqual(capturedRequests(sink.events).count, 1)
            XCTAssertEqual(admission.usage.streams, 1)

            let response = Array("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK".utf8)
            try origin.write(response)
            XCTAssertEqual(try received.waitForBytes(response.count), response)
            XCTAssertEqual(admission.usage.streams, 0)
        }
    }

    func testSSEReachesClientAndCaptureBeforeNextReleaseAndEOF() async throws {
        try await withHTTP1Proxy(captureLimit: 8) { origin, client, received, sink in
            let request = "GET http://127.0.0.1:\(origin.port)/events HTTP/1.1\r\nHost: localhost\r\n\r\n"
            try boundedWait(client.writeAndFlush(ByteBuffer(string: request)))
            _ = try origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let response = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                + "Transfer-Encoding: chunked\r\n\r\n"
            try origin.write(Array(response.utf8))
            let chunks: [[UInt8]] = [
                Array(": heartbeat\n\ndata: ".utf8) + [0xE2],
                [0x82, 0xAC] + Array("\n\ndata: second\n\n".utf8)
            ]
            var body: [UInt8] = []
            for chunk in chunks {
                try origin.write(Array("\(String(chunk.count, radix: 16))\r\n".utf8) + chunk + [13, 10])
                body += chunk
                let expectedBody = body
                _ = try received.wait { bytes in
                    bytes.count >= chunk.count && (0 ... bytes.count - chunk.count).contains {
                        Array(bytes[$0 ..< $0 + chunk.count]) == chunk
                    }
                }
                _ = try sink.wait { events in
                    events.reduce(0) { total, event in
                        if case let .responseBodyChunk(_, _, count) = event {
                            total + count
                        } else {
                            total
                        }
                    } == expectedBody.count
                }
                XCTAssertEqual(capturedResponseBytes(sink.events), Array(expectedBody.prefix(8)))
                XCTAssertTrue(capturedResponseEnds(sink.events).isEmpty)
            }
            try origin.write(Array("0\r\n\r\n".utf8))
            _ = try sink.wait { capturedResponseEnds($0).count == 1 }
            XCTAssertEqual(capturedResponseBytes(sink.events), Array(body.prefix(8)))
        }
    }
}
