import Foundation
import NIOCore
import XCTest

import SwiftMITM
import SwiftMITMInspection

final class Stage2InspectionAcceptanceTests: XCTestCase {
    func testGzipInspectionDistinguishesBodylessResponsesFromTruncation() async throws {
        let cases = [("HEAD", "200 OK", false), ("GET", "304 Not Modified", false), ("GET", "200 OK", true)]
        for (method, status, expectsTruncation) in cases {
            try await stage2WithInspectionWire { peer in
                let url = "http://127.0.0.1:\(peer.origin.port)/resource"
                let request = "\(method) \(url) HTTP/1.1\r\nHost: localhost\r\n\r\n"
                try phase4BoundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
                _ = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
                let head = "HTTP/1.1 \(status)\r\nContent-Encoding: gzip\r\n"
                    + "Content-Length: \(expectsTruncation ? 0 : 32)\r\n\r\n"
                try peer.origin.write(Array(head.utf8))
                _ = try peer.raw.wait { release022ResponseEnds($0).count == 1 }
                let drain = await peer.inspector.drain()
                XCTAssertTrue(drain.drained)
                let response = peer.inspected.events.filter {
                    $0.direction == .response && $0.representation == .original
                }
                let first = try XCTUnwrap(response.first)
                guard case let .head(headers) = first.payload else { return XCTFail("Missing response head") }
                XCTAssertTrue(headers.contains { $0.name.lowercased() == "content-encoding" && $0.value == "gzip" })
                if expectsTruncation {
                    XCTAssertTrue(response.contains {
                        if case .diagnostic(.malformedCoding(.truncated)) = $0.payload { true } else { false }
                    })
                } else {
                    XCTAssertEqual(response.count, 2, "\(method) \(status)")
                    let last = try XCTUnwrap(response.last)
                    guard case .end = last.payload else { return XCTFail("Unexpected terminal event: \(last.payload)") }
                }
            }
        }
    }

    func testSyntheticReplayHEADPreservesGzipMetadataWithoutTruncation() async throws {
        let coding = HTTPHeaderField(name: "content-encoding", value: "gzip")
        let rule = HTTPRule(
            id: "synthetic-head",
            match: HTTPRuleMatch(phase: .request, method: "HEAD"),
            action: .respond(status: 200, headers: [coding], body: Data())
        )
        let reset = try HTTPFault(direction: .response, resetAfterBytes: 1)
        let rules = [
            rule,
            HTTPRule(id: "synthetic-get", match: HTTPRuleMatch(phase: .request, method: "GET"),
                     action: .respond(status: 200, headers: [], body: Data([1, 2]))),
            HTTPRule(id: "partial-get", match: HTTPRuleMatch(phase: .response, method: "GET"), action: .fault(reset))
        ]
        let configuration = try HTTPControlConfiguration(rules: rules, limits: HTTPControlLimits())
        let inspection = try InspectionConfiguration(budget: InspectionMemoryBudget(), maximumActiveBodies: 1)
        try await stage2WithInspectionWire(
            controlRuntime: HTTPControlRuntime(configuration: configuration),
            inspectionConfiguration: inspection
        ) { peer in
            let destination = try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/resource"))
            for method in ["GET", "HEAD", "HEAD"] {
                let request = ReplayRequest(
                    source: ReplaySource(requestID: UUID(), representation: .original),
                    destination: destination,
                    method: method, headers: [], body: [], bodyIsComplete: true, useControls: true
                )
                let sink = Stage2ReplayEvents()
                do {
                    let result = try await peer.proxy.replay(request, responseSink: sink)
                    XCTAssertEqual(method, "HEAD", "Expected GET to reset after one byte")
                    XCTAssertEqual(result.status, 200)
                } catch HTTPControlError.cancelled {
                    XCTAssertEqual(method, "GET", "Unexpected HEAD cancellation")
                }
                let drain = await peer.inspector.drain()
                XCTAssertTrue(drain.drained)
                XCTAssertFalse(drain.observationLossDetected)
                let started = try XCTUnwrap(sink.events.first)
                guard case let .started(_, requestID, _, _) = started else { return XCTFail("Missing replay start") }
                let response = peer.inspected.events.filter {
                    $0.requestID == requestID && $0.representation == .effective && $0.direction == .response
                }
                if method == "GET" {
                    guard response.count == 3, case .head = response[0].payload,
                          case let .decodedBody(bytes) = response[1].payload,
                          case .diagnostic(.incompleteTransport) = response[2].payload
                    else { return XCTFail("Expected a partial response and terminal diagnostic, got \(response)") }
                    XCTAssertEqual(bytes, [1])
                    continue
                }
                guard response.count == 2, case let .head(headers) = response[0].payload, case .end = response[1].payload
                else { return XCTFail("Expected the synthetic response head and end, got \(response)") }
                XCTAssertTrue(headers.contains(coding))
            }
            XCTAssertEqual(peer.origin.acceptedConnections, 0)
        }
    }

    func testSSEEventRangesAcrossReadsAndGzipMembers() async throws {
        let first = Array("data: €\r\n\r".utf8)
        let second = Array("data: second\n\n".utf8)
        let bytes = first + [10] + second
        let ranges = [
            UInt64(0)..<UInt64(first.count),
            UInt64(first.count + 1)..<UInt64(bytes.count)
        ]
        let fragmented = [Array("data: ".utf8) + [0xE2], [0x82, 0xAC, 13], [10, 13], [10] + second]
        let gzipFirst = try XCTUnwrap(Data(base64Encoded: "H4sIAAAAAAAA/0tJLEm0UnjUtIaXi5cLACoKaJgNAAAA"))
        let gzipSecond = try XCTUnwrap(Data(base64Encoded: "H4sIAAAAAAAA/0tJLEm0UihOTc7PS+HiAgAOk9c8DgAAAA=="))
        let gzipRanges = [UInt64(0)..<UInt64(gzipFirst.count), UInt64(0)..<UInt64(gzipFirst.count + gzipSecond.count)]
        let deliveries = [
            (pieces: [bytes], codingHeader: "", wireRanges: ranges),
            (pieces: fragmented, codingHeader: "", wireRanges: ranges),
            (pieces: [Array(gzipFirst + gzipSecond)], codingHeader: "Content-Encoding: gzip\r\n", wireRanges: gzipRanges)
        ]
        for delivery in deliveries {
            try await stage2WithInspectionWire { peer in
                let request = "GET http://127.0.0.1:\(peer.origin.port)/events HTTP/1.1\r\nHost: localhost\r\n\r\n"
                try phase4BoundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
                _ = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
                let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n" + delivery.codingHeader
                    + "Transfer-Encoding: chunked\r\n\r\n"
                try peer.origin.write(Array(head.utf8))
                var sent = 0
                for piece in delivery.pieces {
                    try stage2WriteChunk(piece, origin: peer.origin)
                    sent += piece.count
                    _ = try peer.raw.wait { stage2ResponseCount($0) >= sent }
                    if sent == first.count {
                        _ = try await peer.inspected.wait { events in
                            events.contains { if case .sse = $0.payload { true } else { false } }
                        }
                    }
                }
                try peer.origin.write(Array("0\r\n\r\n".utf8))
                _ = try peer.raw.wait { release022ResponseEnds($0).count == 1 }
                let drain = await peer.inspector.drain()
                XCTAssertTrue(drain.drained)
                let observed = peer.inspected.events.compactMap { event -> (String, InspectionEvent)? in
                    guard case let .sse(message) = event.payload else { return nil }
                    return (message.data, event)
                }
                XCTAssertEqual(observed.map { $0.0 }, ["€", "second"])
                XCTAssertEqual(observed.map { $0.1.decodedRange }, ranges)
                XCTAssertEqual(observed.map { $0.1.wireRange }, delivery.wireRanges)
            }
        }
    }

    func testSSEPublishesFragmentedUTF8BeforeEOFWithZeroRawRetention() async throws {
        try await stage2WithInspectionWire { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/events HTTP/1.1\r\nHost: localhost\r\n\r\n"
            try phase4BoundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
            _ = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            try peer.origin.write(Array(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
                    .utf8
            ))
            let pieces: [[UInt8]] = [
                [0xEF],
                [0xBB, 0xBF] + Array("id: evt-1\r".utf8),
                Array("\nevent: update\r\ndata: ".utf8) + [0xE2],
                [0x82],
                [0xAC] + Array("\r\ndata: second\r\n\r\n".utf8)
            ]
            var total = 0
            for piece in pieces {
                try stage2WriteChunk(piece, origin: peer.origin)
                total += piece.count
                _ = try peer.raw.wait { stage2ResponseCount($0) >= total }
            }
            let events = try await peer.inspected.wait { events in
                events.contains {
                    if case .sse = $0.payload {
                        true
                    } else {
                        false
                    }
                }
            }
            assertEarlySSE(events, raw: peer.raw.events)
            try stage2WriteChunk(Array("data: discarded-at-eof".utf8), origin: peer.origin)
            try peer.origin.write(Array("0\r\n\r\n".utf8))
            _ = try peer.raw.wait { release022ResponseEnds($0).count == 1 }
            let drain = await peer.inspector.drain()
            XCTAssertTrue(drain.drained)
            XCTAssertEqual(
                peer.inspected
                    .events
                    .filter {
                        if case .sse = $0.payload {
                            true
                        } else {
                            false
                        }
                    }
                    .count,
                1
            )
        }
    }
}

extension Stage2InspectionAcceptanceTests {
    private func assertEarlySSE(_ events: [InspectionEvent], raw: [CaptureEvent]) {
        let messages = events.compactMap { event -> SSEEvent? in
            if case let .sse(message) = event.payload {
                message
            } else {
                nil
            }
        }
        XCTAssertEqual(messages.count, 1)
        XCTAssertEqual(messages.first?.data, "€\nsecond")
        XCTAssertEqual(messages.first?.event, "update")
        XCTAssertEqual(messages.first?.lastEventID, "evt-1")
        XCTAssertTrue(release022ResponseEnds(raw).isEmpty)
        XCTAssertTrue(release022ResponseBodyBytes(raw).isEmpty)
    }
}
