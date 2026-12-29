import Foundation
import XCTest

import SwiftMITM
import SwiftMITMInspection

final class ReplayTests: XCTestCase {
    func testReplaySendsOneCredentialFreePOSTAndRejectsIncompleteInputBeforeConnect() async throws {
        try await withInspectionWire { peer in
            let destination = try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/replay"))
            let sourceID = UUID()
            let request = ReplayRequest(
                source: ReplaySource(requestID: sourceID, representation: .original),
                destination: destination,
                method: "POST",
                headers: [
                    HTTPHeaderField(name: "Authorization", value: "Bearer synthetic-replay-secret"),
                    HTTPHeaderField(name: "Cookie", value: "session=synthetic-cookie-secret"),
                    HTTPHeaderField(name: "Content-Type", value: "text/plain")
                ],
                body: Array("payload".utf8),
                bodyIsComplete: true
            )
            let proxy = peer.proxy
            let replayEvents = ReplayEvents()
            async let replay = proxy.replay(request, responseSink: replayEvents)
            let bytes = try peer.origin.received.wait { $0.suffix(7).elementsEqual(Array("payload".utf8)) }
            let wire = try XCTUnwrap(String(bytes: bytes, encoding: .utf8))
            XCTAssertTrue(wire.hasPrefix("POST /replay HTTP/1.1\r\n"))
            XCTAssertFalse(wire.lowercased().contains("authorization:"))
            XCTAssertFalse(wire.lowercased().contains("cookie:"))
            try peer.origin.write(Array("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".utf8))
            let result = try await replay
            XCTAssertEqual(result.sourceRequestID, sourceID)
            XCTAssertNotEqual(result.requestID, sourceID)
            XCTAssertEqual(result.status, 200)
            XCTAssertEqual(result.responseBodyBytes, 2)
            XCTAssertEqual(peer.origin.acceptedConnections, 1)
            XCTAssertEqual(
                replayEvents.events
                    .filter {
                        if case .end = $0 {
                            true
                        } else {
                            false
                        }
                    }
                    .count,
                1
            )
            try await assertIncompleteReplay(
                peer: peer,
                destination: destination,
                sourceID: sourceID,
                replayEvents: replayEvents,
                bytes: bytes
            )
        }
    }

    func testControlledReplayObservesForwardedTrailersBeforeEnd() async throws {
        let edit = HTTPHeaderField(name: "x-edited", value: "yes")
        let rule = HTTPRule(
            id: "edit-response",
            match: HTTPRuleMatch(phase: .response),
            action: .editHeaders(remove: [], append: [edit])
        )
        let configuration = try HTTPControlConfiguration(rules: [rule], limits: HTTPControlLimits())
        try await withInspectionWire(controlRuntime: HTTPControlRuntime(configuration: configuration)) { peer in
            let request = ReplayRequest(
                source: ReplaySource(requestID: UUID(), representation: .original),
                destination: try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/trailers")),
                method: "GET",
                headers: [],
                body: [],
                bodyIsComplete: true,
                useControls: true
            )
            let sink = ReplayEvents()
            let proxy = peer.proxy
            async let replay = proxy.replay(request, responseSink: sink)
            _ = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let wire = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: x-footer\r\n\r\n"
                + "2\r\nok\r\n0\r\nx-footer: complete\r\n\r\n"
            try peer.origin.write(Array(wire.utf8))
            let result = try await replay
            XCTAssertEqual(result.responseBodyBytes, 2)
            let drain = await peer.inspector.drain()
            XCTAssertTrue(drain.drained)
            let footer = HTTPHeaderField(name: "x-footer", value: "complete")
            for representation in [HTTPRepresentationKind.original, .effective] {
                let response = peer.inspected.events.filter {
                    $0.requestID == result.requestID && $0.representation == representation && $0.direction == .response
                }
                let beginning = try XCTUnwrap(response.first)
                guard case let .head(headers) = beginning.payload else { return XCTFail("Missing response head") }
                XCTAssertEqual(headers.contains(edit), representation == .effective)
                let terminal = Array(response.suffix(2))
                guard terminal.count == 2, case let .trailers(fields) = terminal[0].payload,
                      case .end = terminal[1].payload else { return XCTFail("Missing trailers for \(representation)") }
                XCTAssertEqual(fields, [footer])
            }
            let terminal = Array(sink.events.suffix(2))
            guard terminal.count == 2, case let .trailers(_, _, fields) = terminal[0],
                  case .end = terminal[1] else { return XCTFail("Replay sink did not receive trailers before its end") }
            XCTAssertEqual(fields, [footer])
        }
    }

    func testReplayCombinesMatchingDelaysInBothDirections() async throws {
        let requestDelay = try HTTPFault(direction: .request, delayMilliseconds: 600)
        let responseDelay = try HTTPFault(direction: .response, delayMilliseconds: 600)
        let rules = [
            HTTPRule(id: "request-first", match: HTTPRuleMatch(phase: .request), action: .fault(requestDelay)),
            HTTPRule(id: "request-second", match: HTTPRuleMatch(phase: .request), action: .fault(requestDelay)),
            HTTPRule(id: "inherited-delay", match: HTTPRuleMatch(phase: .request), action: .fault(responseDelay)),
            HTTPRule(id: "response-delay", match: HTTPRuleMatch(phase: .response), action: .fault(responseDelay))
        ]
        let configuration = try HTTPControlConfiguration(rules: rules, limits: HTTPControlLimits())
        let controls = ControlEvents()
        try await withInspectionWire(
            controlRuntime: HTTPControlRuntime(configuration: configuration),
            controlEventSink: controls
        ) { peer in
            let request = ReplayRequest(
                source: ReplaySource(requestID: UUID(), representation: .original),
                destination: try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/delay")),
                method: "GET",
                headers: [],
                body: [],
                bodyIsComplete: true,
                useControls: true
            )
            let clock = ContinuousClock()
            let proxy = peer.proxy
            let requestStart = clock.now
            async let replay = proxy.replay(request, responseSink: ReplayEvents())
            let received = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let requestElapsed = requestStart.duration(to: clock.now)
            XCTAssertTrue(received.starts(with: "GET /delay HTTP/1.1\r\n".utf8))
            XCTAssertGreaterThanOrEqual(requestElapsed, .seconds(1))

            let responseStart = clock.now
            try peer.origin.write(Array("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".utf8))
            let result = try await replay
            let responseElapsed = responseStart.duration(to: clock.now)
            XCTAssertEqual(result.status, 200)
            XCTAssertGreaterThanOrEqual(responseElapsed, .seconds(1))
            let applied = controls.events.compactMap { event -> [String]? in
                guard case let .effectiveHead(id, _, _, ruleIDs) = event, id == result.requestID else { return nil }
                return ruleIDs
            }
            XCTAssertEqual(applied, [
                ["request-first", "request-second", "inherited-delay"],
                ["response-delay"]
            ])
        }
    }

    func testReplayRequestResetAtTheFinalPayloadByte() async throws {
        let fault = try HTTPFault(direction: .request, resetAfterBytes: 2)
        let rule = HTTPRule(id: "reset-upload", match: HTTPRuleMatch(phase: .request), action: .fault(fault))
        let configuration = try HTTPControlConfiguration(rules: [rule], limits: HTTPControlLimits())
        for payload in ["x", "xy", "xyz"] {
            try await withInspectionWire(controlRuntime: HTTPControlRuntime(configuration: configuration)) { peer in
                let body = Array(payload.utf8)
                let request = ReplayRequest(
                    source: ReplaySource(requestID: UUID(), representation: .original),
                    destination: try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/upload")),
                    method: "POST",
                    headers: [],
                    body: body,
                    bodyIsComplete: true,
                    useControls: true
                )
                let proxy = peer.proxy
                async let replay = proxy.replay(request, responseSink: ReplayEvents())
                let expectedWireSuffix = Array("\r\n\r\n".utf8) + Array(body.prefix(2))
                _ = try peer.origin
                    .received
                    .wait { $0.suffix(expectedWireSuffix.count).elementsEqual(expectedWireSuffix) }
                let terminal = try await effectiveRequestEnd(peer)
                let shouldReset = body.count >= 2
                switch terminal.payload {
                case .end:
                    try peer.origin.write(Array("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".utf8))
                    XCTAssertFalse(shouldReset, "Unexpected clean upload for \(payload)")
                case .diagnostic(.incompleteTransport):
                    XCTAssertTrue(shouldReset, "Unexpected reset for \(payload)")
                default:
                    XCTFail("Unexpected effective request terminal: \(terminal.payload)")
                    peer.origin.stop()
                }
                do {
                    let result = try await replay
                    XCTAssertEqual(result.status, 200)
                    XCTAssertFalse(shouldReset, "Replay succeeded after sending \(payload)")
                } catch HTTPControlError.cancelled {
                    XCTAssertTrue(shouldReset, "Replay cancelled before its reset threshold")
                }
            }
        }
    }

    private func effectiveRequestEnd(_ peer: InspectionWire) async throws -> InspectionEvent {
        let observed = try await peer.inspected.wait { events in
            events.contains { event in
                guard event.direction == .request, event.representation == .effective else { return false }
                switch event.payload {
                case .end, .diagnostic: return true
                default: return false
                }
            }
        }
        return try XCTUnwrap(
            observed
                .last { $0.direction == .request && $0.representation == .effective }
        )
    }

    private func assertIncompleteReplay(
        peer: InspectionWire,
        destination: URL,
        sourceID: UUID,
        replayEvents: ReplayEvents,
        bytes: [UInt8]
    ) async throws {
        let incomplete = ReplayRequest(
            source: ReplaySource(requestID: sourceID, representation: .original),
            destination: destination,
            method: "POST",
            headers: [],
            body: [1],
            bodyIsComplete: false
        )
        do {
            _ = try await peer.proxy.replay(incomplete, responseSink: replayEvents)
            XCTFail("Truncated input reached replay")
        } catch ReplayError.incompleteBody {} catch { throw error }
        XCTAssertEqual(peer.origin.acceptedConnections, 1)
        XCTAssertEqual(peer.origin.received.bytes, bytes)
    }
}
