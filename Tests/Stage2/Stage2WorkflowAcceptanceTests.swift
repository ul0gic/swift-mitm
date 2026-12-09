import Foundation
import NIOConcurrencyHelpers
import NIOCore
import XCTest

import SwiftMITM
import SwiftMITMInspection

final class Stage2ControlEvents: HTTPControlEventSink {
    private let storage = NIOLockedValueBox<[HTTPControlEvent]>([])
    var events: [HTTPControlEvent] { storage.withLockedValue { $0 } }
    func receive(_ event: HTTPControlEvent) { storage.withLockedValue { $0.append(event) } }

    func breakpoint() async throws -> BreakpointHandle {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(5))
        while true {
            if let handle = events.compactMap({ event -> BreakpointHandle? in
                if case let .breakpoint(handle) = event {
                    handle
                } else {
                    nil
                }
            })
            .first {
                return handle
            }
            guard clock.now < deadline else { throw Phase2FixtureError.deadlineExceeded }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}

final class Stage2ReplayEvents: ReplayResponseSink {
    private let storage = NIOLockedValueBox<[ReplayResponseEvent]>([])
    var events: [ReplayResponseEvent] { storage.withLockedValue { $0 } }
    func receive(_ event: ReplayResponseEvent) async throws { storage.withLockedValue { $0.append(event) } }
}

final class Stage2HARBytes: HAROutputWriter {
    private let storage = NIOLockedValueBox<[UInt8]>([])
    var bytes: [UInt8] { storage.withLockedValue { $0 } }
    func write(_ bytes: [UInt8]) async throws {
        XCTAssertLessThanOrEqual(bytes.count, 1_048_576)
        storage.withLockedValue { $0.append(contentsOf: bytes) }
    }
}

private struct Stage2HARDocument: Decodable {
    struct Log: Decodable {
        struct Entry: Decodable {
            struct Request: Decodable { let method: String; let url: String }
            struct Response: Decodable { let status: Int }
            let request: Request
            let response: Response
        }
        let version: String
        let entries: [Entry]
    }
    let log: Log
}

final class Stage2WorkflowAcceptanceTests: XCTestCase {
    private struct EffectiveRequest {
        let id: UUID
        let headers: [HTTPHeaderField]
        let rules: [String]
    }

    func testHeaderEditChangesOriginWithoutOverwritingOriginalEvidence() async throws {
        let configuration = try HTTPControlConfiguration(rules: [
            HTTPRule(
                id: "replace-probe",
                match: HTTPRuleMatch(phase: .request, path: "/controlled"),
                action: .editHeaders(
                    remove: ["X-Probe"],
                    append: [HTTPHeaderField(name: "X-Probe", value: "effective")]
                )
            )
        ], limits: HTTPControlLimits())
        let controls = Stage2ControlEvents()
        try await stage2WithInspectionWire(
            controlRuntime: HTTPControlRuntime(configuration: configuration),
            controlEventSink: controls
        ) { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/controlled HTTP/1.1\r\n"
                + "Host: localhost\r\nX-Probe: original\r\n\r\n"
            try phase4BoundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
            let forwarded = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let wire = try XCTUnwrap(String(bytes: forwarded, encoding: .utf8))
            XCTAssertTrue(wire.contains("X-Probe: effective\r\n"))
            XCTAssertFalse(wire.contains("X-Probe: original\r\n"))
            try peer.origin.write(Array("HTTP/1.1 204 No Content\r\n\r\n".utf8))
            _ = try peer.raw.wait { release022ResponseEnds($0).count == 1 }
            let original = try XCTUnwrap(release022Requests(peer.raw.events).first)
            XCTAssertEqual(original.headers.first { $0.name.lowercased() == "x-probe" }?.value, "original")
            let effective = controls.events.compactMap { event -> EffectiveRequest? in
                if case let .effectiveHead(id, .request, headers, rules) = event {
                    EffectiveRequest(id: id, headers: headers, rules: rules)
                } else {
                    nil
                }
            }
            XCTAssertEqual(effective.count, 1)
            XCTAssertEqual(effective.first?.id, original.id)
            XCTAssertEqual(effective.first?.headers.first { $0.name.lowercased() == "x-probe" }?.value, "effective")
            XCTAssertEqual(effective.first?.rules, ["replace-probe"])
        }
    }

    func testBreakpointResumesOnceAndReleasesItsReservation() async throws {
        let configuration = try HTTPControlConfiguration(rules: [
            HTTPRule(
                id: "hold",
                match: HTTPRuleMatch(phase: .request, path: "/pause"),
                action: .breakpoint
            )
        ], limits: HTTPControlLimits())
        let runtime = HTTPControlRuntime(configuration: configuration)
        let controls = Stage2ControlEvents()
        try await stage2WithInspectionWire(controlRuntime: runtime, controlEventSink: controls) { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/pause HTTP/1.1\r\nHost: localhost\r\n\r\n"
            try phase4BoundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
            let handle = try await controls.breakpoint()
            XCTAssertTrue(peer.origin.received.bytes.isEmpty)
            let first = await handle.resolve(.forwardOriginal)
            if case .resumed = first {} else {
                XCTFail("First resume did not win")
            }
            let duplicate = await handle.resolve(.reject)
            if case .alreadyCompleted = duplicate {} else {
                XCTFail("Duplicate resume changed a completed hold")
            }
            let forwarded = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            XCTAssertTrue(try XCTUnwrap(String(bytes: forwarded, encoding: .utf8)).hasPrefix("GET /pause HTTP/1.1\r\n"))
            try peer.origin.write(Array("HTTP/1.1 204 No Content\r\n\r\n".utf8))
            _ = try peer.raw.wait { release022ResponseEnds($0).count == 1 }
        }
        let usage = await runtime.resourceUsage()
        XCTAssertEqual(usage.pausedExchanges, 0)
        XCTAssertEqual(usage.orphanedCallbacks, 0)
        XCTAssertEqual(usage.retainedBytes, 0)
    }

    func testReplaySendsOneCredentialFreePOSTAndRejectsIncompleteInputBeforeConnect() async throws {
        try await stage2WithInspectionWire { peer in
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
            let replayEvents = Stage2ReplayEvents()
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
            id: "edit-response", match: HTTPRuleMatch(phase: .response),
            action: .editHeaders(remove: [], append: [edit])
        )
        let configuration = try HTTPControlConfiguration(rules: [rule], limits: HTTPControlLimits())
        try await stage2WithInspectionWire(controlRuntime: HTTPControlRuntime(configuration: configuration)) { peer in
            let request = ReplayRequest(
                source: ReplaySource(requestID: UUID(), representation: .original),
                destination: try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/trailers")),
                method: "GET", headers: [], body: [], bodyIsComplete: true, useControls: true
            )
            let sink = Stage2ReplayEvents()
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
            guard terminal.count == 2, case let .trailers(_, _, fields) = terminal[0], case .end = terminal[1]
            else { return XCTFail("Replay sink did not receive trailers before its end") }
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
        try await stage2WithInspectionWire(controlRuntime: HTTPControlRuntime(configuration: configuration)) { peer in
            let request = ReplayRequest(
                source: ReplaySource(requestID: UUID(), representation: .original),
                destination: try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/delay")),
                method: "GET", headers: [], body: [], bodyIsComplete: true, useControls: true
            )
            let clock = ContinuousClock()
            let proxy = peer.proxy
            let requestStart = clock.now
            async let replay = proxy.replay(request, responseSink: Stage2ReplayEvents())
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
        }
    }

    func testReplayRequestResetAtTheFinalPayloadByte() async throws {
        let fault = try HTTPFault(direction: .request, resetAfterBytes: 2)
        let rule = HTTPRule(id: "reset-upload", match: HTTPRuleMatch(phase: .request), action: .fault(fault))
        let configuration = try HTTPControlConfiguration(rules: [rule], limits: HTTPControlLimits())
        for payload in ["x", "xy", "xyz"] {
            try await stage2WithInspectionWire(controlRuntime: HTTPControlRuntime(configuration: configuration)) { peer in
                let body = Array(payload.utf8)
                let request = ReplayRequest(
                    source: ReplaySource(requestID: UUID(), representation: .original),
                    destination: try XCTUnwrap(URL(string: "http://127.0.0.1:\(peer.origin.port)/upload")),
                    method: "POST", headers: [], body: body, bodyIsComplete: true, useControls: true
                )
                let proxy = peer.proxy
                async let replay = proxy.replay(request, responseSink: Stage2ReplayEvents())
                let expectedWireSuffix = Array("\r\n\r\n".utf8) + Array(body.prefix(2))
                _ = try peer.origin.received.wait { $0.suffix(expectedWireSuffix.count).elementsEqual(expectedWireSuffix) }
                let observed = try await peer.inspected.wait { events in
                    events.contains { event in
                        guard event.direction == .request, event.representation == .effective else { return false }
                        switch event.payload {
                        case .end, .diagnostic: return true
                        default: return false
                        }
                    }
                }
                let terminal = try XCTUnwrap(observed.last { $0.direction == .request && $0.representation == .effective })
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

    func testHARExportRedactsEveryCapturedCredentialLocationAndOmitsBody() async throws {
        try await stage2WithInspectionWire { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/export"
                + "?token=synthetic-query-secret&keep=yes HTTP/1.1\r\n"
                + "Host: localhost\r\nAuthorization: Bearer synthetic-header-secret\r\n"
                + "Cookie: session=synthetic-cookie-secret\r\n\r\n"
            let clock = ContinuousClock()
            let sendStart = clock.now
            try phase4BoundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
            _ = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let sendEnd = clock.now
            let body = Array("synthetic-body-secret".utf8)
            try peer.origin.write(Array((
                "HTTP/1.1 200 OK\r\nSet-Cookie: session=synthetic-response-secret\r\n"
                    + "Content-Type: text/plain\r\nContent-Length: \(body.count)\r\n\r\n"
            ).utf8))
            _ = try peer.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let firstResponse = clock.now
            try peer.origin.write(body)
            let captured = try peer.raw.wait { release022ResponseEnds($0).count == 1 }
            _ = try peer.received.wait { $0.suffix(body.count).elementsEqual(body) }
            let responseEnd = clock.now
            let timings = try HARExchangeTiming(
                send: stage2Milliseconds(sendStart.duration(to: sendEnd)),
                wait: stage2Milliseconds(sendEnd.duration(to: firstResponse)),
                receive: stage2Milliseconds(firstResponse.duration(to: responseEnd))
            )
            try await assertHARExport(captured: captured, body: body, timings: timings)
        }
    }

    private func assertIncompleteReplay(
        peer: Stage2WireContext,
        destination: URL,
        sourceID: UUID,
        replayEvents: Stage2ReplayEvents,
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

    private func assertHARExport(captured: [CaptureEvent], body: [UInt8], timings: HARExchangeTiming) async throws {
        let requestHead = try XCTUnwrap(release022Requests(captured).first)
        let responseHead = try XCTUnwrap(captured.compactMap { event -> CapturedResponseHead? in
            if case let .responseHead(head) = event {
                head
            } else {
                nil
            }
        }
        .first)
        let exchange = HARExchange(
            representation: .original,
            request: requestHead,
            response: responseHead,
            responseBody: HARBody(bytes: body, mimeType: "text/plain", isText: true, truncated: false),
            completed: true,
            timings: timings,
            responseContentBytes: stage2ResponseCount(captured)
        )
        let withoutTiming = HARExchange(
            representation: .original,
            request: requestHead,
            response: responseHead,
            completed: true,
            responseContentBytes: stage2ResponseCount(captured)
        )
        try await assertMissingHARTiming(withoutTiming)
        try await assertRedactedHAR(exchange)
    }

    private func assertMissingHARTiming(_ withoutTiming: HARExchange) async throws {
        let missing = AsyncStream<HARExchange>(bufferingPolicy: .bufferingOldest(1)) { continuation in
            continuation.yield(withoutTiming)
            continuation.finish()
        }
        do {
            try await HARExporter.export(
                missing,
                configuration: HARExportConfiguration(representation: .original),
                writer: Stage2HARBytes()
            )
            XCTFail("HAR exporter invented mandatory timings")
        } catch HARExportError.missingTimings {
            XCTAssertNil(withoutTiming.timings)
        } catch { throw error }
    }

    private func assertRedactedHAR(_ exchange: HARExchange) async throws {
        let entries = AsyncStream<HARExchange>(bufferingPolicy: .bufferingOldest(1)) { continuation in
            continuation.yield(exchange)
            continuation.finish()
        }
        let writer = Stage2HARBytes()
        try await HARExporter.export(
            entries,
            configuration: HARExportConfiguration(representation: .original),
            writer: writer
        )
        let data = Data(writer.bytes)
        let document = try JSONDecoder().decode(Stage2HARDocument.self, from: data)
        XCTAssertEqual(document.log.version, "1.2")
        XCTAssertEqual(document.log.entries.count, 1)
        XCTAssertEqual(document.log.entries.first?.request.method, "GET")
        XCTAssertEqual(document.log.entries.first?.response.status, 200)
        XCTAssertTrue(document.log.entries.first?.request.url.contains("keep=yes") ?? false)
        let output = try XCTUnwrap(String(bytes: writer.bytes, encoding: .utf8))
        for secret in [
            "synthetic-query-secret",
            "synthetic-header-secret",
            "synthetic-cookie-secret",
            "synthetic-response-secret",
            "synthetic-body-secret"
        ] {
            XCTAssertFalse(output.contains(secret), "Export leaked \(secret)")
        }
    }
}

func stage2Milliseconds(_ duration: Duration) -> Double {
    let parts = duration.components
    return Double(parts.seconds) * 1000 + Double(parts.attoseconds) / 1_000_000_000_000_000
}
