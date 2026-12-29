import Foundation
import NIOCore
import XCTest

import SwiftMITM

final class HTTPControlTests: XCTestCase {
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
        let controls = ControlEvents()
        try await withInspectionWire(
            controlRuntime: HTTPControlRuntime(configuration: configuration),
            controlEventSink: controls
        ) { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/controlled HTTP/1.1\r\n"
                + "Host: localhost\r\nX-Probe: original\r\n\r\n"
            try boundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
            let forwarded = try peer.origin.received.wait { $0.suffix(4) == [13, 10, 13, 10] }
            let wire = try XCTUnwrap(String(bytes: forwarded, encoding: .utf8))
            XCTAssertTrue(wire.contains("X-Probe: effective\r\n"))
            XCTAssertFalse(wire.contains("X-Probe: original\r\n"))
            try peer.origin.write(Array("HTTP/1.1 204 No Content\r\n\r\n".utf8))
            _ = try peer.raw.wait { capturedResponseEnds($0).count == 1 }
            let original = try XCTUnwrap(capturedRequests(peer.raw.events).first)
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
        let controls = ControlEvents()
        try await withInspectionWire(controlRuntime: runtime, controlEventSink: controls) { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/pause HTTP/1.1\r\nHost: localhost\r\n\r\n"
            try boundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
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
            _ = try peer.raw.wait { capturedResponseEnds($0).count == 1 }
        }
        let usage = await runtime.resourceUsage()
        XCTAssertEqual(usage.pausedExchanges, 0)
        XCTAssertEqual(usage.orphanedCallbacks, 0)
        XCTAssertEqual(usage.retainedBytes, 0)
    }
}
