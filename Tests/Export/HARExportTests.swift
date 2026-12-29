import Foundation
import NIOConcurrencyHelpers
import NIOCore
import XCTest

import SwiftMITM

private final class HARBytes: HAROutputWriter {
    private let storage = NIOLockedValueBox<[UInt8]>([])
    var bytes: [UInt8] { storage.withLockedValue { $0 } }
    func write(_ bytes: [UInt8]) async throws {
        XCTAssertLessThanOrEqual(bytes.count, 1_048_576)
        storage.withLockedValue { $0.append(contentsOf: bytes) }
    }
}

private struct HARDocument: Decodable {
    struct Content: Decodable {
        let text: String?
    }

    struct Metadata: Decodable {
        let requestBodyIncluded: Bool
        let responseBodyIncluded: Bool
    }

    struct Log: Decodable {
        struct Entry: Decodable {
            enum CodingKeys: String, CodingKey {
                case request, response
                case metadata = "_swiftmitm"
            }

            struct Request: Decodable {
                let method: String
                let url: String
            }

            struct Response: Decodable {
                let status: Int
                let content: Content
            }

            let request: Request
            let response: Response
            let metadata: Metadata
        }

        let version: String
        let entries: [Entry]
    }

    let log: Log
}

final class HARExportTests: XCTestCase {
    func testHARExportRedactsEveryCapturedCredentialLocationAndOmitsBody() async throws {
        try await withInspectionWire { peer in
            let request = "GET http://127.0.0.1:\(peer.origin.port)/export"
                + "?token=synthetic-query-secret&keep=yes HTTP/1.1\r\n"
                + "Host: localhost\r\nAuthorization: Bearer synthetic-header-secret\r\n"
                + "Cookie: session=synthetic-cookie-secret\r\n\r\n"
            let clock = ContinuousClock()
            let sendStart = clock.now
            try boundedWait(peer.client.writeAndFlush(ByteBuffer(string: request)))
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
            let captured = try peer.raw.wait { capturedResponseEnds($0).count == 1 }
            _ = try peer.received.wait { $0.suffix(body.count).elementsEqual(body) }
            let responseEnd = clock.now
            let timings = try HARExchangeTiming(
                send: elapsedMilliseconds(sendStart.duration(to: sendEnd)),
                wait: elapsedMilliseconds(sendEnd.duration(to: firstResponse)),
                receive: elapsedMilliseconds(firstResponse.duration(to: responseEnd))
            )
            try await assertHARExport(captured: captured, body: body, timings: timings)
        }
    }

    private func assertHARExport(captured: [CaptureEvent], body: [UInt8], timings: HARExchangeTiming) async throws {
        let requestHead = try XCTUnwrap(capturedRequests(captured).first)
        let responseHead = try XCTUnwrap(
            captured.compactMap { event -> CapturedResponseHead? in
                if case let .responseHead(head) = event {
                    head
                } else {
                    nil
                }
            }
            .first
        )
        let exchange = HARExchange(
            representation: .original,
            request: requestHead,
            response: responseHead,
            responseBody: HARBody(bytes: body, mimeType: "text/plain", isText: true, truncated: false),
            completed: true,
            timings: timings,
            responseContentBytes: observedResponseByteCount(captured)
        )
        let withoutTiming = HARExchange(
            representation: .original,
            request: requestHead,
            response: responseHead,
            completed: true,
            responseContentBytes: observedResponseByteCount(captured)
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
                writer: HARBytes()
            )
            XCTFail("HAR exporter invented mandatory timings")
        } catch HARExportError.missingTimings {
            return
        }
    }

    private func assertRedactedHAR(_ exchange: HARExchange) async throws {
        let entries = AsyncStream<HARExchange>(bufferingPolicy: .bufferingOldest(1)) { continuation in
            continuation.yield(exchange)
            continuation.finish()
        }
        let writer = HARBytes()
        try await HARExporter.export(
            entries,
            configuration: HARExportConfiguration(representation: .original),
            writer: writer
        )
        let data = Data(writer.bytes)
        let document = try JSONDecoder().decode(HARDocument.self, from: data)
        XCTAssertEqual(document.log.version, "1.2")
        XCTAssertEqual(document.log.entries.count, 1)
        let entry = try XCTUnwrap(document.log.entries.first)
        XCTAssertEqual(entry.request.method, "GET")
        XCTAssertEqual(entry.response.status, 200)
        XCTAssertTrue(entry.request.url.contains("keep=yes"))
        XCTAssertNil(entry.response.content.text)
        XCTAssertFalse(entry.metadata.requestBodyIncluded)
        XCTAssertFalse(entry.metadata.responseBodyIncluded)
        let output = try XCTUnwrap(String(data: data, encoding: .utf8))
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

private func elapsedMilliseconds(_ duration: Duration) -> Double {
    let parts = duration.components
    return Double(parts.seconds) * 1000 + Double(parts.attoseconds) / 1_000_000_000_000_000
}
