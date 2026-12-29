import Foundation
import NIOCore
import NIOHPACK
import NIOHTTP2
import NIOPosix
import XCTest

import SwiftMITM

final class HTTP2StreamingTests: XCTestCase {
    func testGRPCBidirectionalStreamingReleasesResponsesBeforeRequestEnd() async throws {
        try await withHTTP2 { origin, multiplexer, sink in
            let client = try self.newStream(multiplexer)
            try client.write(.headers(.init(headers: self.requestHeaders(port: origin.port))))
            let upstream = try origin.stream(0)
            try upstream.wait { !$0.isEmpty }
            try upstream.write(.headers(.init(headers: HPACKHeaders([
                (":status", "200"),
                ("content-type", "application/grpc"),
                ("grpc-encoding", "gzip"),
                ("server-bin", "AP8=")
            ]))))
            let exchanges: [([UInt8], [UInt8])] = [
                ([0, 0, 0, 0, 1, 1], [0, 0, 0, 0, 1, 3]),
                ([0, 0, 0, 0, 1, 2], [0, 0, 0, 0, 1, 4])
            ]
            var requests: [UInt8] = []
            var responses: [UInt8] = []
            for (request, response) in exchanges {
                try client.write(.data(.init(data: .byteBuffer(ByteBuffer(bytes: request)))))
                requests += request
                try upstream.wait { self.dataBytes($0) == requests }
                try upstream.write(.data(.init(data: .byteBuffer(ByteBuffer(bytes: response)))))
                responses += response
                try client.wait { self.dataBytes($0) == responses }
                _ = try sink.wait { capturedResponseBytes($0) == responses }
                XCTAssertFalse(sink.events.contains {
                    if case .requestEnd = $0 {
                        true
                    } else {
                        false
                    }
                })
            }
            try client.write(.headers(.init(headers: HPACKHeaders([("client-bin", "AQI=")]), endStream: true)))
            try upstream.wait { $0.contains(where: isTerminalHeader) }
            try upstream.write(.headers(.init(
                headers: HPACKHeaders([("grpc-status", "0"), ("grpc-message", "ok"), ("trailer-bin", "//4=")]),
                endStream: true
            )))
            try client.wait { $0.contains(where: isTerminalHeader) }
            let events = try sink.wait { $0.contains(where: isResponseEnd) }
            self.assertGRPCExchange(client: client, events: events, requests: requests, responses: responses)
        }
    }

    func testHTTP2SSEChunksArriveBeforeNextBarrierAndEndStream() async throws {
        try await withHTTP2 { origin, multiplexer, sink in
            let client = try self.newStream(multiplexer)
            try client.write(.headers(.init(
                headers: self.requestHeaders(port: origin.port, path: "/events"),
                endStream: true
            )))
            let upstream = try origin.stream(0)
            try upstream.wait { !$0.isEmpty }
            try upstream.write(.headers(.init(headers: HPACKHeaders([
                (":status", "200"),
                ("content-type", "text/event-stream")
            ]))))
            let chunks: [[UInt8]] = [Array(": heartbeat\n\ndata: ".utf8) + [0xE2], [0x82, 0xAC, 10, 10]]
            var released: [UInt8] = []
            for chunk in chunks {
                try upstream.write(.data(.init(data: .byteBuffer(ByteBuffer(bytes: chunk)))))
                released += chunk
                let expected = released
                try client.wait { self.dataBytes($0) == expected }
                _ = try sink.wait { capturedResponseBytes($0) == expected }
                XCTAssertFalse(sink.events.contains(where: isResponseEnd))
            }
            try upstream.write(.data(.init(data: .byteBuffer(ByteBuffer()), endStream: true)))
            _ = try sink.wait { $0.contains(where: isResponseEnd) }
        }
    }
}
