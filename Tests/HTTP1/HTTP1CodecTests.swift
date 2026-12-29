import NIOCore
import NIOEmbedded
import NIOHTTP1
import XCTest

@testable import SwiftMITM

final class HTTP1CodecTests: XCTestCase {
    private let opaque = String(String.UnicodeScalarView((UInt8(0x80)...0xFF).map { Unicode.Scalar($0) }))

    func testOpaqueFieldBytesSurviveDecodingAndEncoding() throws {
        let bytes = [UInt8](0x80...0xFF)
        let wire = Array("POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\nX-Raw: ".utf8) + bytes
            + Array("\r\n\r\n3\r\nabc\r\n0\r\nX-End: ".utf8) + bytes + Array("\r\n\r\n".utf8)
        let parts = try self.requests([wire])
        guard case let .head(head)? = parts.first, case let .end(trailers)? = parts.last else {
            return XCTFail("incomplete request")
        }
        XCTAssertEqual(head.headers["X-Raw"], [self.opaque])
        XCTAssertEqual(trailers?["X-End"], [self.opaque])

        let channel = EmbeddedChannel(handler: BytePreservingHTTPRequestEncoder())
        for part in parts {
            switch part {
            case let .head(head): try channel.writeOutbound(HTTPClientRequestPart.head(head))
            case let .body(body): try channel.writeOutbound(HTTPClientRequestPart.body(.byteBuffer(body)))
            case let .end(trailers): try channel.writeOutbound(HTTPClientRequestPart.end(trailers))
            }
        }
        XCTAssertEqual(try self.written(channel), wire)
    }

    func testMalformedRequestsAreRefusedWhereTheyGoWrong() throws {
        let fields = { (text: String) in "POST / HTTP/1.1\r\n\(text)\r\n5\r\nhello\r\n0\r\n\r\n" }
        let chunkLine = { (line: String) in
            "POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n\(line)hello\r\n0\r\n\r\n"
        }
        let long = String(repeating: "a", count: 81_920)
        for (name, text, delivered) in [
            ("length then chunked", fields("Content-Length: 5\r\nTransfer-Encoding: chunked\r\n"), []),
            ("chunked then length", fields("Transfer-Encoding: chunked\r\nContent-Length: 5\r\n"), []),
            ("two lengths", fields("Content-Length: 5\r\nContent-Length: 6\r\n"), []),
            ("signed length", fields("Content-Length: +5\r\n"), []),
            ("length overflow", fields("Content-Length: 18446744073709551616\r\n"), []),
            ("chunked is not final", fields("Transfer-Encoding: chunked, gzip\r\n"), []),
            ("upgrade without chunked", fields("Connection: upgrade\r\nUpgrade: x\r\nTransfer-Encoding: gzip\r\n"), []),
            ("space before colon", fields("Transfer-Encoding : chunked\r\n"), []),
            ("bare CR", fields("X: a\rContent-Length: 5\r\n"), []),
            ("chunk size overflow", chunkLine("10000000000000005\r\n"), ["head POST /"]),
            ("bare LF after chunk size", chunkLine("5\n"), ["head POST /"]),
            (
                "bytes after close",
                "GET / HTTP/1.1\r\nConnection: close\r\n\r\nGET / HTTP/1.1\r\n\r\n",
                ["head GET /", "end"]
            ),
            ("unsupported version", "GET / HTTP/2.0\r\n\r\n", []),
            ("field size", "GET / HTTP/1.1\r\nX: \(long)\r\n\r\n", []),
            (
                "total size",
                "GET / HTTP/1.1\r\n" + String(repeating: "X: \(long.prefix(20_480))\r\n", count: 4) + "\r\n",
                []
            ),
            ("field count", "GET / HTTP/1.1\r\n" + String(repeating: "a:\r\n", count: 65_535) + "\r\n", [])
        ] {
            let channel = self.server()
            XCTAssertThrowsError(try channel.writeInbound(ByteBuffer(string: text)), name)
            XCTAssertEqual(self.joined(try self.requests(from: channel)), delivered, name)
        }
    }

    func testPipelinedRequestsDecodeTheSameUnderAnyFragmentation() throws {
        let wire = Array(
            """
            POST /1 HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n\
            5;name="v"\r\nhello\r\n6\r\n world\r\n0\r\nX-End: 1\r\n\r\n\
            GET /2 HTTP/1.1\r\n\r\n\
            PUT /3 HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc
            """.utf8
        )
        let expected = [
            "head POST /1",
            "body hello world",
            "end",
            "head GET /2",
            "end",
            "head PUT /3",
            "body abc",
            "end"
        ]
        XCTAssertEqual(self.joined(try self.requests([wire])), expected)
        XCTAssertEqual(self.joined(try self.requests(wire.map { [$0] })), expected)
        for split in 1..<wire.count {
            XCTAssertEqual(self.joined(try self.requests([Array(wire[..<split]), Array(wire[split...])])), expected)
        }
    }

    func testOnlyAFinalChunkedCodingFramesTheBody() throws {
        for (codings, isChunked) in [
            (["ChUnKeD"], true),
            (["gzip, chunked"], true),
            (["gzip", "Chunked"], true),
            (["chunked, gzip"], false),
            (["chunked", "gzip"], false),
            (["xchunked"], false)
        ] {
            let channel = EmbeddedChannel(handler: BytePreservingHTTPRequestEncoder())
            let headers = HTTPHeaders(codings.map { ("Transfer-Encoding", $0) })
            try channel.writeOutbound(
                HTTPClientRequestPart.head(.init(version: .http1_1, method: .POST, uri: "/", headers: headers))
            )
            _ = try self.written(channel)
            try channel.writeOutbound(HTTPClientRequestPart.body(.byteBuffer(ByteBuffer(string: "hello"))))
            try channel.writeOutbound(HTTPClientRequestPart.end(nil))
            let expected = isChunked ? "5\r\nhello\r\n0\r\n\r\n" : "hello"
            XCTAssertEqual(String(decoding: try self.written(channel), as: UTF8.self), expected, "\(codings)")
        }
    }

    func testInvalidFieldsAreRefusedWithoutWritingAnything() throws {
        for (name, value) in [
            ("X", "a\r\nInjected: b"),
            ("X", "a\u{0}"),
            ("X", "a\u{7F}"),
            ("X", "\u{100}"),
            ("Bad Name", "a"),
            ("X:", "a"),
            ("X\r\nInjected", "a"),
            ("", "a")
        ] {
            let fields = HTTPHeaders([(name, value)])
            let channel = EmbeddedChannel(handler: BytePreservingHTTPRequestEncoder())
            var head = HTTPRequestHead(version: .http1_1, method: .POST, uri: "/", headers: fields)
            XCTAssertThrowsError(try channel.writeOutbound(HTTPClientRequestPart.head(head)), "\(fields)")
            XCTAssertNil(try channel.readOutbound(as: IOData.self))

            head.headers = ["Transfer-Encoding": "chunked"]
            try channel.writeOutbound(HTTPClientRequestPart.head(head))
            _ = try self.written(channel)
            XCTAssertThrowsError(try channel.writeOutbound(HTTPClientRequestPart.end(fields)), "\(fields)")
            XCTAssertNil(try channel.readOutbound(as: IOData.self))
        }
    }

    func testResponsesToHeadAndConnectHaveNoBody() throws {
        for (method, target) in [(HTTPMethod.HEAD, "/"), (.CONNECT, "a:443")] {
            let server = self.server()
            try server.writeInbound(ByteBuffer(string: "\(method.rawValue) \(target) HTTP/1.1\r\n\r\n"))
            let head = HTTPResponseHead(version: .http1_1, status: .ok, headers: ["Transfer-Encoding": "chunked"])
            let body = HTTPServerResponsePart.body(.byteBuffer(ByteBuffer(string: "x")))
            try server.writeOutbound(HTTPServerResponsePart.head(head))
            XCTAssertThrowsError(try server.writeOutbound(body))
            XCTAssertThrowsError(try server.writeOutbound(HTTPServerResponsePart.end(["Bad Name": "a"])))
            XCTAssertThrowsError(try server.writeOutbound(body))
            try server.writeOutbound(HTTPServerResponsePart.end(nil))
            let expected = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            XCTAssertEqual(String(decoding: try self.written(server), as: UTF8.self), expected)

            // The length that described the absent body must not leak into the next response's framing.
            let (client, _) = try self.client(awaiting: [method, .GET])
            try client.writeInbound(ByteBuffer(string: "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n"))
            try client.writeInbound(
                ByteBuffer(string: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab\r\n0\r\n\r\n")
            )
            XCTAssertEqual(self.joined(try self.responses(client)), ["head 200", "end", "head 200", "body ab", "end"])
        }
    }

    func testBytesAfterAnUpgradeAreForwardedOnRemoval() throws {
        for fields in ["Connection: Upgrade\r\nUpgrade: websocket\r\n", ""] {
            let decoder = ByteToMessageHandler(BytePreservingHTTPResponseDecoder(leftOverBytesStrategy: .forwardBytes))
            let channel = EmbeddedChannel(handler: decoder)
            try channel.writeOutbound(HTTPClientRequestPart.head(.init(version: .http1_1, method: .GET, uri: "/")))
            let head = "HTTP/1.1 101 Switching Protocols\r\n\(fields)\r\n"
            try channel.writeInbound(ByteBuffer(string: head + "\u{1}HTTP/1.1 "))
            XCTAssertEqual(self.joined(try self.responses(channel)), ["head 101", "end"])
            let removal = channel.pipeline.syncOperations.removeHandler(decoder)
            channel.embeddedEventLoop.run()
            try removal.wait()
            XCTAssertEqual(try channel.readInbound(as: ByteBuffer.self), ByteBuffer(string: "\u{1}HTTP/1.1 "))
        }
    }

    func testResponsesEndAtTheirOwnBoundaryAndOnlyAnswerRequests() throws {
        let (channel, decoder) = try self.client(awaiting: [.GET])
        XCTAssertTrue(decoder.isAtMessageBoundary)
        for byte in "HTTP/1.1 100 Continue\r\n\r".utf8 {
            try channel.writeInbound(ByteBuffer(bytes: [byte]))
            XCTAssertFalse(decoder.isAtMessageBoundary)
        }
        try channel.writeInbound(ByteBuffer(string: "\n"))
        for byte in "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\na".utf8 {
            try channel.writeInbound(ByteBuffer(bytes: [byte]))
            XCTAssertFalse(decoder.isAtMessageBoundary)
        }
        try channel.writeInbound(ByteBuffer(string: "b"))
        XCTAssertTrue(decoder.isAtMessageBoundary)
        XCTAssertEqual(self.joined(try self.responses(channel)), ["head 100", "head 200", "body ab", "end"])
        XCTAssertThrowsError(
            try channel.writeInbound(ByteBuffer(string: "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"))
        )
        XCTAssertFalse(decoder.isAtMessageBoundary)

        for (fields, body, isComplete) in [
            ("", "ab", true),
            ("Content-Length: 3\r\n", "ab", false),
            ("Transfer-Encoding: chunked\r\n", "2\r\nab\r\n", false)
        ] {
            let (channel, _) = try self.client(awaiting: [.GET])
            try channel.writeInbound(ByteBuffer(string: "HTTP/1.1 200 OK\r\n\(fields)\r\n\(body)"))
            if isComplete {
                _ = try channel.finish()
            } else {
                XCTAssertThrowsError(try channel.finish(), fields)
            }
            let expected = ["head 200", "body ab"] + (isComplete ? ["end"] : [])
            XCTAssertEqual(self.joined(try self.responses(channel)), expected)
        }
    }

    private func server() -> EmbeddedChannel {
        let encoder = BytePreservingHTTPResponseEncoder()
        let decoder = BytePreservingHTTPRequestDecoder(responseEncoder: encoder)
        return EmbeddedChannel(handlers: [encoder, ByteToMessageHandler(decoder)])
    }

    private func client(
        awaiting methods: [HTTPMethod]
    ) throws -> (EmbeddedChannel, BytePreservingHTTPResponseDecoder) {
        let decoder = BytePreservingHTTPResponseDecoder(leftOverBytesStrategy: .forwardBytes)
        let channel = EmbeddedChannel(handler: ByteToMessageHandler(decoder))
        for method in methods {
            try channel.writeOutbound(HTTPClientRequestPart.head(.init(version: .http1_1, method: method, uri: "/")))
        }
        return (channel, decoder)
    }

    private func requests(_ pieces: [[UInt8]]) throws -> [HTTPServerRequestPart] {
        let channel = self.server()
        for piece in pieces { try channel.writeInbound(ByteBuffer(bytes: piece)) }
        return try self.requests(from: channel)
    }

    private func requests(from channel: EmbeddedChannel) throws -> [HTTPServerRequestPart] {
        var parts: [HTTPServerRequestPart] = []
        while let part = try channel.readInbound(as: HTTPServerRequestPart.self) { parts.append(part) }
        return parts
    }

    private func responses(_ channel: EmbeddedChannel) throws -> [HTTPClientResponsePart] {
        var parts: [HTTPClientResponsePart] = []
        while let part = try channel.readInbound(as: HTTPClientResponsePart.self) { parts.append(part) }
        return parts
    }

    private func written(_ channel: EmbeddedChannel) throws -> [UInt8] {
        var bytes: [UInt8] = []
        while case let .byteBuffer(buffer)? = try channel.readOutbound(as: IOData.self) {
            bytes += buffer.readableBytesView
        }
        return bytes
    }

    private func joined(_ parts: [HTTPServerRequestPart]) -> [String] {
        parts.reduce(into: []) { result, part in
            switch part {
            case let .head(head): result.append("head \(head.method.rawValue) \(head.uri)")
            case let .body(body): self.append(body, to: &result)
            case .end: result.append("end")
            }
        }
    }

    private func joined(_ parts: [HTTPClientResponsePart]) -> [String] {
        parts.reduce(into: []) { result, part in
            switch part {
            case let .head(head): result.append("head \(head.status.code)")
            case let .body(body): self.append(body, to: &result)
            case .end: result.append("end")
            }
        }
    }

    private func append(_ body: ByteBuffer, to result: inout [String]) {
        if let last = result.last, last.hasPrefix("body ") {
            result[result.count - 1] = last + String(buffer: body)
        } else {
            result.append("body " + String(buffer: body))
        }
    }
}
