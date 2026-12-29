import NIOCore
import NIOHTTP1

final class BytePreservingHTTPRequestEncoder: ChannelOutboundHandler, RemovableChannelHandler {
    typealias OutboundIn = HTTPClientRequestPart
    typealias OutboundOut = IOData

    private var isChunked = false

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        do throws(HTTPParserError) {
            switch BytePreservingHTTPRequestEncoder.unwrapOutboundIn(data) {
            case let .head(head):
                var buffer = context.channel.allocator.buffer(capacity: 256)
                buffer.writeString(head.method.rawValue)
                buffer.writeStaticString(" ")
                buffer.writeString(head.uri)
                buffer.writeStaticString(" ")
                buffer.writeHTTPVersion(head.version)
                buffer.writeStaticString("\r\n")
                try buffer.writeHTTP1Fields(head.headers)
                isChunked = finalCodingIsChunked(head.headers, version: head.version)
                context.write(BytePreservingHTTPRequestEncoder.wrapOutboundOut(.byteBuffer(buffer)), promise: promise)
            case let .body(body):
                context.writeHTTP1Body(body, isChunked: isChunked, promise: promise)
            case let .end(trailers):
                let buffer = try context.http1End(trailers, isChunked: isChunked)
                context.writeHTTP1End(buffer, promise: promise)
            }
        } catch {
            promise?.fail(error)
            context.fireErrorCaught(error)
        }
    }
}

final class BytePreservingHTTPResponseEncoder: ChannelOutboundHandler, RemovableChannelHandler {
    typealias OutboundIn = HTTPServerResponsePart
    typealias OutboundOut = IOData

    private var isChunked = false
    private var suppressesBody = false
    private var outstandingSuppressesBody = CircularBuffer<Bool>()

    func recordRequestMethod(_ method: HTTPMethod) {
        outstandingSuppressesBody.append(method == .HEAD || method == .CONNECT)
    }

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        do throws(HTTPParserError) {
            switch BytePreservingHTTPResponseEncoder.unwrapOutboundIn(data) {
            case let .head(head):
                let code = head.status.code
                var buffer = context.channel.allocator.buffer(capacity: 256)
                buffer.writeHTTPVersion(head.version)
                buffer.writeStaticString(" ")
                buffer.writeString(String(code))
                buffer.writeStaticString(" ")
                buffer.writeString(head.status.reasonPhrase)
                buffer.writeStaticString("\r\n")
                try buffer.writeHTTP1Fields(head.headers)
                let isFinal = !(100..<200).contains(code) || code == 101
                if isFinal, let suppresses = outstandingSuppressesBody.popFirst() {
                    suppressesBody = suppresses
                }
                isChunked = !suppressesBody && finalCodingIsChunked(head.headers, version: head.version)
                context.write(BytePreservingHTTPResponseEncoder.wrapOutboundOut(.byteBuffer(buffer)), promise: promise)
            case let .body(body):
                guard !suppressesBody else {
                    promise?.fail(NIOHTTPResponseEncoderError.responseBodyNotAllowed)
                    return
                }
                context.writeHTTP1Body(body, isChunked: isChunked, promise: promise)
            case let .end(trailers):
                let buffer = try context.http1End(trailers, isChunked: isChunked)
                suppressesBody = false
                context.writeHTTP1End(buffer, promise: promise)
            }
        } catch {
            promise?.fail(error)
            context.fireErrorCaught(error)
        }
    }
}

private func finalCodingIsChunked(_ headers: HTTPHeaders, version: HTTPVersion) -> Bool {
    guard version.major == 1, version.minor >= 1,
          let coding = headers[canonicalForm: "transfer-encoding"].last else {
        return false
    }
    return coding.utf8.elementsEqual("chunked".utf8) { $0 | 0x20 == $1 }
}

private extension ChannelHandlerContext {
    func writeHTTP1Body(_ body: IOData, isChunked: Bool, promise: EventLoopPromise<Void>?) {
        guard isChunked, body.readableBytes > 0 else {
            write(NIOAny(body), promise: promise)
            return
        }
        var framing = channel.allocator.buffer(capacity: 32)
        framing.writeString(String(body.readableBytes, radix: 16))
        framing.writeStaticString("\r\n")
        write(NIOAny(IOData.byteBuffer(framing)), promise: nil)
        write(NIOAny(body), promise: nil)
        framing.moveReaderIndex(to: framing.writerIndex - 2)
        // A channel that fails one write fails every later one, so the last result covers all three.
        write(NIOAny(IOData.byteBuffer(framing)), promise: promise)
    }

    func http1End(_ trailers: HTTPHeaders?, isChunked: Bool) throws(HTTPParserError) -> ByteBuffer {
        guard isChunked || trailers != nil else {
            return ByteBuffer()
        }
        var buffer = channel.allocator.buffer(capacity: trailers == nil ? 8 : 256)
        buffer.writeStaticString("0\r\n")
        try buffer.writeHTTP1Fields(trailers ?? HTTPHeaders())
        return isChunked ? buffer : ByteBuffer()
    }

    func writeHTTP1End(_ buffer: ByteBuffer, promise: EventLoopPromise<Void>?) {
        guard buffer.readableBytes > 0 || promise != nil else {
            return
        }
        write(NIOAny(IOData.byteBuffer(buffer)), promise: promise)
    }
}

private extension ByteBuffer {
    mutating func writeHTTPVersion(_ version: HTTPVersion) {
        guard version != .http1_1 else {
            writeStaticString("HTTP/1.1")
            return
        }
        writeStaticString("HTTP/")
        writeString(String(version.major))
        writeStaticString(".")
        writeString(String(version.minor))
    }
}
