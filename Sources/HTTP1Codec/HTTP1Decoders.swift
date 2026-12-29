import NIOCore
import NIOHTTP1

struct BytePreservingHTTP1MessageMetadata {
    let isKeepAlive: Bool
}

final class BytePreservingHTTPRequestDecoder: ByteToMessageDecoder {
    typealias InboundOut = HTTPServerRequestPart

    private var parser = HTTP1Parser(kind: .request)
    private let responseEncoder: BytePreservingHTTPResponseEncoder

    init(responseEncoder: BytePreservingHTTPResponseEncoder) {
        self.responseEncoder = responseEncoder
    }

    func decode(context: ChannelHandlerContext, buffer: inout ByteBuffer) throws -> DecodingState {
        while let event = try parser.next(&buffer) {
            try deliver(event, context: context)
        }
        return .needMoreData
    }

    func decodeLast(
        context: ChannelHandlerContext,
        buffer: inout ByteBuffer,
        seenEOF: Bool
    ) throws -> DecodingState {
        _ = try decode(context: context, buffer: &buffer)
        if seenEOF {
            if let event = try parser.finish() {
                try deliver(event, context: context)
            }
        } else if buffer.readableBytes > 0 {
            forwardUpgradeBytes(buffer, context: context)
        }
        return .needMoreData
    }

    private func deliver(_ event: HTTP1Parser.Event, context: ChannelHandlerContext) throws {
        switch event {
        case let .head(head):
            guard case let .request(method, uri) = head.startLine else { throw HTTPParserError.invalidInternalState }
            responseEncoder.recordRequestMethod(method)
            context.fireUserInboundEventTriggered(BytePreservingHTTP1MessageMetadata(isKeepAlive: head.isKeepAlive))
            context.fireChannelRead(wrapInboundOut(.head(HTTPRequestHead(
                version: head.version,
                method: method,
                uri: uri,
                headers: HTTPHeaders(head.headers)
            ))))
        case let .body(body):
            context.fireChannelRead(wrapInboundOut(.body(body)))
        case let .end(trailers):
            context.fireChannelRead(wrapInboundOut(.end(trailers.map(HTTPHeaders.init))))
        }
    }
}

final class BytePreservingHTTPResponseDecoder: WriteObservingByteToMessageDecoder {
    typealias InboundOut = HTTPClientResponsePart
    typealias OutboundIn = HTTPClientRequestPart

    private var parser = HTTP1Parser(kind: .response)
    private let leftOverBytesStrategy: RemoveAfterUpgradeStrategy
    private var responseBodyOmitted = CircularBuffer<Bool>(initialCapacity: 1)
    private var isInformational = false

    var isAtMessageBoundary: Bool { parser.isAtMessageBoundary }

    init(leftOverBytesStrategy: RemoveAfterUpgradeStrategy) {
        self.leftOverBytesStrategy = leftOverBytesStrategy
    }

    func write(data: HTTPClientRequestPart) {
        if case let .head(head) = data {
            responseBodyOmitted.append(head.method == .HEAD || head.method == .CONNECT)
        }
    }

    func decode(context: ChannelHandlerContext, buffer: inout ByteBuffer) throws -> DecodingState {
        while let event = try parser.next(&buffer) {
            try deliver(event, context: context)
        }
        return .needMoreData
    }

    func decodeLast(
        context: ChannelHandlerContext,
        buffer: inout ByteBuffer,
        seenEOF: Bool
    ) throws -> DecodingState {
        _ = try decode(context: context, buffer: &buffer)
        if seenEOF {
            if let event = try parser.finish() {
                try deliver(event, context: context)
            }
        } else if buffer.readableBytes > 0 {
            switch leftOverBytesStrategy {
            case .dropBytes: break
            case .fireError: context.fireErrorCaught(ByteToMessageDecoderError.leftoverDataWhenDone(buffer))
            case .forwardBytes: forwardUpgradeBytes(buffer, context: context)
            }
        }
        return .needMoreData
    }

    private func deliver(_ event: HTTP1Parser.Event, context: ChannelHandlerContext) throws {
        switch event {
        case let .head(head):
            guard case let .response(status) = head.startLine else { throw HTTPParserError.invalidInternalState }
            guard let omitsBody = responseBodyOmitted.first else { throw NIOHTTPDecoderError.unsolicitedResponse }
            isInformational = (100 ..< 200).contains(status) && status != 101
            if !isInformational {
                responseBodyOmitted.removeFirst()
                if omitsBody {
                    parser.omitBody()
                }
            }
            context.fireUserInboundEventTriggered(BytePreservingHTTP1MessageMetadata(isKeepAlive: head.isKeepAlive))
            context.fireChannelRead(wrapInboundOut(.head(HTTPResponseHead(
                version: head.version,
                status: HTTPResponseStatus(statusCode: status),
                headers: HTTPHeaders(head.headers)
            ))))
        case let .body(body):
            context.fireChannelRead(wrapInboundOut(.body(body)))
        case let .end(trailers):
            if !isInformational {
                context.fireChannelRead(wrapInboundOut(.end(trailers.map(HTTPHeaders.init))))
            }
        }
    }
}

private func forwardUpgradeBytes(_ buffer: ByteBuffer, context: ChannelHandlerContext) {
    context.fireChannelRead(NIOAny(buffer))
    // NIO removes the decoder after the original read completes. The relay flushes on read completion.
    context.fireChannelReadComplete()
}
