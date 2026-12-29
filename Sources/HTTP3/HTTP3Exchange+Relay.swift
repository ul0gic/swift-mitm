import HTTP3
import HTTPTypes
import NIOCore

@available(macOS 27, *)
extension HTTP3Exchange {
    final class Relay: ChannelInboundHandler {
        typealias InboundIn = HTTP3Frame

        fileprivate let exchange: HTTP3Exchange
        private let observation: HTTPBodyObservation
        private var peer: Channel?
        private var open: HTTP3Exchange.Open?
        private static let maximumWrites = 256
        private var pending = CircularBuffer<(frame: HTTP3Frame, bytes: Int)>(initialCapacity: 1)
        private var writes = 0
        private var draining = false
        private var total: UInt64 = 0
        private var awaitingHead = true
        private var inputClosed = false
        private var outputClosing = false
        private var readScheduled = false
        private weak var context: ChannelHandlerContext?
        private weak var input: RelayInput?

        fileprivate var hasPending: Bool { !pending.isEmpty }
        fileprivate var hasPeer: Bool { peer != nil }

        init(
            exchange: HTTP3Exchange,
            direction: HTTPObservationDirection,
            peer: Channel? = nil,
            open: HTTP3Exchange.Open? = nil
        ) {
            self.exchange = exchange
            self.observation = HTTPBodyObservation(requestID: exchange.id, direction: direction)
            self.peer = peer
            self.open = open
        }

        func install(on channel: Channel) throws {
            let input = RelayInput(self)
            self.input = input
            try channel.pipeline.syncOperations.addHandler(input, position: .first)
            try channel.pipeline.syncOperations.addHandler(self)
        }

        func handlerAdded(context: ChannelHandlerContext) {
            self.context = context
            if context.channel.isActive { progress() }
        }

        func channelActive(context: ChannelHandlerContext) {
            context.fireChannelActive()
            progress()
        }

        func channelRead(context: ChannelHandlerContext, data: NIOAny) {
            guard !exchange.failed, !stopped else { return }
            let frame = unwrapInboundIn(data)
            let bytes: Int
            do {
                bytes = try Self.size(frame)
                try exchange.reserve(bytes)
                do {
                    try observe(frame)
                } catch {
                    exchange.release(bytes)
                    throw error
                }
            } catch {
                exchange.fail(error as? HTTP3ProxyError ?? .protocolViolation)
                return
            }

            pending.append((frame, bytes))
            guard let open else {
                progress()
                return
            }
            self.open = nil
            let source = context.channel
            exchange.track(open(source, exchange)) { result in
                switch result {
                case let .success(stream):
                    guard !self.exchange.failed, source.isActive else {
                        self.exchange.fail(.cancelled)
                        return
                    }
                    self.peer = stream
                    self.progress()
                case let .failure(error):
                    self.exchange.fail(error, fallback: .upstreamConnectionFailed)
                }
            }
        }

        private static func size(_ frame: HTTP3Frame) throws -> Int {
            switch frame {
            case let .headers(headers):
                var bytes = 0
                for field in headers.fields {
                    bytes += 32 + field.name.rawName.utf8.count + field.withUnsafeBytesOfValue { $0.count }
                    guard bytes <= HTTP3Configuration.maximumFieldBytes else { throw HTTP3ProxyError.resourceLimit }
                }
                return bytes
            case let .data(data):
                return data.payload.readableBytes
            default:
                throw HTTP3ProxyError.unsupportedProtocol
            }
        }

        private func observe(_ frame: HTTP3Frame) throws {
            switch frame {
            case let .headers(headers):
                try observeFields(headers.fields)
            case let .data(data):
                let body = data.payload
                let count = body.readableBytes
                let limit = UInt64(exchange.configuration.captureBodyLimit)
                let retained = total < limit ? min(count, Int(limit - total)) : 0
                exchange.configuration.onBody?(observation, body.readableBytesUInt8Span)
                let bytes = Array(body.readableBytesView.prefix(retained))
                total += UInt64(count)
                exchange.onEvent(.body(observation, bytes: bytes, byteCount: count))
            default:
                throw HTTP3ProxyError.unsupportedProtocol
            }
        }

        private func validateFields(_ fields: [HTTPField]) throws -> String? {
            var host: String?
            for field in fields {
                switch field.name.canonicalName {
                case "connection", "keep-alive", "proxy-connection", "transfer-encoding":
                    throw HTTP3ProxyError.protocolViolation
                case "upgrade", ":protocol":
                    throw HTTP3ProxyError.unsupportedProtocol
                case "te":
                    guard awaitingHead, observation.direction == .request,
                          field.value == "trailers" else { throw HTTP3ProxyError.protocolViolation }
                case "host":
                    guard awaitingHead, observation.direction == .request,
                          host == nil else { throw HTTP3ProxyError.protocolViolation }
                    host = field.value
                default:
                    break
                }
            }
            return host
        }

        private func observeFields(_ fields: [HTTPField]) throws {
            let host = try validateFields(fields)
            if !awaitingHead {
                _ = try HTTPFields(parsedTrailerFields: fields)
                exchange.onEvent(.trailers(observation, fields: fields.map(HTTP3Field.init)))
                return
            }
            switch observation.direction {
            case .request:
                let route = exchange.configuration.route
                let request = try HTTPRequest(parsed: fields)
                guard request.method != .connect else { throw HTTP3ProxyError.unsupportedProtocol }
                guard request.scheme == "https", let path = request.path,
                      path.hasPrefix("/") || (request.method == .options && path == "*") else {
                    throw HTTP3ProxyError.protocolViolation
                }
                guard let authority = request.authority ?? host, host == nil || host == authority,
                      route.matches(authority) else { throw HTTP3ProxyError.authorityMismatch }
                awaitingHead = false
                exchange.onEvent(.requestHead(id: exchange.id, route: route, fields: fields.map(HTTP3Field.init)))
            case .response:
                let status = try HTTPResponse(parsed: fields).status.code
                guard status != 101 else { throw HTTP3ProxyError.unsupportedProtocol }
                awaitingHead = status < 200
                exchange.onEvent(.responseHead(id: exchange.id, fields: fields.map(HTTP3Field.init)))
            }
        }

        func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
            if event as? ChannelEvent == .inputClosed {
                inputClosed = true
                progress()
            } else if event as? ChannelEvent == .outputClosed {
                switch observation.direction {
                case .request: exchange.fail(.cancelled)
                case .response: exchange.stopRequest()
                }
            }
            context.fireUserInboundEventTriggered(event)
        }

        func stop() {
            if stopped, !exchange.failed {
                exchange.onEvent(.requestStopped(
                    observation,
                    byteCount: total,
                    truncated: total > UInt64(exchange.configuration.captureBodyLimit)
                ))
            }
            input?.discard()
            discardPending()
        }

        private func discardPending() {
            while let item = pending.popFirst() { exchange.release(item.bytes) }
        }

        private var stopped: Bool { observation.direction == .request && exchange.requestStopped }

        private func outputFailed(_ error: Error) {
            if stopped { return }
            // NIOHTTP3 fails a pending write before it emits outputClosed for STOP_SENDING.
            let h3 = error as? HTTP3Error
            if observation.direction == .request,
               error as? ChannelError == .outputClosed ||
               (h3?.code == .remoteStreamError && h3?.h3ErrorCode == .noError) {
                exchange.stopRequest()
            } else {
                exchange.fail(error)
            }
        }

        private func drain(to peer: Channel) {
            draining = true
            defer { draining = false }
            while !exchange.failed, writes < Self.maximumWrites, let item = pending.popFirst() {
                writes += 1
                exchange.track(peer.writeAndFlush(item.frame)) { [bytes = item.bytes] result in
                    self.writes -= 1
                    if case let .failure(error) = result { self.outputFailed(error) }
                    self.exchange.release(bytes)
                    self.progress()
                }
            }
        }

        func progress() {
            guard !draining, !exchange.failed, !stopped else { return }
            if let peer, !pending.isEmpty { drain(to: peer) }
            guard !exchange.failed, !stopped, pending.isEmpty, writes == 0 else { return }
            if inputClosed {
                guard !outputClosing, let peer else { return }
                outputClosing = true
                exchange.track(peer.close(mode: .output)) { result in
                    switch result {
                    case .success: self.exchange.end(self.observation, count: self.total)
                    case let .failure(error): self.outputFailed(error)
                    }
                }
                return
            }
            guard !readScheduled, let context else { return }
            readScheduled = true
            let bound = NIOLoopBound(self, eventLoop: context.eventLoop)
            context.eventLoop.execute {
                let relay = bound.value
                relay.readScheduled = false
                guard !relay.exchange.failed, !relay.stopped, !relay.inputClosed,
                      relay.pending.isEmpty, relay.writes == 0,
                      let context = relay.context, context.channel.isActive,
                      relay.exchange.permitRead(relay) else { return }
                context.read()
            }
        }

        func closed() {
            if !inputClosed { exchange.fail(.transportFailure) }
            if exchange.failed { discardPending() }
        }

        func errorCaught(context: ChannelHandlerContext, error: Error) {
            exchange.fail(error)
        }
    }

    // The HTTP/3 codec decodes a whole read at once and suppresses read completion for partial frames.

    private final class RelayInput: ChannelDuplexHandler {
        typealias InboundIn = ByteBuffer
        typealias InboundOut = ByteBuffer
        typealias OutboundIn = ByteBuffer
        typealias OutboundOut = ByteBuffer

        // One byte can complete the previous field section. Each remaining static QPACK byte costs at most 101.

        private static let maximumSliceBytes = 1 + (
            HTTP3Configuration.maximumForwardingBytes - HTTP3Configuration.maximumReadBytes
                - HTTP3Configuration.maximumFieldBytes
        ) / 101

        private weak var relay: Relay?
        private var held = ByteBuffer()
        private var closeHeld = false
        private var discarding = false

        init(_ relay: Relay) {
            self.relay = relay
        }

        func discard() {
            discarding = true
            closeHeld = false
            releaseHeld()
        }

        private func releaseHeld() {
            guard held.capacity > 0 else { return }
            held = ByteBuffer()
            relay?.exchange.release(HTTP3Configuration.maximumReadBytes)
        }

        func channelRead(context: ChannelHandlerContext, data: NIOAny) {
            guard !discarding, let relay else { return }
            if relay.hasPeer, held.readableBytes == 0 {
                context.fireChannelRead(data)
                return
            }
            let bytes = unwrapInboundIn(data)
            guard bytes.readableBytes > 0 else { return }
            let limit = HTTP3Configuration.maximumReadBytes
            guard bytes.readableBytes <= limit - held.writerIndex else {
                relay.exchange.fail(.resourceLimit)
                return
            }
            if held.capacity == 0 {
                do {
                    try relay.exchange.reserve(limit)
                } catch {
                    relay.exchange.fail(error)
                    return
                }
                held = context.channel.allocator.buffer(capacity: limit)
            }
            held.writeImmutableBuffer(bytes)
        }

        func channelReadComplete(context: ChannelHandlerContext) {
            guard !discarding else { return }
            if held.readableBytes == 0, !closeHeld { context.fireChannelReadComplete() }
            deliver(context: context)
        }

        func read(context: ChannelHandlerContext) {
            if held.readableBytes > 0 || closeHeld {
                deliver(context: context)
            } else {
                context.read()
            }
        }

        private func deliver(context: ChannelHandlerContext) {
            while held.readableBytes > 0, let relay, !relay.hasPending {
                let count = relay.hasPeer ? held.readableBytes : min(Self.maximumSliceBytes, held.readableBytes)
                // The decoder can keep a partial frame after we release the held read.
                let slice = context.channel.allocator.buffer(bytes: held.readableBytesView.prefix(count))
                held.moveReaderIndex(forwardBy: count)
                if held.readableBytes == 0 { releaseHeld() }
                context.fireChannelRead(wrapInboundOut(slice))
                context.fireChannelReadComplete()
            }
            if held.readableBytes == 0, closeHeld {
                closeHeld = false
                context.fireUserInboundEventTriggered(ChannelEvent.inputClosed)
                context.fireChannelReadComplete()
            }
            relay?.progress()
        }

        func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
            if event as? ChannelEvent == .inputClosed {
                if discarding { return }
                if held.readableBytes > 0 {
                    closeHeld = true
                    return
                }
            }
            context.fireUserInboundEventTriggered(event)
        }
    }
}

@available(macOS 27, *)
private extension HTTP3Field {
    init(_ field: HTTPField) {
        self.init(name: field.name.rawName, value: field.withUnsafeBytesOfValue { Array($0) })
    }
}
