import Foundation
import HTTP3
import HTTPTypes
import NIOCore
import NIOQUICHelpers

@available(macOS 27, *)
final class HTTP3Exchange {
    typealias Open = (Channel, HTTP3Exchange) -> EventLoopFuture<Channel>

    let id = UUID()
    let configuration: HTTP3Configuration
    let onEvent: @Sendable (HTTP3Event) -> Void
    private weak var downstream: Channel?
    private weak var upstream: Channel?
    private weak var request: Relay?
    private var dispose: (() -> Void)?
    private var outstanding = 0
    private var forwardingBytes = 0
    private weak var paused: Relay?
    private(set) var failed = false
    private(set) var requestStopped = false
    private var requestEnded = false
    private var responseEnded = false
    private var finished: Bool { responseEnded && (requestEnded || requestStopped) }

    private init(
        downstream: Channel,
        configuration: HTTP3Configuration,
        onEvent: @escaping @Sendable (HTTP3Event) -> Void
    ) {
        self.downstream = downstream
        self.configuration = configuration
        self.onEvent = onEvent
    }

    static func install(
        on channel: Channel,
        configuration: HTTP3Configuration,
        local: ResourceAdmissionController,
        onEvent: @escaping @Sendable (HTTP3Event) -> Void,
        onDisposed: @escaping () -> Void,
        open: @escaping Open
    ) throws {
        let allowance = HTTP3Configuration.maximumForwardingBytes
        let account = local.makeRetainedByteAccount()
        let shared = configuration.admission?.makeRetainedByteAccount()
        guard account.reserve(allowance), shared?.reserve(allowance) != false else {
            throw HTTP3ProxyError.resourceLimit
        }
        let exchange = HTTP3Exchange(
            downstream: channel, configuration: configuration, onEvent: onEvent
        )
        let request = Relay(exchange: exchange, direction: .request, open: open)
        exchange.request = request
        try request.install(on: channel)
        exchange.dispose = {
            shared?.release(allowance)
            account.release(allowance)
            onDisposed()
        }
        exchange.track(channel.closeFuture) { _ in request.closed() }
    }

    func installResponse(on stream: Channel) throws {
        let response = Relay(exchange: self, direction: .response, peer: downstream)
        track(stream.closeFuture) { _ in response.closed() }
        guard !failed, let downstream, downstream.isActive else {
            fail(.cancelled)
            Self.abort(stream, code: .requestCancelled)
            throw HTTP3ProxyError.cancelled
        }
        upstream = stream
        try response.install(on: stream)
    }

    // A channel can close synchronously inside the operation that creates its future.
    fileprivate func track<T>(
        _ operation: @autoclosure () -> EventLoopFuture<T>,
        _ finish: @escaping (Result<T, Error>) -> Void
    ) {
        outstanding += 1
        operation().assumeIsolated().whenComplete { result in
            finish(result)
            self.outstanding -= 1
            if self.outstanding == 0, let dispose = self.dispose {
                self.dispose = nil
                dispose()
            }
        }
    }

    func reserve(_ bytes: Int) throws(HTTP3ProxyError) {
        guard bytes <= HTTP3Configuration.maximumForwardingBytes - forwardingBytes else {
            throw HTTP3ProxyError.resourceLimit
        }
        forwardingBytes += bytes
    }

    private var canRead: Bool {
        HTTP3Configuration.maximumForwardingBytes - forwardingBytes >= HTTP3Configuration.maximumReadBytes
    }

    fileprivate func permitRead(_ relay: Relay) -> Bool {
        if canRead { return true }
        // Only a direction with no queued or outstanding write asks for a read.
        paused = relay
        return false
    }

    func release(_ bytes: Int) {
        forwardingBytes -= bytes
        if let paused, canRead {
            self.paused = nil
            paused.progress()
        }
    }

    func end(_ observation: HTTPBodyObservation, count: UInt64) {
        guard !failed else { return }
        switch observation.direction {
        case .request:
            guard !requestStopped else { return }
            requestEnded = true
        case .response:
            responseEnded = true
        }
        onEvent(.end(observation, byteCount: count, truncated: count > UInt64(configuration.captureBodyLimit)))
    }

    // RFC 9114 section 4.1: the response survives an origin that stops reading the request.
    func stopRequest() {
        guard !failed, !requestEnded, !requestStopped else { return }
        requestStopped = true
        request?.stop()
        if let downstream, let code = QUICApplicationErrorCode(HTTP3ErrorCode.noError.rawValue) {
            downstream.triggerUserOutboundEvent(QUICStopSendingEvent(code: code), promise: nil)
        }
    }

    func fail(_ error: HTTP3ProxyError) {
        guard !failed, !finished else { return }
        failed = true
        request?.stop()
        paused = nil
        onEvent(.streamFailure(id: id, error: error))
        let code: HTTP3ErrorCode
        switch error {
        case .resourceLimit: code = .excessiveLoad
        case .protocolViolation, .authorityMismatch: code = .messageError
        default: code = .requestCancelled
        }
        if let downstream { Self.abort(downstream, code: code) }
        if let upstream { Self.abort(upstream, code: code) }
    }

    func fail(_ error: Error, fallback: HTTP3ProxyError = .transportFailure) {
        if let failure = error as? HTTP3ProxyError {
            fail(failure)
        } else if let h3 = error as? HTTP3Error {
            switch h3.code {
            case .rejected:
                fail(.cancelled)
            case .remoteStreamError:
                if h3.h3ErrorCode == .excessiveLoad {
                    fail(.resourceLimit)
                } else if h3.h3ErrorCode == .messageError {
                    fail(.protocolViolation)
                } else {
                    fail(.cancelled)
                }
            case .streamCreationError:
                fail(.upstreamConnectionFailed)
            case .malformedMessage, .invalidFramePayload, .forbiddenFrameType, .unexpectedFrame,
                 .leftoverBytes, .peerTerminatedInboundStream:
                fail(.protocolViolation)
            default:
                fail(fallback)
            }
        } else if error is QUICStreamResetError || error is QUICStopSendingError
            || (error as? ChannelError) == .outputClosed {
            fail(.cancelled)
        } else {
            fail(fallback)
        }
    }

    static func abort(_ channel: Channel, code: HTTP3ErrorCode) {
        if let applicationCode = QUICApplicationErrorCode(code.rawValue) {
            channel.triggerUserOutboundEvent(QUICResetStreamEvent(code: applicationCode), promise: nil)
            channel.triggerUserOutboundEvent(QUICStopSendingEvent(code: applicationCode), promise: nil)
        }
        channel.close(promise: nil)
    }
}

@available(macOS 27, *)
private final class Relay: ChannelInboundHandler {
    typealias InboundIn = HTTP3Frame

    let exchange: HTTP3Exchange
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

    var hasPending: Bool { !pending.isEmpty }
    var hasPeer: Bool { peer != nil }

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
            case .success(let stream):
                guard !self.exchange.failed, source.isActive else {
                    self.exchange.fail(.cancelled)
                    return
                }
                self.peer = stream
                self.progress()
            case .failure(let error):
                self.exchange.fail(error, fallback: .upstreamConnectionFailed)
            }
        }
    }

    private static func size(_ frame: HTTP3Frame) throws -> Int {
        switch frame {
        case .headers(let headers):
            var bytes = 0
            for field in headers.fields {
                bytes += 32 + field.name.rawName.utf8.count + field.withUnsafeBytesOfValue { $0.count }
                guard bytes <= HTTP3Configuration.maximumFieldBytes else { throw HTTP3ProxyError.resourceLimit }
            }
            return bytes
        case .data(let data):
            return data.payload.readableBytes
        default:
            throw HTTP3ProxyError.unsupportedProtocol
        }
    }

    private func observe(_ frame: HTTP3Frame) throws {
        switch frame {
        case .headers(let headers):
            try observeFields(headers.fields)
        case .data(let data):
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

    private func observeFields(_ fields: [HTTPField]) throws {
        let route = exchange.configuration.route
        var host: String?
        for field in fields {
            switch field.name.canonicalName {
            case "connection", "keep-alive", "proxy-connection", "transfer-encoding":
                throw HTTP3ProxyError.protocolViolation
            case "upgrade", ":protocol":
                throw HTTP3ProxyError.unsupportedProtocol
            case "te":
                guard awaitingHead, observation.direction == .request, field.value == "trailers"
                else { throw HTTP3ProxyError.protocolViolation }
            case "host":
                guard awaitingHead, observation.direction == .request, host == nil
                else { throw HTTP3ProxyError.protocolViolation }
                host = field.value
            default:
                break
            }
        }
        if !awaitingHead {
            _ = try HTTPFields(parsedTrailerFields: fields)
            exchange.onEvent(.trailers(observation, fields: fields.map(HTTP3Field.init)))
            return
        }
        switch observation.direction {
        case .request:
            let request = try HTTPRequest(parsed: fields)
            guard request.method != .connect else { throw HTTP3ProxyError.unsupportedProtocol }
            guard request.scheme == "https", let path = request.path,
                  path.hasPrefix("/") || (request.method == .options && path == "*")
            else { throw HTTP3ProxyError.protocolViolation }
            guard let authority = request.authority ?? host, host == nil || host == authority,
                  route.matches(authority)
            else { throw HTTP3ProxyError.authorityMismatch }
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
                observation, byteCount: total, truncated: total > UInt64(exchange.configuration.captureBodyLimit)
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
           error as? ChannelError == .outputClosed || (h3?.code == .remoteStreamError && h3?.h3ErrorCode == .noError) {
            exchange.stopRequest()
        } else {
            exchange.fail(error)
        }
    }

    func progress() {
        guard !draining, !exchange.failed, !stopped else { return }
        if let peer, !pending.isEmpty {
            draining = true
            while !exchange.failed, writes < Self.maximumWrites, let item = pending.popFirst() {
                writes += 1
                exchange.track(peer.writeAndFlush(item.frame)) { [bytes = item.bytes] result in
                    self.writes -= 1
                    if case .failure(let error) = result { self.outputFailed(error) }
                    self.exchange.release(bytes)
                    self.progress()
                }
            }
            draining = false
        }
        guard !exchange.failed, !stopped, pending.isEmpty, writes == 0 else { return }
        if inputClosed {
            guard !outputClosing, let peer else { return }
            outputClosing = true
            exchange.track(peer.close(mode: .output)) { result in
                switch result {
                case .success: self.exchange.end(self.observation, count: self.total)
                case .failure(let error): self.outputFailed(error)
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

@available(macOS 27, *)
private extension HTTP3Field {
    init(_ field: HTTPField) {
        self.init(name: field.name.rawName, value: field.withUnsafeBytesOfValue { Array($0) })
    }
}

// The HTTP/3 codec decodes a whole read at once and suppresses read completion for partial frames.
@available(macOS 27, *)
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
