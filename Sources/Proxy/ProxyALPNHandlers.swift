import NIOCore
import NIOTLS

struct NegotiatedUpstreamConnection: Sendable {
    let channel: Channel
    let applicationProtocol: ALPNProtocol
    let alpnHandler: NIOLoopBound<UpstreamALPNHandler>?

    func releaseBufferedReads() -> EventLoopFuture<Void> {
        if let alpnHandler {
            return alpnHandler.value.releaseBufferedReads()
        }
        return channel.setOption(ChannelOptions.autoRead, value: true)
    }
}

enum ProxyALPNError: Error {
    case channelClosedBeforeNegotiation
    case malformedClientHello
    case noSupportedClientProtocol
    case protocolMismatch(downstream: String, upstream: String)
    case unsupportedProtocol(String)
}

enum ClientALPNOffer: Sendable {
    case absent
    case protocols([ALPNProtocol])
}

final class UpstreamALPNHandler: ChannelInboundHandler, RemovableChannelHandler {
    typealias InboundIn = ByteBuffer
    typealias InboundOut = ByteBuffer

    private static let maximumBufferedBytes = 65_536

    private let negotiatedProtocol: EventLoopPromise<ALPNProtocol>
    private var context: ChannelHandlerContext?
    private var reads: [ByteBuffer] = []
    private var bufferedByteCount = 0
    private var readComplete = false
    private var completed = false
    private var released = false

    init(negotiatedProtocol: EventLoopPromise<ALPNProtocol>) {
        self.negotiatedProtocol = negotiatedProtocol
    }

    func handlerAdded(context: ChannelHandlerContext) {
        self.context = context
    }

    func handlerRemoved(context: ChannelHandlerContext) {
        self.context = nil
        reads.removeAll(keepingCapacity: false)
        bufferedByteCount = 0
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        guard !released else {
            context.fireChannelRead(data)
            return
        }
        let buffer = unwrapInboundIn(data)
        bufferedByteCount += buffer.readableBytes
        guard bufferedByteCount <= Self.maximumBufferedBytes else {
            fail(ProxyALPNError.channelClosedBeforeNegotiation, context: context)
            context.close(promise: nil)
            return
        }
        reads.append(buffer)
    }

    func channelReadComplete(context: ChannelHandlerContext) {
        guard !released else {
            context.fireChannelReadComplete()
            return
        }
        readComplete = true
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case let TLSUserEvent.handshakeCompleted(protocolName) = event {
            let result: Result<ALPNProtocol, Error>
            if let protocolName {
                result = ALPNProtocol(rawValue: protocolName)
                    .map(Result.success)
                    ?? .failure(ProxyALPNError.unsupportedProtocol(protocolName))
            } else {
                result = .success(.http11)
            }
            switch result {
            case let .success(negotiated):
                guard !completed else { break }
                completed = true
                context.channel
                    .setOption(ChannelOptions.autoRead, value: false)
                    .map { negotiated }
                    .cascade(to: negotiatedProtocol)
            case let .failure(error):
                fail(error, context: context)
            }
        }
        context.fireUserInboundEventTriggered(event)
    }

    func channelInactive(context: ChannelHandlerContext) {
        fail(ProxyALPNError.channelClosedBeforeNegotiation, context: context)
        context.fireChannelInactive()
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        fail(error, context: context)
        context.fireErrorCaught(error)
    }

    func releaseBufferedReads() -> EventLoopFuture<Void> {
        guard let context else {
            return negotiatedProtocol.futureResult.eventLoop.makeFailedFuture(
                ProxyALPNError.channelClosedBeforeNegotiation
            )
        }
        released = true
        reads.forEach { context.fireChannelRead(wrapInboundOut($0)) }
        if readComplete {
            context.fireChannelReadComplete()
        }
        context.pipeline.syncOperations.removeHandler(self, promise: nil)
        return context.channel.setOption(ChannelOptions.autoRead, value: true)
    }

    private func fail(_ error: Error, context: ChannelHandlerContext) {
        guard !completed else { return }
        completed = true
        negotiatedProtocol.fail(error)
        context.pipeline.syncOperations.removeHandler(self, promise: nil)
    }
}

struct IncrementalClientHelloInspector {
    private var bytes: [UInt8] = []
    private var recordIndex = 0
    private var recordTypeValidated = false
    private var pendingRecordEndIndex: Int?
    private var pendingRecordPayloadIndex = 0
    private var handshakeHeader: [UInt8] = []
    private var handshakeByteCount = 0
    private var expectedHandshakeByteCount: Int?

    init() {
        bytes.reserveCapacity(ClientHelloALPNParser.maximumClientHelloBytes)
        handshakeHeader.reserveCapacity(4)
    }

    mutating func append<Bytes: Collection>(_ newBytes: Bytes) throws -> ClientHelloMetadata?
        where Bytes.Element == UInt8 {
        guard newBytes.count <= ClientHelloALPNParser.maximumClientHelloBytes - bytes.count else {
            throw ProxyALPNError.malformedClientHello
        }
        bytes.append(contentsOf: newBytes)
        return try inspectAvailableRecords()
    }

    mutating func removeAll() {
        bytes.removeAll(keepingCapacity: false)
        handshakeHeader.removeAll(keepingCapacity: false)
    }

    private mutating func inspectAvailableRecords() throws -> ClientHelloMetadata? {
        while true {
            guard try beginRecordIfAvailable(), let recordEndIndex = pendingRecordEndIndex,
                  recordEndIndex <= bytes.count else {
                return nil
            }
            inspectHandshakeHeader(recordEndIndex: recordEndIndex)
            try establishExpectedHandshakeByteCount()
            if let metadata = try inspectCompleteClientHelloIfAvailable() {
                return metadata
            }
            recordIndex = recordEndIndex
            recordTypeValidated = false
            pendingRecordEndIndex = nil
        }
    }

    private mutating func beginRecordIfAvailable() throws -> Bool {
        guard pendingRecordEndIndex == nil else { return true }
        guard recordIndex < bytes.count else { return false }
        if !recordTypeValidated {
            guard bytes[recordIndex] == 22 else {
                throw ProxyALPNError.malformedClientHello
            }
            recordTypeValidated = true
        }
        guard recordIndex + 5 <= bytes.count else { return false }
        let recordLength = Self.integer(bytes[recordIndex + 3], bytes[recordIndex + 4])
        guard recordLength <= ClientHelloALPNParser.maximumClientHelloBytes else {
            throw ProxyALPNError.malformedClientHello
        }
        pendingRecordPayloadIndex = recordIndex + 5
        pendingRecordEndIndex = pendingRecordPayloadIndex + recordLength
        return true
    }

    private mutating func inspectHandshakeHeader(recordEndIndex: Int) {
        let headerByteCount = min(4 - handshakeHeader.count, recordEndIndex - pendingRecordPayloadIndex)
        if headerByteCount > 0 {
            handshakeHeader.append(
                contentsOf: bytes[pendingRecordPayloadIndex ..< pendingRecordPayloadIndex + headerByteCount]
            )
        }
        handshakeByteCount += recordEndIndex - pendingRecordPayloadIndex
    }

    private mutating func establishExpectedHandshakeByteCount() throws {
        guard handshakeHeader.count == 4, expectedHandshakeByteCount == nil else { return }
        guard handshakeHeader[0] == 1 else {
            throw ProxyALPNError.malformedClientHello
        }
        let handshakeLength = Self.integer(handshakeHeader[1], handshakeHeader[2], handshakeHeader[3])
        guard handshakeLength <= ClientHelloALPNParser.maximumClientHelloBytes - 4 else {
            throw ProxyALPNError.malformedClientHello
        }
        expectedHandshakeByteCount = handshakeLength + 4
    }

    private mutating func inspectCompleteClientHelloIfAvailable() throws -> ClientHelloMetadata? {
        guard let expectedHandshakeByteCount, handshakeByteCount >= expectedHandshakeByteCount else {
            return nil
        }
        guard let metadata = try ClientHelloALPNParser.inspect(bytes) else {
            throw ProxyALPNError.malformedClientHello
        }
        return metadata
    }

    private static func integer(_ bytes: UInt8...) -> Int {
        bytes.reduce(0) { ($0 << 8) | Int($1) }
    }
}

final class PendingTunnelReads: ChannelInboundHandler, RemovableChannelHandler {
    typealias InboundIn = ByteBuffer

    enum Application: Sendable {
        case tls(ClientHelloMetadata)
        case clearHTTP1
    }

    private enum State {
        case removingCodecs
        case classifying
        case resolved
        case released
    }

    private let application: EventLoopPromise<Application>
    private var state = State.removingCodecs
    private var reads: [ByteBuffer] = []
    private var bufferedByteCount = 0
    private var readComplete = false
    private lazy var tls = IncrementalClientHelloInspector()
    private var http1 = IncrementalHTTP1PrefixInspector()

    init(eventLoop: EventLoop) {
        application = eventLoop.makePromise()
    }

    func readApplication(on channel: Channel) -> EventLoopFuture<Application> {
        guard state == .removingCodecs else { return application.futureResult }
        state = .classifying
        for buffer in reads {
            inspect(buffer, on: channel)
            guard state == .classifying else { return application.futureResult }
        }
        return channel.setOption(ChannelOptions.autoRead, value: true)
            .flatMap { [application] in application.futureResult }
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        guard state != .released else {
            context.fireChannelRead(data)
            return
        }
        let buffer = unwrapInboundIn(data)
        guard buffer.readableBytes > 0 else { return }
        guard buffer.readableBytes <= ClientHelloALPNParser.maximumClientHelloBytes - bufferedByteCount else {
            failIfPending(ProxyALPNError.malformedClientHello)
            context.close(promise: nil)
            return
        }
        bufferedByteCount += buffer.readableBytes
        reads.append(buffer)
        if state == .classifying {
            inspect(buffer, on: context.channel)
        }
    }

    func channelReadComplete(context: ChannelHandlerContext) {
        guard state != .released else {
            context.fireChannelReadComplete()
            return
        }
        readComplete = true
    }

    func replay(on pipeline: ChannelPipeline) {
        state = .released
        reads.forEach { pipeline.fireChannelRead($0) }
        reads.removeAll(keepingCapacity: false)
        if readComplete {
            pipeline.fireChannelReadComplete()
        }
        pipeline.syncOperations.removeHandler(self, promise: nil)
    }

    func channelInactive(context: ChannelHandlerContext) {
        failIfPending(ProxyALPNError.channelClosedBeforeNegotiation)
        context.fireChannelInactive()
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        failIfPending(error)
        context.fireErrorCaught(error)
    }

    private func inspect(_ buffer: ByteBuffer, on channel: Channel) {
        let result: Application
        do {
            if reads.first?.readableBytesView.first == 22 {
                guard let metadata = try tls.append(buffer.readableBytesView) else { return }
                tls.removeAll()
                result = .tls(metadata)
            } else {
                switch http1.append(buffer.readableBytesView) {
                case .pending: return
                case .recognized: result = .clearHTTP1
                case .notHTTP1: throw ProxyALPNError.malformedClientHello
                }
            }
            state = .resolved
            channel.setOption(ChannelOptions.autoRead, value: false)
                .map { result }
                .cascade(to: application)
        } catch {
            failIfPending(error)
            channel.close(promise: nil)
        }
    }

    func failIfPending(_ error: Error) {
        guard state == .removingCodecs || state == .classifying else { return }
        state = .resolved
        application.fail(error)
    }
}
