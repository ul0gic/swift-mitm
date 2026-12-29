import Foundation
import HTTP3
import HTTPTypes
import NIOCore
import NIOQUIC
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
        let allowance = HTTP3Configuration.exchangeAllowance
        let account = local.makeRetainedByteAccount()
        let shared = configuration.admission?.makeRetainedByteAccount()
        guard account.reserve(allowance), shared?.reserve(allowance) != false else {
            throw HTTP3ProxyError.resourceLimit
        }
        let exchange = HTTP3Exchange(
            downstream: channel,
            configuration: configuration,
            onEvent: onEvent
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

    func track<T>(
        _ operation: @autoclosure () -> EventLoopFuture<T>,
        _ finish: @escaping (Result<T, Error>) -> Void
    ) {
        // A channel can close synchronously inside the operation that creates its future.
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

    func permitRead(_ relay: Relay) -> Bool {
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

    func stopRequest() {
        guard !failed, !requestEnded, !requestStopped else { return }
        // RFC 9114 section 4.1: the response survives an origin that stops reading the request.
        requestStopped = true
        request?.stop()
        if let downstream, let code = QUICApplicationErrorCode(HTTP3ErrorCode.noError.rawValue) {
            downstream.triggerUserOutboundEvent(QUICStopSendingEvent(code: code), promise: nil)
        }
    }

    func fail(_ error: HTTP3ProxyError) {
        guard !failed, !finished else { return }
        failed = true
        paused = nil
        request?.stop()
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
            if h3.h3ErrorCode == .excessiveLoad {
                fail(.resourceLimit)
                return
            }
            switch h3.code {
            case .rejected:
                fail(.cancelled)
            case .remoteStreamError:
                if h3.h3ErrorCode == .messageError {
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
extension HTTP3Exchange {
    final class Output {
        static let maximumWrites = 256
        private var bytes = 0
        private var writes = 0
        private weak var relay: Relay?

        func canSubmit(_ payload: Int) -> Bool {
            // A type byte, up to eight length bytes and the two-byte static QPACK prefix.
            let overhead = 1 + 8 + 2
            return writes < Self.maximumWrites && payload + overhead <= HTTP3Configuration.maximumOutputBytes - bytes
        }

        func install(on peer: Channel, relay: Relay) throws {
            guard let options = peer.syncOptions else { throw HTTP3ProxyError.transportFailure }
            self.relay = relay
            let bound = NIOLoopBound(self, eventLoop: peer.eventLoop)
            try options.setOption(QUICStreamWriteRetentionOption()) { count, released in
                let output = bound.value
                guard let relay = output.relay else { throw HTTP3ProxyError.cancelled }
                guard count <= HTTP3Configuration.maximumOutputBytes - output.bytes,
                      output.writes < Self.maximumWrites else { throw HTTP3ProxyError.resourceLimit }
                output.bytes += count
                output.writes += 1
                relay.exchange.track(released) { _ in
                    output.bytes -= count
                    output.writes -= 1
                    relay.progress()
                }
            }
        }
    }
}

@available(macOS 27, *)
extension HTTP3Frame {
    func forwardingSize() throws -> Int {
        switch self {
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
}
