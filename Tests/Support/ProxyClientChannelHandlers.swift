import NIOConcurrencyHelpers
import NIOCore
import NIOTLS

final class OneShotPromise<Value: Sendable>: Sendable {
    let futureResult: EventLoopFuture<Value>

    private let claimed = NIOLockedValueBox(false)
    private let promise: EventLoopPromise<Value>

    init(eventLoop: EventLoop) {
        promise = eventLoop.makePromise()
        futureResult = promise.futureResult
    }

    func complete(_ result: Result<Value, Error>) {
        let shouldComplete = claimed.withLockedValue { value in
            guard !value else { return false }
            value = true
            return true
        }
        if shouldComplete {
            promise.completeWith(result)
        }
    }
}

final class TLSHandshakeProbe: ChannelInboundHandler {
    typealias InboundIn = NIOAny

    private let completion: OneShotPromise<String?>
    private let closedError: Error

    init(completion: OneShotPromise<String?>, closedError: Error = ProxyTestError.tlsClosedBeforeHandshake) {
        self.completion = completion
        self.closedError = closedError
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case let TLSUserEvent.handshakeCompleted(negotiatedProtocol) = event {
            completion.complete(.success(negotiatedProtocol))
        }
        context.fireUserInboundEventTriggered(event)
    }

    func channelInactive(context: ChannelHandlerContext) {
        completion.complete(.failure(closedError))
        context.fireChannelInactive()
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        completion.complete(.failure(error))
        context.close(promise: nil)
    }
}

final class ConnectResponseHandler: ChannelInboundHandler, RemovableChannelHandler {
    typealias InboundIn = ByteBuffer

    private let promise: EventLoopPromise<Void>
    private var accumulated = ByteBuffer()

    init(promise: EventLoopPromise<Void>) {
        self.promise = promise
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        var buffer = unwrapInboundIn(data)
        accumulated.writeBuffer(&buffer)
        guard accumulated.readableBytesView.firstRange(of: [13, 10, 13, 10]) != nil else { return }
        let head = accumulated.getString(at: accumulated.readerIndex, length: accumulated.readableBytes) ?? ""
        if head.contains(" 200 ") {
            promise.succeed(())
        } else {
            promise.fail(ProxyTestError.connectFailed(head))
        }
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        promise.fail(error)
        context.close(promise: nil)
    }
}
