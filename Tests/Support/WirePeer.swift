import Foundation
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import XCTest

final class WireObservation: @unchecked Sendable {
    private let condition = NSCondition()
    private var storage: [UInt8] = []
    private var closed = false

    var bytes: [UInt8] { condition.withLock { storage } }

    func reset() { condition.withLock { storage.removeAll(keepingCapacity: true) } }

    func append(_ bytes: ByteBufferView) {
        condition.withLock {
            storage.append(contentsOf: bytes)
            condition.broadcast()
        }
    }

    func end() {
        condition.withLock {
            closed = true
            condition.broadcast()
        }
    }

    func waitForBytes(_ count: Int) throws -> [UInt8] {
        try wait { $0.count >= count }
    }

    func wait(until predicate: ([UInt8]) -> Bool) throws -> [UInt8] {
        let deadline = Date().addingTimeInterval(3)
        return try condition.withLock {
            while !predicate(storage) {
                guard !closed else { throw FixtureError.closedBeforeExpectedBytes }
                guard condition.wait(until: deadline) else { throw FixtureError.deadlineExceeded }
            }
            return storage
        }
    }

    func waitForClose() throws {
        let deadline = Date().addingTimeInterval(3)
        try condition.withLock {
            while !closed {
                guard condition.wait(until: deadline) else { throw FixtureError.deadlineExceeded }
            }
        }
    }
}

final class WireHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer
    let observation: WireObservation

    init(_ observation: WireObservation) { self.observation = observation }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        observation.append(unwrapInboundIn(data).readableBytesView)
    }

    func channelInactive(context: ChannelHandlerContext) {
        observation.end()
        context.fireChannelInactive()
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case ChannelEvent.inputClosed = event {
            observation.end()
        }
        context.fireUserInboundEventTriggered(event)
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        observation.end()
        context.close(promise: nil)
    }
}

final class WireOrigin {
    let received = WireObservation()
    private let group: EventLoopGroup
    private let accepted: FixtureCompletion<Channel>
    private let children = NIOLockedValueBox<[Channel]>([])
    private var listener: Channel?

    init(group: EventLoopGroup) {
        self.group = group
        accepted = FixtureCompletion(eventLoop: group.next(), timeout: .seconds(3))
    }

    var port: Int { listener?.localAddress?.port ?? 0 }
    var acceptedConnections: Int { children.withLockedValue { $0.count } }

    func start(host: String = "127.0.0.1") throws {
        let received = received
        let accepted = accepted
        let children = children
        listener = try boundedWait(
            ServerBootstrap(group: group)
                .serverChannelOption(ChannelOptions.socketOption(.so_reuseaddr), value: 1)
                .childChannelOption(ChannelOptions.allowRemoteHalfClosure, value: true)
                .childChannelInitializer { channel in
                    channel.eventLoop.makeCompletedFuture {
                        try children.withLockedValue { peers in
                            let observation = peers.isEmpty ? received : WireObservation()
                            try channel.pipeline.syncOperations.addHandler(WireHandler(observation))
                            peers.append(channel)
                        }
                        accepted.complete(.success(channel))
                    }
                }
                .bind(host: host, port: 0)
        )
    }

    func write(_ bytes: [UInt8]) throws {
        let peer = try boundedWait(accepted.futureResult)
        try boundedWait(peer.writeAndFlush(ByteBuffer(bytes: bytes)))
    }

    func stop() {
        accepted.complete(.failure(FixtureError.closedBeforeExpectedBytes))
        for channel in children.withLockedValue({ $0 }) { try? boundedWait(channel.close()) }
        if let listener {
            try? boundedWait(listener.close())
        }
    }
}

func makeWireClient(group: EventLoopGroup, port: Int, observation: WireObservation) throws -> Channel {
    try boundedWait(
        ClientBootstrap(group: group)
            .connectTimeout(.seconds(2))
            .channelOption(ChannelOptions.allowRemoteHalfClosure, value: true)
            .channelInitializer { channel in
                channel.eventLoop.makeCompletedFuture {
                    try channel.pipeline.syncOperations.addHandler(WireHandler(observation))
                }
            }
            .connect(host: "127.0.0.1", port: port)
    )
}

func closeWireClient(_ client: Channel?) async {
    if let client {
        do {
            try await client.close()
                .flatMapErrorThrowing { error in
                    guard case ChannelError.alreadyClosed = error else { throw error }
                }
                .get()
            try await client.closeFuture.get()
        } catch { XCTFail("Client cleanup failed: \(error)") }
    }
}
