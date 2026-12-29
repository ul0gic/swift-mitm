import Foundation
import HTTP3
import HTTPTypes
import Logging
import NIOCore
import NIOHTTP3
import NIOPosix
import NIOQUIC
import NIOQUICHelpers
import X509

@available(macOS 27, *)
private typealias QUIC = QUICHandler<QUICStreamChannels>
@available(macOS 27, *)
private typealias H3 = HTTP3ConnectionHandler<NIOQUIC.QUICStreamCreator, HTTP3ClosureInboundStreamInitializer>

@available(macOS 27, *)
struct HTTP3Sockets: Sendable {
    let listener: Channel
    let client: Channel
    let port: Int
    fileprivate let state: NIOLoopBound<Runtime>

    func shutdown(force: Bool, completion: CheckedContinuation<Void, Never>) {
        listener.eventLoop.execute {
            state.value.drain(self, force: force, completion: completion)
        }
    }

    func forceClose() {
        listener.eventLoop.execute { state.value.endDrain() }
    }

    fileprivate func close() {
        listener.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
        client.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
    }
}

@available(macOS 27, *)
struct HTTP3Transport: Sendable {
    static let drainTime: Duration = .seconds(2)
    static let logger = Logger(label: "swift-mitm.http3")
    static let settings = HTTP3Settings(
        maximumFieldSectionSize: UInt64(HTTP3Configuration.maximumFieldBytes), h3Datagram: false
    )

    let configuration: HTTP3Configuration
    let local: ResourceAdmissionController
    let onEvent: @Sendable (HTTP3Event) -> Void

    func bind(_ address: SocketAddress, identity: Authenticator, roots: [Certificate]?) async throws -> HTTP3Sockets {
        guard address != configuration.route.address else { throw HTTP3ProxyError.egressDenied }
        let loop = MultiThreadedEventLoopGroup.singleton.next()
        let verifier: AsyncVerifier
        if let roots {
            verifier = try AsyncVerifier(trustRoots: roots, certificateVerification: .fullVerification, eventLoop: loop)
        } else {
            verifier = AsyncVerifier(certificateVerification: .fullVerification, eventLoop: loop)
        }
        let state = try await loop.submit { NIOLoopBound(Runtime(self), eventLoop: loop) }.get()
        let client: Channel
        do {
            let source = configuration.route.address.ipAddress?.contains(":") == true ? "::" : "0.0.0.0"
            client = try await bindSocket(
                to: SocketAddress(ipAddress: source, port: 0), loop: loop, state: state,
                identity: nil, verifier: verifier
            ).get()
        } catch {
            throw HTTP3ProxyError.bindFailed
        }
        do {
            try Task.checkCancellation()
            let server = try await bindSocket(
                to: address, loop: loop, state: state, identity: identity, verifier: nil
            ).get()
            guard let bound = server.localAddress, let port = bound.port, bound != configuration.route.address else {
                try await Self.closeSocket(server)
                throw HTTP3ProxyError.egressDenied
            }
            return HTTP3Sockets(listener: server, client: client, port: port, state: state)
        } catch {
            try await Self.closeSocket(client)
            if error is CancellationError { throw CancellationError() }
            throw error as? HTTP3ProxyError ?? .bindFailed
        }
    }

    private static func closeSocket(_ socket: Channel) async throws {
        socket.close(promise: nil)
        try await socket.closeFuture.get()
    }

    private func bindSocket(
        to address: SocketAddress, loop: EventLoop, state: NIOLoopBound<Runtime>,
        identity: Authenticator?, verifier: AsyncVerifier?
    ) -> EventLoopFuture<Channel> {
        DatagramBootstrap(group: loop).channelInitializer { socket in
            loop.makeCompletedFuture {
                var options: QUICConfiguration
                if identity != nil {
                    // The X.509 case selects the in-memory authenticator. NIOQUIC does not read these paths.
                    options = .forServer(
                        serverName: configuration.route.host,
                        authenticationConfiguration: .x509Certificates(certificateChainFilePath: "", privateKeyFilePath: ""),
                        applicationProtocols: ["h3"]
                    )
                    options.initialMaxStreamsBidi = configuration.maximumRequestStreamsPerConnection
                } else {
                    options = .forClient(
                        verificationConfiguration: .x509Certificates(trustRootsFilePath: nil),
                        applicationProtocols: ["h3"]
                    )
                }
                options.maxDatagramFrameSize = 0
                options.maxStreamChannelReadBytes = HTTP3Configuration.maximumReadBytes
                // HTTP/3 drains before the UDP parents receive their shutdown event.
                options.maxGracefulShutdownDuration = .zero
                let handler = QUIC(
                    channel: socket, quicConfiguration: options,
                    connectionLimits: .perHandler(
                        activeLimit: configuration.maximumConnections,
                        handshakeLimit: min(configuration.maximumPendingHandshakes, configuration.maximumConnections)
                    ),
                    asyncVerifier: verifier, authenticator: identity, logger: Self.logger,
                    inboundConnectionInitializer: { channel, creator in
                        guard identity != nil else { return channel.close() }
                        return loop.makeCompletedFuture {
                            try state.value.accept(channel, creator: creator, state: state)
                        }
                    },
                    inboundStreamInitializer: Self.receive,
                    noMoreConnections: {
                        if identity == nil { state.value.client = nil }
                    }
                )
                try socket.pipeline.syncOperations.addHandler(handler)
                if identity == nil { state.value.client = handler }
            }
        }.bind(to: address)
    }

    fileprivate static func receive(_ stream: Channel) -> EventLoopFuture<Void> {
        stream.eventLoop.flatSubmit {
            do {
                guard let parent = stream.parent else { throw HTTP3ProxyError.transportFailure }
                let h3 = try parent.pipeline.syncOperations.handler(type: H3.self)
                return h3.inboundStreamReceived(stream)
            } catch {
                return stream.eventLoop.makeFailedFuture(error)
            }
        }
    }
}

@available(macOS 27, *)
private final class Runtime {
    let transport: HTTP3Transport
    var client: QUIC?
    var handshakes = 0
    private var connections: [UUID: Channel] = [:]
    private var draining: HTTP3Sockets?
    private var shutdown: CheckedContinuation<Void, Never>?
    private var parentsClosed = false
    var accepting: Bool { shutdown == nil && !parentsClosed }

    init(_ transport: HTTP3Transport) { self.transport = transport }

    func drain(_ sockets: HTTP3Sockets, force: Bool, completion: CheckedContinuation<Void, Never>) {
        shutdown = completion
        draining = sockets
        client = nil
        let loop = sockets.listener.eventLoop
        EventLoopFuture.andAllComplete(
            [sockets.listener.closeFuture, sockets.client.closeFuture], on: loop
        ).assumeIsolated().whenComplete { _ in
            self.parentsClosed = true
            self.disposed()
        }
        for channel in connections.values where channel.isActive {
            channel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
        }
        if force || transport.local.usage.streams == 0 { endDrain() }
    }

    func endDrain() {
        let sockets = draining
        draining = nil
        sockets?.close()
    }

    private func disposed() {
        guard shutdown != nil, transport.local.usage.streams == 0 else { return }
        endDrain()
        if parentsClosed && connections.isEmpty {
            let completion = shutdown
            shutdown = nil
            completion?.resume()
        }
    }

    private func reserve(_ kind: ResourceAdmissionController.Kind) throws -> () -> Void {
        let local = try transport.local.acquire(kind)
        let shared: ResourceReservation?
        do {
            shared = try transport.configuration.admission?.acquire(kind)
        } catch {
            local.release()
            throw error
        }
        return {
            shared?.release()
            local.release()
        }
    }

    func admit(_ channel: Channel, destination: String?, state: NIOLoopBound<Runtime>) throws {
        guard accepting else { throw HTTP3ProxyError.cancelled }
        let id = UUID()
        let release: () -> Void
        do {
            guard handshakes < transport.configuration.maximumPendingHandshakes else {
                throw HTTP3ProxyError.resourceLimit
            }
            release = try reserve(.connection(destination: destination))
        } catch {
            transport.onEvent(.connectionFailure(id: id, error: .resourceLimit))
            throw HTTP3ProxyError.resourceLimit
        }
        connections[id] = channel
        channel.closeFuture.assumeIsolated().whenComplete { _ in
            channel.eventLoop.assumeIsolated().execute {
                release()
                self.connections.removeValue(forKey: id)
                self.disposed()
            }
        }
        let handler = ConnectionLifecycle(state: state, id: id)
        try channel.pipeline.syncOperations.addHandler(handler)
        handshakes += 1
        handler.start(on: channel, deadline: transport.configuration.handshakeDeadline)
    }

    private func acceptRequest(_ stream: Channel, pair: Pair, state: NIOLoopBound<Runtime>) throws {
        guard accepting else {
            HTTP3Exchange.abort(stream, code: .requestRejected)
            return
        }
        do {
            guard pair.requests < transport.configuration.maximumRequestStreamsPerConnection else {
                throw HTTP3ProxyError.resourceLimit
            }
            let release = try reserve(.stream)
            pair.requests += 1
            let dispose = {
                release()
                pair.requests -= 1
                if self.shutdown != nil {
                    stream.eventLoop.assumeIsolated().execute { self.disposed() }
                }
            }
            do {
                try HTTP3Exchange.install(
                    on: stream, configuration: transport.configuration, local: transport.local,
                    onEvent: transport.onEvent, onDisposed: dispose
                ) { source, exchange in
                    pair.open(source, exchange: exchange, state: state)
                }
            } catch {
                dispose()
                throw error
            }
        } catch ResourceAdmissionError.capacityExceeded, HTTP3ProxyError.resourceLimit {
            transport.onEvent(.streamFailure(id: UUID(), error: .resourceLimit))
            HTTP3Exchange.abort(stream, code: .excessiveLoad)
        }
    }

    func accept(_ channel: Channel, creator: NIOQUIC.QUICStreamCreator, state: NIOLoopBound<Runtime>) throws {
        try admit(channel, destination: nil, state: state)
        let loop = channel.eventLoop
        let pair = NIOLoopBound(Pair(), eventLoop: loop)
        channel.closeFuture.whenComplete { _ in pair.value.close() }
        let requests = HTTP3ClosureInboundStreamInitializer { request in
            let stream = request.channel
            return stream.setOption(ChannelOptions.autoRead, value: false).flatMapThrowing {
                try state.value.acceptRequest(stream, pair: pair.value, state: state)
            }
        }
        var configuration = HTTP3ServerConfiguration.defaults
        configuration.emitFrames = true
        let h3 = H3.server(
            eventLoop: loop, configuration: configuration, settings: HTTP3Transport.settings,
            streamCreator: creator, logger: HTTP3Transport.logger, inboundRequestStreamInitializer: requests
        )
        try channel.pipeline.syncOperations.addHandler(h3)
    }
}

@available(macOS 27, *)
private final class ConnectionLifecycle: ChannelDuplexHandler {
    typealias OutboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer
    typealias InboundIn = ByteBuffer
    private let state: NIOLoopBound<Runtime>
    private var id: UUID?
    private var timeout: Scheduled<Void>?

    init(state: NIOLoopBound<Runtime>, id: UUID) {
        self.state = state
        self.id = id
    }

    func start(on channel: Channel, deadline: Duration) {
        let bound = NIOLoopBound(self, eventLoop: channel.eventLoop)
        timeout = channel.eventLoop.scheduleTask(in: TimeAmount(deadline)) {
            bound.value.finish(.handshakeTimedOut)
            channel.close(promise: nil)
        }
        channel.closeFuture.whenComplete { _ in
            let handler = bound.value
            handler.finish(handler.state.value.accepting ? .tlsHandshakeFailed : .cancelled)
        }
    }

    private func finish(_ failure: HTTP3ProxyError?) {
        guard let timeout else { return }
        self.timeout = nil
        timeout.cancel()
        state.value.handshakes -= 1
        if let failure { report(failure) }
    }

    private func report(_ failure: HTTP3ProxyError) {
        guard let id else { return }
        self.id = nil
        state.value.transport.onEvent(.connectionFailure(id: id, error: failure))
    }

    private func applicationClose(_ code: UInt64) {
        guard code != HTTP3ErrorCode.noError.rawValue else { return }
        report(code == HTTP3ErrorCode.excessiveLoad.rawValue ? .resourceLimit : .protocolViolation)
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        if timeout != nil {
            finish(.tlsHandshakeFailed)
        } else if let close = error as? QUICConnectionError {
            if close.isApplication {
                applicationClose(close.code)
            } else if close.code != 0 {
                report(.transportFailure)
            }
        } else {
            report(.transportFailure)
        }
        context.fireErrorCaught(error)
    }

    func triggerUserOutboundEvent(context: ChannelHandlerContext, event: Any, promise: EventLoopPromise<Void>?) {
        // HTTP/3 also asks to close when a finished connection takes its critical streams down with it.
        if context.channel.isActive, let close = event as? QUICCloseConnectionEvent {
            applicationClose(close.code.rawValue)
        }
        context.triggerUserOutboundEvent(event, promise: promise)
    }

    func channelActive(context: ChannelHandlerContext) {
        finish(nil)
        context.fireChannelActive()
    }
}

@available(macOS 27, *)
private final class Pair {
    var requests = 0
    private var origin: EventLoopFuture<Channel>?

    func close() {
        origin?.whenSuccess { $0.close(promise: nil) }
    }

    func open(_ source: Channel, exchange: HTTP3Exchange, state: NIOLoopBound<Runtime>) -> EventLoopFuture<Channel> {
        let loop = source.eventLoop
        guard source.parent?.isActive == true, let client = state.value.client else {
            return loop.makeFailedFuture(HTTP3ProxyError.cancelled)
        }
        let connection: EventLoopFuture<Channel>
        if let origin {
            connection = origin
        } else {
            let route = state.value.transport.configuration.route
            connection = client.createOutboundConnection(
                serverName: route.host, remoteAddress: route.address,
                connectionInitializer: { channel, creator in
                    loop.makeCompletedFuture {
                        try state.value.admit(channel, destination: route.authority, state: state)
                        var configuration = HTTP3ClientConfiguration.defaults
                        configuration.emitFrames = true
                        let h3 = H3.client(
                            eventLoop: loop, configuration: configuration, settings: HTTP3Transport.settings,
                            streamCreator: creator, logger: HTTP3Transport.logger,
                            inboundPushStreamInitializer: HTTP3ClosureInboundStreamInitializer { $0.channel.close() }
                        )
                        try channel.pipeline.syncOperations.addHandler(h3)
                    }
                },
                inboundStreamInitializer: HTTP3Transport.receive
            ).map { channel, _ in channel }
            origin = connection
            connection.assumeIsolated().whenComplete { [weak self] result in
                switch result {
                case .failure:
                    self?.origin = nil
                case .success(let channel):
                    channel.closeFuture.assumeIsolated().whenComplete { [weak self] _ in
                        self?.origin = nil
                    }
                }
            }
        }
        let bound = NIOLoopBound(exchange, eventLoop: loop)
        return connection.flatMap { channel in
            guard source.isActive, !bound.value.failed, state.value.client != nil else {
                return loop.makeFailedFuture(HTTP3ProxyError.cancelled)
            }
            do {
                let h3 = try channel.pipeline.syncOperations.handler(type: H3.self)
                return h3.createRequestStream { parameters in
                    let stream = parameters.channel
                    return stream.setOption(ChannelOptions.autoRead, value: false).flatMapThrowing {
                        try bound.value.installResponse(on: stream)
                        return stream
                    }
                }
            } catch {
                return loop.makeFailedFuture(error)
            }
        }
    }
}
