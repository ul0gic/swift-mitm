import Foundation
import NIOCore
import NIOHTTP1

extension ProxyServer {
    func configureExplicitInbound(
        _ channel: Channel,
        tlsRuntime: ProxyTLSRuntime
    ) -> EventLoopFuture<Void> {
        if case let .priorKnowledgeHTTP2(configuration) = ingress {
            return configurePriorKnowledgeHTTP2(channel, configuration: configuration)
        }
        return channel.eventLoop.makeCompletedFuture {
            let sync = channel.pipeline.syncOperations
            if case .explicitHTTP = ingress {
                let encoder = BytePreservingHTTPResponseEncoder()
                try sync.addHandler(encoder, name: Self.encoderName)
                let decoder = ByteToMessageHandler(BytePreservingHTTPRequestDecoder(responseEncoder: encoder))
                try sync.addHandler(decoder, name: Self.decoderName)
            } else {
                var configuration = HTTPResponseEncoder.Configuration()
                configuration.automaticallySetFramingHeaders = false
                try sync.addHandler(HTTPResponseEncoder(configuration: configuration), name: Self.encoderName)
                let decoder = ByteToMessageHandler(HTTPRequestDecoder(leftOverBytesStrategy: .forwardBytes))
                try sync.addHandler(decoder, name: Self.decoderName)
            }
            let connectionID = UUID()
            if case .explicitHTTP = ingress {
                try sync.addHandler(makeExplicitHTTPHandler(
                    connectionID: connectionID,
                    tlsRuntime: tlsRuntime
                ))
            } else {
                try sync.addHandler(makeConnectHandler(connectionID: connectionID, tlsRuntime: tlsRuntime))
            }
        }
    }

    private func makeConnectHandler(connectionID: UUID, tlsRuntime: ProxyTLSRuntime) -> ConnectHandler {
        ConnectHandler(
            onRejected: { [self] reason, code in
                sink.receive(.connectionFailure(CapturedConnectionFailure(
                    id: connectionID,
                    timestamp: Date(),
                    reason: reason,
                    stage: .admission,
                    code: code
                )))
            },
            onEstablished: { [self] tunnel, target in
                onConnectEstablished(
                    channel: tunnel,
                    target: target,
                    connectionID: connectionID,
                    tlsRuntime: tlsRuntime
                )
            }
        )
    }

    private func makeExplicitHTTPHandler(
        connectionID: UUID,
        tlsRuntime: ProxyTLSRuntime
    ) -> ExplicitHTTPProxyHandler {
        var options = HTTPForwardOptions()
        options.correlationPolicy = correlationPolicy
        options.controlRuntime = controlRuntime
        options.controlEventSink = controlEventSink
        options.admission = admission
        options.reusePool = http1ReusePool
        options.authorizeReuse = { [self] target, channel in
            guard !egressPolicy.deniesLiteral(target.host), let remote = channel.remoteAddress else { return false }
            return !egressPolicy.denies(remote)
        }
        options.onResourceLimit = { [self] in
            sink.receive(.connectionFailure(CapturedConnectionFailure(
                id: connectionID,
                timestamp: Date(),
                reason: .transportFailure,
                stage: .capture,
                code: .resourceLimit
            )))
        }
        return ExplicitHTTPProxyHandler(
            sink: sink,
            captureBodyLimit: captureBodyLimit,
            connectionID: connectionID,
            connect: { [self] target, loop in connectControlledHTTP(target: target, tlsRuntime: tlsRuntime, on: loop) },
            onCONNECT: { [self] tunnel, target in
                onConnectEstablished(
                    channel: tunnel,
                    target: target,
                    connectionID: connectionID,
                    tlsRuntime: tlsRuntime
                )
            },
            options: options
        )
    }

    func connectControlledHTTP(
        target: HTTPForwardTarget,
        tlsRuntime: ProxyTLSRuntime,
        on loop: EventLoop,
        setupToken: ProxyConnectionSetupToken? = nil
    ) -> EventLoopFuture<HTTPForwardConnection> {
        let destination = target.connectionTarget
        if target.scheme == "https" {
            return connectUpstreamTLS(
                target: destination,
                applicationProtocols: [.http11],
                tlsRuntime: tlsRuntime,
                setupToken: setupToken,
                on: loop
            ).flatMap { [self] connected in
                configureControlReads(HTTPForwardConnection(
                    channel: connected.connection.channel,
                    target: connected.target.capturedTarget
                ) { connected.connection.releaseBufferedReads() })
            }
        }
        return connectUpstreamRaw(target: destination, on: loop, setupToken: setupToken).flatMap { [self] in
            configureControlReads(HTTPForwardConnection(channel: $0.channel, target: $0.target.capturedTarget))
        }
    }

    private func configureControlReads(_ connection: HTTPForwardConnection) -> EventLoopFuture<HTTPForwardConnection> {
        guard controlRuntime != nil else { return connection.channel.eventLoop.makeSucceededFuture(connection) }
        return connection.channel
            .setOption(ChannelOptions.maxMessagesPerRead, value: 1)
            .map { connection }
            .flatMapError { error in
                connection.channel.close().flatMapThrowing { throw error }
            }
    }

    func connectControlledHTTP(
        target: HTTPForwardTarget,
        on loop: EventLoop,
        setupToken: ProxyConnectionSetupToken? = nil
    ) -> EventLoopFuture<HTTPForwardConnection> {
        do { return connectControlledHTTP(
            target: target,
            tlsRuntime: try activeTLSRuntime(),
            on: loop,
            setupToken: setupToken
        ) } catch { return loop.makeFailedFuture(error) }
    }

    private func onConnectEstablished(
        channel: Channel,
        target: ConnectionTarget,
        connectionID: UUID,
        tlsRuntime: ProxyTLSRuntime
    ) {
        let pipeline = channel.pipeline
        let failureHandler = NIOLoopBound(
            TransparentConnectionFailureHandler(sink: sink, connectionID: connectionID),
            eventLoop: channel.eventLoop
        )
        failureHandler.value.updateTarget(target.capturedTarget())
        guard let setupToken = connectionRegistry.beginSetup() else {
            failureHandler.value.cancel()
            channel.close(promise: nil)
            return
        }
        setupToken.onCancellation(on: channel.eventLoop) {
            failureHandler.value.cancel()
            channel.close(promise: nil)
        }
        channel.closeFuture.whenComplete { _ in setupToken.cancel() }
        do {
            try pipeline.syncOperations.addHandler(failureHandler.value)
        } catch {
            setupToken.complete()
            channel.close(promise: nil)
            return
        }
        if interceptionPolicy.allowsPassThrough(target) {
            configureExplicitOpaque(
                channel: channel,
                target: target,
                failureHandler: failureHandler,
                setupToken: setupToken
            )
            return
        }
        configureInspectedTunnel(
            channel: channel,
            target: target,
            failureHandler: failureHandler,
            setupToken: setupToken,
            tlsRuntime: tlsRuntime
        )
    }

    private func configureInspectedTunnel(
        channel: Channel,
        target: ConnectionTarget,
        failureHandler: NIOLoopBound<TransparentConnectionFailureHandler>,
        setupToken: ProxyConnectionSetupToken,
        tlsRuntime: ProxyTLSRuntime
    ) {
        let pipeline = channel.pipeline
        failureHandler.value.beginTLSSetup(
            deadline: timeoutPolicy.tlsHandshakeDeadlineTimeAmount,
            setupToken: setupToken
        )
        let loop = channel.eventLoop
        let pending = NIOLoopBound(PendingTunnelReads(eventLoop: loop), eventLoop: loop)
        loop.makeCompletedFuture {
            try pipeline.syncOperations.addHandler(pending.value, position: .before(failureHandler.value))
        }
        .flatMap { [self] in removeExplicitCodecs(channel: channel) }
        .flatMap { pending.value.readApplication(on: channel) }
        .flatMap { [self] application -> EventLoopFuture<Void> in
            switch application {
            case .clearHTTP1:
                failureHandler.value.updateStage(.connect)
                return connectUpstreamRaw(target: target, on: channel.eventLoop, setupToken: setupToken)
                    .flatMap { [self] upstream in
                        bridgeClearHTTP1(inbound: channel, upstream: upstream, failureHandler: failureHandler)
                    }
            case let .tls(metadata):
                return connectInspectedTLS(
                    metadata: metadata,
                    target: target,
                    tlsRuntime: tlsRuntime,
                    setupToken: setupToken,
                    failureHandler: failureHandler,
                    on: channel.eventLoop
                )
                .flatMap { [self] upstream in
                    configureDownstreamTLS(
                        channel: channel,
                        upstream: upstream,
                        tlsRuntime: tlsRuntime,
                        failureHandler: failureHandler
                    )
                }
            }
        }
        .flatMap {
            pending.value.replay(on: pipeline)
            return channel.setOption(ChannelOptions.autoRead, value: true)
        }
        .flatMap { failureHandler.value.handoffFuture(on: channel.eventLoop) }
        .always { _ in setupToken.complete() }
        .whenFailure { error in
            pending.value.failIfPending(error)
            pipeline.fireErrorCaught(error)
            channel.close(promise: nil)
        }
    }

    func connectInspectedTLS(
        metadata: ClientHelloMetadata,
        target: ConnectionTarget,
        tlsRuntime: ProxyTLSRuntime,
        setupToken: ProxyConnectionSetupToken,
        failureHandler: NIOLoopBound<TransparentConnectionFailureHandler>,
        on loop: EventLoop
    ) -> EventLoopFuture<ResolvedUpstreamConnection> {
        let refinedTarget = target.applyingTLSMetadata(metadata)
        failureHandler.value.updateTarget(refinedTarget.capturedTarget())
        do {
            return connectUpstreamTLS(
                target: refinedTarget,
                applicationProtocols: try Self.applicationProtocols(for: metadata.compatibilityALPNOffer),
                tlsRuntime: tlsRuntime,
                setupToken: setupToken,
                failureHandler: failureHandler,
                on: loop
            )
        } catch {
            return loop.makeFailedFuture(error)
        }
    }

    private func removeExplicitCodecs(channel: Channel) -> EventLoopFuture<Void> {
        let removeEncoder = channel.pipeline.removeHandler(name: Self.encoderName)
        return removeEncoder.flatMap { channel.pipeline.removeHandler(name: Self.decoderName) }
    }

    private func configureExplicitOpaque(
        channel: Channel,
        target: ConnectionTarget,
        failureHandler: NIOLoopBound<TransparentConnectionFailureHandler>,
        setupToken: ProxyConnectionSetupToken
    ) {
        failureHandler.value.updateStage(.connect)
        let codecsRemoved = channel.eventLoop.makePromise(of: Void.self)
        let classifier = TransparentApplicationClassifier { [self] _, _ in
            codecsRemoved.futureResult
                .flatMap { [self] in
                    connectUpstreamRaw(
                        target: target,
                        on: channel.eventLoop,
                        setupToken: setupToken,
                        allowHalfClosure: true
                    )
                }
                .flatMap { [self] upstream in
                    bridgeOpaque(
                        inbound: channel,
                        upstream: upstream,
                        failureHandler: failureHandler,
                        reason: .policySelected
                    )
                }
                .map { .manual }
                .always { _ in setupToken.complete() }
        }
        do {
            try channel.pipeline.syncOperations.addHandler(classifier, position: .before(failureHandler.value))
        } catch {
            codecsRemoved.fail(error)
            setupToken.complete()
            channel.pipeline.fireErrorCaught(error)
            channel.close(promise: nil)
            return
        }
        channel.setOption(ChannelOptions.allowRemoteHalfClosure, value: true)
            .flatMap { [self] in removeExplicitCodecs(channel: channel) }
            .cascade(to: codecsRemoved)
    }
}
