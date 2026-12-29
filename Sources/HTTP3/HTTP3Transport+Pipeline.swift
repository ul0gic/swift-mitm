import HTTP3
import Logging
import NIOCore
import NIOHTTP3
import NIOQUIC
import X509

@available(macOS 27, *)
extension HTTP3Transport {
    private typealias Handler = HTTP3ConnectionHandler<NIOQUIC.QUICStreamCreator, HTTP3ClosureInboundStreamInitializer>

    static let logger = Logger(label: "swift-mitm.http3")
    private static let settings = HTTP3Settings(
        maximumFieldSectionSize: UInt64(HTTP3Configuration.maximumFieldBytes),
        h3Datagram: false
    )

    static func verifier(roots: [Certificate]?, on loop: EventLoop) throws -> AsyncVerifier {
        if let roots {
            return try AsyncVerifier(trustRoots: roots, certificateVerification: .fullVerification, eventLoop: loop)
        }
        return AsyncVerifier(certificateVerification: .fullVerification, eventLoop: loop)
    }

    func reserve(_ kind: ResourceAdmissionController.Kind) throws -> @Sendable () -> Void {
        let local = try self.local.acquire(kind)
        let shared = try configuration.admission?.acquire(kind)
        return {
            shared?.release()
            local.release()
        }
    }

    var connectionLimits: QUICConnectionLimits {
        .perHandler(
            activeLimit: configuration.maximumConnections,
            handshakeLimit: min(
                configuration.maximumPendingHandshakes,
                configuration.maximumConnections
            )
        )
    }

    func quicConfiguration(server: Bool) -> QUICConfiguration {
        var options: QUICConfiguration
        if server {
            // The X.509 case selects the in-memory authenticator. NIOQUIC does not read these paths.
            options = .forServer(
                serverName: configuration.route.host,
                authenticationConfiguration: .x509Certificates(
                    certificateChainFilePath: "",
                    privateKeyFilePath: ""
                ),
                applicationProtocols: ["h3"]
            )
            options.enforceServerName = true
            options.initialMaxStreamsBidi = configuration.maximumRequestStreamsPerConnection
        } else {
            options = .forClient(
                verificationConfiguration: .x509Certificates(trustRootsFilePath: nil),
                applicationProtocols: ["h3"]
            )
        }
        options.useFixedReceiveWindows = true
        options.initialMaxData = HTTP3Configuration.connectionWindow
        options.initialMaxStreamDataBidiLocal = HTTP3Configuration.streamWindow
        options.initialMaxStreamDataBidiRemote = HTTP3Configuration.streamWindow
        options.initialMaxStreamDataUni = HTTP3Configuration.streamWindow
        options.maxDatagramFrameSize = 0
        options.maxStreamChannelReadBytes = HTTP3Configuration.maximumReadBytes
        // HTTP/3 drains before the UDP parents receive their shutdown event.
        options.maxGracefulShutdownDuration = .zero
        return options
    }

    static func installServer(
        on channel: Channel,
        creator: NIOQUIC.QUICStreamCreator,
        requests: HTTP3ClosureInboundStreamInitializer
    ) throws {
        var configuration = HTTP3ServerConfiguration.defaults
        configuration.emitFrames = true
        configuration.maximumEncodedFieldSectionSize = HTTP3Configuration.maximumFieldBytes
        let h3 = Handler.server(
            eventLoop: channel.eventLoop,
            configuration: configuration,
            settings: HTTP3Transport.settings,
            streamCreator: creator,
            logger: HTTP3Transport.logger,
            inboundRequestStreamInitializer: requests
        )
        try channel.pipeline.syncOperations.addHandler(h3)
    }

    static func installClient(on channel: Channel, loop: EventLoop, creator: NIOQUIC.QUICStreamCreator) throws {
        var configuration = HTTP3ClientConfiguration.defaults
        configuration.emitFrames = true
        configuration.maximumEncodedFieldSectionSize = HTTP3Configuration.maximumFieldBytes
        let h3 = Handler.client(
            eventLoop: loop,
            configuration: configuration,
            settings: HTTP3Transport.settings,
            streamCreator: creator,
            logger: HTTP3Transport.logger,
            inboundPushStreamInitializer: HTTP3ClosureInboundStreamInitializer { $0.channel.close() }
        )
        try channel.pipeline.syncOperations.addHandler(h3)
    }

    static func receive(_ stream: Channel) -> EventLoopFuture<Void> {
        stream.eventLoop.flatSubmit {
            do {
                guard let parent = stream.parent else { throw HTTP3ProxyError.transportFailure }
                let h3 = try parent.pipeline.syncOperations.handler(type: Handler.self)
                return h3.inboundStreamReceived(stream)
            } catch {
                return stream.eventLoop.makeFailedFuture(error)
            }
        }
    }

    static func openRequest(
        on channel: Channel,
        loop: EventLoop,
        exchange: NIOLoopBound<HTTP3Exchange>
    ) -> EventLoopFuture<Channel> {
        do {
            let h3 = try channel.pipeline.syncOperations.handler(type: Handler.self)
            return h3.createRequestStream { parameters in
                let stream = parameters.channel
                return stream.setOption(ChannelOptions.autoRead, value: false).flatMapThrowing {
                    try exchange.value.installResponse(on: stream)
                    return stream
                }
            }
        } catch {
            return loop.makeFailedFuture(error)
        }
    }
}
