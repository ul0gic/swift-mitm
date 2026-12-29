import NIOCore
import NIOHTTP2
import NIOPosix
import NIOSSL

enum ProxyTestError: Error {
    case connectFailed(String)
    case tlsClosedBeforeHandshake
    case unexpectedALPN
}

final class ProxyTestClient {
    struct TLSInstallation {
        let installed: EventLoopFuture<Void>
        let handshake: EventLoopFuture<String?>
        let multiplexer: EventLoopFuture<NIOHTTP2Handler.StreamMultiplexer?>?
    }

    let group: EventLoopGroup
    init(group: EventLoopGroup) {
        self.group = group
    }

    func openTunnel(proxyPort: Int, originHost: String, originPort: Int) throws -> Channel {
        let connectDone = group.next().makePromise(of: Void.self)
        let channel = try ClientBootstrap(group: group)
            .connectTimeout(.seconds(2))
            .channelInitializer { channel in
                channel.eventLoop.makeCompletedFuture {
                    try channel.pipeline.syncOperations.addHandler(
                        ConnectResponseHandler(promise: connectDone),
                        name: "connect-response"
                    )
                }
            }
            .connect(host: "127.0.0.1", port: proxyPort)
            .wait()

        var request = channel.allocator.buffer(capacity: 64)
        request.writeString("CONNECT \(originHost):\(originPort) HTTP/1.1\r\nHost: \(originHost):\(originPort)\r\n\r\n")
        try channel.writeAndFlush(request).wait()
        do {
            try phase4BoundedWait(connectDone.futureResult, timeout: .seconds(3))
        } catch {
            try? phase4BoundedWait(channel.close())
            throw error
        }
        try channel.pipeline.removeHandler(name: "connect-response").wait()
        return channel
    }

    func installTLS(
        on channel: Channel,
        serverHostname: String?,
        mitmCACertificatePEM: String,
        applicationProtocols: [String],
        configuresHTTP2: Bool = false
    ) throws -> TLSInstallation {
        var tls = TLSConfiguration.makeClientConfiguration()
        tls.applicationProtocols = applicationProtocols
        tls.certificateVerification = .fullVerification
        let trustRoot = try NIOSSLCertificate(bytes: Array(mitmCACertificatePEM.utf8), format: .pem)
        tls.trustRoots = .certificates([trustRoot])
        let sslContext = try NIOSSLContext(configuration: tls)
        let handshake = ProxyClientPromise<String?>(eventLoop: channel.eventLoop)
        channel.closeFuture.whenComplete { _ in
            handshake.complete(.failure(ProxyTestError.tlsClosedBeforeHandshake))
        }
        let multiplexer = configuresHTTP2
            ? ProxyClientPromise<NIOHTTP2Handler.StreamMultiplexer?>(eventLoop: channel.eventLoop)
            : nil
        let installFuture = channel.eventLoop
            .submit {
                try channel.pipeline.syncOperations.addHandler(
                    NIOSSLClientHandler(context: sslContext, serverHostname: serverHostname),
                    position: .first
                )
                try channel.pipeline.syncOperations.addHandler(TLSHandshakeProbe(completion: handshake))
            }
            .flatMap {
                guard let multiplexer else {
                    return channel.eventLoop.makeSucceededVoidFuture()
                }
                return channel.configureHTTP2SecureUpgrade { channel in
                    let configured = channel.configureHTTP2Pipeline(
                        mode: .client,
                        connectionConfiguration: .init(),
                        streamConfiguration: .init()
                    ) { $0.close() }
                    configured.map(Optional.some).whenComplete { multiplexer.complete($0) }
                    return configured.map { _ in () }
                } http1ChannelConfigurator: { channel in
                    multiplexer.complete(.success(nil))
                    return channel.eventLoop.makeSucceededVoidFuture()
                }
            }
        let completedInstallation = installFuture.flatMapError { error in
            handshake.complete(.failure(error))
            multiplexer?.complete(.failure(error))
            return channel.close()
                .flatMap { channel.eventLoop.makeFailedFuture(error) }
                .flatMapError { _ in channel.eventLoop.makeFailedFuture(error) }
        }
        return TLSInstallation(
            installed: completedInstallation,
            handshake: handshake.futureResult,
            multiplexer: multiplexer?.futureResult
        )
    }
}
