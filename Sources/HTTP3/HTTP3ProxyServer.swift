import Foundation
import NIOCore
import NIOPosix
import NIOQUIC
import X509

@available(macOS 27, *)
public final class HTTP3ProxyServer: Sendable {
    private let lifetime: Lifetime
    private let local: ResourceAdmissionController

    public init(
        configuration: HTTP3Configuration,
        certificateAuthority: CertificateAuthority,
        onEvent: @escaping @Sendable (HTTP3Event) -> Void
    ) throws {
        try configuration.validate()
        let roots: [Certificate]?
        switch configuration.upstreamTrust {
        case .system:
            roots = nil
        case let .customPEM(values):
            do {
                roots = try values.map { try Certificate(pemEncoded: $0) }
            } catch {
                throw HTTP3ProxyError.invalidConfiguration
            }
        }
        let limits = try ResourceAdmissionConfiguration(
            maximumConnections: configuration.maximumConnections,
            maximumStreams: min(
                ResourceAdmissionConfiguration.maximumSupportedStreams,
                configuration.maximumConnections * configuration.maximumRequestStreamsPerConnection
            ),
            maximumConnectionsPerDestination: configuration.maximumConnections,
            maximumRetainedBytes: configuration.maximumRetainedBytes
        )
        local = ResourceAdmissionController(configuration: limits)
        lifetime = Lifetime(
            transport: HTTP3Transport(configuration: configuration, local: local, onEvent: onEvent),
            authority: certificateAuthority,
            roots: roots
        )
    }

    public var usage: ResourceAdmissionUsage { local.usage }

    public func start(host: String = "127.0.0.1", port: Int = 0) async throws -> Int {
        try await lifetime.start(host: host, port: port)
    }

    public func stop() async throws -> ResourceAdmissionUsage {
        try await lifetime.stop()
        let current = usage
        guard current.connections == 0, current.streams == 0, current.retainedBytes == 0 else {
            throw HTTP3ProxyError.shutdownTimedOut
        }
        return current
    }

    private actor Lifetime {
        enum State {
            case idle
            case starting(Task<HTTP3Sockets, Error>)
            case listening(HTTP3Sockets)
            case stopping(HTTP3Sockets?)
            case timedOut
            case stopped
        }

        private let transport: HTTP3Transport
        private let authority: CertificateAuthority
        private let roots: [Certificate]?
        private var state = State.idle
        private var waiters: [UUID: AsyncThrowingStream<Void, Error>.Continuation] = [:]

        init(transport: HTTP3Transport, authority: CertificateAuthority, roots: [Certificate]?) {
            self.transport = transport
            self.authority = authority
            self.roots = roots
        }

        func start(host: String, port: Int) async throws -> Int {
            guard case .idle = state else { throw HTTP3ProxyError.invalidState }
            let task = Task { [transport, authority, roots] in
                try Task.checkCancellation()
                guard (0...65535).contains(port), host.utf8.allSatisfy({ (33...126).contains($0) }),
                      !host.contains("%"), let address = try? SocketAddress(ipAddress: host, port: port),
                      let ip = address.ipAddress, ip == "::1" || ip.hasPrefix("127.") else {
                    throw HTTP3ProxyError.invalidConfiguration
                }
                let identity: Authenticator
                do {
                    let (leaf, key) = try authority.makeLeafCertificate(forHost: transport.configuration.route.host)
                    identity = try Authenticator(certificates: [leaf, authority.caCertificate], privateKey: key)
                } catch {
                    throw HTTP3ProxyError.tlsHandshakeFailed
                }
                return try await transport.bind(address, identity: identity, roots: roots)
            }
            state = .starting(task)
            do {
                let sockets = try await withTaskCancellationHandler {
                    try await task.value
                } onCancel: {
                    task.cancel()
                }
                guard case .starting = state else { throw CancellationError() }
                state = .listening(sockets)
                if Task.isCancelled {
                    beginStop()
                    throw CancellationError()
                }
                return sockets.port
            } catch {
                guard case .starting = state else { throw CancellationError() }
                state = .stopped
                try Task.checkCancellation()
                throw error
            }
        }

        private func beginStop() {
            let previous = state
            switch previous {
            case .idle:
                state = .stopped
                return
            case let .starting(task):
                task.cancel()
                state = .stopping(nil)
            case let .listening(sockets):
                state = .stopping(sockets)
            case .stopping, .timedOut, .stopped:
                return
            }

            let deadline = Task {
                try await Task.sleep(for: HTTP3Transport.drainTime)
                guard case let .stopping(sockets) = state else { return }
                state = .timedOut
                sockets?.forceClose()
                finishWaiters(throwing: .shutdownTimedOut)
            }
            Task {
                if case let .starting(start) = previous {
                    if case let .success(sockets) = await start.result {
                        await drain(sockets)
                    }
                } else if case let .listening(sockets) = previous {
                    await drain(sockets)
                }
                deadline.cancel()
                state = .stopped
                finishWaiters()
            }
        }

        private func drain(_ sockets: HTTP3Sockets) async {
            await withCheckedContinuation { completion in
                if case .timedOut = state {
                    sockets.shutdown(force: true, completion: completion)
                } else {
                    state = .stopping(sockets)
                    sockets.shutdown(force: false, completion: completion)
                }
            }
        }

        private func finishWaiters(throwing error: HTTP3ProxyError? = nil) {
            for waiter in waiters.values { waiter.finish(throwing: error) }
            waiters.removeAll()
        }

        func stop() async throws {
            beginStop()
            try Task.checkCancellation()
            if case .timedOut = state { throw HTTP3ProxyError.shutdownTimedOut }
            guard case .stopping = state else { return }
            let id = UUID()
            let (completion, signal) = AsyncThrowingStream<Void, Error>.makeStream()
            waiters[id] = signal
            defer { waiters[id] = nil }
            for try await _ in completion {}
            try Task.checkCancellation()
        }
    }
}
