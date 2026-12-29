import NIOCore

@available(macOS 27, *)
public struct HTTP3FixedRoute: Sendable {
    public let authority: String
    public let destination: CapturedNetworkEndpoint

    let host: String
    let port: Int
    let address: SocketAddress

    public init(authority: String, destination: CapturedNetworkEndpoint) throws {
        guard let target = Self.target(authority),
              (1...65535).contains(destination.port),
              !destination.address.contains("%"),
              destination.address.utf8.allSatisfy({ (33...126).contains($0) }),
              let address = try? SocketAddress(ipAddress: destination.address, port: destination.port) else {
            throw HTTP3ProxyError.invalidRoute
        }

        self.authority = target.logicalAuthority
        self.host = target.connectionHost
        self.port = target.port
        self.destination = destination
        self.address = try Self.dialAddress(address, port: destination.port)
    }

    private static func dialAddress(_ address: SocketAddress, port: Int) throws -> SocketAddress {
        guard case let .v6(v6) = address else { return address }
        return try withUnsafeBytes(of: v6.address.sin6_addr) { bytes in
            guard bytes.prefix(10).allSatisfy({ $0 == 0 }), bytes[10] == 255, bytes[11] == 255 else { return address }
            return try SocketAddress(packedIPAddress: ByteBuffer(bytes: bytes.suffix(4)), port: port)
        }
    }

    private static func target(_ value: String) -> ConnectionTarget? {
        guard value.utf8.allSatisfy({ (33...126).contains($0) }) else { return nil }
        return ConnectionTarget(explicitConnectAuthority: value)
    }

    func matches(_ value: String) -> Bool {
        let implicitPort = !value.contains(":") || value.last == "]"
        return Self.target(implicitPort ? value + ":443" : value)?.logicalAuthority == authority
    }
}

@available(macOS 27, *)
public enum HTTP3TrustRoots: Sendable {
    case system
    case customPEM([String])
}

@available(macOS 27, *)
public struct HTTP3Configuration: Sendable {
    public let route: HTTP3FixedRoute
    public var egressPolicy: EgressPolicy = .default
    public var upstreamTrust: HTTP3TrustRoots = .system
    public var admission: ResourceAdmissionController?
    public var maximumConnections = 128
    public var maximumPendingHandshakes = 64
    public var maximumRequestStreamsPerConnection = 128
    public var maximumRetainedBytes = 64 * 1024 * 1024
    public var handshakeDeadline: Duration = .seconds(10)
    public var captureBodyLimit = 0
    public var onBody: (@Sendable (HTTPBodyObservation, Span<UInt8>) -> Void)?

    static let maximumReadBytes = 16 * 1024
    static let maximumFieldBytes = 32 * 1024
    static let maximumForwardingBytes = 64 * 1024
    static let maximumOutputBytes = 64 * 1024
    static let streamWindow = 4 * maximumReadBytes
    static let connectionWindow = 4 * streamWindow
    static let exchangeAllowance = maximumForwardingBytes + 2 * maximumOutputBytes

    static let minimumRetainedBytes = max(connectionWindow, exchangeAllowance)

    public init(route: HTTP3FixedRoute) {
        self.route = route
    }

    func validate() throws {
        guard (1...1024).contains(maximumConnections),
              (1...256).contains(maximumPendingHandshakes),
              (1...1024).contains(maximumRequestStreamsPerConnection),
              (Self.minimumRetainedBytes...256 * 1024 * 1024).contains(maximumRetainedBytes),
              (0...maximumRetainedBytes).contains(captureBodyLimit),
              (Duration.seconds(1)...Duration.seconds(30)).contains(handshakeDeadline) else {
            throw HTTP3ProxyError.invalidConfiguration
        }
        if case let .customPEM(roots) = upstreamTrust, roots.isEmpty {
            throw HTTP3ProxyError.invalidConfiguration
        }
        guard !egressPolicy.denies(route.address) else { throw HTTP3ProxyError.egressDenied }
        if let literal = try? SocketAddress(ipAddress: route.host, port: route.port), egressPolicy.denies(literal) {
            throw HTTP3ProxyError.egressDenied
        }
    }
}
