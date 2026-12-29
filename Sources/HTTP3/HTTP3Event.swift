import Foundation

@available(macOS 27, *)
public struct HTTP3Field: Sendable {
    public let name: String
    public let value: [UInt8]
}

@available(macOS 27, *)
public enum HTTP3Event: Sendable {
    case requestHead(id: UUID, route: HTTP3FixedRoute, fields: [HTTP3Field])
    case responseHead(id: UUID, fields: [HTTP3Field])
    case body(HTTPBodyObservation, bytes: [UInt8], byteCount: Int)
    case trailers(HTTPBodyObservation, fields: [HTTP3Field])
    case end(HTTPBodyObservation, byteCount: UInt64, truncated: Bool)
    /// The origin stopped an unfinished upload. The response can still complete independently.
    case requestStopped(HTTPBodyObservation, byteCount: UInt64, truncated: Bool)
    case streamFailure(id: UUID, error: HTTP3ProxyError)
    case connectionFailure(id: UUID, error: HTTP3ProxyError)
}

@available(macOS 27, *)
public enum HTTP3ProxyError: Error, Equatable, Sendable {
    case invalidRoute
    case invalidConfiguration
    case egressDenied
    case invalidState
    case bindFailed
    case shutdownTimedOut
    case tlsHandshakeFailed
    case handshakeTimedOut
    case upstreamConnectionFailed
    case authorityMismatch
    case protocolViolation
    case unsupportedProtocol
    case resourceLimit
    case cancelled
    case transportFailure
}
