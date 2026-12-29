import Foundation
import NIOCore
import NIOPosix
import XCTest

import SwiftMITM

func withHTTP1Proxy(
    transparent: Bool = false,
    captureLimit: Int = 65_536,
    admission: ResourceAdmissionController? = nil,
    body: (WireOrigin, Channel, WireObservation, CaptureEvents) throws -> Void
) async throws {
    let group = MultiThreadedEventLoopGroup(numberOfThreads: 2)
    let origin = WireOrigin(group: group)
    let sink = CaptureEvents()
    let ingress: ProxyIngress = transparent
        ? .trustedProxyV2(try XCTUnwrap(TrustedProxyV2Ingress(trustedPeers: .loopback))) : .explicitHTTP
    let proxy = ProxyServer(
        certificateAuthority: try CertificateAuthority.generate().authority,
        sink: sink,
        group: group,
        egressPolicy: .init(allowInternal: true),
        ingress: ingress,
        captureBodyLimit: captureLimit,
        admission: admission
    )
    var client: Channel?
    do {
        try origin.start()
        let port = try await proxy.start(port: 0)
        let received = WireObservation()
        let connection = try makeWireClient(group: group, port: port, observation: received)
        client = connection
        if transparent {
            try sendProxyV2(on: connection, originPort: origin.port)
        }
        try body(origin, connection, received, sink)
        await closeWireClient(connection)
        try await proxy.stop()
        origin.stop()
        try await group.shutdownGracefully()
    } catch {
        reportWireFailure(error, origin: origin, sink: sink)
        await closeWireClient(client)
        try? await proxy.stop()
        origin.stop()
        try? await group.shutdownGracefully()
        throw error
    }
}

private func reportWireFailure(_ error: Error, origin: WireOrigin, sink: CaptureEvents) {
    let failures = sink.events.compactMap { event -> String? in
        switch event {
        case let .connectionFailure(failure):
            return "\(failure.reason):\(String(describing: failure.stage)):\(String(describing: failure.code))"
        case let .streamError(_, message):
            return String(message.prefix(160))
        default:
            return nil
        }
    }
    XCTFail(
        "Wire fixture failed: \(error); upstreamBytes=\(origin.received.bytes.count); "
            + "requests=\(capturedRequests(sink.events).count); failures=\(Array(failures.prefix(4)))"
    )
}

func sendProxyV2(on connection: Channel, originPort: Int) throws {
    precondition((1 ... 65_535).contains(originPort))
    // PROXY protocol specification §2.2: TCP/IPv4 uses a 12-byte address block.
    var header = ByteBuffer(bytes: [
        0x0D,
        0x0A,
        0x0D,
        0x0A,
        0x00,
        0x0D,
        0x0A,
        0x51,
        0x55,
        0x49,
        0x54,
        0x0A,
        0x21,
        0x11,
        0x00,
        0x0C,
        192,
        0,
        2,
        1,
        127,
        0,
        0,
        1
    ])
    header.writeInteger(UInt16(50_000))
    header.writeInteger(UInt16(originPort))
    try boundedWait(connection.writeAndFlush(header))
}
