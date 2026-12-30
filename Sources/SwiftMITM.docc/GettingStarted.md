# Getting Started

Add swift-mitm to your app and start a TCP proxy on loopback.

## Add the package

The package requires Swift tools 6.4 and targets macOS 26 or later. Add swift-mitm to your package dependencies.

```swift
dependencies: [
    .package(url: "https://github.com/ul0gic/swift-mitm.git", from: "0.3.1")
]
```

Add `.product(name: "SwiftMITM", package: "swift-mitm")` to the consuming target's dependencies.

The same product includes experimental <doc:HTTP3> support on macOS 27 or later. If your deployment target is macOS 26, guard uses of ``HTTP3ProxyServer`` with `if #available(macOS 27, *)`.

SwiftPM resolves four transport forks even for TCP-only apps. If your app uses any of these packages directly, check the source and version requirements.

| Package source | Version required by swift-mitm 0.3.1 |
|---|---|
| [swift-nio-http3](https://github.com/ul0gic/swift-nio-http3) | `0.6.1-swift-mitm.1` |
| [swift-nio-quic](https://github.com/ul0gic/swift-nio-quic) | `0.9.2-swift-mitm.1` |
| [swift-network-evolution](https://github.com/ul0gic/swift-network-evolution) | `0.9.1-swift-mitm.1` |
| [swift-tls](https://github.com/ul0gic/swift-tls) | `0.2.3-swift-mitm.1` |

Add `SwiftMITMInspection` to decode SSE, gRPC, gRPC-Web and WebSocket messages over TCP. Connect an `HTTPInspector` through `observationSink`. It receives body bytes before capture limits apply.

For changes to existing integrations, see <doc:Migration>.

## Choose a TCP listener

Choose one ``ProxyIngress`` for each ``ProxyServer``. To use two modes at once, create two servers.

| Mode | What the client sends | Destination |
|---|---|---|
| `.explicitConnect` (default) | HTTP `CONNECT` | Host and port in the tunnel request |
| `.explicitHTTP` | HTTP/1.1 requests with an absolute `http` URI, or `CONNECT` | Absolute URI or tunnel authority |
| `.priorKnowledgeHTTP2` | HTTP/2 without an HTTP/1 upgrade | One authority in ``HTTP2PriorKnowledgeIngress`` |
| `.trustedProxyV2` | A PROXY v2 header from an authorized forwarder, then client traffic | Destination in the trusted header |

Both explicit modes accept a TLS ClientHello or a clear HTTP/1.x request after `CONNECT`. The tunnel authority sets the destination. The proxy closes an unrecognized tunnel unless you selected pass-through for that authority.

For a WebSocket upgrade, use the captured request scheme to identify the socket. An `http` request opens a `ws` socket. An `https` request opens a `wss` socket.

## Start an explicit CONNECT listener

This example starts a listener on an available port, prints the port and stops. It discards events. To keep the listener open while you send requests, use `Examples/FirstCapture`.

```swift
import SwiftMITM

struct DiscardingSink: CaptureEventSink {
    func receive(_: CaptureEvent) {}
}

let generated = try CertificateAuthority.generate(commonName: "My Tool MITM Root")
let proxy = ProxyServer(
    certificateAuthority: generated.authority,
    sink: DiscardingSink(),
    captureBodyLimit: 0
)

let port = try await proxy.start(port: 0)
print("Listening on 127.0.0.1:\(port)")
try await proxy.stop()
```

For an app session, keep the proxy alive until the client finishes. Replace the discarding sink with a consumer that handles <doc:CaptureEvents>.

Protect both PEM values if you reuse the CA across launches. Your app manages client trust and proxy settings. See <doc:CertificateAuthorityAndTrust>.

## Start a trusted PROXY v2 listener

Use this mode only with a forwarder you control. The proxy checks the TCP peer address before it accepts the destination in the header. This example reuses `generated` and `DiscardingSink` from the first example.

```swift
let trustedPeers = TrustedPeerPolicy.loopback
if let ingress = TrustedProxyV2Ingress(trustedPeers: trustedPeers) {
    let proxy = ProxyServer(
        certificateAuthority: generated.authority,
        sink: DiscardingSink(),
        ingress: .trustedProxyV2(ingress),
        opaqueCaptureByteLimit: 0
    )

    let port = try await proxy.start(port: 0)
    try await proxy.stop()
    _ = port
}
```

`TrustedPeerPolicy(addressesAndCIDRs:)` accepts IP literals and CIDR ranges. The loopback policy covers `127.0.0.0/8` and `::1/128`. The bind address controls where the proxy listens. See <doc:SecurityModel> for classification and setup limits.

## Select pass-through and capture limits

Use `ProxyInterceptionPolicy(passThroughAuthorities:)` to forward selected connections without decrypting TLS. The default list is empty. A rule must match the normalized host and port of the CONNECT authority or trusted transparent destination. Egress checks still apply.

Both `captureBodyLimit` and `opaqueCaptureByteLimit` default to zero. Set them independently to retain a prefix in each direction. These limits do not shorten forwarded traffic.

## Stop and restart

Await `stop()` before releasing app resources. If the proxy owns its event-loop group, create a new proxy to restart. If your app supplies the group, you can restart the same instance. See <doc:LifecycleAndConcurrency>.
