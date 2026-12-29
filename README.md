# swift-mitm

Embed a proxy in a macOS app to inspect HTTP traffic you own or have permission to test. Your app controls client trust, stores captures and presents the results.

Use `ProxyServer` for HTTP/1.1 and HTTP/2 over TCP. On macOS 27 or later, use the experimental [`HTTP3ProxyServer`](Sources/SwiftMITM.docc/HTTP3.md) to capture HTTP/3 over QUIC for one origin. Both listeners ship in `SwiftMITM`.

[Documentation](Documentation/README.md) · [Quick start](#quick-start) · [Local lab](Documentation/LocalLab.md) · [Integration guide](Sources/SwiftMITM.docc/GettingStarted.md) · [Security model](Sources/SwiftMITM.docc/SecurityModel.md)

## HTTP/1 and HTTP/2

- HTTP/1.1 and HTTP/2 interception, ordinary HTTP proxying, HTTPS CONNECT, configured prior-knowledge HTTP/2, and trusted PROXY v2 ingress.
- Streaming SSE, native gRPC, binary/text gRPC-Web, descriptor-based protobuf inspection, and gzip, deflate, and Brotli decoding.
- WebSocket frame capture and fragmented-message inspection, including supported permessage-deflate negotiation and RFC 8441 transport.
- Ordered HTTP rules, header edits, bounded body replacement, synthetic responses, destination mapping, breakpoints, delays, throttling, and resets.
- Explicit request replay and streaming HAR 1.2 export with credential redaction, measured timings, and original/effective capture provenance.
- Configurable capture and inspection budgets, shared resource admission, scoped HTTP/1 connection reuse, and deliberate encrypted pass-through.

For intercepted TLS over TCP, SwiftMITM buffers a fragmented ClientHello, selects HTTP/2 or HTTP/1.1 with the origin first, then replays the buffered bytes into the downstream TLS handler.

Inspection happens before raw payload-retention limits. Original traffic and edited traffic remain separate representations. The HTTP/1 codec preserves header-value octets. Explicit forwarding can still normalize whitespace and framing.

## HTTP/3

Start a separate loopback listener and direct your test client to its UDP port. The listener verifies the origin certificate and checks the authority on each request. It reports ordered fields, body chunks and trailers through `HTTP3Event`.

Body events contain byte counts by default. Set `captureBodyLimit` for a prefix or use `onBody` to inspect all bytes as they arrive. Your app decides what to keep. HTTP controls, semantic inspection, replay and HAR export apply only to TCP traffic.

[Configure the route and read HTTP/3 events](Sources/SwiftMITM.docc/HTTP3.md)

## Quick start

swift-mitm requires macOS 26 or later and Swift tools 6.4. [Add the package with SwiftPM](Sources/SwiftMITM.docc/GettingStarted.md#add-the-package) or try the TCP example below.

[FirstCapture](Examples/FirstCapture/README.md) runs a proxy and prints JSON Lines through the public API.

Supply a matching P-256 interception CA certificate and private key in `$HOME/.swiftmitm/`, outside the repository. See the [CA guide](Sources/SwiftMITM.docc/CertificateAuthorityAndTrust.md), or use the [local lab](Documentation/LocalLab.md) for generated credentials and controlled peers.

Run the TCP example from the repository root.

```sh
cd Examples/FirstCapture
swift run FirstCapture \
  --ca-cert "$HOME/.swiftmitm/ca-cert.pem" \
  --ca-key "$HOME/.swiftmitm/ca-key.pem" \
  --port 8080
```

After the `listening` record, send a request from another terminal.

```sh
curl --noproxy '' --proxy http://127.0.0.1:8080 \
  --cacert "$HOME/.swiftmitm/ca-cert.pem" https://example.com/
```

Look for correlated `requestHead`, `responseHead`, body-chunk metadata, and `responseEnd` records. Payload retention defaults to zero. Press Control-C to stop the proxy. Neither example changes system trust or proxy settings.

For a runnable HTTPS/SSE observer, paused header edit, replay, and redacted HAR demonstration, run the [local InterceptionLab](Documentation/LocalLab.md).

## Embed it

Link `SwiftMITM` for transport, capture, controls, replay, and export. Add `SwiftMITMInspection` for semantic inspection. The [example manifest](Examples/InterceptionLab/Package.swift) shows both products.

Create a `CertificateAuthority`, supply a `CaptureEventSink`, configure `ProxyServer`, and consume events until shutdown. Capture callbacks are synchronous and can arrive concurrently. Use a bounded handoff for slow consumers.

[Embedding inspection](Documentation/Embedding.md) · [Capture API](Sources/SwiftMITM.docc/CaptureEvents.md) · [Inspection](Documentation/Inspection.md) · [Active debugging](Documentation/ActiveDebugging.md) · [Lifecycle](Sources/SwiftMITM.docc/LifecycleAndConcurrency.md)

## Security and boundaries

Loopback binding, upstream certificate verification, and restricted internal destinations are defaults. Your host application controls authorization, CA-key persistence, client trust, and retained traffic. See the [security model](Sources/SwiftMITM.docc/SecurityModel.md).

Use HTTP/3 only in an isolated lab with a client and origin you control. If the client supplies a server name, the listener checks it against the configured host before TLS key agreement.

`h2c` upgrade and ECH decryption are unsupported. HTTP controls do not edit CONNECT or upgrade handshakes. Certificate pinning can prevent interception. Explicit pass-through preserves encrypted connectivity without decrypted capture.

## License

swift-mitm is [MIT licensed](LICENSE).

[Contributing](CONTRIBUTING.md) · [Release notes](RELEASE_NOTES.md) · [Changelog](CHANGELOG.md) · [Support](SUPPORT.md) · [Report a vulnerability](SECURITY.md)
