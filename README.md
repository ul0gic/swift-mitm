# swift-mitm

Embed an HTTP proxy in a macOS app to inspect requests and responses. Use it only with traffic you own or have permission to inspect.

| Traffic | Listener | Requirements |
|---|---|---|
| HTTP/1.1 and HTTP/2 over TCP | [`ProxyServer`](Sources/SwiftMITM.docc/GettingStarted.md) | macOS 26 or later |
| HTTP/3 over QUIC, experimental | [`HTTP3ProxyServer`](Sources/SwiftMITM.docc/HTTP3.md) | macOS 27 or later, one origin in an isolated lab |

Both listeners ship in the `SwiftMITM` product. Start each listener separately. Your app controls client trust, access to the proxy and capture storage.

## Quick start

Use Swift tools 6.4. [Add swift-mitm with SwiftPM](Sources/SwiftMITM.docc/GettingStarted.md#add-the-package) or run an example from this repository.

For a first capture, use the [local lab](Documentation/LocalLab.md). It creates temporary certificates and an HTTPS server on your Mac. Watch two server-sent events, change a request header and export a replay to HAR. The lab leaves system trust and proxy settings unchanged.

If you already have a matching P-256 CA certificate and private key, run [FirstCapture](Examples/FirstCapture/README.md) from the repository root. Keep the key outside the repository.

```sh
cd Examples/FirstCapture
swift run FirstCapture \
  --ca-cert "$HOME/.swiftmitm/ca-cert.pem" \
  --ca-key "$HOME/.swiftmitm/ca-key.pem" \
  --port 8080
```

Wait for the `listening` record. [Send a request](Examples/FirstCapture/README.md#capture-http-and-https) from a second terminal. Match `requestHead`, `responseHead` and `responseEnd` by ID. The example prints byte counts and omits payloads by default. Press Control-C to stop it.

## Choose what to capture

- [HTTP/1 and HTTP/2](Sources/SwiftMITM.docc/CaptureEvents.md) report headers, body chunks, trailers and WebSocket frames. Use explicit proxy requests, HTTP or HTTPS through CONNECT, prior-knowledge HTTP/2 or a trusted PROXY v2 forwarder.
- [HTTP/3](Sources/SwiftMITM.docc/HTTP3.md) reports ordered fields, body chunks and trailers through `HTTP3Event`. Direct your client to the UDP listener. A TCP proxy setting alone does not route QUIC traffic.
- [Semantic inspection](Documentation/Inspection.md) adds SSE, gRPC, gRPC-Web, protobuf fields and WebSocket messages to TCP capture. Link `SwiftMITMInspection` alongside `SwiftMITM`. The inspector sees bytes before capture limits apply.
- [HTTP controls](Documentation/ActiveDebugging.md) let you pause, edit or replace TCP requests and responses. You can also remap destinations, simulate delays and resets, replay requests and export HAR 1.2.

HTTP/3 events do not enter the inspection, control, replay or HAR APIs. Use `onBody` to inspect each HTTP/3 chunk or `captureBodyLimit` to keep a prefix.

## Trust and storage

Listeners bind to loopback by default. The proxy verifies origin certificates and restricts access to internal destinations. Your app must protect the CA key and decide which event data to keep. Certificate pinning can prevent interception.

[Documentation](Documentation/README.md) · [Certificate authority and trust](Sources/SwiftMITM.docc/CertificateAuthorityAndTrust.md) · [Security model](Sources/SwiftMITM.docc/SecurityModel.md)

## License

swift-mitm is [MIT licensed](LICENSE).

[Contributing](CONTRIBUTING.md) · [Release notes](RELEASE_NOTES.md) · [Changelog](CHANGELOG.md) · [Discussions](https://github.com/ul0gic/swift-mitm/discussions) · [Report a vulnerability](SECURITY.md)
