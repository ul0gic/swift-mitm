# SwiftMITM 0.3.0

swift-mitm adds experimental HTTP/3 capture over QUIC for one HTTPS origin. The existing TCP proxy continues to handle HTTP/1.1 and HTTP/2.

## Upgrade from 0.2.6

Keep your existing `ProxyServer` setup. The package requires Swift tools 6.4 and macOS 26 or later. HTTP/3 requires macOS 27 or later.

SwiftPM resolves [four transport forks](https://github.com/ul0gic/swift-mitm/blob/0.3.0/Sources/SwiftMITM.docc/GettingStarted.md#add-the-package) even for TCP-only apps. Check for source or version conflicts if your app depends on these packages directly.

## HTTP/3 capture

Start [`HTTP3ProxyServer`](https://github.com/ul0gic/swift-mitm/blob/0.3.0/Sources/SwiftMITM.docc/HTTP3.md) separately in an isolated lab. Direct your test client to its loopback UDP port. Both listeners use the same `SwiftMITM` product.

- Read ordered fields, duplicate headers and trailers from `HTTP3Event`.
- Inspect every chunk with `onBody` or retain a prefix with `captureBodyLimit`. Body events report counts by default.
- Handle `requestStopped` separately from response completion. An origin can stop an upload and still return a complete response.

The listener verifies the origin certificate and checks each request authority. If the client supplies a server name, the listener rejects a mismatch before TLS key agreement. Its byte budget controls admission. Native buffers and app storage also use memory.

HTTP controls, semantic inspection, replay and HAR export remain available for TCP only.

## HTTP/1 and WebSocket

The new Swift codec preserves header and trailer value bytes. It accepts HTTP/1.0 and HTTP/1.1. Upgrade requests with `Transfer-Encoding` must end the coding list with `chunked`. Every 101 response ends HTTP parsing.

When a WebSocket frame arrives with the 101 response, the proxy now forwards the frame immediately. Previously, the frame could wait for another read.
