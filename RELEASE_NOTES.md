# SwiftMITM 0.3.0

swift-mitm now includes experimental HTTP/3 capture over QUIC. Start the HTTP/3 listener separately from the TCP proxy.

## HTTP/3 on macOS 27

Use `HTTP3ProxyServer` in the `SwiftMITM` product for one HTTPS origin in an isolated lab. Direct a test client you control to the listener’s loopback UDP port. The listener checks the client’s server name when present, verifies the origin certificate and checks each request authority.

- Read ordered fields, duplicate headers and trailers from `HTTP3Event`.
- Use `onBody` for the full byte stream or `captureBodyLimit` for a prefix. Body events report counts by default.
- Handle `requestStopped` separately from response completion. An origin can stop an upload and still return a complete response.

HTTP/3 events do not enter HTTP controls, semantic inspection, replay or HAR export. The listener’s byte budget controls admission. Native transport buffers and any history your app keeps also use memory.

## HTTP/1 and WebSocket

A native Swift codec replaces the vendored HTTP/1 codec and C parser. It preserves header and trailer value bytes. It accepts HTTP/1.0 and HTTP/1.1 only. Every 101 response ends HTTP parsing on that connection.

The proxy now forwards the first WebSocket frame immediately when it arrives with the 101 response. Previously, the frame could wait for another read.

## Upgrade from 0.2.6

Use Swift tools 6.4 and macOS 26 or later. Keep your existing `ProxyServer` setup for TCP. Guard HTTP/3 calls on macOS 26. SwiftPM resolves four transport forks even if your app uses only TCP.

[Add the package](https://github.com/ul0gic/swift-mitm/blob/0.3.0/Sources/SwiftMITM.docc/GettingStarted.md#add-the-package) · [Configure HTTP/3](https://github.com/ul0gic/swift-mitm/blob/0.3.0/Sources/SwiftMITM.docc/HTTP3.md)
