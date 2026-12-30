# SwiftMITM 0.3.1

WebKit can send plain HTTP through a `CONNECT` tunnel. In 0.3.0, the proxy expected a TLS handshake and closed the connection with `tlsHandshakeFailed`.

Both `.explicitConnect` and `.explicitHTTP` now forward and capture plain HTTP/1.x requests inside the tunnel. The proxy preserves the first request even when it arrives with `CONNECT`.

WebSocket upgrades over plain HTTP now produce the usual WebSocket events. If your app displays socket URLs, use `ws://` when the captured request scheme is `http` and `wss://` when it is `https`.

Keep your existing listener configuration. The public API and dependencies are unchanged.
