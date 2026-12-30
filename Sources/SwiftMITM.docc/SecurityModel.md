# Security Model

Your app authorizes access to the proxy, manages client trust and protects captured traffic.

## TCP defaults

| Boundary | Default | Explicit opt-in and consequence |
| --- | --- | --- |
| Listener | Loopback only | `allowNonLoopbackBind: true` can expose an unauthenticated listener and requires host-managed access control. |
| Ingress | Explicit HTTP `CONNECT` | Trusted transparent ingress requires a PROXY v2 configuration and actual-peer admission. |
| Origin TLS | Certificate and hostname verification | `verifyCertificate: false` permits unauthenticated upstream TLS. |
| Origin egress | Internal, loopback, link-local, unspecified, and other special-purpose addresses denied | `EgressPolicy(allowInternal: true)` permits local and private services. |
| HTTP and opaque payload capture | Metadata only | Positive limits expose retained payload bytes to the sink. |

Additional roots extend trust for this proxy only. The proxy filters DNS answers before connecting and checks the peer address after it connects.

## HTTP/3 boundaries

Use <doc:HTTP3> only with a client and origin you control in an isolated lab. The listener accepts a numeric loopback address only. The route fixes one HTTPS authority and one UDP destination. The listener verifies the origin certificate and checks each request authority.

If the client supplies a server name, the listener rejects a mismatch before TLS key agreement. A client can omit the name. Custom origin roots replace system roots for this listener. See <doc:CertificateAuthorityAndTrust>.

A zero body limit still exposes headers, trailers and counts. If you configure `onBody`, the callback receives all body bytes. Treat those bytes as sensitive even if your app stores no history.

## Deploy transparent ingress safely

`allowNonLoopbackBind` and `TrustedPeerPolicy` solve different problems. The first permits a bind address. The second checks the direct TCP peer that supplies the metadata. The proxy never accepts the claimed source address as proof of trust.

Use the narrowest literal-address or CIDR policy that reaches the local host or guest forwarder. Rejecting an untrusted peer happens before accepting its claimed destination. The package does not install redirect rules, run a privileged helper, configure a guest forwarder, or authenticate a host-network listener. Those are application and deployment responsibilities.

The trusted PROXY v2 destination supplies the upstream route. TLS SNI can select the upstream TLS name and intercepted leaf identity. The transparent classifier forwards TLS opaquely when it detects ECH or the client's ALPN list contains no supported protocol. A mixed offer containing `h2` or `http/1.1` remains eligible for interception, as does a ClientHello without an ALPN extension.

## TCP setup and capture limits

For inspected `CONNECT` tunnels, the proxy buffers up to 64 KiB during setup. The TLS handshake deadline also covers the wait for the first HTTP request line or TLS ClientHello. A silent tunnel closes when the deadline expires.

Transparent PROXY metadata is bounded to 4 KiB and 5 seconds by default. Application classification is bounded to 64 KiB and 1 second. `ProxyTimeoutPolicy` defaults to 10 seconds for upstream connection setup, 10 seconds for TLS handshakes, and 5 seconds for initial HTTP/2 SETTINGS. Invalid limits and deadlines are rejected by failable configuration initializers.

The body limit applies to each HTTP direction and each WebSocket frame. Opaque data has a separate limit. Zero keeps counts without payloads. Captured headers can still contain credentials. See <doc:CaptureEvents>.

## Application responsibilities

- Establish that the operator is authorized to intercept the selected clients and destinations.
- Protect, persist, install, and remove CA material through an explicit user-controlled workflow.
- Configure and remove client proxy settings or transparent forwarding safely, including interrupted-session cleanup.
- Authenticate and authorize access to every non-loopback listener and narrowly control its actual upstream forwarder peers.
- Bound, redact, encrypt, retain, and delete capture events according to its policy.
- Keep payloads, credentials, cookies, authorization headers, CA private keys, and personal data out of logs and diagnostics.

The package does not change system trust, install forwarding rules or store captures. HAR export can redact configured fields. Review the export before you share it.

## Limits of observation

Do not use capture events for access control. Forwarding can begin before your app receives the event.

- The proxy does not support `h2c` upgrade. Prior-knowledge HTTP/2 requires an authorized destination.
- The proxy does not decrypt ECH or decode arbitrary opaque protocols.
- HTTP/2 WebSocket capture requires the origin to enable extended CONNECT. A malformed upgrade affects the paired stream.
- Raw capture preserves compressed bytes. `SwiftMITMInspection` can decode supported WebSocket `permessage-deflate`, gzip, deflate and Brotli data under separate limits.
- Certificate pinning can prevent interception.
