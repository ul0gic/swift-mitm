# Changelog

This file lists changes to swift-mitm. The project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/).

## 0.3.1 - 2026-12-29

### Fixed

- Forward and capture plain HTTP/1.x requests and WebSocket upgrades inside `CONNECT` tunnels on both explicit listeners. Preserve request bytes that arrive with `CONNECT`.

## 0.3.0 - 2026-12-29

### Added

- Capture HTTP/3 over QUIC for one controlled origin on macOS 27 or later with `HTTP3ProxyServer` in the `SwiftMITM` product.
- Observe HTTP/3 fields, trailers and body bytes. Report a stopped upload separately from the response.

### Changed

- Replace the vendored HTTP/1 codec and C parser with a Swift codec that preserves header and trailer value bytes.
- Accept only HTTP/1.0 and HTTP/1.1 in the codec. End HTTP parsing on every 101 response.
- Reject upgrade requests with `Transfer-Encoding` unless the last coding is `chunked`.
- Resolve four versioned transport forks for both TCP and HTTP/3 consumers.

### Fixed

- Forward the first WebSocket frame without waiting for another read when it arrives with the 101 response.

## 0.2.6 - 2026-12-28

### Fixed

- Keep intercepted TLS connections open when trusted PROXY v2 ingress hands HTTP/1.1 traffic to the proxy with HTTP controls enabled.
- Apply the shared stream limit to cleartext HTTP/1.1 requests on trusted PROXY v2 ingress.
- Stop processing queued HTTP/1.1 requests if the final write of a replacement response fails.
- Use the response Content-Type in HAR exports when the capture omits the body.
- Preserve WebSocket close reasons that fit the capture limit. Omit incomplete reasons.

### Changed

- Use a circular buffer for the inspection queue so removing an event leaves the remaining entries in place.
- Update the package and FirstCapture lockfiles to SwiftNIO 2.106.1, SwiftNIO SSL 2.39.1, SwiftNIO HTTP/2 1.47.0 and Swift Certificates 1.23.1.
- Require SwiftProtobuf 1.44.0 for descriptor-backed inspection.

## 0.2.5 - 2026-12-09

### Changed

- Update SwiftNIO to 2.105.2, SwiftNIO SSL to 2.37.8, SwiftNIO HTTP/2 to 1.46.1, and Swift Crypto to 5.2.0 in the package and FirstCapture lockfiles.
- Update the exact SwiftProtobuf requirement to 1.41.0 for descriptor-backed inspection.
- Update the GitHub Dependency Review Action to 5.0.1.

### Fixed

- Report 0.2.5 in HAR creator metadata.

## 0.2.4 - 2026-11-20

### Fixed

- Preserve the client's TLS server name when controlled HTTP/1.1 reconnects to the original destination. An explicit route change uses the new authority for upstream TLS verification.
- Keep one global and one per-destination connection slot reserved across IPv4/IPv6 attempts until the winning socket closes or all attempts fail.
- Reject intercepted TLS connections at the configured connection limit without triggering a SwiftNIO debug assertion over unused DNS promises.
- Report distinct SSE byte ranges for events delivered together or across reads. Compressed events report the wire prefix consumed when each event was emitted.
- Refresh the FirstCapture example's dependency pins so it resolves with the package's Swift Crypto 5 requirement in frozen builds.

## 0.2.3 - 2026-11-17

### Changed

- Update resolved SwiftNIO to 2.105.0, SwiftNIO SSL to 2.37.6, and Swift Crypto to 5.1.1 without raising their manifest minimums.
- Update the exact SwiftProtobuf requirement to 1.40.0 for descriptor-backed inspection.
- Refresh integration guidance, documentation navigation, and the local interception lab.
- Keep compilation and dependency review on protected pull requests; remove repeated post-merge and release builds.

### Fixed

- Report the release version in HAR creator metadata.

## 0.2.2 - 2026-10-27

### Added

- Optional streaming inspection for SSE, native gRPC, gRPC-Web, descriptor-backed protobuf, compressed HTTP bodies, and fragmented/compressed WebSocket messages.
- HTTP rules, breakpoints, bounded edits, synthetic responses, destination mapping, and directional faults with original/effective capture provenance.
- Explicit replay, redacted streaming HAR export, shared resource admission, and scoped HTTP/1 connection reuse.
- Explicit HTTP forwarding alongside CONNECT, configured prior-knowledge HTTP/2, deliberate encrypted pass-through, and typed setup diagnostics.
- Public FirstCapture and InterceptionLab consumers with bounded output and explicit delivery-loss handling.

### Changed

- Require macOS 26+, Swift tools 6.4, and Crypto 5; use Xcode 27.1 for builds.
- Preserve permitted HTTP/1 header and trailer octets through a narrow vendored NIO codec while allowing framing/whitespace normalization.
- Keep HTTP/3 and QUIC outside this release; retain the experimental implementation on its dedicated hold branch.

### Fixed

- Bind CONNECT/TLS identity to the authorized route and preserve independent request/response flow-control lifetimes.
- Preserve terminal capture outcomes and read ownership across protocol handoffs, early responses, cancellation, and shutdown.
- Execute HTTPS replay's buffered-read release on its owning event loop.
- Release terminal gRPC observation buffers so malformed input cannot stall later inspection.

## 0.2.1 - 2026-08-21

### Fixed

- Explicit CONNECT responses no longer emit chunked-transfer terminators before downstream TLS, restoring compatibility with Apple TLS clients including WebKit and SecureTransport curl.

## 0.2.0 - 2026-08-20

### Added

- HTTP/2 WebSocket capture through origin-capability-gated RFC 8441 extended CONNECT, with existing event correlation, bounded frame retention, and isolated stream failures.
- Trusted PROXY protocol v2 ingress with literal/CIDR peer admission, bounded metadata and classification, transparent TLS HTTP/1.1 and HTTP/2 capture, and cleartext HTTP/1.1/WebSocket capture.
- Typed target metadata, transparent setup failures, and bounded opaque TCP flow events with per-direction counts, truncation, half-close, and terminal semantics.
- A versioned language-neutral PROXY v2 conformance corpus and rootless guest-style forwarding integration for guest-agent and host-helper interoperability.

### Changed

- Proxy shutdown now cancels an active initial HTTP/2 SETTINGS wait promptly while retaining the bounded missing-SETTINGS deadline.
- HTTP/1.1 and HTTP/2 WebSockets now share the same internal capture session without changing the public event cases.
- Upstream connect, TLS negotiation, and HTTP/2 SETTINGS waits now use finite public timeout policy and cancellable setup ownership.
- Unknown TCP, ECH ClientHello traffic, and TLS offers without a supported HTTP ALPN now pass through byte-exact opaque forwarding instead of being dropped.
- Explicit and transparent ClientHello classification now performs bounded incremental work across arbitrary fragmentation without changing replay or routing semantics.

### Fixed

- Rejected HTTP/1.1 WebSocket upgrades no longer switch request capture into tunnel mode before a correlated valid `101`, so subsequent keep-alive HTTP remains structured and no spurious WebSocket events are emitted.
- Memory-sensitive test gates now fail on RSS sampling errors, and injected TLS-handler installation failures resolve every test handshake promise exactly once.

### Security

- Transparent destination metadata is accepted only from the configured actual peer, and SNI can select TLS identity but never redirect the original destination.
- Direct `/dev/pf` lookup remains host-helper-owned because the public macOS SDK does not expose a stable PF lookup ABI.

## 0.1.0 - 2026-08-08

### Added

- Embeddable HTTP `CONNECT` interception with dynamically minted P-256 TLS identities.
- Verified HTTP/1.1 and HTTP/2 forwarding with compatible origin-first ALPN negotiation.
- Structured HTTP and HTTP/1.1 WebSocket events with independently bounded body capture.
- Consumer-owned certificate-authority generation, export, restoration, and validation.
- Secure defaults for loopback binding, upstream certificate verification, internal egress denial, and metadata-only capture.
- Deterministic lifecycle behavior for package-owned and consumer-owned SwiftNIO event-loop groups.
- Bounded protocol parsing, certificate caching, capture retention, and streaming backpressure.
- Consumer integration guides, DocC coverage, security reporting, support guidance, and release automation.

### Security

- Resolved request-smuggling ambiguity across HTTP/1.1 framing and HTTP/2 pseudo-header conversion.
- Enforced egress policy on resolved candidates and the connected peer to resist DNS and connection-race bypasses.
- Rejected unusable restored CA material, invalid WebSocket wire lengths, malformed ClientHello input, and oversized protocol metadata.
- Ensured proxy shutdown closes and awaits accepted, upstream, and in-flight connections.
