# ``SwiftMITM``

Capture HTTP traffic in a macOS app with a TCP or QUIC listener.

## Overview

Use ``ProxyServer`` for HTTP/1.1 and HTTP/2. It accepts HTTP `CONNECT` by default. See <doc:GettingStarted> for other TCP modes.

On macOS 27 or later, use ``HTTP3ProxyServer`` for one HTTPS origin over QUIC. This experimental listener has its own event stream. See <doc:HTTP3>.

> Important: Inspect only traffic you own or have permission to test. Protect CA private keys and captures. Your app manages trust, routing, listener access and storage.

## Topics

### Integration

- <doc:GettingStarted>
- <doc:Migration>
- <doc:CertificateAuthorityAndTrust>
- <doc:CaptureEvents>
- <doc:LifecycleAndConcurrency>
- <doc:SecurityModel>

### HTTP/3 over QUIC

- <doc:HTTP3>
- <doc:HTTP3Limits>
- ``HTTP3ProxyServer``
- ``HTTP3FixedRoute``
- ``HTTP3Configuration``
- ``HTTP3TrustRoots``
- ``HTTP3Event``
- ``HTTP3Field``
- ``HTTP3ProxyError``

### TCP proxy

- ``ProxyServer``
- ``ProxyServer/UpstreamPolicy``
- ``ProxyIngress``
- ``HTTP2PriorKnowledgeIngress``
- ``HTTP1CorrelationPolicy``
- ``ProxyInterceptionPolicy``
- ``TrustedPeerPolicy``
- ``TrustedProxyV2Ingress``
- ``ProxyTimeoutPolicy``
- ``ProxyServerError``
- ``EgressPolicy``

### Certificate authority

- ``CertificateAuthority``
- ``GeneratedAuthority``
- ``CertificateAuthorityRestorationError``

### Capture

- ``CaptureEventSink``
- ``CaptureEvent``
- ``CapturedRequestHead``
- ``CapturedResponseHead``
- ``CapturedTarget``
- ``CapturedNetworkEndpoint``
- ``CapturedIngressProvenance``
- ``CapturedOpaqueFlow``
- ``OpaqueFlowDirection``
- ``OpaqueFlowCloseReason``
- ``CapturedConnectionFailure``
- ``CapturedConnectionFailureReason``
- ``ConnectionFailureStage``
- ``ConnectionFailureCode``
- ``OpaqueForwardingReason``
- ``CapturedWebSocketFrame``
- ``HTTPHeaderField``
- ``HTTPProtocolVersion``
- ``WebSocketDirection``
- ``WebSocketOpcode``

### HTTP controls

- ``HTTPControlRuntime``
- ``HTTPControlConfiguration``
- ``HTTPRule``
- ``HTTPControlDecision``
- ``BreakpointHandle``
- ``HTTPControlEventSink``

### Replay and export

- ``ReplayRequest``
- ``ReplayResult``
- ``ReplayResponseSink``
- ``HARExporter``
- ``HARExchange``
- ``HARExportConfiguration``
- ``HAROutputWriter``

### Shared resources

- ``ResourceAdmissionController``
- ``ResourceAdmissionConfiguration``
- ``HTTP1ReusePolicy``
