# Capture Events

Use ``CaptureEvent`` for TCP traffic. See <doc:HTTP3> for QUIC events and <doc:Migration> for changes to exhaustive switches.

## Event model

``CaptureEvent`` uses request IDs for HTTP correlation, connection IDs for WebSocket correlation, and flow IDs for opaque TCP correlation.

| Traffic stage | Events |
| --- | --- |
| Request | `requestHead`, zero or more `requestBodyChunk`, optional `requestTrailers`, then `requestEnd` |
| Response | Zero or more informational `responseHead`, one final `responseHead`, zero or more `responseBodyChunk`, optional `responseTrailers`, then `responseEnd` |
| Stream failure | One `streamError` carrying the affected request ID and a non-payload diagnostic message |
| WebSocket | `webSocketOpen`, zero or more `webSocketFrame`, then one `webSocketClose` |
| Opaque TCP | `opaqueOpen`, zero or more `opaqueData` in each direction, one `opaqueDirectionEnd` per cleanly ended direction, then `opaqueClose` |
| Connection failure | `connectionFailure` for setup failures or a connection-level resource limit during HTTP/1 capture |

Events stay in order within each HTTP stream, WebSocket connection or opaque flow. Independent connections and HTTP/2 streams can call the same ``CaptureEventSink`` concurrently.

## Read target metadata

``CapturedRequestHead/target`` is optional. When the proxy knows the target, read these fields on ``CapturedTarget``.

- `destination` gives the connected peer address and port when available, otherwise the target host and port.
- `logicalAuthority` identifies the authority associated with the connection.
- `tlsServerName` gives the selected TLS name from inspected SNI or the target's DNS name. An IP literal alone supplies no DNS name.
- `ingressProvenance` identifies explicit `CONNECT`, explicit HTTP forwarding, prior-knowledge HTTP/2, or trusted PROXY v2.
- `originalClient` gives the PROXY v2 source endpoint when trusted transparent ingress supplied it.

In transparent mode, the physical destination determines the route. SNI selects the TLS identity.

The native HTTP/1 codec preserves permitted header and trailer value bytes when it forwards explicit HTTP requests and responses. It can change whitespace and wire formatting. Raw interception forwards the original HTTP bytes.

## Interpret retained bytes and counts

Compare `byteCount` with the number of bytes in `bytes`. The first counts the observed payload. The second shows how much the proxy kept. The proxy forwards the full payload regardless of capture limits.

| Payload | Limit | What a zero limit means for a nonempty payload |
|---|---|---|
| HTTP/1 or HTTP/2 body | `captureBodyLimit` per direction | No body bytes. Omitting bytes at zero does not set `truncated`. |
| WebSocket frame | `captureBodyLimit` per frame | No frame bytes. The frame reports truncation. |
| Opaque TCP data | `opaqueCaptureByteLimit` per direction | No data bytes. The direction reports truncation at its end. |

Both limits default to zero. For a positive limit, the proxy keeps a prefix. To check whether you have a complete HTTP body, compare the total retained and observed counts for that direction. Check the terminal event too.

Each `opaqueDirectionEnd` gives the full observed count. A clean flow closes once both directions end. A transport failure produces one `opaqueError` and no later end or close. Cancellation produces one `opaqueClose` with `.cancelled`.

## Handle setup failures

``CapturedConnectionFailure`` includes an ID, timestamp, typed reason and any known target. Use the optional ``ConnectionFailureStage`` to locate the failure and ``ConnectionFailureCode`` to classify it. These events omit payloads and platform error strings.

If an HTTP/1 connection exceeds an admission limit, it can report `connectionFailure` with stage `.capture` and code `.resourceLimit`. Track unfinished HTTP exchanges by their request IDs.

``CapturedOpaqueFlow/reason`` distinguishes `.policySelected` pass-through from `.classificationFallback`. The initializer defaults to `.unspecified` for consumer-constructed values. Pass-through forwards application bytes unchanged. TLS remains end-to-end, while a plaintext protocol can expose plaintext in `opaqueData` when opaque payload retention is enabled.

## Correlate HTTP/1 exchanges

`HTTP1CorrelationPolicy` bounds pending exchange count and retained method bytes per connection. The defaults are 128 exchanges and 65,536 method bytes. The valid ranges are 1–1,024 exchanges and 1–1,048,576 bytes. Exceeding either limit closes the affected connection and fails outstanding unfinished captures.

## Interpret streaming protocols

To decode SSE, protobuf, gRPC and gRPC-Web, link `SwiftMITMInspection`. Its `InspectionEventSink` receives decoded observations. Body capture limits do not shorten the input to inspection. Timestamps taken by your sink measure delivery time.

## WebSocket over HTTP/2

The proxy advertises extended CONNECT only when the origin enables it. For RFC 8441, the client must send `:method = CONNECT`, `:protocol = websocket`, `:scheme`, `:authority` and `:path`. The origin must return a final 2xx response and leave the stream open.

Match the request head's `id` to the WebSocket `connectionID`. A rejected handshake produces only HTTP events. A stream reset ends only its own WebSocket. A connection loss can affect every stream.

## Respect synchronous delivery

``CaptureEventSink/receive(_:)`` runs on the event loop. Blocking it can delay unrelated channels on that loop. The proxy does not queue events for your sink.

For asynchronous storage, limit both queued events and retained bytes. Report overflow and decide how to handle pending work at shutdown. Keep credentials, headers and payloads out of loss reports.
