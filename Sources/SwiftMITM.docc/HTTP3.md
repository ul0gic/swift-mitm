# Capture HTTP/3 traffic for one origin

Use ``HTTP3ProxyServer`` on macOS 27 or later. It listens for QUIC over UDP. The TCP listener, ``ProxyServer``, cannot receive this traffic.

> Important: Use this experimental listener only in an isolated lab with a client and origin you control. Keep the CA private key on the proxy host.

## Configure the route

The HTTPS authority identifies the origin. The UDP destination tells the listener where to send packets. The loopback port tells the client where to send them. These ports can differ.

1. Create an ``HTTP3FixedRoute`` with the HTTPS host and port. Supply a numeric destination IP address and port in ``CapturedNetworkEndpoint``.
2. Pass the route to ``HTTP3Configuration``. The default egress policy denies internal destinations.
3. If your origin uses a private CA, supply its trusted certificates in `upstreamTrust`. The `customPEM` option replaces the system roots for this listener.
4. Add only the public interception CA certificate to the test client's dedicated trust store.
5. Create the server with the configuration, your ``CertificateAuthority`` and an `onEvent` callback.
6. Await `start()`. By default, it binds to `127.0.0.1` and returns an available UDP port.
7. Direct the client's QUIC traffic to that port. Keep the configured HTTPS authority in the request.

If the client supplies a server name, the listener rejects a mismatch before TLS key agreement. The client can omit the name. The listener still verifies the origin certificate and checks the authority on every request.

## Confirm the client used HTTP/3

Check that the client negotiated `h3` and that your callback received a `requestHead` for the route. Some browsers use TCP with a private root, even when they trust it. A successful page load alone does not confirm HTTP/3.

The listener does not retry over TCP. It does not support CONNECT tunnels, datagram relay, HTTP controls, semantic inspection, replay or HAR export.

## Match events to an exchange

Use the `id` from `requestHead` to group ``HTTP3Event`` values. Body, trailer and completion events carry the same value in ``HTTPBodyObservation/requestID``. Use `direction` to separate the upload from the response.

| Event | What to record |
|---|---|
| `requestHead`, `responseHead`, `trailers` | Preserve field order, duplicate names and raw value bytes. Informational responses can precede the final response. |
| `body` | `byteCount` gives the full chunk size. `bytes` contains only the retained part. |
| `end` | One direction completed. Record its total count and whether capture omitted bytes. |
| `requestStopped` | The origin stopped an unfinished upload. Keep reading the response. A complete 403 still has its own `end`. |
| `streamFailure` | The exchange failed or was cancelled. |
| `connectionFailure` | This ID belongs to a connection failure. Do not treat it as a request ID. Several exchanges can be affected. |

An idle connection can time out without a failure event.

## Choose which bytes to keep

By default, body events contain counts and no payload. Set `captureBodyLimit` to retain a prefix in each direction. For a nonempty body, a zero limit produces `truncated == true` at completion. Forwarding still uses the full body.

Use `onBody` to inspect every chunk before the prefix limit applies. The callback borrows the bytes for the duration of the call. Return promptly so forwarding can continue. Your app owns any copies it keeps.

See <doc:HTTP3Limits> for capacity, field sizes and refusal errors.

## Stop the listener

Await `stop()` to refuse new work and let active exchanges finish. Concurrent callers share a two-second deadline. Cancelling a caller leaves cleanup running.

If `stop()` throws `shutdownTimedOut`, keep the server and retry later. An immediate retry throws again while cleanup continues. A successful call returns zero local usage. Create a new server to listen again after a stop or a failed start.
