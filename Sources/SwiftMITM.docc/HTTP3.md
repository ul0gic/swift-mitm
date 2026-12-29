# Capture HTTP/3 traffic for one origin

Use ``HTTP3ProxyServer`` in the `SwiftMITM` module on macOS 27 or later. This experimental listener uses QUIC over UDP. The standard ``ProxyServer`` handles TCP only.

> Important: Use the listener only in an isolated lab with a client and origin you control. If the client supplies a server name, the listener rejects a mismatch before TLS key agreement. A client can omit the name. The listener verifies the origin certificate and checks the authority on each request.

## Configure the route

1. Create an ``HTTP3FixedRoute``. For the HTTPS authority, include the host and port. For the UDP destination, supply a numeric IP address and port in ``CapturedNetworkEndpoint``.
2. Pass the route to ``HTTP3Configuration``. The default egress policy denies connections to internal addresses.
3. If the origin uses a private CA, set `upstreamTrust` to `customPEM` with the trusted certificates. These certificates replace the system roots for this listener.
4. Add the public certificate of your interception CA to a dedicated trust store on the test client. Keep the private key on the proxy host.
5. Create the server with the configuration, your ``CertificateAuthority`` and an event callback.
6. Call `start()` and wait for the server to return the loopback port.
7. Direct the client's QUIC traffic to that port. Keep the configured HTTPS authority in the request.

The listener handles only the traffic you direct to it. It does not retry requests over TCP or support CONNECT tunnels or datagram relay.

Check the negotiated protocol on the client. Some browsers use TCP when the certificate chains to a private root, even if the client trusts that root. A successful page load alone does not confirm HTTP/3.

## Read the events

Group ``HTTP3Event`` values by exchange ID. The listener preserves field order, duplicate names and raw values. Headers and body data can contain sensitive information.

By default, each `body` event reports a byte count and contains no body bytes. Set `captureBodyLimit` to include a prefix of each request and response. The limit applies separately to each direction. It does not shorten the body sent to the peer.

Use `onBody` to inspect every byte as it arrives, even when `captureBodyLimit` is zero. The callback borrows the full chunk for the duration of the call. Return promptly so forwarding can continue. Your application owns any copies it keeps and decides how long to store them.

Each completed request or response produces one `end` event. If the origin stops an upload early, the listener reports `requestStopped` with the number of request bytes it observed. The response can still finish normally. For example, a complete 403 response produces its own `end` event.

A cancellation or exchange error produces `streamFailure`. A connection error can affect several exchanges. An idle connection can time out without a failure event. HTTP controls, semantic inspection, replay and HAR export do not process HTTP/3 events.

## Check resource use

Each QUIC connection reserves 256 KiB. Each exchange reserves one stream slot and 192 KiB. This includes 64 KiB for forwarding and 64 KiB for output in each direction. Eight exchanges on one client connection and one origin connection reserve 2 MiB.

Set `maximumRetainedBytes` to control how much work the listener admits. The default is 64 MiB. You can raise it to 256 MiB. A shared admission controller can refuse work sooner. The listener and controller count the same reservation, so do not add their totals.

Use `usage` to check local reservations. A closed connection can still hold a reservation while QUIC releases its buffers.

Measure process memory separately. QUIC buffers, temporary allocations and any capture history your application keeps also affect memory use.

## Stop the listener

Call `stop()` to refuse new requests and let active exchanges finish. Concurrent calls share a two-second deadline. If you cancel a call, cleanup continues.

If `stop()` throws `shutdownTimedOut`, call it again to wait for cleanup. A successful call returns zero local usage. To listen again, create a new server.
