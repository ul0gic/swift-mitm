# Capture HTTP/3 traffic for one origin

Use ``HTTP3ProxyServer`` in the `SwiftMITM` module on macOS 27 or later. This experimental listener uses QUIC over UDP. The standard ``ProxyServer`` handles TCP only.

> Important: Use the listener only in an isolated lab with a client and origin you control. The listener cannot reject a mismatched server name before TLS key agreement. It verifies the origin certificate and checks the authority on each request.

## Configure the route

1. Create an ``HTTP3FixedRoute``. For the HTTPS authority, include the host and port. For the UDP destination, supply a numeric IP address and port in ``CapturedNetworkEndpoint``.
2. Pass the route to ``HTTP3Configuration``. The default egress policy denies connections to internal addresses.
3. If the origin uses a private CA, set `upstreamTrust` to `customPEM` with the trusted certificates. These certificates replace the system roots for this listener.
4. Add the public certificate of your interception CA to a dedicated trust store on the test client. Keep the private key on the proxy host.
5. Create the server with the configuration, your ``CertificateAuthority`` and an event callback.
6. Call `start()` and wait for the server to return the loopback port.
7. Direct the client's QUIC traffic to that port. Keep the configured HTTPS authority in the request.

The listener handles only the traffic you direct to it. It does not retry requests over TCP or support CONNECT tunnels or datagram relay.

## Read the events

Group ``HTTP3Event`` values by exchange ID. The listener preserves field order, duplicate names and raw values. Headers and body data can contain sensitive information.

The listener captures no body bytes by default. Set `captureBodyLimit` to keep the first bytes of each request and response. The optional `onBody` callback receives each full chunk before this limit applies. Use the borrowed bytes only during the call. Return promptly so the listener can continue forwarding data.

Each completed request or response produces one `end` event. If the origin stops an upload early, the listener reports `requestStopped` with the number of request bytes it observed. The response can still finish normally. For example, a complete 403 response produces its own `end` event.

A cancellation or exchange error produces `streamFailure`. A connection error can affect several exchanges. HTTP controls, semantic inspection, replay and HAR export do not process HTTP/3 events.

## Check resource use

Each exchange reserves one stream slot and 64 KiB for both directions combined. That allowance includes up to 16 KiB of request data while the listener waits for the origin stream. Eight exchanges reserve 512 KiB.

The listener and any shared admission controller each count the reservation. The `usage` property reports local reservations. It does not measure all memory that the QUIC transport holds.

## Stop the listener

Call `stop()` to refuse new requests and let active exchanges finish. Concurrent calls share a two-second deadline. If you cancel a call, cleanup continues.

If `stop()` throws `shutdownTimedOut`, call it again to wait for cleanup. A successful call returns zero local usage. To listen again, create a new server.
