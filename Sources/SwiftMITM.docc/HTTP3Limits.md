# Configure HTTP/3 limits

Set limits on ``HTTP3Configuration`` before creating the listener. The listener checks its own limits and any shared ``ResourceAdmissionController`` you supply.

## Listener settings

| Setting | Default | Accepted range |
|---|---|---|
| `maximumConnections` | 128 | 1–1,024 client and origin connections combined |
| `maximumPendingHandshakes` | 64 | 1–256, subject to the connection limit |
| `maximumRequestStreamsPerConnection` | 128 | 1–1,024 |
| `handshakeDeadline` | 10 seconds | 1–30 seconds |
| `maximumRetainedBytes` | 64 MiB | 256 KiB–256 MiB |
| `captureBodyLimit` | 0 bytes | 0 through `maximumRetainedBytes`, per direction |

The listener caps total request streams at the smaller of 16,384 and the product of the connection and per-connection stream limits. A pending handshake uses a connection slot.

## Size the byte budget

The listener reserves capacity before it accepts work. Each QUIC connection reserves 256 KiB. Each exchange reserves one stream slot and 192 KiB. That includes 64 KiB for forwarding and 64 KiB for output in each direction.

| Work | Reservations |
|---|---|
| One client connection and one origin connection | 512 KiB |
| The same pair with one exchange | 704 KiB |
| The same pair with eight exchanges | 2 MiB |

The minimum valid byte budget admits one connection. A complete exchange needs at least two connection slots and 704 KiB of available capacity.

Read ``HTTP3ProxyServer/usage`` for local reservations. The shared controller counts the same reservations, so do not add the two totals. A closed connection can still hold a reservation while QUIC releases its buffers.

Measure process memory separately. QUIC buffers, temporary allocations and any capture history your app keeps also use memory.

## Check a refusal

| Error | What to check |
|---|---|
| `invalidRoute` | Include the authority port. Supply a numeric destination address and a port from 1 through 65,535. |
| `invalidConfiguration` | Check the ranges above, the PEM certificates and the bind address. Use a numeric loopback address such as `127.0.0.1` or `::1`. |
| `egressDenied` | Check the origin address against the egress policy. Trusting its certificate does not grant network access. |
| `authorityMismatch` | Compare the request authority with the fixed route. An omitted request port means 443. |
| `resourceLimit` | Check local and shared capacity, then the size of each header or trailer section. |

Each field section has a 32 KiB encoded limit and a 32 KiB decoded limit. The decoded size includes the name and value bytes plus 32 bytes per field. Raising the body capture limit does not change these limits.

See <doc:HTTP3> for event handling and shutdown.
