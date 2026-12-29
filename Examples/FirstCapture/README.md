# FirstCapture

Print HTTP and HTTPS capture events as JSON Lines on macOS 26 or later. Use Swift tools 6.4. FirstCapture uses TCP. For QUIC, see [HTTP/3](../../Sources/SwiftMITM.docc/HTTP3.md).

If you need temporary credentials and a local HTTPS server, start with the [local lab](../../Documentation/LocalLab.md).

## Start

Place the matching P-256 interception CA certificate and private key in `$HOME/.swiftmitm/ca-cert.pem` and `$HOME/.swiftmitm/ca-key.pem`. Run the following command from `Examples/FirstCapture`.

```sh
swift run FirstCapture --ca-cert "$HOME/.swiftmitm/ca-cert.pem" --ca-key "$HOME/.swiftmitm/ca-key.pem" --port 8080
```

Look for `{"type":"listening","port":8080}` on stdout. Key order can vary. The listener binds only to `127.0.0.1`. Use `--port 0` to select an available port. Substitute the reported port in the requests below.

The example leaves system proxy settings and trust unchanged. It reports errors on stderr. Invalid arguments return exit status 2. Other startup and shutdown failures return 1.

Press Control-C to stop. Check for `{"type":"stopped"}` before treating the transcript as complete. A zero exit status alone cannot establish complete delivery.

## Capture HTTP and HTTPS

Send these requests from another terminal. They require network access to example.com.

```sh
curl --noproxy '' --proxy http://127.0.0.1:8080 http://example.com/
curl --noproxy '' --proxy http://127.0.0.1:8080 --cacert "$HOME/.swiftmitm/ca-cert.pem" https://example.com/
```

`--cacert` applies to this curl invocation. The proxy verifies the origin separately with system roots. Expect `requestHead`, `responseHead`, body-chunk metadata, and `requestEnd`/`responseEnd` records sharing an `id`. A `streamError` terminates an unfinished capture. A `connectionFailure` includes stable reason and available stage/code metadata. CONNECT acceptance alone does not establish upstream TLS success.

The example omits headers, paths, free-form errors and WebSocket close text. It limits the method and authority to 256 characters each. Compare `byteCount` with `retainedBytes` to check how much data you kept.

The default omits payloads. To print them in base64, restart with `--capture-bytes 65536`. Treat this output as sensitive. For message decoding, see [Inspection](../../Documentation/Inspection.md).

## Stream events

For SSE, start an HTTPS origin you control at `localhost:9443` with an `/events` endpoint that flushes events. Put its CA certificate in `$HOME/.swiftmitm/origin-ca.pem`. Stop the first proxy with Control-C and restart it with access to internal destinations and the origin trust root.

```sh
swift run FirstCapture --ca-cert "$HOME/.swiftmitm/ca-cert.pem" --ca-key "$HOME/.swiftmitm/ca-key.pem" \
  --allow-internal --upstream-ca "$HOME/.swiftmitm/origin-ca.pem"
```

After the `listening` record, send the request from the second terminal.

```sh
curl --noproxy '' --no-buffer --proxy http://127.0.0.1:8080 --cacert "$HOME/.swiftmitm/ca-cert.pem" https://localhost:9443/events
```

The client trusts the interception CA. Only the proxy adds the origin CA to its trust roots. Streaming body-chunk records can arrive before `responseEnd`, and byte counts continue after retained payload is exhausted.

## Keep TLS end to end

Restart with `--passthrough example.com:443`. Send an HTTPS request without the interception CA.

```sh
curl --noproxy '' --proxy http://127.0.0.1:8080 https://example.com/
```

The client validates the origin directly using its own trust roots. Expect `opaqueOpen` with `reason:"policySelected"`, opaque byte metadata, and an opaque close or error. The proxy cannot capture decrypted HTTP. Pass-through uses exact host-and-port rules, can be repeated, and does not bypass egress policy. It is never an automatic retry after failed interception. Normalize international DNS names to ASCII A-labels before supplying rules.

## Bounded async handoff

By default, a blocked stdout write can delay forwarding. Add `--async` to move JSON writes to one consumer task. The example encodes each record before queuing it. It does not retain the original events.

The queue holds 256 records and 1 MiB of encoded data, including metadata and base64 payloads. One more record of up to 1 MiB plus a newline can be in flight. Temporary encoding buffers and queue overhead also use memory.

| Condition | Async behavior |
|---|---|
| Queue overflow | Discard queued records, cancel the pending write and stop accepting events. Proxy forwarding continues. |
| Output failure | Report `outputFailed` when possible. Forwarding continues until you stop the proxy. |
| Control-C | Stop the proxy and drain output while stdout is writable. Cancel delivery if a write would block. |
| SIGTERM | Cancel delivery before stopping the proxy. |

On overflow, look for `deliveryLoss` on stderr. The example also tries stdout if it can write a complete record. A stalled or closed pipe can prevent either notice. Treat all active captures as incomplete after delivery loss. The normal `stopped` record is suppressed.

Without `--async`, both signals request a graceful stop. Synchronous writes can block that shutdown.

## Options

| Option | Default | Meaning |
|---|---|---|
| `--ca-cert PATH`, `--ca-key PATH` | Required | Restore the host-owned interception CA. |
| `--port INT` | `8080` | Loopback port, including `0` for automatic selection. |
| `--capture-bytes INT` | `0` | Nonnegative retained payload limit. |
| `--passthrough AUTHORITY` | None | Repeatable exact authority bypass. |
| `--upstream-ca PATH` | None | Repeatable additional origin trust roots in PEM files. |
| `--async` | Off | Queue JSON output for a single consumer. |
| `--allow-internal` | Off | Permit access to internal destinations for this proxy. |
