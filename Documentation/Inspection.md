# Inspect HTTP streams

Use `InterceptionLab` to inspect messages over TCP. The example connects `HTTPInspector` to `ProxyServer`. It prints event IDs, direction, representation, sequence and payload sizes. The console limits method and authority to 256 characters each. It omits header values, bodies, protobuf field values and WebSocket content.

## Start the observer

Use the [local lab](LocalLab.md) for temporary certificates and peers. Otherwise, use your own HTTPS origin.

Start an HTTPS origin you control at `localhost:9443` that serves `text/event-stream` at `/events`. The commands assume your P-256 interception CA certificate and matching key are in `$HOME/.swiftmitm/`, alongside the origin's CA certificate, `origin-ca.pem`. Start the proxy from `Examples/InterceptionLab`. The `--allow-internal` flag permits access to other internal services too. Use it only in an isolated lab.

```sh
swift run InterceptionLab serve "$HOME/.swiftmitm/ca-cert.pem" "$HOME/.swiftmitm/ca-key.pem" \
  --allow-internal --origin-ca "$HOME/.swiftmitm/origin-ca.pem"
```

Wait for `listening http://127.0.0.1:8080`. The proxy adds the origin CA to its own trust roots. From a second terminal, give curl the interception CA and request the stream.

```sh
curl --noproxy '' --no-buffer --proxy http://127.0.0.1:8080 --cacert "$HOME/.swiftmitm/ca-cert.pem" https://localhost:9443/events
```

The console labels traffic before control edits as `original`. On the controlled path, `effective` describes the forwarded or synthesized exchange. Even an unchanged request can appear twice.

For SSE, `decodedRange` ends after the CR or LF that dispatches the event. If LF follows CR, the next record starts after LF. For uncompressed data, `wireRange` equals `decodedRange`. For compressed data, it covers the input prefix consumed by the outer decoder at dispatch.

## Check the transcript

Use the [optional gRPC and WebSocket peers](LabMessages.md) to try the other message types. Check for these records before pressing Control-C.

- SSE emits incremental `sse` events with sequence numbers.
- gRPC and gRPC-Web emit `grpc event`. The console has no protobuf descriptors. Expect a `diagnostic` when decoding requires a schema.
- WebSocket emits `webSocket event` for frames and lifecycle changes. Look for `webSocketMessage decodedBytes=` for a reassembled message.

A successful response alone does not confirm inspection. A decoder can stop while the proxy continues forwarding.

### Stop the console

Control-C drains queued console output while stdout remains writable. SIGTERM cancels delivery. These actions leave system proxy settings and system trust unchanged.

The console calls `shutdown()` without first draining the inspector. That can discard pending observations. A final `inspectionComplete=true` describes the shutdown report. It cannot confirm that every event arrived. If your app needs complete observations, [drain the inspector before shutdown](Embedding.md#own-failures-and-shutdown).

The console queues up to 256 records and 1 MiB of UTF-8, plus one record in flight. If stdout stalls, the console can stop delivery while the proxy continues forwarding. Treat `deliveryLoss`, `inspectionComplete=false` or a missing `stopped` record after Control-C as incomplete output.

## Feature and compatibility limits

The inspector accepts HTTP/1.1 and HTTP/2 observations from `ProxyServer`. It does not process [HTTP/3 events](../Sources/SwiftMITM.docc/HTTP3.md).

- Content decoding supports gzip, deflate and Brotli. Malformed data or unsupported coding can end an observation.
- gRPC framing supports native gRPC and both text and binary gRPC-Web. Load a descriptor set to decode protobuf fields.
- WebSocket message decoding supports negotiated `permessage-deflate`. Check for diagnostics if negotiation fails.

### Inspection limits

| Resource | Default | Maximum |
|---|---|---|
| Local inspection budget | 64 MiB | 256 MiB |
| Queued data | 4 MiB | 256 MiB |
| Queued items | 1,024 | 65,536 |
| Active bodies | 256 | 1,024 |
| SSE line | 64 KiB | 256 KiB |
| SSE event | 1 MiB | 4 MiB |
| gRPC or WebSocket message | 4 MiB | 16 MiB |

The local budget can stop observation before any individual limit applies. See [Embed semantic inspection](Embedding.md) for schema loading and lifecycle management.

## Share admission accounting

Pass the same `ResourceAdmissionController` to `ProxyServer` and `InspectionMemoryBudget` to share a limit. The console does this explicitly. Supplying a controller to the proxy alone leaves the inspection budget independent.

The shared byte limit defaults to 64 MiB and permits up to 1 GiB. Both the local and shared limits apply. Either can stop observation without changing forwarded traffic. The counters exclude copies your app keeps and native decoder workspace. Measure process memory separately.
