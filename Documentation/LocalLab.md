# Run the local interception lab

Use `InterceptionLab` to inspect two server-sent events, edit a request header and replay a GET. All traffic stays on loopback.

## Before you start

Use macOS 26 or later, Swift tools 6.4, Python 3, curl and OpenSSL 3. Leave TCP port 8080 free. The optional gRPC and WebSocket examples need additional packages.

[Set up the certificates, origin and proxy](LabSetup.md). Return here when the proxy reports `listening`. Use the same shell so the paths and process IDs stay available.

## Observe SSE and the edited request

```sh
curl --fail --max-time 20 --no-buffer --noproxy '' --proxy http://127.0.0.1:8080 \
  --cacert "$LAB_DIR/ca-cert.pem" "https://localhost:$ORIGIN_PORT/events"
curl --fail --max-time 20 --noproxy '' --proxy http://127.0.0.1:8080 \
  --cacert "$LAB_DIR/ca-cert.pem" "https://localhost:$ORIGIN_PORT/debug"
cat "$LAB_DIR/inspection.log"
```

Check the responses and the inspection log.

- The first response contains `data: first` and `data: second`. The second contains `{"X-Lab": "reviewed"}`.
- The transcript shows `paused GET /debug` and four `sse dataBytes=` summaries. Each event appears once for `original` and once for `effective`.

The breakpoint resumes automatically. Wait for the inspection records before you stop the proxy.

## Replay and export HAR

The command overwrites `$LAB_DIR/replay.har`. The query value is synthetic.

```sh
"$LAB_BIN" replay "$LAB_DIR/ca-cert.pem" "$LAB_DIR/ca-key.pem" \
  "https://localhost:$ORIGIN_PORT/resource?token=lab-demo-token" "$LAB_DIR/replay.har" \
  --allow-internal --origin-ca "$LAB_DIR/origin-cert.pem"
python3 -m json.tool "$LAB_DIR/replay.har"
```

Look for `replay status=200` and `HAR 1.2 written`. Check the single exchange in the HAR.

- Timings are present. The response MIME type is `application/json`.
- The export omits bodies. The response has no `content.text` field.
- The `token` value in `queryString` is `[REDACTED]`. The URL does not contain `lab-demo-token`.

Review exports before sharing. The built-in rules cannot identify every app-specific secret. See [export requirements](ActiveDebugging.md#replay-and-redacted-har-export).

## Observe native gRPC and WebSocket messages

Before stopping the proxy, run the [gRPC health check and fragmented WebSocket echo](LabMessages.md) in this shell. These optional examples reuse the lab credentials and require HTTP/2 support in curl and additional Python packages. The peers stop when the command exits. Include their inspection records in the final transcript check.

## Stop and clean up

Check that `LAB_DIR` still names the temporary directory. If you interrupted setup, stop only the processes you started. Remove the temporary keys when you finish.

```sh
kill -INT "$PROXY_PID"
wait "$PROXY_PID"
cat "$LAB_DIR/inspection.log"
kill -TERM "$ORIGIN_PID"
wait "$ORIGIN_PID" || test "$?" -eq 143
rm -r "$LAB_DIR"
```

Look for `inspectionComplete=true` and `stopped`. Check the expected event counts too. The inspector can discard pending work at shutdown. Treat missing events, `deliveryLoss`, `inspectionComplete=false` or connection failures as an incomplete run.

## Other protocols

For gRPC-Web, supply a TLS service and client you control, configure the explicit CONNECT proxy and client CA trust, and pass the origin's trust root through `--origin-ca`. Descriptor-backed protobuf field decoding requires an embedding application that loads a schema. See [Embedding](Embedding.md).
