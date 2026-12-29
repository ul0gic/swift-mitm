# Edit, replay and export HTTP requests

Use `InterceptionLab` to edit a request at a breakpoint or replay a GET. These examples use the TCP proxy. HTTP/3 events do not enter the control or replay APIs.

## Start the proxy with an edit

For temporary certificates and a test origin, follow the [local lab](LocalLab.md). The commands below use your own HTTPS origin.

The example expects an HTTPS origin at `localhost:9443` with a `/debug` endpoint. Put the matching P-256 interception CA certificate and private key in `$HOME/.swiftmitm/` and the origin's CA certificate in `$HOME/.swiftmitm/origin-ca.pem`. Run the commands from `Examples/InterceptionLab`. The `--allow-internal` flag permits connections to other internal services too. Use it only in an isolated lab.

```sh
swift run InterceptionLab serve "$HOME/.swiftmitm/ca-cert.pem" "$HOME/.swiftmitm/ca-key.pem" \
  --allow-internal --origin-ca "$HOME/.swiftmitm/origin-ca.pem" --edit-header X-Lab=reviewed
```

Wait for `listening http://127.0.0.1:8080`. The proxy trusts the origin CA in addition to the system roots. Send a request from a second terminal.

```sh
curl --noproxy '' --proxy http://127.0.0.1:8080 --cacert "$HOME/.swiftmitm/ca-cert.pem" https://localhost:9443/debug
```

The console prints `paused GET /debug` and resumes the request with `X-Lab: reviewed`. Only the exact target `/debug` pauses. A query string prevents the match. Without `--edit-header`, the request resumes unchanged.

Curl trusts the interception CA for this request. The example replaces any existing field with the configured name. If the configuration rejects the edit, it rejects the held request. A disconnect, shutdown, or deadline can also end the hold before the decision is applied.

## Control limits

`HTTPControlLimits` defaults to 256 rules, 256 KiB of configuration data and 16 callback tasks. It allows 1 MiB per control body and 16 MiB of retained control data. `ReplayConfiguration` defaults to eight concurrent attempts and a 1 MiB request body.

The proxy skips controls for the outer CONNECT handshake. An edit, breakpoint or fault that matches an unsupported upgrade handshake fails. Unmatched WebSocket traffic continues normally.

`HTTPFault.resetAfterBytes` counts body bytes after replacement and before HTTP framing. The count excludes headers and trailers. It includes the encoded bytes if the body uses a content coding.

## Configuration lifetime

A control runtime belongs to one active proxy server. A second active server cannot share it. A callback keeps its reservation until it exits, even across a server restart.

When a rule changes, the proxy selects the new rules at these boundaries.

- An HTTP/1 TLS tunnel that started without rules keeps forwarding raw bytes until it closes. Open a new tunnel to apply the rules.
- Controlled HTTP/1 connections and explicit HTTP requests select rules per message.
- HTTP/2 selects rules per new stream.

The response uses the rules selected for its request.

## Replay and redacted HAR export

Use the same credentials and directory as above. Serve `/resource` without content compression. The example needs a known decoded size for HAR export.

**The command overwrites `replay.har`.** Omit the file path to print response metadata only.

```sh
swift run InterceptionLab replay "$HOME/.swiftmitm/ca-cert.pem" "$HOME/.swiftmitm/ca-key.pem" \
  https://localhost:9443/resource replay.har --allow-internal --origin-ca "$HOME/.swiftmitm/origin-ca.pem"
```

Look for the replay status and `HAR 1.2 written`. The sample opens a temporary loopback listener on an available port. It sends one new GET without copied headers or a body. It verifies the origin and does not follow redirects or retry.

`ReplaySource` records a source request ID and the `.original` representation. `ReplayResult` gives the new request its own ID.

### If the request succeeds but export fails

The example checks the result before opening the file. A successful response alone does not confirm an export. An older file can remain at the same path.

- The exporter needs measured send, wait and receive times in milliseconds. Synthetic responses, incomplete uploads or overlapping exchanges can lack those timings.
- Replay reports a decoded size for identity content coding. Chunked transfer is supported. A compressed response such as gzip leaves the decoded size unknown.

The export includes both heads and omits bodies. Review headers and query values before sharing the file. The default rules redact known credential fields but cannot identify every app-specific secret.

## Admission overload

With shared admission enabled, an accepted CONNECT client and its upstream connection each consume a global connection slot. The upstream also consumes a per-destination slot. IPv4 and IPv6 attempts for one upstream dial share that slot until the winner closes or all attempts fail.

When the optional shared stream limit rejects a raw HTTP/1 request, the proxy closes that overloaded connection and reports its unfinished pipelined captures as failed. It cannot reset one raw HTTP/1 exchange independently. Other connections remain active. HTTP/2 can refuse a single stream.
