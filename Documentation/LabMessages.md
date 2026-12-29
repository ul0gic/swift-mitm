# Inspect a gRPC health check and a fragmented WebSocket echo

Keep the [local lab](LocalLab.md) running. In the same shell, use Python 3.13 and curl with HTTP/2 support.

Install the peer packages in the temporary lab directory. Both servers bind to ephemeral loopback ports and present the lab origin certificate. Both clients use the proxy at `127.0.0.1:8080` and trust the lab CA.

```sh
python3 -m venv "$LAB_DIR/peers"
"$LAB_DIR/peers/bin/python" -m pip install --no-cache-dir \
  'grpclib[protobuf]==0.4.8' 'protobuf==6.33.1' 'h2==4.3.0' 'websockets==13.1'
```

Run both peers in one foreground process. The five zero bytes sent to the standard gRPC health service encode an uncompressed, empty `HealthCheckRequest`. The WebSocket client sends one text message in fragments and reads back the complete echo. Neither path matches the lab's `/debug` breakpoint.

```sh
"$LAB_DIR/peers/bin/python" - "$LAB_DIR" <<'PY'
import asyncio, http.client, pathlib, socket, ssl, subprocess, sys
from grpclib.health.service import Health
from grpclib.server import Server
from websockets.asyncio.server import serve
from websockets.sync.client import connect

root = pathlib.Path(sys.argv[1])
ca = root / "ca-cert.pem"

def origin(protocol):
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(root / "origin-cert.pem", root / "origin-key.pem")
    tls.set_alpn_protocols([protocol])
    return tls

def health(port):
    body = root / "health.bin"
    subprocess.run([
        "curl", "-q", "--http2", "--fail", "--max-time", "20", "--noproxy", "",
        "--proxy", "http://127.0.0.1:8080", "--cacert", ca,
        "--header", "content-type: application/grpc", "--header", "te: trailers",
        "--data-binary", "@-", "--dump-header", "-", "--max-filesize", "7", "--output", body,
        f"https://localhost:{port}/grpc.health.v1.Health/Check"
    ], input=bytes(5), check=True)
    print("health", body.read_bytes().hex())

async def echo(ws):
    await ws.send(await asyncio.wait_for(ws.recv(), timeout=10))

def fragmented(port):
    tls = ssl.create_default_context(cafile=ca)
    tls.set_alpn_protocols(["http/1.1"])
    tunnel = http.client.HTTPConnection("127.0.0.1", 8080, timeout=10)
    tunnel.set_tunnel("localhost", port)
    try:
        tunnel.connect()
        with connect(f"wss://localhost:{port}/echo", sock=tunnel.sock,
                     ssl=tls, compression=None) as ws:
            ws.send(["hel", "lo"])
            print("echo", ws.recv(timeout=10))
    finally:
        tunnel.close()

async def main():
    rpc = Server([Health()])
    listener = socket.create_server(("127.0.0.1", 0))
    await rpc.start(sock=listener, ssl=origin("h2"))
    async with rpc:
        await asyncio.to_thread(health, listener.getsockname()[1])
    listener = socket.create_server(("127.0.0.1", 0))
    async with serve(echo, sock=listener, ssl=origin("http/1.1"), compression=None):
        await asyncio.to_thread(fragmented, listener.getsockname()[1])

asyncio.run(main())
PY
cat "$LAB_DIR/inspection.log"
```

| Exchange | Client output | Proxy transcript after drain |
|---|---|---|
| Native gRPC | `HTTP/2 200`, trailer `grpc-status: 0` and `health 00000000020801` (SERVING) | Request and response inspection lines ending in `grpc event` |
| WebSocket | `echo hello` | `webSocket event` and `webSocketMessage decodedBytes=5` for the reassembled message and its echo |

The lab has no protobuf schema, so expect a `diagnostic` after each gRPC message in each representation. The console reports framing and status events without decoding protobuf fields.

The proxy retires its initial HTTP/1.1 origin connection before forwarding the upgrade on a fresh connection. The WebSocket server may log an opening handshake failure on that first connection. Require both the echo and the inspection records. Return to [stop and clean up](LocalLab.md#stop-and-clean-up) to drain the transcript and remove the temporary environment, response and keys.
