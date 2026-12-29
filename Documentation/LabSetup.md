# Set up the local lab

Follow the [lab requirements](LocalLab.md) first. Use one terminal at the repository root. Keep it open for the whole session.

The test client trusts the public interception CA certificate. The proxy separately trusts the HTTPS origin certificate. These commands leave system trust and proxy settings unchanged.

## Generate temporary credentials and build

```sh
LAB_DIR="$(mktemp -d "${TMPDIR:-/tmp}/swiftmitm-lab.XXXXXX")"
umask 077
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$LAB_DIR/ca-key.pem"
openssl req -new -x509 -key "$LAB_DIR/ca-key.pem" -out "$LAB_DIR/ca-cert.pem" \
  -days 1 -subj '/CN=SwiftMITM local lab' \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign'
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$LAB_DIR/origin-key.pem"
openssl req -new -x509 -key "$LAB_DIR/origin-key.pem" -out "$LAB_DIR/origin-cert.pem" \
  -days 1 -subj '/CN=localhost' \
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,digitalSignature,keyCertSign,cRLSign' \
  -addext 'extendedKeyUsage=serverAuth'
swift build --package-path Examples/InterceptionLab -c release
LAB_BIN="$(swift build --package-path Examples/InterceptionLab -c release --show-bin-path)/InterceptionLab"
```

Check that the build succeeds before you continue. The keys stay in the temporary directory. Only this lab process trusts the self-signed origin certificate.

## Start an HTTPS origin

Start the Python server on an available loopback port. It serves two events, echoes a header and returns a JSON response for replay.

```sh
cat > "$LAB_DIR/origin.py" <<'PY_ORIGIN'
import http.server
import json
import pathlib
import ssl
import sys
import time
import urllib.parse

root = pathlib.Path(sys.argv[1])

class Origin(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        path = urllib.parse.urlsplit(self.path).path
        if path == "/events":
            parts = [b"data: first\n\n", b"data: second\n\n"]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(sum(map(len, parts))))
            self.end_headers()
            for part in parts:
                self.wfile.write(part)
                self.wfile.flush()
                time.sleep(0.2)
            return
        if path == "/debug":
            body = json.dumps({"X-Lab": self.headers.get("X-Lab")}).encode()
        elif path == "/resource":
            body = b'{"message":"replayed"}'
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass

server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(root / "origin-cert.pem", root / "origin-key.pem")
server.socket = context.wrap_socket(server.socket, server_side=True)
(root / "port").write_text(str(server.server_port))
server.serve_forever()
PY_ORIGIN
python3 "$LAB_DIR/origin.py" "$LAB_DIR" >"$LAB_DIR/origin.log" 2>&1 &
ORIGIN_PID=$!
python3 - "$LAB_DIR/port" <<'PY_READY'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
for _ in range(100):
    if path.exists() and path.read_text().isdigit():
        break
    time.sleep(0.1)
else:
    raise SystemExit("Origin did not become ready; inspect origin.log")
PY_READY
```

If the server fails to start, check `$LAB_DIR/origin.log`. Continue only when `$LAB_DIR/port` contains a port number.

## Start the proxy

`--allow-internal` lets the proxy reach internal destinations, including services other than the test origin. Use it only in this isolated lab. The proxy listens on loopback.

```sh
ORIGIN_PORT="$(cat "$LAB_DIR/port")"
"$LAB_BIN" serve "$LAB_DIR/ca-cert.pem" "$LAB_DIR/ca-key.pem" \
  --allow-internal --origin-ca "$LAB_DIR/origin-cert.pem" --edit-header X-Lab=reviewed \
  >"$LAB_DIR/inspection.log" 2>"$LAB_DIR/inspection.err" &
PROXY_PID=$!
python3 - "$LAB_DIR/inspection.log" <<'PY_READY'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
for _ in range(100):
    if path.exists() and "listening http://127.0.0.1:8080" in path.read_text():
        break
    time.sleep(0.1)
else:
    raise SystemExit("Proxy did not become ready; inspect inspection.err")
PY_READY
```

Check for `listening http://127.0.0.1:8080` in `$LAB_DIR/inspection.log`. If startup fails, check `$LAB_DIR/inspection.err` before sending traffic.

Continue with [the first two requests](LocalLab.md#observe-sse-and-the-edited-request) in the same shell. If you stop here, [stop the processes and remove the keys](LocalLab.md#stop-and-clean-up).
