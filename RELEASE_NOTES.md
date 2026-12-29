# SwiftMITM 0.2.6

## Fixed

- Keep intercepted TLS connections open when trusted PROXY v2 ingress hands HTTP/1.1 traffic to the proxy with HTTP controls enabled.
- Apply the shared stream limit to cleartext HTTP/1.1 requests on trusted PROXY v2 ingress.
- Stop processing queued HTTP/1.1 requests if the final write of a replacement response fails.
- Use the response Content-Type in HAR exports when the capture omits the body.
- Preserve WebSocket close reasons that fit the capture limit. Omit incomplete reasons.

## Changed

- Use a circular buffer for the inspection queue so removing an event leaves the remaining entries in place.
- Update the package and FirstCapture lockfiles to SwiftNIO 2.106.1, SwiftNIO SSL 2.39.1, SwiftNIO HTTP/2 1.47.0 and Swift Certificates 1.23.1.
- Require SwiftProtobuf 1.44.0 for descriptor-backed inspection.
