# swift-mitm documentation

Use `SwiftMITM` for both TCP and QUIC. Add `SwiftMITMInspection` to decode messages from TCP traffic.

## Start here

| Task | Guide |
|---|---|
| Try a capture with temporary certificates and an HTTPS server | [Local lab](LocalLab.md) |
| Add gRPC and WebSocket traffic to the lab | [Lab messages](LabMessages.md) |
| Print capture events as JSON Lines with your own CA | [FirstCapture](../Examples/FirstCapture/README.md) |
| Install the package and choose a TCP listener | [Getting started](../Sources/SwiftMITM.docc/GettingStarted.md) |
| Upgrade an existing app | [Migration](../Sources/SwiftMITM.docc/Migration.md) |

## Capture and inspect traffic

| Task | Guide |
|---|---|
| Match TCP events, count bytes and handle failures | [Capture events](../Sources/SwiftMITM.docc/CaptureEvents.md) |
| Capture HTTP/3 for one origin on macOS 27 or later | [HTTP/3](../Sources/SwiftMITM.docc/HTTP3.md) |
| Configure HTTP/3 capacity and diagnose refusals | [HTTP/3 limits](../Sources/SwiftMITM.docc/HTTP3Limits.md) |
| Read SSE, gRPC and WebSocket messages | [Inspection](Inspection.md) |
| Connect the inspector and load protobuf descriptors | [Embedding](Embedding.md) |
| Pause and edit a request, replay a GET or export HAR | [Active debugging](ActiveDebugging.md) |

## Operate the proxy

- [Create and restore a certificate authority](../Sources/SwiftMITM.docc/CertificateAuthorityAndTrust.md)
- [Manage TCP event loops and shutdown](../Sources/SwiftMITM.docc/LifecycleAndConcurrency.md)
- [Review trust boundaries and app responsibilities](../Sources/SwiftMITM.docc/SecurityModel.md)
- [Look up public types in the module index](../Sources/SwiftMITM.docc/SwiftMITM.md)
