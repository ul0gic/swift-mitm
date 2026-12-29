# Embed semantic inspection

Link `SwiftMITM` and `SwiftMITMInspection` as shown in the [example manifest](../Examples/InterceptionLab/Package.swift). The inspector receives TCP body bytes before capture limits apply. It decodes messages on a separate worker.

## Wire one session

This example listens on loopback for 30 seconds. It counts request heads and SSE messages.

1. Put the example in an executable target that uses `@main`. Use a filename such as `InspectionDemo.swift`.
2. Pass the matching CA certificate and private key file paths as the first two arguments, in that order.
3. For protobuf fields, pass a binary `google.protobuf.FileDescriptorSet` path as the third argument. Omit it for SSE.
4. When you see `listening=8081`, direct your test client to the proxy. The client must trust the interception CA.

```swift
import Foundation
import Synchronization
import SwiftMITM
import SwiftMITMInspection

final class EventCounts: CaptureEventSink, InspectionEventSink {
    let counts = Mutex((heads: 0, sse: 0))

    func receive(_ event: CaptureEvent) {
        if case .requestHead = event {
            counts.withLock { $0.heads += 1 }
        }
    }

    func receive(_ event: InspectionEvent) {
        if case .sse = event.payload {
            counts.withLock { $0.sse += 1 }
        }
    }
}

enum DemoError: Error { case usage }

@main
struct InspectionDemo {
    static func main() async throws {
        let arguments = CommandLine.arguments
        guard arguments.count == 3 || arguments.count == 4 else {
            throw DemoError.usage
        }
        let certificate = try String(contentsOfFile: arguments[1], encoding: .utf8)
        let key = try String(contentsOfFile: arguments[2], encoding: .utf8)
        let authority = try CertificateAuthority(privateKeyPEM: key, certificatePEM: certificate)
        let admission = ResourceAdmissionController(configuration: try ResourceAdmissionConfiguration())
        let budget = try InspectionMemoryBudget(admission: admission)
        let registry = ProtobufSchemaRegistry(budget: budget, limits: try ProtobufSchemaLimits())
        let schema: ProtobufSchemaSnapshot?
        if arguments.count == 4 {
            let bytes = try Data(contentsOf: URL(fileURLWithPath: arguments[3]))
            schema = try await registry.load(descriptorBytes: Array(bytes))
        } else {
            schema = nil
        }
        let events = EventCounts()
        let inspector = try HTTPInspector(
            configuration: InspectionConfiguration(budget: budget, schema: schema),
            sink: events
        )
        let proxy = ProxyServer(
            certificateAuthority: authority,
            sink: events,
            captureBodyLimit: 0,
            observationSink: inspector,
            admission: admission
        )
        let port = try await proxy.start(port: 8081)
        try FileHandle.standardOutput.write(contentsOf: Data("listening=\(port)\n".utf8))
        do {
            try await Task.sleep(for: .seconds(30))
        } catch {
            _ = await inspector.shutdown()
            try await proxy.stop()
            throw error
        }
        try await proxy.stop()
        let report = await inspector.drain()
        _ = await inspector.shutdown()
        let totals = events.counts.withLock { $0 }
        print("heads=\(totals.heads) sse=\(totals.sse) complete=\(report.drained && !report.observationLossDetected)")
    }
}
```

The example keeps the default egress restrictions and system roots. For the private HTTPS origin in the [local lab](LocalLab.md), explicitly supply `EgressPolicy(allowInternal: true)` and an `UpstreamPolicy` containing that origin's PEM trust root when constructing the proxy. The client still needs the interception CA. Do not disable verification to make a private origin work.

The callbacks increment protected counters. If you keep observations, limit the bytes and events your app queues. `captureBodyLimit: 0` does not disable semantic inspection. If you see `complete=false`, the history is incomplete even if the client succeeded.

## Load and retain a schema

Generate the descriptor set with the protobuf compiler. Include imported definitions. Call `ProtobufSchemaRegistry.load(descriptorBytes:)` to validate the descriptors and obtain an immutable snapshot.

Pass the snapshot and the required budget to `InspectionConfiguration(budget:schema:)`. A new snapshot does not update a running inspector. Create a new inspector to use it.

| Schema resource | Default |
|---|---|
| Descriptor data | 4 MiB |
| Files | 128 |
| Fields | 10,000 |
| Depth | 32 |

A registry permits four live snapshots. It retains the current snapshot. Release obsolete inspectors and snapshots before loading another version. `ProtobufSchemaSnapshot.decode` requires a message name and has separate message, node and depth limits.

The decoder supports proto2 and proto3 messages, enums, maps, oneofs and service method mappings. Editions, extensions and uninterpreted options fail explicitly. Without a usable schema, framing and status remain available. Field decoding reports `schemaUnavailable`.

## Own failures and shutdown

Configuration and schema errors throw before you start inspection. For malformed content or unsupported coding, read the typed `InspectionEvent.Payload.diagnostic`. If the loss queue fills, individual diagnostics can be missing. Check `observationLossDetected` even when no diagnostic arrived.

1. Stop the proxy so it cannot send more observations.
2. Await `drain()` while the sink can still accept callbacks. A timeout or cancellation returns a report.
3. Check `drained`, `callbackInFlight` and `observationLossDetected`. Mark incomplete observations before releasing their storage.
4. Await `shutdown()`. This stops admission and can discard queued work.
5. Finish writing any copies your app kept.

The example passes one `ResourceAdmissionController` to the proxy and the inspection budget. See [inspection limits](Inspection.md#inspection-limits), [TCP lifecycle](../Sources/SwiftMITM.docc/LifecycleAndConcurrency.md) and [security](../Sources/SwiftMITM.docc/SecurityModel.md).

Inspection alone does not edit or replay traffic. See [active debugging](ActiveDebugging.md) and the [example implementation](../Examples/InterceptionLab/Sources/InterceptionLab/InterceptionLab.swift).
