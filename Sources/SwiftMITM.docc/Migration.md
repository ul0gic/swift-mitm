# Upgrade an existing app

Apply the changes for each version since the one your app uses.

## From 0.2.6 to 0.3.0

Keep the `SwiftMITM` product and your existing TCP listener. The package requires Swift tools 6.4 and macOS 26 or later. Check the transport dependencies in <doc:GettingStarted> before you update.

- To capture HTTP/3 on macOS 27 or later, start a separate listener. Route its events to an ``HTTP3Event`` handler. Existing ``CaptureEvent`` switches handle TCP only.
- If you send an HTTP/1 upgrade request with `Transfer-Encoding`, end the coding list with `chunked`. The codec accepts HTTP/1.0 and HTTP/1.1. It stops HTTP parsing after any 101 response.
- If you test a WebSocket upgrade, expect the first frame as soon as the proxy receives it. The frame can arrive in the same read as the 101 response.

## From 0.2.1 to 0.2.2 or later

Add `.explicitHTTP` and `.priorKnowledgeHTTP2` to exhaustive switches over ``ProxyIngress`` and ``CapturedIngressProvenance``. The default remains `.explicitConnect`.

The new `correlationPolicy` and `interceptionPolicy` parameters on ``ProxyServer`` have defaults. Existing construction calls still work. If you store events, preserve the following fields.

- ``CapturedOpaqueFlow`` adds `reason`.
- ``CapturedConnectionFailure`` adds optional `stage` and `code` values.

## From versions before 0.2.0

Update exhaustive ``CaptureEvent`` switches for `opaqueOpen`, `opaqueData`, `opaqueDirectionEnd`, `opaqueClose`, `opaqueError` and `connectionFailure`.

Store flow IDs, typed failure reasons and target metadata with your events. Existing ``CapturedRequestHead`` initializers can omit `target`. When you read a head, handle a missing target.
