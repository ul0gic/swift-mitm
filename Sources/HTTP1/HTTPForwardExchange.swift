import Foundation
import NIOCore
import NIOHTTP1

extension ExplicitHTTPProxyHandler {
    enum Destination {
        case forward(HTTPForwardTarget)
        case connect(ConnectionTarget)

        var forwardTarget: HTTPForwardTarget? {
            guard case let .forward(target) = self else { return nil }
            return target
        }
    }

    struct ControlReservations: Sendable {
        var request: HTTPControlWorkLifetime?
        var response: HTTPControlWorkLifetime?
        var breakpointEdit: HTTPControlWorkLifetime?
    }

    final class Exchange {
        let id: UUID
        let head: HTTPRequestHead
        let originalTarget: HTTPForwardTarget?
        var destination: Destination
        var target: HTTPForwardTarget? { destination.forwardTarget }
        var effectiveHead: HTTPRequestHead
        var controlSnapshot: HTTPControlConfiguration?
        var controlReservations = ControlReservations()
        var admissionReservation: ResourceReservation?
        var controlReady = true
        var controlCollectingBody = false
        var controlBody = Data()
        var controlMaximumBody = 0
        var controlTask: Task<Void, Never>?
        var responseControlHead: HTTPResponseHead?
        var responseControlBody = Data()
        var responseControlMaximum = 0
        var responseControlCollecting = false
        var responseControlEnded = false
        var responseControlTrailers: HTTPHeaders?
        var requestControlTrailers: HTTPHeaders?
        var requestFault: HTTPFault?
        var responseFault: HTTPFault?
        var requestFaultWriter: HTTPControlFaultWriter?
        var responseFaultWriter: HTTPControlFaultWriter?
        var pendingByteCount = 0
        var upstreamHTTP2 = false
        var pendingBodyDecision: HTTPControlDecision?
        var pendingResponseBodyDecision: HTTPControlDecision?
        var syntheticDecision: HTTPControlDecision?
        var effectiveRequestPublished = false
        var requestControlRuleIDs: [String] = []
        var requestOverridesNoTransform = false
        var responseControlRuleIDs: [String] = []
        var responseDecoder: BytePreservingHTTPResponseDecoder?
        var reusableFraming = false
        var reusePoisoned = false
        var finishing = false
        var completedExchanges = 0
        let requestKeepAlive: Bool
        let timestamp = Date()
        var pending: [HTTPServerRequestPart] = []
        var requestBody: CaptureBodyBuffer
        var responseBody: CaptureBodyBuffer
        var requestEnded = false
        var responseStarted = false
        var responseEnded = false
        var earlyResponse = false
        var upgrading = false
        var permessageDeflate = false
        var published = false
        var originKeepAlive: Bool?
        var responseConnectionTokens: Set<String> = []

        init(id: UUID, head: HTTPRequestHead, destination: Destination, bodyLimit: Int, requestKeepAlive: Bool) {
            self.id = id
            self.head = head
            effectiveHead = head
            originalTarget = destination.forwardTarget
            self.destination = destination
            self.requestKeepAlive = requestKeepAlive
            requestBody = CaptureBodyBuffer(limit: bodyLimit)
            responseBody = CaptureBodyBuffer(limit: bodyLimit)
        }
    }
}
