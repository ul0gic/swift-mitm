import NIOHTTP1

extension ExplicitHTTPProxyHandler {
    func forwardTarget(for head: HTTPRequestHead) -> HTTPForwardTarget? {
        guard let fixedDestination else { return HTTPForwardTarget(head: head) }
        let requestTarget: String
        if head.uri.hasPrefix("/") || head.uri == "*" {
            requestTarget = head.uri
        } else {
            guard let absolute = HTTPForwardTarget(head: head, scheme: fixedDestination.scheme),
                  absolute.authority == fixedDestination.authority else { return nil }
            requestTarget = absolute.requestTarget
        }
        return HTTPForwardTarget(
            scheme: fixedDestination.scheme,
            connectionTarget: fixedDestination.connectionTarget,
            requestTarget: requestTarget
        )
    }

    static func fields(_ headers: HTTPHeaders) -> [HTTPHeaderField] {
        headers.map { HTTPHeaderField(name: $0.name, value: $0.value) }
    }

    static func isWebSocket(_ headers: HTTPHeaders) -> Bool {
        HTTP1MessageParser.isWebSocketUpgrade(fields(headers))
    }

    static func ambiguous(_ headers: HTTPHeaders) -> Bool {
        let fields = fields(headers)
        if headers.contains(name: "transfer-encoding"), headers.contains(name: "content-length") {
            return true
        }
        if case .invalid = HTTP1MessageParser.contentLength(fields) {
            return true
        }
        let codings = headers[canonicalForm: "transfer-encoding"].map { $0.lowercased() }
        if codings.dropLast().contains("chunked") {
            return true
        }
        return false
    }

    static func hopHeaders(
        _ original: HTTPHeaders,
        upgrading: Bool,
        connectionTokens: Set<String>? = nil,
        appendVia: Bool = true,
        excluding excluded: Set<String> = []
    ) -> HTTPHeaders {
        let nominated = connectionTokens ?? HTTP1MessageParser.tokens(fields(original), named: "connection")
        let removed: Set = [
            "connection",
            "proxy-connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade"
        ]
        var headers = HTTPHeaders(original.compactMap { field in
            let name = field.name.lowercased()
            guard !removed.contains(name), !nominated.contains(name), !excluded.contains(name) else { return nil }
            return (field.name, field.value)
        })
        if appendVia {
            headers.add(name: "via", value: "1.1 SwiftMITM")
        }
        if upgrading {
            headers.replaceOrAdd(name: "connection", value: "upgrade")
            headers.replaceOrAdd(name: "upgrade", value: "websocket")
        }
        return headers
    }

    static func frameRequest(_ head: inout HTTPRequestHead, original: HTTPHeaders) {
        if original.contains(name: "transfer-encoding") {
            head.headers.replaceOrAdd(
                name: "transfer-encoding",
                value: original["transfer-encoding"].joined(separator: ", ")
            )
        } else if original.contains(name: "content-length"), !head.headers.contains(name: "content-length") {
            head.headers.replaceOrAdd(name: "transfer-encoding", value: "chunked")
        }
    }

    static func frameResponse(_ headers: inout HTTPHeaders, original: HTTPHeaders) {
        if original.contains(name: "transfer-encoding") {
            let value = original["transfer-encoding"].joined(separator: ", ")
            let chunked = HTTP1MessageParser.tokens(fields(original), named: "transfer-encoding").contains("chunked")
            headers.replaceOrAdd(name: "transfer-encoding", value: chunked ? value : value + ", chunked")
        } else if !headers.contains(name: "content-length") {
            headers.replaceOrAdd(name: "transfer-encoding", value: "chunked")
        }
    }
}
