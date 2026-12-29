import Foundation

extension HTTP1MessageParser {
    func parseHead(
        requestProvider: () -> HTTP1RequestMetadata?,
        emit: (HTTP1ParserOutput) -> Void
    ) {
        defer { headBytes.removeAll(keepingCapacity: true) }
        let text = Self.fieldText(headBytes)
        var lines = text.components(separatedBy: "\r\n")
        while lines.last?.isEmpty == true { lines.removeLast() }
        guard let startLine = lines.first, !startLine.isEmpty,
              let headerFields = Self.parseHeaderFields(Array(lines.dropFirst())) else {
            fail(emit: emit)
            return
        }

        switch mode {
        case .request:
            parseRequestHead(startLine: startLine, headers: headerFields, emit: emit)
        case .response:
            parseResponseHead(
                startLine: startLine,
                headers: headerFields,
                requestProvider: requestProvider,
                emit: emit
            )
        }
    }

    private func parseRequestHead(
        startLine: String,
        headers: [HTTPHeaderField],
        emit: (HTTP1ParserOutput) -> Void
    ) {
        let parts = startLine.split(separator: " ", omittingEmptySubsequences: true)
        guard parts.count >= 2, let framing = requestFraming(headers: headers) else {
            fail(emit: emit)
            return
        }
        let request = HTTP1RequestMetadata(
            method: String(parts[0]),
            webSocketUpgradeRequested: Self.isWebSocketUpgrade(headers)
        )
        emit(.requestHead(request, path: String(parts[1]), headers: headers))
        if request.webSocketUpgradeRequested {
            resetForNextMessage()
            return
        }
        enterBody(framing: framing, emit: emit)
    }

    private func parseResponseHead(
        startLine: String,
        headers: [HTTPHeaderField],
        requestProvider: () -> HTTP1RequestMetadata?,
        emit: (HTTP1ParserOutput) -> Void
    ) {
        let parts = startLine.split(separator: " ", maxSplits: 2, omittingEmptySubsequences: true)
        guard parts.count >= 2, let status = Int(parts[1]) else {
            fail(emit: emit)
            return
        }
        let request = requestProvider()
        if (100..<200).contains(status), status != 101 {
            emit(.responseHead(status: status, headers: headers, upgrade: .none))
            resetForNextMessage()
            return
        }
        let requested = request?.webSocketUpgradeRequested == true
        if status == 101, requested, Self.isWebSocketUpgrade(headers) {
            emit(.responseHead(status: status, headers: headers, upgrade: .accepted))
            phase = .tunnel
            return
        }
        guard let framing = responseFraming(status: status, method: request?.method, headers: headers) else {
            fail(emit: emit)
            return
        }
        emit(.responseHead(status: status, headers: headers, upgrade: requested ? .declined : .none))
        enterBody(framing: framing, emit: emit)
    }
}
