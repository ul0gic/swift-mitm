import NIOCore
import NIOHTTP1

struct HTTP1Parser {
    enum Kind { case request, response }

    enum StartLine { case request(HTTPMethod, uri: String), response(status: Int) }

    struct Head {
        var version: HTTPVersion
        var startLine: StartLine
        var headers: [(String, String)]
        var isKeepAlive: Bool
    }

    enum Event { case head(Head), body(ByteBuffer), end([(String, String)]?) }

    private enum State {
        case boundary, closed, upgraded
        case startLine(StartLinePart), target(TargetPart), fieldName, fieldValue
        case lineFeed(endsSection: Bool), chunkLine(HTTP1ChunkLine)
        case headEnd, body, chunkData, bodyUntilEOF, messageEnd
    }

    private enum StartLinePart { case method, version, status, carriageReturn, reason }
    private enum TargetPart { case start, scheme, authority, path }

    private let kind: Kind
    private let limits = NIOHTTPDecoderLimitConfiguration()
    private var state = State.boundary
    private var failure: HTTPParserError?

    private var scanned = 0
    private var headerLength = 0
    private var fieldCount = 0

    private var method: HTTPMethod?
    private var uri = ""
    private var status = 0
    private var version = HTTPVersion.http1_1
    private var fields: [(String, String)] = []
    private var framing = HTTP1Framing()
    private var remaining: UInt64 = 0
    private var isReadingTrailers = false
    private var isUpgrade = false

    init(kind: Kind) {
        self.kind = kind
    }

    var isAtMessageBoundary: Bool {
        guard failure == nil else { return false }
        switch state {
        case .boundary, .closed: return true
        default: return false
        }
    }

    mutating func next(_ buffer: inout ByteBuffer) throws -> Event? {
        if let failure { throw failure }
        do {
            return try advance(&buffer)
        } catch {
            failure = error
            throw error
        }
    }

    mutating func omitBody() {
        state = .messageEnd
    }

    mutating func finish() throws -> Event? {
        if let failure { throw failure }
        switch state {
        case .boundary, .closed, .upgraded:
            return nil
        case .bodyUntilEOF:
            return finishMessage()
        default:
            failure = .invalidEOFState
            throw HTTPParserError.invalidEOFState
        }
    }
}

extension HTTP1Parser {
    private mutating func advance(_ buffer: inout ByteBuffer) throws(HTTPParserError) -> Event? {
        while true {
            switch state {
            case .headEnd:
                return .head(try finishHead())
            case .body:
                return readBody(&buffer, then: .messageEnd)
            case .chunkData:
                return readBody(&buffer, then: .chunkLine(.dataEnd))
            case .bodyUntilEOF:
                return buffer.readableBytes > 0 ? buffer.readSlice(length: buffer.readableBytes).map(Event.body) : nil
            case .messageEnd:
                return finishMessage()
            case .upgraded:
                return nil
            default:
                var position = 0
                let isComplete = try parseText(buffer.readableBytesUInt8Span, &position)
                buffer.moveReaderIndex(forwardBy: position)
                guard isComplete else { return nil }
            }
        }
    }

    private mutating func readBody(_ buffer: inout ByteBuffer, then following: State) -> Event? {
        let length = Int(min(remaining, UInt64(buffer.readableBytes)))
        guard length > 0, let slice = buffer.readSlice(length: length) else { return nil }
        remaining -= UInt64(length)
        if remaining == 0 { state = following }
        return .body(slice)
    }

    private mutating func parseText(_ bytes: Span<UInt8>, _ position: inout Int) throws(HTTPParserError) -> Bool {
        var hasAdvanced = true
        while hasAdvanced {
            switch state {
            case .headEnd, .body, .chunkData, .bodyUntilEOF, .messageEnd, .upgraded:
                return true
            case _ where position + scanned == bytes.count:
                return false
            case .fieldName:
                hasAdvanced = try parseFieldName(bytes, &position)
            case .fieldValue:
                hasAdvanced = try parseFieldValue(bytes, &position)
            case let .startLine(part):
                hasAdvanced = try parseStartLine(part, bytes, &position)
            case let .target(part):
                hasAdvanced = try parseTarget(part, bytes, &position)
            case let .chunkLine(line):
                hasAdvanced = try parseChunkLine(line, bytes, &position)
            case let .lineFeed(endsSection):
                try finishLine(at: bytes[position], endsSection: endsSection)
                position += 1
            case .boundary, .closed:
                hasAdvanced = try beginMessage(bytes, &position)
            }
        }
        return false
    }

    private mutating func finishLine(at byte: UInt8, endsSection: Bool) throws(HTTPParserError) {
        guard byte == .lineFeed else { throw .lfExpected }
        if endsSection {
            state = isReadingTrailers ? .messageEnd : .headEnd
        } else {
            state = .fieldName
        }
    }

    private mutating func beginMessage(_ bytes: Span<UInt8>, _ position: inout Int) throws(HTTPParserError) -> Bool {
        position = bytes.skip(from: position) { $0.isLineBreak }
        guard position < bytes.count else { return false }
        if case .closed = state { throw .closedConnection }
        state = .startLine(kind == .request ? .method : .status)
        return true
    }

    private mutating func finishHead() throws(HTTPParserError) -> Head {
        let isConnect = method == .CONNECT
        isUpgrade = isConnect || status == 101 || (kind == .request && framing.requestsUpgrade)
        var isPersistent = framing.isPersistent(in: version)
        remaining = framing.contentLength ?? 0

        if isConnect || (100..<200).contains(status) || status == 204 || status == 304 {
            state = .messageEnd
        } else if framing.coding == .chunked {
            state = .chunkLine(.sizeStart)
        } else if kind == .response, framing.coding == .other || framing.contentLength == nil {
            state = .bodyUntilEOF
            isPersistent = false
        } else if framing.coding == .other {
            throw .unknown
        } else {
            state = remaining == 0 ? .messageEnd : .body
        }

        defer { fields = [] }
        return Head(
            version: version,
            startLine: method.map { .request($0, uri: uri) } ?? .response(status: status),
            headers: fields,
            isKeepAlive: isPersistent
        )
    }

    private mutating func finishMessage() -> Event {
        let trailers = fields.isEmpty ? nil : fields
        let isFramed = !isReadingTrailers || framing.coding == .chunked
        state = isUpgrade ? .upgraded : framing.isPersistent(in: version) && isFramed ? .boundary : .closed
        headerLength = 0
        fieldCount = 0
        fields = []
        framing = HTTP1Framing()
        isReadingTrailers = false
        return .end(trailers)
    }
}

extension HTTP1Parser {
    @inline(__always)
    private mutating func scan(
        _ bytes: Span<UInt8>,
        _ position: Int,
        while isMember: (UInt8) -> Bool
    ) throws(HTTPParserError) -> Int? {
        let end = bytes.skip(from: position + scanned, while: isMember)
        scanned = end - position
        guard scanned <= limits.maxHeaderFieldSize, headerLength + scanned <= limits.maxHeaderListSize else {
            throw .headerOverflow
        }
        return end < bytes.count ? end : nil
    }

    private mutating func takeToken(_ bytes: Span<UInt8>, _ position: inout Int, upTo end: Int) -> String {
        let token = String(latin1: bytes.extracting(position..<end))
        headerLength += scanned
        scanned = 0
        position = end + 1
        return token
    }

    private mutating func parseTarget(
        _ part: TargetPart,
        _ bytes: Span<UInt8>,
        _ position: inout Int
    ) throws(HTTPParserError) -> Bool {
        switch part {
        case .start:
            position = bytes.skip(from: position) { $0 == .space }
            guard position < bytes.count else { return false }
            state = .target(try targetForm(startingWith: bytes[position]))
        case .scheme:
            guard let end = try scan(bytes, position, while: { $0.isLetter }), try bytes.matches(
                "://",
                at: end,
                orThrow: .invalidURL
            ) else { return false }
            scanned += 3
            state = .target(.authority)
        case .authority:
            return try parseAuthority(bytes, position)
        case .path:
            guard let end = try scan(bytes, position, while: { $0.isVisible }) else { return false }
            guard bytes[end] == .space else { throw bytes[end].isLineBreak ? .invalidVersion : .invalidURL }
            uri = takeToken(bytes, &position, upTo: end)
            state = .startLine(.version)
        }
        return true
    }

    private mutating func parseAuthority(_ bytes: Span<UInt8>, _ position: Int) throws(HTTPParserError) -> Bool {
        guard let end = try scan(bytes, position, while: { $0.isAuthority }) else { return false }
        switch bytes[end] {
        case UInt8(ascii: "@") where end == position || bytes[end - 1] != UInt8(ascii: "@"):
            scanned += 1
        case UInt8(ascii: "/"), UInt8(ascii: "?"), .space, .carriageReturn, .lineFeed:
            state = .target(.path)
        default:
            throw .invalidURL
        }
        return true
    }

    private func targetForm(startingWith byte: UInt8) throws(HTTPParserError) -> TargetPart {
        if method == .CONNECT { return .authority }
        if byte == UInt8(ascii: "/") || byte == UInt8(ascii: "*") { return .path }
        guard byte.isLetter else { throw .invalidURL }
        return .scheme
    }

    private mutating func parseStartLine(
        _ part: StartLinePart,
        _ bytes: Span<UInt8>,
        _ position: inout Int
    ) throws(HTTPParserError) -> Bool {
        switch part {
        case .method:
            return try parseMethod(bytes, &position)
        case .version:
            position = bytes.skip(from: position) { $0 == .space }
            guard let requestVersion = try bytes.httpVersion(at: position) else { return false }
            version = requestVersion
            position += 8
            state = .startLine(.carriageReturn)
        case .status:
            return try parseStatus(bytes, &position)
        case .carriageReturn:
            try finishStartLine(at: bytes[position])
            position += 1
        case .reason:
            position = bytes.skip(from: position) { !$0.isLineBreak }
            guard position < bytes.count else { return false }
            guard bytes[position] == .carriageReturn else { throw .invalidStatus }
            position += 1
            state = .lineFeed(endsSection: false)
        }
        return true
    }

    private mutating func finishStartLine(at delimiter: UInt8) throws(HTTPParserError) {
        switch (delimiter, kind) {
        case (.carriageReturn, _): state = .lineFeed(endsSection: false)
        case (.space, .response): state = .startLine(.reason)
        case (_, .request): throw .invalidVersion
        case (_, .response): throw .invalidStatus
        }
    }

    private mutating func parseMethod(_ bytes: Span<UInt8>, _ position: inout Int) throws(HTTPParserError) -> Bool {
        let end = bytes.skip(from: position) { $0.isMethod }
        guard end - position <= HTTPMethod.longestName else { throw .invalidMethod }
        guard end < bytes.count else { return false }
        method = HTTPMethod(name: String(latin1: bytes.extracting(position ..< end)))
        guard bytes[end] == .space, method != nil else { throw .invalidMethod }
        position = end + 1
        state = .target(.start)
        return true
    }

    private mutating func parseStatus(_ bytes: Span<UInt8>, _ position: inout Int) throws(HTTPParserError) -> Bool {
        let start = position + 9
        guard let responseVersion = try bytes.httpVersion(at: position),
              try bytes.matches(" ", at: start - 1, orThrow: .invalidVersion),
              try bytes.matches("000", at: start, orThrow: .invalidStatus) else { return false }
        version = responseVersion
        status = (start ..< start + 3).reduce(0) { $0 * 10 + Int(bytes[$1].digitValue) }
        position = start + 3
        state = .startLine(.carriageReturn)
        return true
    }

    private mutating func parseFieldName(_ bytes: Span<UInt8>, _ position: inout Int) throws(HTTPParserError) -> Bool {
        guard bytes[position] != .carriageReturn else {
            position += 1
            state = .lineFeed(endsSection: true)
            return true
        }
        if scanned == 0 {
            fieldCount += 1
            guard fieldCount <= limits.maxHeaderFieldCount else { throw .headerOverflow }
        }
        guard let end = try scan(bytes, position, while: { $0.isToken }) else { return false }
        guard end > position, bytes[end] == UInt8(ascii: ":") else { throw .invalidHeaderToken }
        fields.append((takeToken(bytes, &position, upTo: end), ""))
        state = .fieldValue
        return true
    }

    private mutating func parseFieldValue(_ bytes: Span<UInt8>, _ position: inout Int) throws(HTTPParserError) -> Bool {
        if scanned == 0 { position = bytes.skip(from: position) { $0.isWhitespace } }
        guard let end = try scan(bytes, position, while: { $0.isFieldContent }) else { return false }
        guard bytes[end] == .carriageReturn else { throw .invalidHeaderToken }
        let last = fields.count - 1
        try framing.interpret(fields[last].0, bytes.extracting(position ..< end), kind)
        fields[last].1 = takeToken(bytes, &position, upTo: end)
        state = .lineFeed(endsSection: false)
        return true
    }

    private mutating func parseChunkLine(
        _ initial: HTTP1ChunkLine,
        _ bytes: Span<UInt8>,
        _ position: inout Int
    ) throws(HTTPParserError) -> Bool {
        var line = initial
        while position < bytes.count {
            let following = try line.next(bytes[position], size: &remaining)
            position += 1
            guard let following else {
                isReadingTrailers = remaining == 0
                state = isReadingTrailers ? .fieldName : .chunkData
                return true
            }
            line = following
        }
        state = .chunkLine(line)
        return false
    }
}
