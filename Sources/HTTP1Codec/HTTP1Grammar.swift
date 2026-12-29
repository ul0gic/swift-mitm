import NIOHTTP1

struct HTTP1Framing {
    enum Coding { case chunked, other }

    private(set) var coding: Coding?
    private(set) var contentLength: UInt64?
    private var closes = false
    private var keepsAlive = false
    private var upgrades = false
    private var hasUpgradeField = false

    var requestsUpgrade: Bool { upgrades && hasUpgradeField }

    func isPersistent(in version: HTTPVersion) -> Bool {
        version.minor > 0 ? !closes : keepsAlive
    }

    mutating func interpret(
        _ name: String,
        _ value: Span<UInt8>,
        _ kind: HTTP1Parser.Kind
    ) throws(HTTPParserError) {
        let name = name.utf8Span.span
        switch name.count {
        case 7 where name.equals("upgrade"):
            hasUpgradeField = hasUpgradeField || !value.isEmpty
        case 10 where name.equals("connection"), 16 where name.equals("proxy-connection"):
            readConnection(value)
        case 14 where name.equals("content-length"):
            try readContentLength(value)
        case 17 where name.equals("transfer-encoding"):
            try readTransferEncoding(value, kind)
        default:
            break
        }
    }

    private mutating func readConnection(_ value: Span<UInt8>) {
        var next = 0
        while let element = value.nextElement(from: &next) {
            let option = value.extracting(value.trimEnd(of: element) { $0.isWhitespace })
            closes = closes || option.equals("close")
            keepsAlive = keepsAlive || option.equals("keep-alive")
            upgrades = upgrades || option.equals("upgrade")
        }
    }

    private mutating func readContentLength(_ value: Span<UInt8>) throws(HTTPParserError) {
        guard contentLength == nil else { throw .unexpectedContentLength }
        let digits = value.trimEnd(of: 0..<value.count) { $0.isWhitespace }
        guard coding == nil, !digits.isEmpty else { throw .invalidContentLength }
        var length: UInt64 = 0
        for index in digits {
            let (product, overflowed) = length.multipliedReportingOverflow(by: 10)
            let (sum, carried) = product.addingReportingOverflow(UInt64(value[index].digitValue))
            guard value[index].isDigit, !overflowed, !carried else { throw .invalidContentLength }
            length = sum
        }
        contentLength = length
    }

    private mutating func readTransferEncoding(
        _ value: Span<UInt8>,
        _ kind: HTTP1Parser.Kind
    ) throws(HTTPParserError) {
        guard contentLength == nil, !value.isEmpty else { throw .unknown }
        var next = 0
        while let element = value.nextElement(from: &next) {
            guard kind == .response || coding != .chunked else { throw .unknown }
            // Only spaces are trimmed: "chunked" followed by a tab is some other coding.
            let name = value.extracting(value.trimEnd(of: element) { $0 == .space })
            coding = name.equals("chunked") ? .chunked : .other
        }
    }
}

enum HTTP1ChunkLine {
    case dataEnd, dataLineFeed
    case sizeStart, size
    case extensionStart, extensionName, extensionValue
    case quoted, escaped, quoteEnd
    case lineFeed

    @inline(__always)
    func next(_ byte: UInt8, size: inout UInt64) throws(HTTPParserError) -> Self? {
        switch self {
        case .size where byte == .carriageReturn: return .lineFeed
        case .sizeStart, .size:
            guard let digit = byte.hexDigitValue else { return try nextInExtensions(byte) }
            guard size >> 60 == 0 else { throw .invalidChunkSize }
            size = size << 4 | UInt64(digit)
            return .size
        case .lineFeed where byte == .lineFeed: return nil
        case .dataEnd where byte == .carriageReturn: return .dataLineFeed
        case .dataLineFeed where byte == .lineFeed: return .sizeStart
        default: return try nextInExtensions(byte)
        }
    }

    private func nextInExtensions(_ byte: UInt8) throws(HTTPParserError) -> Self {
        switch (self, byte) {
        case (.extensionName, .carriageReturn),
             (.extensionValue, .carriageReturn), (.quoteEnd, .carriageReturn): .lineFeed
        case (.size, .semicolon), (.extensionStart, .semicolon), (.extensionName, .semicolon),
             (.extensionValue, .semicolon), (.quoteEnd, .semicolon): .extensionStart
        case (.extensionStart, .equals), (.extensionName, .equals): .extensionValue
        case (.extensionStart, _) where byte.isToken, (.extensionName, _) where byte.isToken: .extensionName
        case (.extensionValue, _) where byte.isToken: .extensionValue
        case (.extensionValue, .quote): .quoted
        case (.quoted, .quote): .quoteEnd
        case (.quoted, .backslash): .escaped
        case (.quoted, _) where byte.isFieldContent, (.escaped, _) where byte.isFieldContent: .quoted
        default: throw .invalidChunkSize
        }
    }
}

extension HTTPMethod {
    static let longestName = "UNSUBSCRIBE".utf8.count

    init?(name: String) {
        switch HTTPMethod(rawValue: name) {
        case .RAW("M-SEARCH"): self = .MSEARCH
        case .RAW("QUERY"), .SOURCE: self = .RAW(value: name)
        case .RAW, .MSEARCH: return nil
        case let known: self = known
        }
    }
}

extension String {
    init(latin1 bytes: Span<UInt8>) {
        if let text = try? UTF8Span(validating: bytes), text.isKnownASCII {
            self.init(copying: text)
        } else {
            self.init()
            unicodeScalars.reserveCapacity(bytes.count)
            for index in bytes.indices { unicodeScalars.append(Unicode.Scalar(bytes[index])) }
        }
    }
}

extension Span<UInt8> {
    @inline(__always)
    func skip(from start: Int, while isMember: (UInt8) -> Bool) -> Int {
        var index = start
        while index < count, isMember(self[index]) { index += 1 }
        return index
    }

    func trimEnd(of range: Range<Int>, while isPadding: (UInt8) -> Bool) -> Range<Int> {
        var end = range.upperBound
        while end > range.lowerBound, isPadding(self[end - 1]) { end -= 1 }
        return range.lowerBound..<end
    }

    func nextElement(from start: inout Int) -> Range<Int>? {
        guard start <= count else { return nil }
        let first = skip(from: start) { $0.isWhitespace }
        let end = skip(from: first) { $0 != .comma }
        start = end + 1
        return first..<end
    }

    func httpVersion(at start: Int) throws(HTTPParserError) -> HTTPVersion? {
        guard try matches("HTTP/", at: start, orThrow: .invalidConstant), try matches(
            "1.0",
            at: start + 5,
            orThrow: .invalidVersion
        ) else { return nil }
        let minor = self[start + 7].digitValue
        guard minor <= 1 else { throw .invalidVersion }
        return minor == 0 ? .http1_0 : .http1_1
    }

    func equals(_ lowercase: String) -> Bool {
        let lowercase = lowercase.utf8Span.span
        guard count == lowercase.count else { return false }
        for index in indices where self[index].lowercased != lowercase[index] { return false }
        return true
    }

    /// A zero in the template stands for any digit.
    func matches(
        _ template: String,
        at start: Int,
        orThrow error: HTTPParserError
    ) throws(HTTPParserError) -> Bool {
        let template = template.utf8Span.span
        for index in 0..<min(template.count, count - start) {
            let byte = self[start + index]
            let isMatch = template[index] == UInt8(ascii: "0") ? byte.isDigit : byte == template[index]
            guard isMatch else { throw error }
        }
        return count - start >= template.count
    }
}

extension UInt8 {
    static let tab = UInt8(ascii: "\t")
    static let lineFeed = UInt8(ascii: "\n")
    static let carriageReturn = UInt8(ascii: "\r")
    static let space = UInt8(ascii: " ")
    static let comma = UInt8(ascii: ",")
    static let semicolon = UInt8(ascii: ";")
    static let equals = UInt8(ascii: "=")
    static let quote = UInt8(ascii: "\"")
    static let backslash = UInt8(ascii: "\\")

    var isDigit: Bool { self &- 0x30 < 10 }
    var isLetter: Bool { (self | 0x20) &- 0x61 < 26 }
    var isMethod: Bool { self &- 0x41 < 26 || self == UInt8(ascii: "-") }
    var isLineBreak: Bool { self == .carriageReturn || self == .lineFeed }
    var isWhitespace: Bool { self == .space || self == .tab }
    var isVisible: Bool { self &- 0x21 < 0x5E }
    var isFieldContent: Bool { self >= 0x20 && self != 0x7F || self == .tab }
    var isToken: Bool { isMember(low: 0x03FF_6CFA_0000_0000, high: 0x57FF_FFFF_C7FF_FFFE) }
    var isAuthority: Bool { isMember(low: 0x2FFF_7FF2_0000_0000, high: 0x47FF_FFFE_AFFF_FFFE) }

    var digitValue: UInt8 { self & 0xF }
    var hexDigitValue: UInt8? { isDigit ? digitValue : (self | 0x20) &- 0x61 < 6 ? digitValue + 9 : nil }
    var lowercased: UInt8 { self &- 0x41 < 26 ? self | 0x20 : self }

    private func isMember(low: UInt64, high: UInt64) -> Bool {
        self < 128 && (self < 64 ? low : high) >> (self & 63) & 1 == 1
    }
}
