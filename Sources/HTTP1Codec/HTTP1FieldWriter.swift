import NIOCore
import NIOHTTP1

extension ByteBuffer {
    mutating func writeHTTP1Fields(_ fields: HTTPHeaders) throws(HTTPParserError) {
        for (name, value) in fields {
            guard !name.isEmpty, name.utf8.allSatisfy(\.isToken) else {
                throw .invalidHeaderToken
            }
            writeString(name)
            writeStaticString(": ")
            try writeFieldValue(value)
            writeStaticString("\r\n")
        }
        writeStaticString("\r\n")
    }

    private mutating func writeFieldValue(_ value: String) throws(HTTPParserError) {
        let start = readableBytes
        writeString(value)
        var hasControl = false
        var union: UInt8 = 0
        do {
            let written = readableBytesUInt8Span
            for index in start..<written.count {
                let byte = written[index]
                hasControl = hasControl || !byte.isFieldContent
                union |= byte
            }
        }
        guard !hasControl else {
            throw .invalidHeaderToken
        }
        guard union >= 0x80 else {
            return
        }
        moveWriterIndex(to: readerIndex + start)
        for scalar in value.unicodeScalars {
            guard let byte = UInt8(exactly: scalar.value) else {
                throw .invalidHeaderToken
            }
            writeInteger(byte)
        }
    }
}
