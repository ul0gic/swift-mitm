import Foundation

import SwiftMITM

final class CaptureEvents: CaptureEventSink, @unchecked Sendable {
    private let condition = NSCondition()
    private var storage: [CaptureEvent] = []

    var events: [CaptureEvent] { condition.withLock { storage } }

    func reset() { condition.withLock { storage.removeAll(keepingCapacity: true) } }

    func receive(_ event: CaptureEvent) {
        condition.withLock {
            storage.append(event)
            condition.broadcast()
        }
    }

    @discardableResult
    func wait(until predicate: ([CaptureEvent]) -> Bool) throws -> [CaptureEvent] {
        let deadline = Date().addingTimeInterval(3)
        return try condition.withLock {
            while !predicate(storage) {
                guard condition.wait(until: deadline) else { throw FixtureError.deadlineExceeded }
            }
            return storage
        }
    }
}

func isResponseEnd(_ event: CaptureEvent) -> Bool {
    if case .responseEnd = event {
        true
    } else {
        false
    }
}

func capturedRequests(_ events: [CaptureEvent]) -> [CapturedRequestHead] {
    events.compactMap {
        if case let .requestHead(head) = $0 {
            head
        } else {
            nil
        }
    }
}

func capturedStreamErrors(_ events: [CaptureEvent]) -> [UUID] {
    events.compactMap {
        if case let .streamError(id, _) = $0 {
            id
        } else {
            nil
        }
    }
}

func capturedResponseEnds(_ events: [CaptureEvent]) -> [UUID] {
    events.compactMap {
        if case let .responseEnd(id, _) = $0 {
            id
        } else {
            nil
        }
    }
}

func capturedResponseBytes(_ events: [CaptureEvent]) -> [UInt8] {
    events.flatMap { event -> [UInt8] in
        if case let .responseBodyChunk(_, bytes, _) = event {
            bytes
        } else {
            []
        }
    }
}

func observedResponseByteCount(_ events: [CaptureEvent]) -> Int {
    events.reduce(0) { count, event in
        if case let .responseBodyChunk(_, _, byteCount) = event {
            count + byteCount
        } else {
            count
        }
    }
}
