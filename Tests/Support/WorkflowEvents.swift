import Foundation
import NIOConcurrencyHelpers

import SwiftMITM

final class ControlEvents: HTTPControlEventSink {
    private let storage = NIOLockedValueBox<[HTTPControlEvent]>([])
    var events: [HTTPControlEvent] { storage.withLockedValue { $0 } }
    func receive(_ event: HTTPControlEvent) { storage.withLockedValue { $0.append(event) } }

    func breakpoint() async throws -> BreakpointHandle {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(5))
        while true {
            if let handle = events.compactMap({ event -> BreakpointHandle? in
                if case let .breakpoint(handle) = event {
                    handle
                } else {
                    nil
                }
            })
            .first {
                return handle
            }
            guard clock.now < deadline else { throw FixtureError.deadlineExceeded }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}

final class ReplayEvents: ReplayResponseSink {
    private let storage = NIOLockedValueBox<[ReplayResponseEvent]>([])
    var events: [ReplayResponseEvent] { storage.withLockedValue { $0 } }
    func receive(_ event: ReplayResponseEvent) async throws { storage.withLockedValue { $0.append(event) } }
}
