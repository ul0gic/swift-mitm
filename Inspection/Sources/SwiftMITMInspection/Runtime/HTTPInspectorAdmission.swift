import Dispatch
import NIOCore
import SwiftMITM

extension HTTPInspector {
    private enum Admission {
        case admitted
        case rejected(schedule: Bool)
    }

    func captureDetails(_ event: CaptureEvent) -> (key: Key, charge: Int)? {
        switch event {
        case let .requestHead(head):
            return (makeKey(head.id, .request), requestCharge(head))
        case let .responseHead(head):
            guard head.status >= 200 || head.status == 101 else { return nil }
            let charge = 256 + head.headers.reduce(0) { $0 + $1.name.utf8.count + $1.value.utf8.count }
            return (makeKey(head.requestID, .response), charge)
        default: return metadataDetails(event)
        }
    }

    private func requestCharge(_ head: CapturedRequestHead) -> Int {
        var charge = 256 + head.path.utf8.count + head.scheme.utf8.count
        charge += head.method.utf8.count + head.authority.utf8.count
        charge += head.headers.reduce(0) { $0 + $1.name.utf8.count + $1.value.utf8.count }
        if let target = head.target {
            charge += target.destination.address.utf8.count + target.logicalAuthority.utf8.count
            charge += target.tlsServerName?.utf8.count ?? 0
            charge += target.originalClient?.address.utf8.count ?? 0
        }
        return charge
    }

    private func metadataDetails(_ event: CaptureEvent) -> (key: Key, charge: Int)? {
        switch event {
        case let .requestTrailers(id, headers):
            let charge = 256 + headers.reduce(0) { $0 + $1.name.utf8.count + $1.value.utf8.count }
            return (makeKey(id, .request), charge)
        case let .responseTrailers(id, headers):
            let charge = 256 + headers.reduce(0) { $0 + $1.name.utf8.count + $1.value.utf8.count }
            return (makeKey(id, .response), charge)
        case let .requestEnd(id, _): return (makeKey(id, .request), 256)
        case let .responseEnd(id, _): return (makeKey(id, .response), 256)
        case let .streamError(id, message): return (makeKey(id, .response), 256 + message.utf8.count)
        case let .webSocketOpen(id, _, _): return (makeKey(id, .response), 256)
        case let .webSocketClose(id, _, _, reason):
            return (makeKey(id, .response), 256 + (reason?.utf8.count ?? 0))
        default: return nil
        }
    }

    func admit(key: Key, charge: Int, event: CaptureEvent? = nil, create: () -> Input) {
        let schedule = ingress.withLock { state in
            guard state.accepting else { return false }
            switch admitExchange(key, event: event, state: &state) {
            case .admitted: break
            case let .rejected(schedule): return schedule
            }
            recordTerminal(event, key: key, state: &state)
            if state.failed.contains(key) {
                guard event != nil, !state.running else { return false }
                state.running = true
                return true
            }
            if state.items.count >= configuration.maximumQueuedItems ||
                charge > configuration.maximumQueuedBytes - state.queuedBytes ||
                !configuration.budget.reserve(charge) {
                dropInput(key, state: &state)
            } else {
                state.items.append(Item(key: key, input: create(), charge: charge))
                state.queuedBytes += charge
            }
            if state.running {
                return false
            }
            state.running = true
            return true
        }
        if schedule {
            queue.async { self.runTurn() }
        }
    }

    private func admitExchange(_ key: Key, event: CaptureEvent?, state: inout Ingress) -> Admission {
        guard state.active[key.id] == nil else { return .admitted }
        let scope: CapturedResponseHead.ObservationScope
        if key.representation == .effective, key.direction == .response {
            guard case let .responseHead(head)? = event else {
                if event == nil { return reject(key, reason: .unavailableInput, state: &state) }
                return .rejected(schedule: false)
            }
            scope = head.observationScope
        } else {
            scope = .exchange
        }
        guard state.active.count < configuration.maximumActiveBodies else {
            return reject(key, reason: .capacityExceeded, state: &state)
        }
        state.active[key.id] = scope
        return .admitted
    }

    private func reject(_ key: Key, reason: InspectionDiagnostic, state: inout Ingress) -> Admission {
        state.observationLossDetected = true
        guard state.losses[key] == nil, state.losses.count < configuration.maximumQueuedItems else {
            return .rejected(schedule: false)
        }
        state.losses[key] = reason
        guard !state.running else { return .rejected(schedule: false) }
        state.running = true
        return .rejected(schedule: true)
    }

    private func recordTerminal(_ event: CaptureEvent?, key: Key, state: inout Ingress) {
        switch event {
        case .requestEnd?, .responseEnd?: state.ended.insert(key)
        case .streamError?:
            state.ended.insert(Key(HTTPBodyObservation(
                requestID: key.id,
                direction: .request,
                representation: key.representation
            )))
            state.ended.insert(Key(HTTPBodyObservation(
                requestID: key.id,
                direction: .response,
                representation: key.representation
            )))
        case .webSocketClose?:
            state.finishedExchanges.insert(key.id)
            return
        default: return
        }
        if state.active[key.id] == .responseOnly, key.representation == .effective, key.direction == .response {
            state.finishedExchanges.insert(key.id)
        }
    }

    private func dropInput(_ key: Key, state: inout Ingress) {
        state.observationLossDetected = true
        state.failed.insert(key)
        state.losses[key] = .capacityExceeded
        var droppedBytes = 0
        for _ in 0..<state.items.count {
            let item = state.items.removeFirst()
            if item.key == key {
                droppedBytes += item.charge
            } else {
                state.items.append(item)
            }
        }
        if droppedBytes > 0 {
            state.queuedBytes -= droppedBytes
            configuration.budget.release(droppedBytes)
        }
    }
}
