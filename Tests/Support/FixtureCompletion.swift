import NIOConcurrencyHelpers
import NIOCore

enum FixtureError: Error, Equatable {
    case closedBeforeExpectedBytes
    case deadlineExceeded
    case exceededByteLimit
}

final class FixtureCompletion<Value: Sendable>: @unchecked Sendable {
    let futureResult: EventLoopFuture<Value>

    private let lock = NIOLock()
    private let promise: EventLoopPromise<Value>
    private var completed = false
    private var deadline: Scheduled<Void>?

    init(eventLoop: EventLoop, timeout: TimeAmount = .seconds(2)) {
        promise = eventLoop.makePromise()
        futureResult = promise.futureResult
        deadline = eventLoop.scheduleTask(in: timeout) { [weak self] in
            self?.complete(.failure(FixtureError.deadlineExceeded))
        }
    }

    func complete(_ result: Result<Value, Error>) {
        let deadline = lock.withLock { () -> Scheduled<Void>? in
            guard !completed else { return nil }
            completed = true
            return self.deadline
        }
        guard let deadline else { return }
        deadline.cancel()
        promise.completeWith(result)
    }
}

func boundedWait<Value: Sendable>(
    _ future: EventLoopFuture<Value>,
    timeout: TimeAmount = .seconds(2)
) throws -> Value {
    let completion = FixtureCompletion<Value>(eventLoop: future.eventLoop, timeout: timeout)
    future.whenComplete { completion.complete($0) }
    return try completion.futureResult.wait()
}
