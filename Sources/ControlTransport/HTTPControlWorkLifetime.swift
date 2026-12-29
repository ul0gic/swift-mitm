public struct HTTPControlWorkLifetime: Sendable {
    private let control: HTTPControlByteReservation?
    private let global: ResourceReservation?

    public init(
        decision: HTTPControlDecision,
        runtime: HTTPControlRuntime,
        admission: ResourceAdmissionController?
    ) throws {
        var bytes = decision.retainedBytes
        if case let .replaceBody(_, maximum, _, _) = decision.action {
            let (total, overflow) = bytes.addingReportingOverflow(maximum)
            guard maximum > 0, !overflow else { throw HTTPControlError.invalidConfiguration }
            bytes = total
        }
        try self.init(bytes: bytes, runtime: runtime, admission: admission)
    }

    public init(
        configuration: HTTPControlConfiguration,
        runtime: HTTPControlRuntime,
        admission: ResourceAdmissionController?
    ) throws {
        try self.init(
            bytes: configuration.retainedBytes,
            runtime: runtime,
            admission: admission
        )
    }

    init(
        bytes: Int,
        runtime: HTTPControlRuntime,
        admission: ResourceAdmissionController?
    ) throws {
        guard bytes > 0 else {
            control = nil
            global = nil
            return
        }
        control = try runtime.reserveTransportBytes(bytes)
        global = try admission?.acquire(.retainedBytes(bytes))
    }
}
