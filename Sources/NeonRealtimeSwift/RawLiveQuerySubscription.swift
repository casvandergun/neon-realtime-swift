import Foundation

typealias LoadRenewedQuery = @Sendable (SealedLiveQuery) async throws -> SealedLiveQuery
typealias OpenRealtimeConnection = @Sendable (
    SealedLiveQuery,
    @escaping LoadRenewedQuery
) -> AsyncThrowingStream<NeonRealtimeEvent, Error>

public enum NeonRealtimeSubscriptionError: Error, Sendable, Equatable {
    case alreadyActive
    case queryFingerprintChanged
    /// The HTTP status of a failed capability request.
    case sealHTTPStatus(Int)
}

/// Why a logical subscription lost its connection, and whether it retries.
public struct NeonRealtimeConnectionFailure: Sendable {
    public let error: any Error
    /// The wait before the next attempt. Nil when the subscription has ended.
    public let retryDelay: Duration?
}

/// A logical raw subscription that survives recoverable connection failures.
public actor RawLiveQuerySubscription {
    public enum State: Sendable, Equatable {
        case idle
        case connecting
        /// A complete baseline has been emitted for this connection.
        case live
        case reconnecting
        case failed
        case stopped
    }

    public enum Update: Sendable, Equatable {
        case stateChanged(State)
        case event(NeonRealtimeEvent)
    }

    public private(set) var state: State = .idle

    private struct Run {
        let id: UUID
        let continuation: AsyncThrowingStream<Update, Error>.Continuation
        let reader: Task<Void, Never>
    }

    private let loadQuery: @Sendable () async throws -> SealedLiveQuery
    private let connect: OpenRealtimeConnection
    private let onConnectionFailure: (@Sendable (NeonRealtimeConnectionFailure) -> Void)?
    private let sleepBeforeRetry: @Sendable (Duration) async throws -> Void
    private var run: Run?
    private var queryFingerprint: String?

    init(
        loadQuery: @escaping @Sendable () async throws -> SealedLiveQuery,
        subscribe: @escaping @Sendable (SealedLiveQuery) -> AsyncThrowingStream<NeonRealtimeEvent, Error>,
        onConnectionFailure: (@Sendable (NeonRealtimeConnectionFailure) -> Void)? = nil,
        sleepBeforeRetry: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) }
    ) {
        self.init(
            loadQuery: loadQuery,
            connect: { query, _ in subscribe(query) },
            onConnectionFailure: onConnectionFailure,
            sleepBeforeRetry: sleepBeforeRetry
        )
    }

    init(
        loadQuery: @escaping @Sendable () async throws -> SealedLiveQuery,
        connect: @escaping OpenRealtimeConnection,
        onConnectionFailure: (@Sendable (NeonRealtimeConnectionFailure) -> Void)? = nil,
        sleepBeforeRetry: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) }
    ) {
        self.loadQuery = loadQuery
        self.connect = connect
        self.onConnectionFailure = onConnectionFailure
        self.sleepBeforeRetry = sleepBeforeRetry
    }

    /// Starts a single consumer stream. Lifecycle transitions and protocol events
    /// arrive in order. Recoverable failures keep the stream open.
    public func updates() -> AsyncThrowingStream<Update, Error> {
        guard run == nil else {
            return AsyncThrowingStream { $0.finish(throwing: NeonRealtimeSubscriptionError.alreadyActive) }
        }
        let output = AsyncThrowingStream<Update, Error>.makeStream()
        let id = UUID()
        output.continuation.onTermination = { [weak self] termination in
            if case .cancelled = termination {
                Task { await self?.stop(runID: id) }
            }
        }
        let reader = Task { await read() }
        run = Run(id: id, continuation: output.continuation, reader: reader)
        transition(to: .connecting)
        return output.stream
    }

    /// Stops the active stream. A later call to updates starts the same query again.
    public func stop() {
        guard let run else { return }
        run.reader.cancel()
        finish(.stopped)
    }

    private func stop(runID: UUID) {
        guard run?.id == runID else { return }
        stop()
    }

    private func read() async {
        var backoff = Duration.seconds(1)
        while !Task.isCancelled {
            do {
                let query = try await loadQuery()
                try Task.checkCancellation()
                guard queryFingerprint == nil || queryFingerprint == query.queryFingerprint else {
                    throw NeonRealtimeSubscriptionError.queryFingerprintChanged
                }
                queryFingerprint = query.queryFingerprint
                for try await event in connect(query, loadRenewal(after:)) {
                    try Task.checkCancellation()
                    run?.continuation.yield(.event(event))
                    if case .snapshot = event {
                        backoff = .seconds(1)
                        transition(to: .live)
                    } else if case .resetRequired = event {
                        transition(to: .connecting)
                    }
                }
                throw URLError(.networkConnectionLost)
            } catch {
                guard !Task.isCancelled else { return }
                let retryDelay = Self.retryDelay(after: error, backoff: backoff)
                onConnectionFailure?(NeonRealtimeConnectionFailure(error: error, retryDelay: retryDelay))
                guard let delay = retryDelay else {
                    finish(.failed, throwing: error)
                    return
                }
                transition(to: .reconnecting)
                do {
                    try await sleepBeforeRetry(delay)
                } catch {
                    if !Task.isCancelled { finish(.failed, throwing: error) }
                    return
                }
                backoff = min(backoff * 2, .seconds(15))
            }
        }
    }

    private nonisolated func loadRenewal(after current: SealedLiveQuery) async throws -> SealedLiveQuery {
        let remaining = max(.zero, timeUntilExpiry(of: current))
        // Keep a lead time for the HTTP request and acknowledgement. For a
        // short-lived query, wait for half its remaining lifetime instead.
        try await Task.sleep(for: remaining - min(.seconds(10), remaining / 2))

        var backoff = Duration.seconds(1)
        while true {
            try Task.checkCancellation()
            let retryDelay: Duration
            do {
                let replacement = try await loadQuery()
                try Task.checkCancellation()
                guard replacement.queryFingerprint == current.queryFingerprint else {
                    throw NeonRealtimeSubscriptionError.queryFingerprintChanged
                }
                guard replacement.hasValidCapability else { throw NeonRealtimeError.invalidSealedQuery }
                if replacement.capability != current.capability,
                   replacement.expiresAt > current.expiresAt,
                   timeUntilExpiry(of: replacement) > .zero {
                    return replacement
                }
                // A cached envelope cannot extend the current authorization.
                retryDelay = backoff
            } catch {
                try Task.checkCancellation()
                guard let delay = Self.retryDelay(after: error, backoff: backoff) else { throw error }
                retryDelay = delay
            }

            let remaining = timeUntilExpiry(of: current)
            guard remaining > .zero else { throw URLError(.timedOut) }
            try await sleepBeforeRetry(min(retryDelay, remaining))
            guard timeUntilExpiry(of: current) > .zero else { throw URLError(.timedOut) }
            backoff = min(backoff * 2, .seconds(15))
        }
    }

    private nonisolated func timeUntilExpiry(of query: SealedLiveQuery) -> Duration {
        .seconds(Double(query.expiresAt) / 1_000 - Date.now.timeIntervalSince1970)
    }

    private func transition(to state: State) {
        guard self.state != state else { return }
        self.state = state
        run?.continuation.yield(.stateChanged(state))
    }

    private func finish(_ state: State, throwing error: Error? = nil) {
        transition(to: state)
        run?.continuation.finish(throwing: error)
        run = nil
    }

    /// Nil for an error that another attempt cannot fix. Callers check their own
    /// cancellation first, so a cancellation seen here came from the transport.
    static func retryDelay(after error: Error, backoff: Duration) -> Duration? {
        switch error {
        case NeonRealtimeSubscriptionError.sealHTTPStatus(let status):
            switch status {
            case 408, 429, 500...599: return backoff
            default: return nil
            }
        case NeonRealtimeError.server(let code, _, _, let retryAfterMilliseconds):
            switch code {
            case "authorization_expired", "backend_overloaded", "backend_session_lost",
                 "backend_unavailable", "baseline_sync_failed", "fence_failed", "heartbeat_timeout",
                 "internal_error", "resource_exhausted", "service_unavailable", "slow_consumer",
                 "upstream_cancelled":
                if let retryAfterMilliseconds {
                    return max(backoff, .milliseconds(Int64(retryAfterMilliseconds)))
                }
                return backoff
            default:
                return nil
            }
        case let error as URLError:
            switch error.code {
            case .badURL, .unsupportedURL, .userAuthenticationRequired, .userCancelledAuthentication,
                 .appTransportSecurityRequiresSecureConnection: return nil
            default: return backoff
            }
        case is CancellationError:
            return backoff
        default:
            // A socket that the system closed, such as while an app is suspended,
            // can fail with the raw transport error instead of a URLError.
            let transportDomains = [NSPOSIXErrorDomain, NSOSStatusErrorDomain, "kCFErrorDomainCFNetwork"]
            return transportDomains.contains((error as NSError).domain) ? backoff : nil
        }
    }
}
