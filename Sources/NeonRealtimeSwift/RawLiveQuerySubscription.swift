import Foundation

typealias LoadRenewedQuery = @Sendable (CapabilityDeadline) async throws -> CapabilityDeadline
typealias OpenRealtimeConnection = @Sendable (
    SealedLiveQuery,
    @escaping LoadRenewedQuery
) -> AsyncThrowingStream<NeonRealtimeEvent, Error>

struct RenewalProtocolFailure: Error {
    let underlying: NeonRealtimeError
}

private struct LoaderFailure: Error {
    let underlying: any Error
}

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

    enum Recovery: Equatable {
        case backoff
        /// The server set the earliest retry time.
        case after(Duration)
    }

    private struct Run {
        let id: UUID
        let continuation: AsyncThrowingStream<Update, Error>.Continuation
        let reader: Task<Void, Never>
    }

    private let loadQuery: @Sendable () async throws -> SealedLiveQuery
    private let connect: OpenRealtimeConnection
    private let onConnectionFailure: (@Sendable (NeonRealtimeConnectionFailure) -> Void)?
    private let sleepBeforeRetry: @Sendable (Duration) async throws -> Void
    private let random: @Sendable () -> Double
    private var run: Run?
    private var retryWait: Task<Void, Error>?
    private var skippedRetryWait = false
    private var recoveredLateRenewal = false
    private var queryFingerprint: String?

    init(
        loadQuery: @escaping @Sendable () async throws -> SealedLiveQuery,
        subscribe: @escaping @Sendable (SealedLiveQuery) -> AsyncThrowingStream<NeonRealtimeEvent, Error>,
        onConnectionFailure: (@Sendable (NeonRealtimeConnectionFailure) -> Void)? = nil,
        sleepBeforeRetry: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) },
        random: @escaping @Sendable () -> Double = { .random(in: 0..<1) }
    ) {
        self.init(
            loadQuery: loadQuery,
            connect: { query, _ in subscribe(query) },
            onConnectionFailure: onConnectionFailure,
            sleepBeforeRetry: sleepBeforeRetry,
            random: random
        )
    }

    init(
        loadQuery: @escaping @Sendable () async throws -> SealedLiveQuery,
        connect: @escaping OpenRealtimeConnection,
        onConnectionFailure: (@Sendable (NeonRealtimeConnectionFailure) -> Void)? = nil,
        sleepBeforeRetry: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) },
        random: @escaping @Sendable () -> Double = { .random(in: 0..<1) }
    ) {
        self.loadQuery = loadQuery
        self.connect = connect
        self.onConnectionFailure = onConnectionFailure
        self.sleepBeforeRetry = sleepBeforeRetry
        self.random = random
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

    /// Ends a pending reconnect wait and tries again now. Call it when the
    /// network returns or the app enters the foreground. It does nothing while
    /// connected, or while waiting out a retry time that the server set.
    public func retryNow() {
        guard let retryWait else { return }
        skippedRetryWait = true
        retryWait.cancel()
    }

    private func stop(runID: UUID) {
        guard run?.id == runID else { return }
        stop()
    }

    private nonisolated func loadCapability() async throws -> SealedLiveQuery {
        do { return try await loadQuery() }
        catch { throw LoaderFailure(underlying: error) }
    }

    private func read() async {
        recoveredLateRenewal = false
        var hasLoaded = false
        var backoff = ReconnectBackoff(random: random)
        while !Task.isCancelled {
            var liveSince: ContinuousClock.Instant?
            do {
                let query = try await loadCapability()
                try Task.checkCancellation()
                guard queryFingerprint == nil || queryFingerprint == query.queryFingerprint else {
                    throw NeonRealtimeSubscriptionError.queryFingerprintChanged
                }
                queryFingerprint = query.queryFingerprint
                hasLoaded = true
                let events = connect(query) { [weak self] deadline in
                    guard let self else { throw CancellationError() }
                    // A later deadline means that Neon accepted a renewal here.
                    if deadline.query.capability != query.capability { await self.renewalAccepted() }
                    return try await self.loadRenewal(after: deadline)
                }
                for try await event in events {
                    try Task.checkCancellation()
                    run?.continuation.yield(.event(event))
                    if case .snapshot = event {
                        liveSince = .now
                        transition(to: .live)
                    } else if case .resetRequired = event {
                        liveSince = nil
                        transition(to: .connecting)
                    }
                }
                throw URLError(.networkConnectionLost)
            } catch {
                guard !Task.isCancelled else { return }
                if let liveSince, liveSince.duration(to: .now) >= ReconnectBackoff.stability {
                    backoff.reset()
                }
                let recovery: Recovery?
                let failure: any Error
                if let renewal = error as? RenewalProtocolFailure {
                    failure = renewal.underlying
                    recovery = recoveredLateRenewal ? nil : .backoff
                    recoveredLateRenewal = true
                } else if let loader = error as? LoaderFailure {
                    failure = loader.underlying
                    // Once the query has been sealed, a failed request is an
                    // outage to wait out, as in the JavaScript SDK.
                    recovery = hasLoaded ? .backoff : Self.recovery(from: error)
                } else {
                    failure = error
                    recovery = Self.recovery(from: error)
                }
                let delay: Duration? = switch recovery {
                case .backoff: backoff.next(hint: nil)
                case .after(let hint): backoff.next(hint: hint)
                case nil: nil
                }
                onConnectionFailure?(NeonRealtimeConnectionFailure(error: failure, retryDelay: delay))
                guard let recovery, let delay else {
                    finish(.failed, throwing: failure)
                    return
                }
                transition(to: .reconnecting)
                do {
                    if try await waitToRetry(delay, canSkip: recovery == .backoff) { backoff.reset() }
                } catch {
                    if !Task.isCancelled { finish(.failed, throwing: error) }
                    return
                }
            }
        }
    }

    /// Returns whether `retryNow` cut the wait short.
    private func waitToRetry(_ delay: Duration, canSkip: Bool) async throws -> Bool {
        let sleep = sleepBeforeRetry
        let wait = Task { try await sleep(delay) }
        skippedRetryWait = false
        if canSkip { retryWait = wait }
        defer { retryWait = nil }
        do {
            try await withTaskCancellationHandler {
                try await wait.value
            } onCancel: {
                wait.cancel()
            }
        } catch where skippedRetryWait && !Task.isCancelled {}
        return skippedRetryWait
    }

    private func renewalAccepted() {
        recoveredLateRenewal = false
    }

    private nonisolated func loadRenewal(after deadline: CapabilityDeadline) async throws -> CapabilityDeadline {
        let current = deadline.query
        try await Task.sleep(for: deadline.refreshDelay())

        while true {
            try Task.checkCancellation()
            guard deadline.safeWindow() > .zero else { throw URLError(.timedOut) }
            do {
                let replacement = try await loadCapability()
                try Task.checkCancellation()
                guard replacement.queryFingerprint == current.queryFingerprint else {
                    throw NeonRealtimeSubscriptionError.queryFingerprintChanged
                }
                guard replacement.hasValidCapability else { throw NeonRealtimeError.invalidSealedQuery }
                let next = CapabilityDeadline(replacement)
                if replacement.capability != current.capability,
                   replacement.expiresAt > current.expiresAt,
                   next.safeWindow() > .zero {
                    return next
                }
                // A cached envelope cannot extend the current authorization.
            } catch is LoaderFailure {
                // The stream stays valid until its capability expires, so no
                // failed request ends it early.
                try Task.checkCancellation()
            }

            let remaining = deadline.safeWindow()
            guard remaining > .zero else { throw URLError(.timedOut) }
            try await sleepBeforeRetry(min(.seconds(1), remaining))
        }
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
    static func recovery(from error: Error) -> Recovery? {
        if let loader = error as? LoaderFailure {
            switch loader.underlying {
            case is URLError, is NeonRealtimeSubscriptionError:
                return recovery(from: loader.underlying)
            default: return nil
            }
        }
        switch error {
        case NeonRealtimeSubscriptionError.sealHTTPStatus(let status):
            switch status {
            case 408, 429, 500...599: return .backoff
            default: return nil
            }
        case NeonRealtimeError.server(let code, _, _, let retryAfterMilliseconds):
            switch code {
            case "authorization_expired", "backend_overloaded", "backend_session_lost",
                 "backend_unavailable", "baseline_sync_failed", "fence_failed", "heartbeat_timeout",
                 "internal_error", "resource_exhausted", "service_unavailable", "slow_consumer",
                 "upstream_cancelled":
                if let retryAfterMilliseconds {
                    return .after(.milliseconds(Int64(retryAfterMilliseconds)))
                }
                return .backoff
            default:
                return nil
            }
        case let error as URLError:
            switch error.code {
            case .badURL, .unsupportedURL, .userAuthenticationRequired, .userCancelledAuthentication,
                 .appTransportSecurityRequiresSecureConnection, .serverCertificateHasBadDate,
                 .serverCertificateUntrusted, .serverCertificateHasUnknownRoot,
                 .serverCertificateNotYetValid, .clientCertificateRejected, .clientCertificateRequired: return nil
            default: return .backoff
            }
        case is CancellationError:
            return .backoff
        default:
            // A socket that the system closed, such as while an app is suspended,
            // can fail with the raw transport error instead of a URLError.
            let raw = error as NSError
            switch raw.domain {
            case NSPOSIXErrorDomain:
                switch POSIXErrorCode(rawValue: Int32(clamping: raw.code)) {
                case .ENOTCONN, .ECONNRESET, .ECONNABORTED, .ECONNREFUSED, .EPIPE, .ETIMEDOUT,
                     .ENETDOWN, .ENETRESET, .ENETUNREACH, .EHOSTDOWN, .EHOSTUNREACH, .EBADF,
                     .ENOTSOCK, .EINTR, .EAGAIN, .ECANCELED: return .backoff
                default: return nil
                }
            case NSOSStatusErrorDomain:
                // SecureTransport graceful, aborted and unannounced closes.
                return [-9805, -9806, -9816].contains(raw.code) ? .backoff : nil
            case "kCFErrorDomainCFNetwork":
                return recovery(from: URLError(URLError.Code(rawValue: raw.code)))
            default: return nil
            }
        }
    }
}
