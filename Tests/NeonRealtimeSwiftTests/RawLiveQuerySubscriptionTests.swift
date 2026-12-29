import Foundation
@testable import NeonRealtimeSwift
import os
import Testing

@Suite("Logical Neon subscriptions", .timeLimit(.minutes(1)))
struct RawLiveQuerySubscriptionTests {
    @Test
    func keepsTheSameStreamAcrossReconnect() async throws {
        let first = AsyncThrowingStream<NeonRealtimeEvent, Error>.makeStream()
        let second = AsyncThrowingStream<NeonRealtimeEvent, Error>.makeStream()
        let calls = OSAllocatedUnfairLock(initialState: 0)
        let delays = OSAllocatedUnfairLock(initialState: [Duration]())
        let subscription = RawLiveQuerySubscription(
            loadQuery: {
                let attempt = calls.withLock { count in
                    count += 1
                    return count
                }
                if attempt == 2 { throw NeonRealtimeSubscriptionError.sealHTTPStatus(503) }
                return makeQuery(capability: "cap-\(attempt)")
            },
            subscribe: { query in query.capability == "cap-1" ? first.stream : second.stream },
            sleepBeforeRetry: { delay in delays.withLock { $0.append(delay) } },
            random: { 0 }
        )
        let original = snapshot(xmax: 10)
        let replacement = snapshot(xmax: 20)
        var updates = await subscription.updates().makeAsyncIterator()
        first.continuation.yield(.snapshot(original))
        #expect(try await updates.next() == .stateChanged(.connecting))
        #expect(try await updates.next() == .event(.snapshot(original)))
        #expect(try await updates.next() == .stateChanged(.live))

        first.continuation.finish(throwing: NeonRealtimeError.server(
            code: "upstream_cancelled",
            message: "Cancelled",
            sqlState: nil,
            retryAfterMilliseconds: 4_500
        ))
        #expect(try await updates.next() == .stateChanged(.reconnecting))
        second.continuation.yield(.snapshot(replacement))
        #expect(try await updates.next() == .event(.snapshot(replacement)))
        #expect(try await updates.next() == .stateChanged(.live))
        #expect(delays.withLock { $0 } == [.milliseconds(4_500), .milliseconds(500)])
        #expect(calls.withLock { $0 } == 3)

        await subscription.stop()
        #expect(try await updates.next() == .stateChanged(.stopped))
        #expect(try await updates.next() == nil)
        second.continuation.finish()
    }

    @Test
    func retainsQueryIdentityAfterStopAndRejectsAConcurrentConsumer() async throws {
        let frames = AsyncThrowingStream<NeonRealtimeEvent, Error>.makeStream()
        defer { frames.continuation.finish() }
        let query = OSAllocatedUnfairLock(initialState: makeQuery())
        let opens = OSAllocatedUnfairLock(initialState: 0)
        let subscription = RawLiveQuerySubscription(
            loadQuery: { query.withLock { $0 } },
            subscribe: { _ in
                opens.withLock { $0 += 1 }
                return frames.stream
            }
        )
        let baseline = snapshot(xmax: 10)
        var first = await subscription.updates().makeAsyncIterator()
        frames.continuation.yield(.snapshot(baseline))
        #expect(try await first.next() == .stateChanged(.connecting))
        #expect(try await first.next() == .event(.snapshot(baseline)))
        #expect(try await first.next() == .stateChanged(.live))

        var duplicate = await subscription.updates().makeAsyncIterator()
        await #expect(throws: NeonRealtimeSubscriptionError.alreadyActive) {
            _ = try await duplicate.next()
        }

        await subscription.stop()
        query.withLock { $0 = makeQuery(fingerprint: "another-query") }
        var nextRun = await subscription.updates().makeAsyncIterator()
        #expect(try await nextRun.next() == .stateChanged(.connecting))
        #expect(try await nextRun.next() == .stateChanged(.failed))
        await #expect(throws: NeonRealtimeSubscriptionError.queryFingerprintChanged) {
            _ = try await nextRun.next()
        }
        #expect(await subscription.state == .failed)
        #expect(opens.withLock { $0 } == 1)
    }

    @Test
    func cancellingTheConsumerStopsReconnectBackoff() async throws {
        let sleeping = AsyncStream<Void>.makeStream()
        let cancelled = AsyncStream<Void>.makeStream()
        defer {
            sleeping.continuation.finish()
            cancelled.continuation.finish()
        }
        let loads = OSAllocatedUnfairLock(initialState: 0)
        let subscription = RawLiveQuerySubscription(
            loadQuery: {
                loads.withLock { $0 += 1 }
                throw NeonRealtimeSubscriptionError.sealHTTPStatus(503)
            },
            subscribe: { _ in AsyncThrowingStream { $0.finish() } },
            sleepBeforeRetry: { _ in
                sleeping.continuation.yield(())
                do {
                    try await Task.sleep(for: .seconds(30))
                } catch {
                    cancelled.continuation.yield(())
                    throw error
                }
            }
        )
        let consumer = Task {
            for try await _ in await subscription.updates() {}
        }
        defer { consumer.cancel() }

        var backoff = sleeping.stream.makeAsyncIterator()
        try #require(await backoff.next() != nil)
        consumer.cancel()
        try await consumer.value
        var stopped = cancelled.stream.makeAsyncIterator()
        try #require(await stopped.next() != nil)
        #expect(await subscription.state == .stopped)
        #expect(loads.withLock { $0 } == 1)
    }

    @Test(arguments: [400, 401, 403, 404, 408, 429, 500, 503])
    func distinguishesTransientSealHTTPFailures(status: Int) {
        let recovery = RawLiveQuerySubscription.recovery(
            from: NeonRealtimeSubscriptionError.sealHTTPStatus(status)
        )
        #expect(recovery == ([408, 429, 500, 503].contains(status) ? .backoff : nil))
    }

    @Test
    func retriesTransportErrorsAndEndsOnPermanentOnes() {
        struct LoaderFailure: Error {}
        let retried: [any Error] = [
            URLError(.networkConnectionLost), URLError(.secureConnectionFailed), URLError(.cancelled),
            NSError(domain: NSOSStatusErrorDomain, code: -9806),
            POSIXError(.ENOTCONN), NSError(domain: NSPOSIXErrorDomain, code: 53),
            NSError(domain: "kCFErrorDomainCFNetwork", code: 2), CancellationError(),
        ]
        for error in retried {
            #expect(RawLiveQuerySubscription.recovery(from: error) == .backoff, "\(error)")
        }
        let permanent: [any Error] = [
            URLError(.badURL), URLError(.userAuthenticationRequired), LoaderFailure(),
            URLError(.serverCertificateUntrusted), URLError(.clientCertificateRejected),
            POSIXError(.EACCES), NSError(domain: NSOSStatusErrorDomain, code: -9807),
            NeonRealtimeSubscriptionError.queryFingerprintChanged, NeonRealtimeError.protocolViolation("Bad frame"),
        ]
        for error in permanent {
            #expect(RawLiveQuerySubscription.recovery(from: error) == nil, "\(error)")
        }
    }

    @Test
    func socketErrorFromApplicationLoaderIsTerminal() async throws {
        let subscription = RawLiveQuerySubscription(
            loadQuery: { throw POSIXError(.ENOTCONN) },
            subscribe: { _ in AsyncThrowingStream { $0.finish() } }
        )
        var updates = await subscription.updates().makeAsyncIterator()
        #expect(try await updates.next() == .stateChanged(.connecting))
        #expect(try await updates.next() == .stateChanged(.failed))
        await #expect(throws: POSIXError(.ENOTCONN)) { _ = try await updates.next() }
        await subscription.stop()
    }

    @Test
    func reconnectsAfterASocketErrorAndReportsEachFailure() async throws {
        let first = AsyncThrowingStream<NeonRealtimeEvent, Error>.makeStream()
        let second = AsyncThrowingStream<NeonRealtimeEvent, Error>.makeStream()
        let loads = OSAllocatedUnfairLock(initialState: 0)
        let failures = OSAllocatedUnfairLock(initialState: [NeonRealtimeConnectionFailure]())
        let subscription = RawLiveQuerySubscription(
            loadQuery: {
                let attempt = loads.withLock { count in
                    count += 1
                    return count
                }
                // A signed-out request waits once the query has been sealed.
                if attempt == 3 { throw NeonRealtimeSubscriptionError.sealHTTPStatus(401) }
                return makeQuery(capability: "cap-\(attempt)", fingerprint: attempt == 4 ? "another-query" : "query")
            },
            subscribe: { query in query.capability == "cap-1" ? first.stream : second.stream },
            onConnectionFailure: { failure in failures.withLock { $0.append(failure) } },
            sleepBeforeRetry: { _ in },
            random: { 0 }
        )
        let baseline = snapshot(xmax: 10)
        let replacement = snapshot(xmax: 20)
        var updates = await subscription.updates().makeAsyncIterator()
        first.continuation.yield(.snapshot(baseline))
        #expect(try await updates.next() == .stateChanged(.connecting))
        #expect(try await updates.next() == .event(.snapshot(baseline)))
        #expect(try await updates.next() == .stateChanged(.live))

        first.continuation.finish(throwing: POSIXError(.ENOTCONN))
        #expect(try await updates.next() == .stateChanged(.reconnecting))
        second.continuation.yield(.snapshot(replacement))
        #expect(try await updates.next() == .event(.snapshot(replacement)))
        #expect(try await updates.next() == .stateChanged(.live))

        second.continuation.finish(throwing: POSIXError(.ECONNABORTED))
        #expect(try await updates.next() == .stateChanged(.reconnecting))
        #expect(try await updates.next() == .stateChanged(.failed))
        await #expect(throws: NeonRealtimeSubscriptionError.queryFingerprintChanged) {
            _ = try await updates.next()
        }
        let reported = failures.withLock { $0 }
        #expect(reported.map { ($0.error as? POSIXError)?.code } == [.ENOTCONN, .ECONNABORTED, nil, nil])
        #expect(reported.map(\.retryDelay) == [.milliseconds(500), .seconds(1), .seconds(2), nil])
    }

    @Test
    func retryNowEndsABackoffButNotAServerRetryTime() async throws {
        let waits = AsyncStream<Duration>.makeStream()
        let loads = OSAllocatedUnfairLock(initialState: 0)
        let subscription = RawLiveQuerySubscription(
            loadQuery: {
                loads.withLock { $0 += 1 }
                return makeQuery()
            },
            subscribe: { _ in
                AsyncThrowingStream { continuation in
                    let hinted = loads.withLock { $0 } == 2
                    continuation.finish(throwing: hinted ? NeonRealtimeError.server(
                        code: "backend_overloaded", message: "Busy", sqlState: nil, retryAfterMilliseconds: 40_000
                    ) : URLError(.networkConnectionLost))
                }
            },
            sleepBeforeRetry: { delay in
                waits.continuation.yield(delay)
                try await Task.sleep(for: .seconds(30))
            },
            random: { 0 }
        )
        let consumer = Task { for try await _ in await subscription.updates() {} }
        var started = waits.stream.makeAsyncIterator()
        #expect(await started.next() == .milliseconds(500))
        await subscription.retryNow()
        #expect(await started.next() == .seconds(40))
        await subscription.retryNow()
        try await Task.sleep(for: .milliseconds(100))
        #expect(loads.withLock { $0 } == 2)
        #expect(await subscription.state == .reconnecting)
        await subscription.stop()
        try await consumer.value
    }

    @Test
    func backoffMatchesTheJavaScriptPolicy() {
        var lowest = ReconnectBackoff { 0 }
        let delays = (0..<8).map { _ in lowest.next(hint: nil) }
        #expect(delays == [.milliseconds(500), .seconds(1), .seconds(2), .seconds(4),
                           .seconds(8), .seconds(16), .seconds(30), .seconds(30)])
        lowest.reset()
        #expect(lowest.next(hint: nil) == .milliseconds(500))

        var middle = ReconnectBackoff { 0.5 }
        #expect(middle.next(hint: .seconds(4)) == .seconds(6))
        #expect(middle.next(hint: .seconds(20)) == .seconds(25))
        #expect(middle.next(hint: .seconds(40)) == .seconds(40))
        #expect(middle.next(hint: .zero) == .milliseconds(150))
        #expect(middle.next(hint: nil) == .milliseconds(750))
    }
}

private func makeQuery(capability: String = "fixture", fingerprint: String = "query") -> SealedLiveQuery {
    SealedLiveQuery(capability: capability, queryFingerprint: fingerprint, expiresAt: 1)
}

private func snapshot(xmax: UInt64) -> NeonSnapshot {
    NeonSnapshot(
        columns: [],
        rows: [],
        visibility: NeonTransactionVisibility(xmin: 1, xmax: xmax, inProgress: []),
        bufferedBatches: []
    )
}
