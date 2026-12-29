import Foundation
import NeonRealtimeSwift
import Testing

private let environment = ProcessInfo.processInfo.environment
private let realtimeURL = environment["NEON_REALTIME_URL"].flatMap(URL.init(string:))
private let testServer = environment["NEON_REALTIME_TEST_SERVER"].flatMap(URL.init(string:))

/// Runs against a real Neon branch through `LiveTests/run.mjs`, which seals the
/// queries and writes the rows. Skipped by a plain `swift test`.
@Suite(.enabled(if: realtimeURL != nil && testServer != nil))
struct LiveEndpointTests {
    @Test(.timeLimit(.minutes(1)))
    func loadsAQueryAndConfirmsWrites() async throws {
        let branch = try LiveBranch()
        let existing = try await branch.write("insert", "existing")
        var result = try await branch.subscribe()

        try await result.waitForSnapshot()
        #expect(result.columns == ["id", "body"])
        try await result.wait(for: existing)
        #expect(result.bodies == ["existing"])

        try await result.wait(for: branch.write("insert", "added"))
        #expect(result.bodies == ["added", "existing"])

        try await result.wait(for: branch.write("update", "changed"))
        #expect(result.bodies == ["changed", "changed"])

        try await result.wait(for: branch.write("delete", "changed"))
        #expect(result.bodies == [])
        await result.stop()
    }

    @Test(.timeLimit(.minutes(2)))
    func reconnectsAndCatchesUpOnMissedWrites() async throws {
        let branch = try LiveBranch()
        var result = try await branch.subscribe()
        try await result.waitForSnapshot()

        await branch.dropConnections()
        try await result.wait(for: branch.write("insert", "missed"))
        #expect(result.bodies == ["missed"])
        #expect(result.snapshots >= 2)
        #expect(branch.failures.count >= 1)

        try await result.wait(for: branch.write("insert", "next"))
        #expect(result.bodies == ["missed", "next"])
        await result.stop()
    }

    @Test(.timeLimit(.minutes(3)))
    func renewsWithoutLosingTheConnection() async throws {
        let branch = try LiveBranch()
        var result = try await branch.subscribe()
        try await result.waitForSnapshot()

        // Past the first capability's expiry, only a renewal keeps the stream open.
        let expiry = try #require(branch.expiries.values.first)
        let wait = Double(expiry) / 1_000 - Date().timeIntervalSince1970 + 5
        try await Task.sleep(for: .seconds(max(0, wait)))

        try await result.wait(for: branch.write("insert", "after renewal"))
        #expect(result.bodies == ["after renewal"])
        #expect(branch.expiries.count >= 2)
        #expect(branch.failures.count == 0)
        await result.stop()
    }
}

private final class Log<Value: Sendable>: @unchecked Sendable {
    private let lock = NSLock()
    private var storage: [Value] = []

    var values: [Value] { lock.withLock { storage } }
    var count: Int { values.count }
    func append(_ value: Value) { lock.withLock { storage.append(value) } }
}

/// One test's private rows on the shared test branch.
private struct LiveBranch: Sendable {
    let failures = Log<String>()
    let expiries = Log<Int64>()
    private let endpoint: URL
    private let server: URL
    private let scope = UUID().uuidString
    private let session = URLSession(configuration: .ephemeral)

    init() throws {
        endpoint = try #require(realtimeURL)
        server = try #require(testServer)
    }

    func subscribe() async throws -> LiveResult {
        let subscription = RealtimeClient(url: endpoint, session: session)
            .onConnectionFailure { [failures] in failures.append("\($0.error)") }
            .subscription {
                let query = try await post("seal", as: SealedLiveQuery.self)
                expiries.append(query.expiresAt)
                return query
            }
        return LiveResult(subscription, await subscription.updates())
    }

    /// Commits one statement and returns its transaction ID.
    func write(_ action: String, _ body: String) async throws -> String {
        struct Written: Decodable { let txid: String }
        return try await post(action, body: body, as: Written.self).txid
    }

    /// Closes the WebSocket below the client, as a network failure would.
    func dropConnections() async {
        for task in await session.allTasks { task.cancel() }
    }

    private func post<Response: Decodable>(
        _ path: String, body: String? = nil, as type: Response.Type
    ) async throws -> Response {
        var request = URLRequest(url: server.appendingPathComponent(path))
        request.httpMethod = "POST"
        request.httpBody = try JSONEncoder().encode(["scope": scope, "body": body])
        let (data, response) = try await URLSession.shared.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard status == 200 else { throw NeonRealtimeSubscriptionError.sealHTTPStatus(status) }
        return try JSONDecoder().decode(type, from: data)
    }
}

/// Applies events in order, as an app's store would.
private struct LiveResult {
    private(set) var columns: [String] = []
    private(set) var snapshots = 0
    private var rows: [String: String] = [:]
    private var transactionIDs: Set<String> = []
    private var visibility: NeonTransactionVisibility?
    private let subscription: RawLiveQuerySubscription
    private var updates: AsyncThrowingStream<RawLiveQuerySubscription.Update, Error>.Iterator

    init(
        _ subscription: RawLiveQuerySubscription,
        _ updates: AsyncThrowingStream<RawLiveQuerySubscription.Update, Error>
    ) {
        self.subscription = subscription
        self.updates = updates.makeAsyncIterator()
    }

    var bodies: [String] { rows.values.sorted() }

    func stop() async { await subscription.stop() }

    mutating func waitForSnapshot() async throws {
        while snapshots == 0 { try await applyNext() }
    }

    /// Returns once the stream has confirmed a committed transaction.
    mutating func wait(for transactionID: String) async throws {
        let id = try #require(UInt64(transactionID))
        while !transactionIDs.contains(transactionID),
              visibility?.includes(committedTransactionID: id) != true {
            try await applyNext()
        }
    }

    private mutating func applyNext() async throws {
        guard let update = try await updates.next() else {
            try Task.checkCancellation()
            throw URLError(.networkConnectionLost)
        }
        guard case .event(let event) = update else { return }
        switch event {
        case .snapshot(let snapshot):
            snapshots += 1
            columns = snapshot.columns.map(\.name)
            rows = [:]
            for row in snapshot.rows { try apply(.upsert(row)) }
            for batch in snapshot.bufferedBatches { try apply(batch) }
            visibility = snapshot.visibility
        case .changes(let batch):
            try apply(batch)
        case .progress(let progress):
            visibility = progress
        case .resetRequired:
            break
        }
    }

    private mutating func apply(_ batch: NeonChangeBatch) throws {
        for change in batch.changes { try apply(change) }
        transactionIDs.formUnion(batch.transactionIDs)
    }

    private mutating func apply(_ change: NeonChange) throws {
        switch change {
        case .upsert(let row):
            guard row.values.count == 2, case .text(let body) = row.values[1] else {
                throw NeonRealtimeError.protocolViolation("Unexpected row shape")
            }
            rows[row.rowID] = body
        case .remove(let rowID):
            rows[rowID] = nil
        case .move:
            break
        }
    }
}
