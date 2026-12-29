import Foundation
@testable import NeonRealtimeSwift
import Testing

private let a = digest("a"), b = digest("b"), c = digest("c"), d = digest("d"), e = digest("e")
private let tag1 = digest("1"), tag2 = digest("2")

/// The behaviors follow the reference SDK's segment round tests.
struct SegmentRoundTests {
    @Test func refreshPublishesOneAtomicBatchAndHoldsConfirmationsUntilThen() throws {
        var session = try Session(rows: [row(a, "a", tag1), row(b, "b", tag1), row(c, "c", tag2)])
        // Tick 1 needs a refresh of the first segment and moves b out of it.
        // Tick 2 moves c into it.
        #expect(try session.tick(11, [upsert(b, "b2", tag2)], hole: true).isEmpty)
        #expect(try session.tick(12, [upsert(c, "c2", tag1)]).isEmpty)
        #expect(try session.progress(12).isEmpty)

        #expect(try session.start(attempt: 2, .tags([tag1]), covering: 1...2, through: 12).isEmpty)
        #expect(try session.batch(attempt: 2, [row(a, "a3", tag1), row(c, "c3", tag1)]).isEmpty)
        let events = try session.end(attempt: 2, batches: 1)

        try #require(events.count == 3)
        guard case .changes(let batch) = events[0] else {
            Issue.record("Expected the refresh as one change batch")
            return
        }
        #expect(batch.transactionIDs == ["11", "12"])
        #expect(batch.lsn == "0/12")
        // Every touched row is removed first, so content keys never collide.
        #expect(Set(batch.changes.prefix(3).map(describe)) == ["remove a", "remove b", "remove c"])
        #expect(Set(batch.changes.dropFirst(3).map(describe)) == ["upsert a=a3", "upsert b=b2", "upsert c=c3"])
        #expect(events.dropFirst().allSatisfy { $0 == .progress(visibility(through: 12)) })

        // Ordinary changes continue once the hole is filled.
        #expect(try session.tick(13, [remove(b)]).map(describe) == ["changes 13: remove b"])
    }

    @Test func laterTicksStayHeldFromTheNextHole() throws {
        var session = try Session(rows: [row(a, "a", tag1)])
        try session.tick(11, hole: true)
        try session.tick(12, [upsert(b, "b")])
        try session.progress(12)
        try session.tick(13, hole: true)
        try session.progress(13)
        try session.tick(14, [upsert(c, "c")])

        let first = try session.round(attempt: 2, .tags([tag1]), covering: 1...1, through: 11, [row(a, "a2", tag1)])
        #expect(first.map(describe) == [
            "changes 11: remove a, upsert a=a2",
            "changes 12: upsert b=b",
            "progress 11",
            "progress 12",
        ])
        let second = try session.round(attempt: 3, .tags([tag1]), covering: 3...4, through: 14)
        #expect(second.map(describe) == ["changes 13 14: remove a, upsert c=c", "progress 14", "progress 13"])
    }

    @Test func firstSnapshotIncludesOnlyBatchesBeforeAHole() throws {
        var session = try Session()
        try session.start(attempt: 1)
        try session.tick(11, [upsert(b, "b")])
        try session.tick(12, hole: true)
        try session.tick(13, [upsert(c, "c")])
        try session.batch(attempt: 1, [row(a, "a", tag1)])
        let events = try session.end(attempt: 1, batches: 1)
        guard events.count == 1, case .snapshot(let snapshot) = events[0] else {
            Issue.record("Expected only a snapshot")
            return
        }
        #expect(snapshot.bufferedBatches.map(\.transactionIDs) == [["11"]])
        #expect(try session.round(
            attempt: 2, .tags([tag1]), covering: 2...3, through: 13, [row(a, "a2", tag1)]
        ).map(describe) == ["changes 12 13: remove a, upsert c=c, upsert a=a2", "progress 13"])
    }

    @Test func rowSelectorNamesOnlyAnUntaggedRow() throws {
        var session = try Session(rows: [row(a, "a", tag1), row(b, "b"), row(c, "c")])
        try session.tick(11, hole: true)
        // c joins a segment that the refresh does not name.
        try session.tick(12, [upsert(c, "c2", tag2)])
        #expect(try session.round(attempt: 2, .rows([a, b, c]), covering: 1...2, through: 12).map(describe) == [
            "changes 11 12: remove c, remove b, upsert c=c2", "progress 12",
        ])
    }

    @Test func rowsTheConsumerNeverSawAreNotRemoved() throws {
        var session = try Session(rows: [row(a, "a")])
        try session.tick(11, hole: true)
        try session.tick(12, [upsert(b, "b", tag1), remove(b)])
        #expect(try session.round(attempt: 2, .tags([tag1]), covering: 1...2, through: 12).map(describe) == [
            "changes 11 12: ", "progress 12",
        ])
    }

    @Test func retryReplacesTheEarlierAttemptsRows() throws {
        var session = try Session(rows: [row(a, "a", tag1)])
        try session.tick(11, hole: true)
        try session.start(attempt: 2, .tags([tag1]), covering: 1...1, through: 11)
        try session.batch(attempt: 2, [row(b, "stale", tag1)])
        try session.start(attempt: 3, .tags([tag1]), covering: 1...1, through: 11)
        #expect(try session.end(attempt: 2, batches: 1).isEmpty)
        try session.batch(attempt: 3, [row(a, "a2", tag1)])
        #expect(try session.end(attempt: 3, batches: 1).map(describe) == [
            "changes 11: remove a, upsert a=a2", "progress 11",
        ])
    }

    @Test func resetDiscardsAnUnfinishedRefreshAndItsConfirmations() throws {
        var session = try Session(rows: [row(a, "a", tag1)])
        try session.tick(11, hole: true)
        try session.progress(11)
        try session.start(attempt: 2, .tags([tag1]), covering: 1...1, through: 11)
        #expect(try session.reset() == [.resetRequired])

        try session.start(attempt: 1, through: 12)
        try session.batch(attempt: 1, [row(b, "b")])
        let events = try session.end(attempt: 1, batches: 1)
        guard events.count == 1, case .snapshot(let snapshot) = events[0] else {
            Issue.record("Expected only a replacement snapshot")
            return
        }
        #expect(snapshot.rows.map(\.rowID) == [b])
        #expect(snapshot.bufferedBatches.isEmpty)
        #expect(try session.tick(13, [remove(b)]).map(describe) == ["changes 13: remove b"])
    }

    @Test func orderedRefreshPlacesItsRows() throws {
        var session = try Session(rows: [row(a, "a"), row(b, "b", tag1), row(c, "c", tag1), row(d, "d")])
        try session.tick(11, hole: true)
        // Placements in later ticks follow the refresh.
        try session.tick(12, [upsert(d, "d2"), move(d, after: nil)])
        #expect(try session.round(
            attempt: 2, .tags([tag1]), covering: 1...1, ordered: true, through: 11,
            [row(e, "e", tag1, after: a), row(c, "c2", tag1)]
        ).map(describe) == [
            "changes 11: remove b, upsert c=c2, upsert e=e, move e after a, move c after e",
            "changes 12: upsert d=d2, move d after head",
            "progress 11",
        ])
    }

    enum InvalidRefresh: CaseIterable {
        case withoutHole, beforeFirstBaseline, startsAfterHole, endsBeyondReceived, endsBeforeStart, fullWhileLive
        case rowOutsideScope, rowShownUnderAnotherTag, coveredMove, changedRetry, changedOrdering
        case missingAnchor, unplacedRow, duplicateRow
    }

    @Test(arguments: InvalidRefresh.allCases)
    func rejects(_ refresh: InvalidRefresh) throws {
        let message = switch refresh {
        case .withoutHole, .startsAfterHole, .endsBeyondReceived, .endsBeforeStart: "Invalid partial refresh range"
        case .beforeFirstBaseline: "Partial refresh before the first baseline"
        case .fullWhileLive: "Unexpected baseline start"
        case .rowOutsideScope: "Refreshed row is outside its scope"
        case .rowShownUnderAnotherTag: "Refreshed row is still shown outside its scope"
        case .coveredMove: "Move in a refreshed publication"
        case .changedRetry: "Retry changed its partial refresh"
        case .changedOrdering: "Partial refresh changed the result's ordering"
        case .missingAnchor: "Refreshed row follows a missing row"
        case .unplacedRow: "Ordered refresh adds a row without a position"
        case .duplicateRow: "Duplicate baseline row ID"
        }
        let violation = NeonRealtimeError.protocolViolation(message)
        var session = refresh == .beforeFirstBaseline
            ? try Session()
            : try Session(rows: [row(a, "a", tag1), row(b, "b", tag2)])
        if refresh != .withoutHole {
            try session.tick(11, hole: true)
            try session.tick(12, refresh == .coveredMove ? [move(b, after: nil)] : [], hole: true)
        }
        let scope = Session.Scope.tags([tag1])

        switch refresh {
        case .withoutHole, .beforeFirstBaseline:
            #expect(throws: violation) { try session.start(attempt: 2, scope, covering: 1...1) }
        case .startsAfterHole:
            #expect(throws: violation) { try session.start(attempt: 2, scope, covering: 2...2) }
        case .endsBeyondReceived:
            #expect(throws: violation) { try session.start(attempt: 2, scope, covering: 1...3) }
        case .endsBeforeStart:
            try session.round(attempt: 2, scope, covering: 1...1, [row(a, "a", tag1)])
            #expect(throws: violation) { try session.start(attempt: 3, scope, covering: 2...2, throughSequence: 1) }
        case .fullWhileLive:
            #expect(throws: violation) { try session.start(attempt: 2) }
        case .rowOutsideScope:
            // A tagged row belongs to a scope only by its tag.
            try session.start(attempt: 2, .rows([a]), covering: 1...1)
            #expect(throws: violation) { try session.batch(attempt: 2, [row(a, "a", tag1)]) }
        case .duplicateRow:
            try session.start(attempt: 2, scope, covering: 1...1)
            #expect(throws: violation) { try session.batch(attempt: 2, [row(a, "a", tag1), row(a, "a", tag1)]) }
        case .rowShownUnderAnotherTag:
            #expect(throws: violation) { try session.round(attempt: 2, scope, covering: 1...1, [row(b, "b", tag1)]) }
        case .coveredMove:
            #expect(throws: violation) { try session.round(attempt: 2, scope, covering: 1...2, ordered: true) }
        case .changedRetry:
            try session.start(attempt: 2, scope, covering: 1...1)
            #expect(throws: violation) { try session.start(attempt: 3, scope, covering: 1...2) }
        case .changedOrdering:
            // The ordering belongs to the subscription and survives a reset.
            try session.round(attempt: 2, scope, covering: 1...2, ordered: true)
            try session.reset()
            try session.start(attempt: 1)
            try session.end(attempt: 1, batches: 0)
            try session.tick(13, hole: true)
            #expect(throws: violation) { try session.start(attempt: 2, scope, covering: 1...1) }
        case .missingAnchor:
            #expect(throws: violation) {
                try session.round(attempt: 2, scope, covering: 1...1, ordered: true, [row(c, "c", tag1, after: a)])
            }
        case .unplacedRow:
            var session = try Session(rows: [row(a, "a")])
            try session.tick(11, [upsert(b, "b", tag2)], hole: true)
            #expect(throws: violation) { try session.round(attempt: 2, scope, covering: 1...1, ordered: true) }
        }
    }
}

/// Builds the frames of one subscription and feeds them through the decoder.
private struct Session {
    enum Scope {
        case all
        case tags([String])
        case rows([String])
    }

    private var state = NeonSubscriptionState()
    private var epoch = 1
    private var sequence = 0
    private var publication = 0

    init() throws {
        try receive(["type": "subscribed", "request_id": "1", "live_id": "7", "epoch": "1", "first_sequence": "1",
                     "columns": [["name": "value", "type_oid": 25, "typmod": -1, "codec": "pg_text"]]])
    }

    init(rows: [[String: Any]]) throws {
        try self.init()
        try start(attempt: 1)
        try batch(attempt: 1, rows)
        try end(attempt: 1, batches: 1)
    }

    @discardableResult
    mutating func start(
        attempt: Int,
        _ scope: Scope = .all,
        covering covered: ClosedRange<Int> = 1...1,
        throughSequence: Int? = nil,
        ordered: Bool = false,
        through transactionID: UInt64 = 0
    ) throws -> [NeonRealtimeEvent] {
        var fields: [String: Any]
        switch scope {
        case .all: fields = ["kind": "all"]
        case .tags(let tags): fields = ["kind": "selected", "selectors": tags.map { ["segment_tag": $0] }]
        case .rows(let rows): fields = ["kind": "selected", "selectors": rows.map { ["row_key": $0] }]
        }
        if case .all = scope {} else {
            fields["covered"] = ["from_sequence": "\(covered.lowerBound)",
                                 "through_sequence": "\(throughSequence ?? covered.upperBound)"]
            if ordered { fields["ordered"] = true }
        }
        return try receive(baseline("start", attempt, ["scope": fields, "mvcc": mvcc(transactionID)]))
    }

    @discardableResult
    mutating func batch(attempt: Int, _ rows: [[String: Any]]) throws -> [NeonRealtimeEvent] {
        try receive(baseline("batch", attempt, ["index": 0, "rows": rows]))
    }

    @discardableResult
    mutating func end(attempt: Int, batches: Int) throws -> [NeonRealtimeEvent] {
        try receive(baseline("end", attempt, ["batch_count": batches]))
    }

    @discardableResult
    mutating func round(
        attempt: Int,
        _ scope: Scope,
        covering covered: ClosedRange<Int>,
        ordered: Bool = false,
        through transactionID: UInt64 = 0,
        _ rows: [[String: Any]] = []
    ) throws -> [NeonRealtimeEvent] {
        let started = try start(attempt: attempt, scope, covering: covered, ordered: ordered, through: transactionID)
        #expect(try started.isEmpty && batch(attempt: attempt, rows).isEmpty)
        return try end(attempt: attempt, batches: 1)
    }

    @discardableResult
    mutating func tick(
        _ transactionID: Int, _ changes: [[String: Any]] = [], hole: Bool = false
    ) throws -> [NeonRealtimeEvent] {
        sequence += 1
        let body: [String: Any] = [
            "txids": ["\(transactionID)"],
            "targets": [["live_id": "7", "epoch": "\(epoch)", "sequence": "\(sequence)"]],
        ]
        var bodies = [body.merging(["type": "keyed_results", "changes": changes]) { $1 }]
        if hole { bodies.append(body.merging(["type": "segments_pending"]) { $1 }) }
        return try publish(bodies, lsn: "0/\(transactionID)")
    }

    @discardableResult
    mutating func reset() throws -> [NeonRealtimeEvent] {
        epoch += 1
        sequence = 0
        return try publish([[
            "type": "reset_required",
            "targets": [["live_id": "7", "epoch": "\(epoch)", "first_sequence": "1"]],
        ]], lsn: "0/1")
    }

    @discardableResult
    mutating func progress(_ transactionID: UInt64) throws -> [NeonRealtimeEvent] {
        try receive(["type": "progress", "mvcc": mvcc(transactionID)])
    }

    private mutating func publish(_ bodies: [[String: Any]], lsn: String) throws -> [NeonRealtimeEvent] {
        publication += 1
        let id = "p\(publication)"
        #expect(try receive(["type": "open", "publication_id": id]).isEmpty)
        for (index, body) in bodies.enumerated() {
            #expect(try receive(body.merging(["publication_id": id, "index": index]) { $1 }).isEmpty)
        }
        return try receive([
            "type": "commit", "publication_id": id, "body_count": bodies.count, "frontier": ["lsn": lsn],
        ])
    }

    private func baseline(_ kind: String, _ attempt: Int, _ fields: [String: Any]) -> [String: Any] {
        fields.merging([
            "type": "baseline_sync_\(kind)", "live_id": "7", "epoch": "\(epoch)", "baseline_sync_attempt": "\(attempt)",
        ]) { $1 }
    }

    private func mvcc(_ transactionID: UInt64) -> [String: Any] {
        ["xmin": "\(transactionID + 1)", "xmax": "\(transactionID + 1)", "xip": [String]()]
    }

    @discardableResult
    private mutating func receive(_ frame: [String: Any]) throws -> [NeonRealtimeEvent] {
        let decoder = JSONDecoder()
        decoder.keyDecodingStrategy = .convertFromSnakeCase
        return try state.apply(decoder.decode(
            NeonServerMessage.self, from: JSONSerialization.data(withJSONObject: frame)
        ))
    }
}

private func digest(_ character: Character) -> String {
    String(repeating: character, count: 64)
}

private func row(_ id: String, _ value: String, _ tag: String? = nil, after: String? = nil) -> [String: Any] {
    var row: [String: Any] = ["row_key": id, "values": [value]]
    row["segment_tag"] = tag
    row["after_row_key"] = after
    return row
}

private func upsert(_ id: String, _ value: String, _ tag: String? = nil) -> [String: Any] {
    row(id, value, tag).merging(["op": "upsert"]) { $1 }
}

private func remove(_ id: String) -> [String: Any] {
    ["op": "remove", "row_key": id]
}

private func move(_ id: String, after predecessor: String?) -> [String: Any] {
    ["op": "move", "row_key": id, "after_row_key": predecessor ?? NSNull()]
}

private func visibility(through transactionID: UInt64) -> NeonTransactionVisibility {
    NeonTransactionVisibility(xmin: transactionID + 1, xmax: transactionID + 1, inProgress: [])
}

private func describe(_ change: NeonChange) -> String {
    switch change {
    case .upsert(let row):
        guard case .text(let value)? = row.values.first else { return "unexpected cell" }
        return "upsert \(row.rowID.prefix(1))=\(value)"
    case .remove(let id): return "remove \(id.prefix(1))"
    case .move(let id, let after): return "move \(id.prefix(1)) after \(after?.prefix(1) ?? "head")"
    }
}

private func describe(_ event: NeonRealtimeEvent) -> String {
    switch event {
    case .snapshot: "snapshot"
    case .changes(let batch):
        "changes \(batch.transactionIDs.joined(separator: " ")): \(batch.changes.map(describe).joined(separator: ", "))"
    case .progress(let visibility): "progress \(visibility.xmax - 1)"
    case .resetRequired: "reset"
    }
}
