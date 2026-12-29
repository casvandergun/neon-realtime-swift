struct NeonSubscriptionState {
    private struct Baseline {
        let version: NeonServerMessage.BaselineVersion
        let visibility: NeonTransactionVisibility
        /// Nil for an epoch's first baseline, which replaces the whole result.
        let round: SegmentRound?
        var nextBatch: UInt64 = 0
        var rows: [SegmentedRow] = []
        var keys: Set<String> = []
    }

    private struct Publication {
        let id: String
        var nextBody: UInt64 = 0
        var transactionIDs: [NeonWireID]?
        var changes: [SegmentedChange] = []
        var isHole = false
        var reset: NeonServerMessage.Reset.Target?
    }

    static let requestID = "1"

    private var liveID: NeonWireID?
    private var epoch: UInt64 = 0
    private var nextSequence: UInt64?
    private var columns: [NeonColumn] = []
    private var latestBaselineAttempt: UInt64 = 0
    private var baseline: Baseline?
    /// Committed ticks the consumer has not seen. After a snapshot it is empty or
    /// starts with the first hole.
    private var backlog: [BufferedTick] = []
    private var membership = SegmentMembership()
    /// Set by the first round. It holds for the subscription, across resets.
    private var isOrdered: Bool?
    private var publication: Publication?
    private var hasSnapshot = false

    mutating func apply(_ message: NeonServerMessage) throws -> [NeonRealtimeEvent] {
        switch message {
        case .subscribed(let admission):
            try admit(admission)
        case .baselineStart(let version, let scope, let visibility):
            try requireOutsidePublication()
            guard try isCurrent(version) else { return [] }
            guard version.baselineSyncAttempt.value > latestBaselineAttempt else {
                throw NeonRealtimeError.protocolViolation("Unexpected baseline start")
            }
            let round = try round(for: scope, visibility: visibility)
            latestBaselineAttempt = version.baselineSyncAttempt.value
            baseline = Baseline(version: version, visibility: visibility, round: round)
        case .baselineBatch(let version, let index, let rows):
            try requireOutsidePublication()
            guard try isCurrent(version) else { return [] }
            guard baseline?.version == version, baseline?.nextBatch == UInt64(index) else {
                throw NeonRealtimeError.protocolViolation("Unexpected baseline batch")
            }
            for row in rows {
                try validate(row.row)
                guard baseline?.keys.insert(row.row.rowID).inserted == true else {
                    throw NeonRealtimeError.protocolViolation("Duplicate baseline row ID")
                }
                if let round = baseline?.round, !round.includes(row.row.rowID, tag: row.segmentTag) {
                    throw NeonRealtimeError.protocolViolation("Refreshed row is outside its scope")
                }
            }
            baseline?.rows.append(contentsOf: rows)
            baseline?.nextBatch += 1
        case .baselineEnd(let version, let batchCount):
            try requireOutsidePublication()
            guard try isCurrent(version) else { return [] }
            guard let baseline, baseline.version == version,
                  baseline.nextBatch == UInt64(batchCount) else {
                throw NeonRealtimeError.protocolViolation("Unexpected baseline end")
            }
            self.baseline = nil
            if let round = baseline.round {
                return try install(round, rows: baseline.rows)
            }
            hasSnapshot = true
            membership = SegmentMembership(baseline.rows)
            // Publications received during baseline sync are newer than that
            // baseline. Those from the first hole on wait for a round.
            let snapshot = NeonSnapshot(
                columns: columns,
                rows: baseline.rows.map(\.row),
                visibility: baseline.visibility,
                bufferedBatches: releaseTicks().map(\.batch)
            )
            return [.snapshot(snapshot)]
        case .open(let id):
            guard publication == nil, !id.isEmpty, id.utf8.count <= 64 else {
                throw NeonRealtimeError.protocolViolation("Invalid publication opening")
            }
            publication = Publication(id: id)
        case .results(let results):
            try stage(results)
        case .segmentsPending(let pending):
            try stage(pending)
        case .reset(let reset):
            try stage(reset)
        case .commit(let commit):
            return try finish(commit)
        case .progress(let visibility):
            try requireOutsidePublication()
            guard hasSnapshot else { return [] }
            guard backlog.isEmpty else {
                // It can cover transactions whose rows are still being refreshed.
                let last = backlog.count - 1
                if backlog[last].heldVisibility.last != visibility {
                    backlog[last].heldVisibility.append(visibility)
                }
                return []
            }
            return [.progress(visibility)]
        case .failure(let failure):
            try validate(failure)
            throw failure.error
        case .warning, .pong:
            break
        case .ready, .ping, .renewed, .unsubscribed:
            throw NeonRealtimeError.protocolViolation("Unexpected server message")
        }
        return []
    }

    private mutating func admit(_ admission: NeonServerMessage.Admission) throws {
        guard liveID == nil, String(admission.requestId.value) == Self.requestID else {
            throw NeonRealtimeError.protocolViolation("Unexpected subscription admission")
        }
        let columns = admission.columns.map(\.value)
        var names = Set<[UInt8]>()
        guard !columns.isEmpty, columns.allSatisfy({ column in
            let expectedCodec: NeonColumn.Codec = column.typeOID == 17 ? .bytes : .postgresText
            return !column.name.isEmpty && names.insert(Array(column.name.utf8)).inserted &&
                column.typeOID > 0 && column.codec == expectedCodec
        }) else {
            throw NeonRealtimeError.protocolViolation("Invalid result columns")
        }
        liveID = admission.liveId
        epoch = admission.epoch.value
        nextSequence = admission.firstSequence.value
        self.columns = columns
    }

    private func isCurrent(_ version: NeonServerMessage.BaselineVersion) throws -> Bool {
        guard liveID == version.liveId, version.epoch.value <= epoch else {
            throw NeonRealtimeError.protocolViolation("Invalid baseline subscription or epoch")
        }
        return version.epoch.value == epoch && version.baselineSyncAttempt.value >= latestBaselineAttempt
    }

    /// Validates a baseline's scope. An epoch starts with a full baseline, and
    /// only rounds follow it.
    private mutating func round(
        for scope: NeonServerMessage.Scope,
        visibility: NeonTransactionVisibility
    ) throws -> SegmentRound? {
        guard case .selected(let selection) = scope else {
            guard !hasSnapshot else {
                throw NeonRealtimeError.protocolViolation("Unexpected baseline start")
            }
            return nil
        }
        guard hasSnapshot else {
            throw NeonRealtimeError.protocolViolation("Partial refresh before the first baseline")
        }
        var tags = Set<String>()
        var rowIDs = Set<String>()
        for selector in selection.selectors {
            switch selector {
            case .tag(let tag): tags.insert(tag)
            case .row(let rowID): rowIDs.insert(rowID)
            }
        }
        let round = SegmentRound(
            tags: tags,
            rowIDs: rowIDs,
            fromSequence: selection.covered.fromSequence.value,
            throughSequence: selection.covered.throughSequence.value,
            isOrdered: selection.ordered == true,
            visibility: visibility
        )
        guard let first = backlog.first, let last = backlog.last,
              round.fromSequence == first.sequence,
              (first.sequence...last.sequence).contains(round.throughSequence) else {
            throw NeonRealtimeError.protocolViolation("Invalid partial refresh range")
        }
        if let current = baseline?.round, current != round {
            throw NeonRealtimeError.protocolViolation("Retry changed its partial refresh")
        }
        guard isOrdered == nil || isOrdered == round.isOrdered else {
            throw NeonRealtimeError.protocolViolation("Partial refresh changed the result's ordering")
        }
        isOrdered = round.isOrdered
        return round
    }

    /// Publishes a finished round with the ticks it covers as one batch, then the
    /// later ticks up to the next hole, then the visibility they were holding.
    private mutating func install(_ round: SegmentRound, rows: [SegmentedRow]) throws -> [NeonRealtimeEvent] {
        let coveredCount = Int(round.throughSequence - round.fromSequence) + 1
        let covered = backlog.prefix(coveredCount)
        let changes = try round.merge(rows, covering: covered, into: membership)
        try validateMoveOrder(changes.map(\.change))
        let batch = NeonChangeBatch(
            changes: changes.map(\.change),
            transactionIDs: covered.flatMap(\.transactionIDs),
            lsn: covered.last?.lsn ?? ""
        )
        let heldVisibility = covered.flatMap(\.heldVisibility)
        membership.apply(changes)
        backlog.removeFirst(coveredCount)
        let later = releaseTicks()
        return [.changes(batch)] + later.map { .changes($0.batch) }
            + ([round.visibility] + heldVisibility + later.flatMap(\.heldVisibility)).map { .progress($0) }
    }

    /// Takes the buffered ticks before the first hole and records their rows.
    private mutating func releaseTicks() -> [BufferedTick] {
        let ticks = Array(backlog.prefix { !$0.isHole })
        backlog.removeFirst(ticks.count)
        for tick in ticks {
            membership.apply(tick.changes)
        }
        return ticks
    }

    private func requireOutsidePublication() throws {
        guard publication == nil else {
            throw NeonRealtimeError.protocolViolation("Publication interrupted before commit")
        }
    }

    private mutating func advanceBody(id: String, index: UInt32) throws {
        guard publication?.id == id, publication?.nextBody == UInt64(index) else {
            throw NeonRealtimeError.protocolViolation("Unexpected publication body")
        }
        publication?.nextBody += 1
    }

    private mutating func stage(_ results: NeonServerMessage.Results) throws {
        try advanceBody(id: results.publicationId, index: results.index)
        guard !results.targets.isEmpty else { return }
        try stage(results.targets, transactionIDs: results.txids)
        let changes = results.changes.map(\.value)
        for case .upsert(let row) in changes.lazy.map(\.change) {
            try validate(row)
        }
        publication?.changes.append(contentsOf: changes)
    }

    private mutating func stage(_ pending: NeonServerMessage.SegmentsPending) throws {
        try advanceBody(id: pending.publicationId, index: pending.index)
        guard !pending.targets.isEmpty else { return }
        try stage(pending.targets, transactionIDs: pending.txids)
        publication?.isHole = true
    }

    /// Every body of a publication carries the same sequence and transactions.
    private mutating func stage(
        _ targets: [NeonServerMessage.ChangeTarget],
        transactionIDs: [NeonWireID]
    ) throws {
        guard targets.count == 1, let target = targets.first,
              target.liveId == liveID, target.epoch.value == epoch,
              target.sequence.value == nextSequence, publication?.reset == nil,
              publication?.transactionIDs == nil || publication?.transactionIDs == transactionIDs else {
            throw NeonRealtimeError.protocolViolation("Invalid publication change target")
        }
        publication?.transactionIDs = transactionIDs
    }

    private mutating func stage(_ reset: NeonServerMessage.Reset) throws {
        try advanceBody(id: reset.publicationId, index: reset.index)
        guard !reset.targets.isEmpty else { return }
        guard reset.targets.count == 1, let target = reset.targets.first,
              target.liveId == liveID, target.epoch.value > epoch,
              publication?.transactionIDs == nil, publication?.reset == nil else {
            throw NeonRealtimeError.protocolViolation("Invalid publication reset target")
        }
        publication?.reset = target
    }

    private mutating func finish(_ commit: NeonServerMessage.Commit) throws -> [NeonRealtimeEvent] {
        guard let publication, publication.id == commit.publicationId,
              publication.nextBody == UInt64(commit.bodyCount) else {
            throw NeonRealtimeError.protocolViolation("Unexpected publication commit")
        }
        self.publication = nil
        if let reset = publication.reset {
            epoch = reset.epoch.value
            nextSequence = reset.firstSequence.value
            latestBaselineAttempt = 0
            baseline = nil
            backlog.removeAll()
            hasSnapshot = false
            return [.resetRequired]
        }
        guard let transactionIDs = publication.transactionIDs, let sequence = nextSequence else {
            return []
        }
        try validateMoveOrder(publication.changes.map(\.change))
        nextSequence = sequence == UInt64.max ? nil : sequence + 1
        backlog.append(BufferedTick(
            sequence: sequence,
            changes: publication.changes,
            transactionIDs: transactionIDs.map { String($0.value) },
            lsn: commit.frontier.lsn,
            isHole: publication.isHole
        ))
        // A hole, and every tick after one, waits for a round.
        guard hasSnapshot else { return [] }
        return releaseTicks().map { .changes($0.batch) }
    }

    private func validate(_ row: NeonRow) throws {
        guard row.values.count == columns.count else {
            throw NeonRealtimeError.protocolViolation("Row value count differs from columns")
        }
        for (cell, column) in zip(row.values, columns) {
            switch (cell, column.codec) {
            case (.text, .bytes), (.bytes, .postgresText):
                throw NeonRealtimeError.protocolViolation("Row value does not match its column codec")
            default:
                break
            }
        }
    }

    private func validate(_ failure: NeonServerMessage.Failure) throws {
        if let requested = failure.requestId,
           liveID != nil || String(requested.value) != Self.requestID {
            throw NeonRealtimeError.protocolViolation("Rejection for an unknown request")
        }
        if let rejected = failure.liveId, rejected != liveID {
            throw NeonRealtimeError.protocolViolation("Error for an unknown subscription")
        }
    }
}

// Check the whole ordered patch before publishing it. Membership-dependent
// checks belong to the consumer, which owns the installed result.
private func validateMoveOrder(_ changes: [NeonChange]) throws {
    let moved = Set(changes.compactMap { change -> String? in
        if case .move(let id, _) = change { return id }
        return nil
    })
    guard !moved.isEmpty else { return }

    var contents = Set<String>()
    var removed = Set<String>()
    var placed = Set<String>()
    var predecessors = Set<String?>()
    for change in changes {
        switch change {
        case .upsert(let row):
            guard placed.isEmpty, contents.insert(row.rowID).inserted else {
                throw NeonRealtimeError.protocolViolation("Invalid upsert in ordered patch")
            }
        case .remove(let id):
            guard placed.isEmpty, contents.insert(id).inserted else {
                throw NeonRealtimeError.protocolViolation("Invalid removal in ordered patch")
            }
            removed.insert(id)
        case .move(let id, let predecessor):
            guard id != predecessor, !removed.contains(id),
                  predecessors.insert(predecessor).inserted else {
                throw NeonRealtimeError.protocolViolation("Invalid move in ordered patch")
            }
            if let predecessor,
               removed.contains(predecessor) || (moved.contains(predecessor) && !placed.contains(predecessor)) {
                throw NeonRealtimeError.protocolViolation("Invalid move predecessor")
            }
            guard placed.insert(id).inserted else {
                throw NeonRealtimeError.protocolViolation("Duplicate move in ordered patch")
            }
        }
    }
}
