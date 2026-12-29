/// A row change with the segment its row belongs to afterwards.
struct SegmentedChange: Sendable {
    let change: NeonChange
    var segmentTag: String?
}

/// A baseline row with its segment and its placement in an ordered round.
struct SegmentedRow: Sendable {
    let row: NeonRow
    var segmentTag: String?
    var afterRowID: String?
}

/// A committed publication that the consumer has not seen yet.
struct BufferedTick: Sendable {
    let sequence: UInt64
    let changes: [SegmentedChange]
    let transactionIDs: [String]
    let lsn: String
    /// The publication left a hole. A round delivers its missing rows.
    let isHole: Bool
    /// Visibility received after this tick, held until the tick is published.
    var heldVisibility: [NeonTransactionVisibility] = []

    var batch: NeonChangeBatch {
        NeonChangeBatch(changes: changes.map(\.change), transactionIDs: transactionIDs, lsn: lsn)
    }
}

/// The published row IDs and their segments. It holds no row values, which
/// belong to the consumer, but a round must name exactly the rows it removes.
struct SegmentMembership {
    // The inner nil is a row without a tag, which is its own one-row segment.
    private var tagsByRowID: [String: String?] = [:]
    private var rowIDsByTag: [String: Set<String>] = [:]

    init() {}

    init(_ rows: [SegmentedRow]) {
        tagsByRowID.reserveCapacity(rows.count)
        for row in rows {
            set(row.row.rowID, tag: row.segmentTag)
        }
    }

    func contains(_ rowID: String) -> Bool {
        tagsByRowID[rowID] != nil
    }

    mutating func apply(_ changes: [SegmentedChange]) {
        for item in changes {
            switch item.change {
            case .upsert(let row): set(row.rowID, tag: item.segmentTag)
            case .remove(let rowID): remove(rowID)
            case .move: break
            }
        }
    }

    /// The published rows that a round's selectors name.
    func rowIDs(in round: SegmentRound) -> [String] {
        round.tags.flatMap { rowIDsByTag[$0] ?? [] } + round.rowIDs.filter { rowID in
            if case .some(.none) = tagsByRowID[rowID] { return true }
            return false
        }
    }

    private mutating func set(_ rowID: String, tag: String?) {
        if let current = tagsByRowID[rowID] {
            if current == tag { return }
            remove(rowID)
        }
        guard let tag else {
            tagsByRowID.updateValue(nil, forKey: rowID)
            return
        }
        // Rows of a segment share one copy of its tag.
        let shared = rowIDsByTag.index(forKey: tag).map { rowIDsByTag[$0].key } ?? tag
        rowIDsByTag[shared, default: []].insert(rowID)
        tagsByRowID.updateValue(shared, forKey: rowID)
    }

    private mutating func remove(_ rowID: String) {
        guard let current = tagsByRowID.removeValue(forKey: rowID), let tag = current else { return }
        rowIDsByTag[tag]?.remove(rowID)
        if rowIDsByTag[tag]?.isEmpty == true {
            rowIDsByTag.removeValue(forKey: tag)
        }
    }
}

/// A partial refresh: the segments it replaces and the publications it covers.
/// A retry of the same round has an equal value.
struct SegmentRound: Sendable, Equatable {
    let tags: Set<String>
    let rowIDs: Set<String>
    let fromSequence: UInt64
    let throughSequence: UInt64
    let isOrdered: Bool
    let visibility: NeonTransactionVisibility

    /// A tagged row belongs to a round only by its tag, and an untagged row only
    /// by its ID.
    func includes(_ rowID: String, tag: String?) -> Bool {
        tag.map(tags.contains) ?? rowIDs.contains(rowID)
    }

    /// Merges the covered ticks and the round's rows into one change batch that
    /// takes the published result to the refreshed one.
    ///
    /// An unordered refresh removes every published row it touches before any
    /// upsert, so a consumer that keys rows by content never holds a key twice.
    /// An ordered refresh removes only rows that leave, and moves each of the
    /// round's rows into place.
    func merge(
        _ rows: [SegmentedRow],
        covering ticks: ArraySlice<BufferedTick>,
        into published: SegmentMembership
    ) throws -> [SegmentedChange] {
        var touched = TouchedRows(published: published)
        for item in ticks.lazy.flatMap(\.changes) {
            switch item.change {
            case .upsert(let row):
                touched.upsert(item, rowID: row.rowID, isPlaced: touched.isPlaced(row.rowID))
            case .remove(let rowID):
                touched.remove(rowID)
            case .move:
                throw NeonRealtimeError.protocolViolation("Move in a refreshed publication")
            }
        }

        // Segments are judged after the covered ticks, which can move a row out.
        for rowID in published.rowIDs(in: self) where touched[rowID] == nil {
            touched.remove(rowID)
        }
        for rowID in touched.order {
            if let upsert = touched[rowID]?.upsert, includes(rowID, tag: upsert.segmentTag) {
                touched.remove(rowID)
            }
        }

        var moves: [SegmentedChange] = []
        var previous: String?
        for item in rows {
            let rowID = item.row.rowID
            guard !touched.isShown(rowID) else {
                throw NeonRealtimeError.protocolViolation("Refreshed row is still shown outside its scope")
            }
            if isOrdered {
                let anchor = item.afterRowID ?? previous
                if let anchor, !touched.isShown(anchor) {
                    throw NeonRealtimeError.protocolViolation("Refreshed row follows a missing row")
                }
                moves.append(SegmentedChange(change: .move(rowID: rowID, afterRowID: anchor)))
                previous = rowID
            }
            touched.upsert(
                SegmentedChange(change: .upsert(item.row), segmentTag: item.segmentTag),
                rowID: rowID,
                isPlaced: true
            )
        }

        var removals: [SegmentedChange] = []
        var upserts: [SegmentedChange] = []
        for rowID in touched.order {
            guard let row = touched[rowID] else { continue }
            if isOrdered, row.upsert != nil, !row.isPlaced {
                throw NeonRealtimeError.protocolViolation("Ordered refresh adds a row without a position")
            }
            if published.contains(rowID), row.upsert == nil || !isOrdered {
                removals.append(SegmentedChange(change: .remove(rowID: rowID)))
            }
            if let upsert = row.upsert {
                upserts.append(upsert)
            }
        }
        return removals + upserts + moves
    }
}

/// The net effect of a refresh on each row it touches, in first-touch order.
private struct TouchedRows {
    struct Row {
        /// The final contents, or nil when the refresh removes the row.
        let upsert: SegmentedChange?
        /// The row kept its published position or the round gives it one.
        let isPlaced: Bool
    }

    let published: SegmentMembership
    private(set) var order: [String] = []
    private var rows: [String: Row] = [:]

    init(published: SegmentMembership) {
        self.published = published
    }

    subscript(rowID: String) -> Row? { rows[rowID] }

    func isShown(_ rowID: String) -> Bool {
        rows[rowID].map { $0.upsert != nil } ?? published.contains(rowID)
    }

    func isPlaced(_ rowID: String) -> Bool {
        rows[rowID].map { $0.upsert != nil && $0.isPlaced } ?? published.contains(rowID)
    }

    mutating func upsert(_ change: SegmentedChange, rowID: String, isPlaced: Bool) {
        update(rowID, to: Row(upsert: change, isPlaced: isPlaced))
    }

    mutating func remove(_ rowID: String) {
        update(rowID, to: Row(upsert: nil, isPlaced: false))
    }

    private mutating func update(_ rowID: String, to row: Row) {
        if rows.updateValue(row, forKey: rowID) == nil {
            order.append(rowID)
        }
    }
}
