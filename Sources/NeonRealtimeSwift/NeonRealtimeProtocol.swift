import Foundation

// Neon encodes these integers as canonical nonzero decimal strings.
struct NeonWireID: Decodable, Equatable, Sendable {
    let value: UInt64

    init(from decoder: any Decoder) throws {
        let container = try decoder.singleValueContainer()
        let text = try container.decode(String.self)
        guard let number = UInt64(text), number > 0, String(number) == text else {
            throw DecodingError.dataCorruptedError(in: container, debugDescription: "Invalid decimal identifier")
        }
        value = number
    }
}

/// A 32-byte digest in lowercase hex, which names a row or a segment.
private struct WireDigest: Decodable {
    let value: String

    init(from decoder: any Decoder) throws {
        let container = try decoder.singleValueContainer()
        let text = try container.decode(String.self)
        guard text.utf8.count == 64,
              text.utf8.allSatisfy({ (48...57).contains($0) || (97...102).contains($0) }) else {
            throw DecodingError.dataCorruptedError(in: container, debugDescription: "Invalid digest")
        }
        value = text
    }
}

private extension KeyedDecodingContainer {
    /// These fields are optional but never null.
    func decodeDigestIfPresent(forKey key: Key) throws -> String? {
        contains(key) ? try decode(WireDigest.self, forKey: key).value : nil
    }
}

enum NeonServerMessage: Decodable {
    case ready
    case ping(String)
    case pong
    case subscribed(Admission)
    case baselineStart(BaselineVersion, Scope, NeonTransactionVisibility)
    case baselineBatch(BaselineVersion, index: UInt32, rows: [SegmentedRow])
    case baselineEnd(BaselineVersion, batchCount: UInt32)
    case open(String)
    case results(Results)
    case segmentsPending(SegmentsPending)
    case reset(Reset)
    case commit(Commit)
    case progress(NeonTransactionVisibility)
    case warning(code: String, message: String)
    case failure(Failure)
    case renewed(liveID: NeonWireID)
    case unsubscribed

    struct Admission: Decodable {
        struct Column: Decodable {
            let name: String
            let typeOid: UInt32
            let typmod: Int32
            let codec: NeonColumn.Codec

            var value: NeonColumn {
                NeonColumn(name: name, typeOID: typeOid, typeModifier: typmod, codec: codec)
            }
        }

        let requestId: NeonWireID
        let liveId: NeonWireID
        let epoch: NeonWireID
        let firstSequence: NeonWireID
        let columns: [Column]
    }

    struct BaselineVersion: Decodable, Equatable {
        let liveId: NeonWireID
        let epoch: NeonWireID
        let baselineSyncAttempt: NeonWireID
    }

    /// What a baseline replaces: the whole result, or the segments a round names.
    enum Scope: Decodable {
        case all
        case selected(Selection)

        struct Selection: Decodable {
            struct Covered: Decodable {
                let fromSequence: NeonWireID
                let throughSequence: NeonWireID
            }

            let selectors: [Selector]
            let covered: Covered
            let ordered: Bool?
        }

        enum Selector: Decodable {
            case tag(String)
            case row(String)

            private enum CodingKeys: String, CodingKey {
                case segmentTag, rowKey
            }

            init(from decoder: any Decoder) throws {
                let container = try decoder.container(keyedBy: CodingKeys.self)
                switch container.allKeys {
                case [.segmentTag]:
                    self = .tag(try container.decode(WireDigest.self, forKey: .segmentTag).value)
                case [.rowKey]:
                    self = .row(try container.decode(WireDigest.self, forKey: .rowKey).value)
                default:
                    throw DecodingError.dataCorrupted(.init(
                        codingPath: decoder.codingPath, debugDescription: "Invalid segment selector"
                    ))
                }
            }
        }

        private enum Kind: String, Decodable {
            case all, selected
        }

        private enum CodingKeys: String, CodingKey {
            case kind, selectors, covered, ordered
        }

        init(from decoder: any Decoder) throws {
            let container = try decoder.container(keyedBy: CodingKeys.self)
            switch try container.decode(Kind.self, forKey: .kind) {
            case .all:
                // Installing a mislabeled round as a full baseline would drop rows.
                guard container.allKeys == [.kind] else {
                    throw DecodingError.dataCorruptedError(
                        forKey: .kind, in: container, debugDescription: "Full baseline with a selection"
                    )
                }
                self = .all
            case .selected:
                let selection = try Selection(from: decoder)
                guard !selection.selectors.isEmpty,
                      selection.ordered == true || !container.contains(.ordered) else {
                    throw DecodingError.dataCorruptedError(
                        forKey: .selectors, in: container, debugDescription: "Invalid selected scope"
                    )
                }
                self = .selected(selection)
            }
        }
    }

    struct ChangeTarget: Decodable {
        let liveId: NeonWireID
        let epoch: NeonWireID
        let sequence: NeonWireID
    }

    struct Results: Decodable {
        let publicationId: String
        let index: UInt32
        let txids: [NeonWireID]
        let targets: [ChangeTarget]
        let changes: [WireChange]
    }

    struct SegmentsPending: Decodable {
        let publicationId: String
        let index: UInt32
        let txids: [NeonWireID]
        let targets: [ChangeTarget]
    }

    struct Reset: Decodable {
        struct Target: Decodable {
            let liveId: NeonWireID
            let epoch: NeonWireID
            let firstSequence: NeonWireID
        }

        let publicationId: String
        let index: UInt32
        let targets: [Target]
    }

    struct Commit: Decodable {
        struct Frontier: Decodable {
            let lsn: String
        }

        let publicationId: String
        let bodyCount: UInt32
        let frontier: Frontier
    }

    struct Failure: Decodable {
        let requestId: NeonWireID?
        let liveId: NeonWireID?
        let code: String
        let message: String
        let sqlstate: String?
        let retryAfterMs: UInt32?

        var error: NeonRealtimeError {
            .server(code: code, message: message, sqlState: sqlstate, retryAfterMilliseconds: retryAfterMs)
        }
    }

    private struct Visibility: Decodable {
        let xmin: NeonWireID
        let xmax: NeonWireID
        let xip: [NeonWireID]

        func validated() throws -> NeonTransactionVisibility {
            let lower = xmin.value
            let upper = xmax.value
            let inProgress = Set(xip.map(\.value))
            guard lower <= upper, inProgress.allSatisfy({ $0 >= lower && $0 < upper }) else {
                throw NeonRealtimeError.protocolViolation("Invalid transaction visibility")
            }
            return NeonTransactionVisibility(xmin: lower, xmax: upper, inProgress: inProgress)
        }
    }

    private struct WireRow: Decodable {
        let value: SegmentedRow

        private enum CodingKeys: String, CodingKey {
            case rowKey, values, segmentTag, afterRowKey
        }

        init(from decoder: any Decoder) throws {
            let container = try decoder.container(keyedBy: CodingKeys.self)
            value = SegmentedRow(
                row: NeonRow(
                    rowID: try container.decode(WireDigest.self, forKey: .rowKey).value,
                    values: try container.decode([NeonCell].self, forKey: .values)
                ),
                segmentTag: try container.decodeDigestIfPresent(forKey: .segmentTag),
                afterRowID: try container.decodeDigestIfPresent(forKey: .afterRowKey)
            )
        }
    }

    struct WireChange: Decodable {
        let value: SegmentedChange

        private enum Operation: String, Decodable {
            case upsert, remove, move
        }

        private enum CodingKeys: String, CodingKey {
            case op, rowKey, values, segmentTag, afterRowKey
        }

        init(from decoder: any Decoder) throws {
            let container = try decoder.container(keyedBy: CodingKeys.self)
            let key = try container.decode(WireDigest.self, forKey: .rowKey).value
            switch try container.decode(Operation.self, forKey: .op) {
            case .upsert:
                let values = try container.decode([NeonCell].self, forKey: .values)
                value = SegmentedChange(
                    change: .upsert(NeonRow(rowID: key, values: values)),
                    segmentTag: try container.decodeDigestIfPresent(forKey: .segmentTag)
                )
            case .remove:
                value = SegmentedChange(change: .remove(rowID: key))
            case .move:
                guard container.contains(.afterRowKey) else {
                    throw DecodingError.keyNotFound(
                        CodingKeys.afterRowKey,
                        .init(codingPath: decoder.codingPath, debugDescription: "Missing move predecessor")
                    )
                }
                let predecessor = try container.decodeIfPresent(WireDigest.self, forKey: .afterRowKey)
                value = SegmentedChange(change: .move(rowID: key, afterRowID: predecessor?.value))
            }
        }
    }

    private enum Kind: String, Decodable {
        case ready, ping, pong, subscribed, open, commit, progress, renewed, unsubscribed
        case baselineStart = "baseline_sync_start"
        case baselineBatch = "baseline_sync_batch"
        case baselineEnd = "baseline_sync_end"
        case results = "keyed_results"
        case segmentsPending = "segments_pending"
        case reset = "reset_required"
        case warning = "client_warning"
        case subscribeRejected = "subscribe_rejected"
        case subscriptionError = "subscription_error"
        case connectionError = "connection_error"
    }

    private enum CodingKeys: String, CodingKey {
        case type, token, publicationId, scope, mvcc, index, rows, batchCount, requestId, liveId, code, message
    }

    init(from decoder: any Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        switch try container.decode(Kind.self, forKey: .type) {
        case .ready:
            self = .ready
        case .ping:
            self = .ping(try container.decode(String.self, forKey: .token))
        case .pong:
            _ = try container.decode(String.self, forKey: .token)
            self = .pong
        case .subscribed:
            self = .subscribed(try Admission(from: decoder))
        case .baselineStart:
            self = .baselineStart(
                try BaselineVersion(from: decoder),
                try container.decode(Scope.self, forKey: .scope),
                try container.decode(Visibility.self, forKey: .mvcc).validated()
            )
        case .baselineBatch:
            self = .baselineBatch(
                try BaselineVersion(from: decoder),
                index: try container.decode(UInt32.self, forKey: .index),
                rows: try container.decode([WireRow].self, forKey: .rows).map(\.value)
            )
        case .baselineEnd:
            self = .baselineEnd(
                try BaselineVersion(from: decoder),
                batchCount: try container.decode(UInt32.self, forKey: .batchCount)
            )
        case .open:
            self = .open(try container.decode(String.self, forKey: .publicationId))
        case .results:
            self = .results(try Results(from: decoder))
        case .segmentsPending:
            self = .segmentsPending(try SegmentsPending(from: decoder))
        case .reset:
            self = .reset(try Reset(from: decoder))
        case .commit:
            self = .commit(try Commit(from: decoder))
        case .progress:
            self = .progress(try container.decode(Visibility.self, forKey: .mvcc).validated())
        case .warning:
            self = .warning(
                code: try container.decode(String.self, forKey: .code),
                message: try container.decode(String.self, forKey: .message)
            )
        case .subscribeRejected:
            _ = try container.decode(NeonWireID.self, forKey: .requestId)
            self = .failure(try Failure(from: decoder))
        case .subscriptionError:
            _ = try container.decode(NeonWireID.self, forKey: .liveId)
            self = .failure(try Failure(from: decoder))
        case .connectionError:
            self = .failure(try Failure(from: decoder))
        case .renewed:
            self = .renewed(liveID: try container.decode(NeonWireID.self, forKey: .liveId))
        case .unsubscribed:
            self = .unsubscribed
        }
    }
}
