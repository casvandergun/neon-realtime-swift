import Foundation
@testable import NeonRealtimeSwift
import Testing

/// Checks frame decoding against the reference SDK's own fixtures.
struct ProtocolFixtureTests {
    private static let files = ["realtime-protocol", "ordered-changes", "segment-rounds"]
    private static let clientTypes: Set = ["client_info", "subscribe", "renew", "unsubscribe"]

    @Test(arguments: files)
    func decodesEveryValidServerFrame(file: String) throws {
        let frames = try load(file, "valid").filter { !Self.clientTypes.contains($0["type"] as? String ?? "") }
        #expect(!frames.isEmpty)
        for frame in frames {
            #expect(throws: Never.self, "\(frame)") { try decode(frame) }
        }
    }

    @Test func rejectsEveryInvalidRefreshFrame() throws {
        // The reference SDK rejects unknown fields everywhere. This client ignores
        // them, except in a scope, where they would change what is replaced.
        let ignoredFields: [String: (Any) -> Bool] = [
            "baseline_sync_start": { frame in
                let frame = frame as? [String: Any]
                return frame?["round"] != nil || frame?["covered"] != nil
            },
            "baseline_sync_batch": { frame in
                let frame = frame as? [String: Any]
                let rows = frame?["rows"] as? [[String: Any]] ?? []
                return frame?["round"] != nil || rows.contains { $0["afterRowKey"] != nil }
            },
            "baseline_sync_end": { ($0 as? [String: Any])?["round"] != nil },
            "keyed_results": { frame in
                let changes = (frame as? [String: Any])?["changes"] as? [[String: Any]] ?? []
                return changes.contains { $0["op"] as? String == "remove" && $0["segment_tag"] != nil }
            },
            "segments_pending": { ($0 as? [String: Any])?["changes"] != nil },
        ]
        var rejected = 0
        for frame in try load("segment-rounds", "invalid") {
            let type = try #require(frame["type"] as? String)
            if ignoredFields[type]?(frame) == true { continue }
            #expect(throws: DecodingError.self, "\(frame)") { try decode(frame) }
            rejected += 1
        }
        #expect(rejected > 15)
    }

    private func load(_ file: String, _ key: String) throws -> [[String: Any]] {
        let url = try #require(Bundle.module.url(forResource: file + ".fixtures", withExtension: "json", subdirectory: "Fixtures"))
        let contents = try JSONSerialization.jsonObject(with: Data(contentsOf: url)) as? [String: [[String: Any]]]
        return try #require(contents?[key])
    }

    private func decode(_ frame: [String: Any]) throws {
        let decoder = JSONDecoder()
        decoder.keyDecodingStrategy = .convertFromSnakeCase
        _ = try decoder.decode(NeonServerMessage.self, from: JSONSerialization.data(withJSONObject: frame))
    }
}
