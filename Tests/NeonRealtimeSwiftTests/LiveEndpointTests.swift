import Foundation
import NeonRealtimeSwift
import Testing

private let environment = ProcessInfo.processInfo.environment
private let realtimeURL = environment["NEON_REALTIME_URL"].flatMap(URL.init(string:))
private let sealURL = environment["NEON_REALTIME_SEAL_URL"].flatMap(URL.init(string:))

/// Connects to a real Neon branch. The seal URL accepts a POST and returns a
/// sealed query as JSON. Skipped unless both variables are set.
@Test(.enabled(if: realtimeURL != nil && sealURL != nil), .timeLimit(.minutes(1)))
func liveEndpointServesProtocolV4() async throws {
    let endpoint = try #require(realtimeURL)
    let seal = try #require(sealURL)
    let subscription = RealtimeClient(url: endpoint).subscription {
        var request = URLRequest(url: seal)
        request.httpMethod = "POST"
        let (data, response) = try await URLSession.shared.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else {
            throw NeonRealtimeSubscriptionError.sealHTTPStatus(status)
        }
        return try JSONDecoder().decode(SealedLiveQuery.self, from: data)
    }
    for try await update in await subscription.updates() {
        if case .event(.snapshot(let snapshot)) = update {
            #expect(!snapshot.columns.isEmpty)
            await subscription.stop()
            return
        }
    }
    Issue.record("The stream ended before a snapshot")
}
