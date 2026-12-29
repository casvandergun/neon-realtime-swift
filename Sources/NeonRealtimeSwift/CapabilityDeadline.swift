import Foundation

/// Capture timing at receipt, before admission or acknowledgement can delay use.
struct CapabilityDeadline: Sendable {
    let query: SealedLiveQuery
    private let deadline: ContinuousClock.Instant
    private let lead: Duration

    init(_ query: SealedLiveQuery, wall: Date = .now, now: ContinuousClock.Instant = .now) {
        self.query = query
        let remaining = Self.wallRemaining(query, wall)
        let lifetime = query.issuedAt.map { Duration.seconds((Double(query.expiresAt) - Double($0)) / 1_000) }
        let estimate = max(.zero, min(remaining, lifetime ?? remaining))
        deadline = now.advanced(by: estimate)
        lead = max(.seconds(10), (lifetime ?? estimate) / 3)
    }

    private static func wallRemaining(_ query: SealedLiveQuery, _ wall: Date) -> Duration {
        .seconds(Double(query.expiresAt) / 1_000 - wall.timeIntervalSince1970)
    }

    func remaining(wall: Date = .now, now: ContinuousClock.Instant = .now) -> Duration {
        min(Self.wallRemaining(query, wall), now.duration(to: deadline))
    }

    func refreshDelay(wall: Date = .now, now: ContinuousClock.Instant = .now) -> Duration {
        let left = remaining(wall: wall, now: now)
        // Avoid a tight resealing loop with short-lived capabilities.
        return max(.zero, max(left - lead, (left - .seconds(5)) / 2))
    }

    func safeWindow(wall: Date = .now, now: ContinuousClock.Instant = .now) -> Duration {
        remaining(wall: wall, now: now) - .seconds(5)
    }
}
