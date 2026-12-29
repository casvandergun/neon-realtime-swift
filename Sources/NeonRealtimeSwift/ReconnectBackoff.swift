/// The Realtime SDK's equal-jitter reconnect policy. One episode lasts until a
/// result has stayed live for the stability period.
struct ReconnectBackoff {
    static let stability = Duration.seconds(30)
    private static let base = Duration.seconds(1)
    private static let cap = Duration.seconds(60)
    private static let hintCap = Duration.seconds(30)

    /// Returns a value in 0..<1.
    let random: @Sendable () -> Double
    private var exponent = 0

    init(random: @escaping @Sendable () -> Double) {
        self.random = random
    }

    /// A server hint is a minimum wait and does not grow the exponential delay.
    mutating func next(hint: Duration?) -> Duration {
        if let hint {
            let hint = max(hint, .milliseconds(100))
            let ceiling = max(hint, min(hint * 2, Self.hintCap))
            return hint + (ceiling - hint) * random()
        }
        // Doubling six times already exceeds the cap.
        let full = min(Self.cap, Self.base * (1 << min(exponent, 6)))
        exponent += 1
        return full / 2 + full / 2 * random()
    }

    mutating func reset() {
        exponent = 0
    }
}
