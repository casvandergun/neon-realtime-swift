# NeonRealtimeSwift

A Swift client for the [Neon Realtime v4 protocol](https://neon.com/docs/realtime/sdks/typescript). It streams snapshots, committed change batches, progress, and reset events for a sealed query. It supports iOS 16 and macOS 13 or later and uses Swift tools 6.0.

## Installation

Add the package and link the `NeonRealtimeSwift` product to your target.

```swift
dependencies: [
    .package(url: "https://github.com/casvandergun/neon-realtime-swift.git", from: "0.3.0")
]
```

## Subscribing

Pass a `wss://` or `https://` endpoint to the client. HTTPS URLs are opened over WSS, preserving the path and query. Plain `ws://` is limited to loopback hosts.

A `RealtimeClient` creates a `RawLiveQuerySubscription` for a `SealedLiveQuery`. The subscription keeps streaming across recoverable disconnects. Its loader supplies a fresh capability for the same SQL and parameters on connection attempts and before expiry. Successful renewal keeps the active WebSocket and row IDs. Change batches continue without a replacement snapshot.

```swift
import NeonRealtimeSwift

let client = RealtimeClient(url: realtimeWebSocketURL)
let subscription = client.subscription(loadQuery: api.sealTodos)
for try await update in await subscription.updates() {
    switch update {
    case .stateChanged(let state):
        showStatus(state)
    case .event(let event):
        applyRealtimeEvent(event)
    }
}
```

The subscription calls `loadQuery` while the stream is healthy to obtain a capability with a later expiry. Have your authenticated endpoint seal the same SQL and parameters on every request and return the fresh envelope. For HTTP errors, throw `NeonRealtimeSubscriptionError.sealHTTPStatus(statusCode)`. While the current capability is valid, the client retries any failed `loadQuery` call every second. If the capability expires or Neon does not acknowledge renewal, the client reconnects and obtains a replacement snapshot.

For a fresh 60-second capability, renewal starts about 20 seconds before expiry. Include the optional `issuedAt` timestamp alongside `expiresAt` (both Unix milliseconds) to limit the effect of a slow device clock. If the current capability has five seconds or less left when a renewal would be sent, the client reconnects for a replacement snapshot. A server `protocol_error` during an unanswered renewal allows one reconnect, and an accepted renewal restores that allowance. Other protocol errors end the stream.

The subscription also reconnects after transport errors, including common raw socket disconnects. It ends on errors that another attempt cannot fix, such as certificate trust failures, or a changed query. Until `loadQuery` first succeeds, HTTP statuses other than 408, 429, and 5xx and unknown errors from it also end the subscription. After that, the client keeps retrying them, so call `stop()` when the user signs out.

Reconnect waits follow the JavaScript SDK: about one second at first, doubling up to a minute, with random jitter. The delay starts over after a result has stayed live for 30 seconds. Call `await subscription.retryNow()` when the network returns or the app enters the foreground to skip a pending wait. A retry time set by Neon is always respected. To log why connections are lost, create the client with `RealtimeClient(url: url).onConnectionFailure { failure in ... }`. A nil `failure.retryDelay` means that the subscription has ended.

A replacement snapshot starts a new row ID namespace. Call `await subscription.stop()` or cancel the consuming task to stop sync. The same handle can start again with the same query.

### Partial refreshes

When Neon cannot express a commit as row changes, it refreshes only the affected part of the result. The subscription stays `live` and the last complete result stays valid while the refresh is loading. The client then emits the refresh and the commits it covers as one `.changes` event. Apply it atomically, like any other batch.

Commits that arrive during a refresh, and the progress that would confirm them, are held until their rows are complete. A transaction ID or visibility proof is therefore never emitted before the rows it covers.

### Upgrading to 0.3

The client offers only `neon.realtime.v4` and has no fallback to earlier versions. The public API is unchanged. Before you ship the upgrade, check that your endpoint selects v4. The check needs no credentials:

```sh
curl --http1.1 -sSi -m 5 "https://<your-realtime-endpoint>" \
  -H "Connection: Upgrade" -H "Upgrade: websocket" \
  -H "Sec-WebSocket-Version: 13" -H "Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==" \
  -H "Sec-WebSocket-Protocol: neon.realtime.v4" | grep -i "^sec-websocket-protocol"
```

It prints `sec-websocket-protocol: neon.realtime.v4` when the endpoint supports this release. Against an endpoint that selects another version, or none, the subscription fails with `NeonRealtimeError.unexpectedSubprotocol` and does not retry. If the endpoint refuses the handshake instead, the subscription keeps reconnecting and reports each attempt to `onConnectionFailure`.

### Single connection attempt

Decode the sealed query from your authenticated backend and connect to the branch's Realtime WebSocket URL. Keep the signing secret on the backend.

```swift
import Foundation
import NeonRealtimeSwift

let query = try JSONDecoder().decode(SealedLiveQuery.self, from: sealedQueryData)
let client = RealtimeClient(url: realtimeWebSocketURL)

for try await event in client.subscribe(to: query) {
    switch event {
    case .snapshot(let snapshot):
        print("Snapshot rows: \(snapshot.rows.count)")
        print("Buffered commits: \(snapshot.bufferedBatches.count)")
    case .changes(let batch):
        print("Committed changes: \(batch.changes.count)")
    case .progress, .resetRequired:
        break
    }
}
```

Each call opens one WebSocket and requires the server to select `neon.realtime.v4` before sending the sealed capability. A snapshot includes column metadata, ordered raw rows, and any commits buffered during snapshot assembly. Install the snapshot and its buffered commits in order before marking the result ready. Apply later change batches atomically, and use transaction IDs and visibility evidence after saving the corresponding events. Row IDs are scoped to the current snapshot. Persist your own stable key from the query result.

The client sends a heartbeat after 20 seconds without a server frame and closes the connection with a timeout if another 10 seconds pass in silence. Cancel the consuming task to close the connection. On timeout, disconnect, or capability expiry, call `subscribe(to:)` again with a fresh sealed query.

For SwiftData persistence and write confirmation, use the [NeonRealtimeSwiftDataCollection adapter](https://github.com/casvandergun/swift-data-collection).

## Testing

`swift test` runs offline. The live tests check loading, change delivery, write confirmation, reconnection and renewal against a real Neon branch. They create a `neon_realtime_swift_live_test` table and remove their rows afterwards, so use a branch with only test data. With Node 20.19 or later, set `NEON_REALTIME_URL`, `NEON_REALTIME_SECRET` and `DATABASE_URL`, then run:

```sh
npm ci --prefix LiveTests
node LiveTests/run.mjs swift test --filter LiveEndpointTests
```

GitHub Actions runs them on `main`, every night and on demand, using repository secrets with the same names. Without the secrets, the workflow skips the tests and shows a warning.

## License

[Apache 2.0](LICENSE).
