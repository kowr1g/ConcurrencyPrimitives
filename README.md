# ConcurrencyPrimitives

Two small types for waiting on events in Swift concurrency, without polling and without
locks held across an `await`:

- **`OneShot<Value>`**: a value that is set once and awaited by any number of tasks.
- **`Signal`**: "something changed", broadcast to any number of subscribers.

Both are `Sendable` final classes built on `Synchronization.Mutex`. No dependencies.

## `OneShot`

One event, any number of waiters, who may start waiting before or after it happens: a process
exited, a reply arrived, a handshake finished.

```swift
let exited = OneShot<Int32>()

// Somewhere, maybe in a synchronous callback:
exited.fire(status)

// Anywhere else, before or after:
let status = try await exited.wait()                     // throws CancellationError if cancelled
if let status = try await exited.wait(timeout: .seconds(5)) { … } else { /* timed out */ }
```

The contract:

- The first `fire(_:)` sets the value and resumes every waiter; later fires change nothing and
  return `false`. `OneShot<Void>` has `fire()`.
- Waiting after the fire returns the value immediately, even in a cancelled task.
- A waiter whose task is cancelled is resumed at once and forgotten: `wait()` and
  `wait(timeout:)` throw `CancellationError`.
- `wait(timeout:)` returns `nil` when the deadline passes first, and leaves nothing registered.
- Every waiter is resumed exactly once.

**Instead of a `CheckedContinuation`:** a continuation has exactly one waiter, must be resumed
exactly once (twice traps; never leaves the task suspended forever), and knows nothing about
cancellation or timeouts. `OneShot` takes any number of waiters, at any time, and handles the
rest.

**Instead of an `AsyncStream`:** a stream delivers a sequence to a single reader (iterating
it from two tasks at once is a runtime error), and once its element has been read it is gone
for anyone who starts reading later.

## `Signal`

A notification with no payload, for waiters that re-read some state themselves and only need
to know when to look again.

```swift
let changes = Signal()

// The writer, after each change to the state:
changes.fire()

// A reader that follows every change:
for await _ in changes.subscribe() { refresh() }

// A reader waiting for one condition, with a deadline:
let ready = try await changes.wait(timeout: .seconds(10)) { await model.isReady }
```

The contract:

- `fire()` never suspends and reaches every subscription that exists at that moment.
- Each subscription holds at most one pending notification: several fires between two reads
  arrive as one ("changed since you last looked"), so a slow reader never builds a backlog.
- A subscription ends when its reading task is cancelled, when the stream is dropped, or when
  the `Signal` is deallocated.
- `wait(timeout:until:)` checks the condition once right away (returning `true` at once if it
  holds, whatever the timeout) and then only after a fire, never on a timer. It subscribes
  before the first check, so a change in between isn't lost. It returns `false` on timeout and
  throws `CancellationError` on cancellation.

**Instead of an `AsyncStream`:** a plain stream has one reader and, by default, buffers every
element. `Signal` hands each subscriber its own coalescing stream, and `wait(timeout:until:)`
covers the common "wait for this to become true" case without a hand-written race.

**Instead of a `CheckedContinuation`:** a continuation wakes one waiter once; a `Signal`
fires any number of times for any number of subscribers.

## Requirements

- Swift 6 (language mode 6), Swift tools 6.0 or later.
- macOS 15 or later, iOS 18 or later (for `Synchronization.Mutex`).

## Adding it with Swift Package Manager

```swift
// Package.swift
dependencies: [
    .package(url: "https://github.com/kowr1g/ConcurrencyPrimitives.git", from: "1.0.0"),
],
targets: [
    .target(name: "MyTarget", dependencies: [
        .product(name: "ConcurrencyPrimitives", package: "ConcurrencyPrimitives"),
    ]),
]
```

Then `import ConcurrencyPrimitives`.

## Building and testing

```bash
swift build
swift test
```

For the iOS Simulator:

```bash
swift build --triple arm64-apple-ios18.0-simulator --sdk "$(xcrun --sdk iphonesimulator --show-sdk-path)"
```

## License

MIT, see [LICENSE](LICENSE).
