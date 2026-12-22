import ConcurrencyPrimitives
import Synchronization
import Testing

@Suite struct SignalTests {
    @Test func aFireReachesEverySubscriber() async {
        let signal = Signal()
        let firstChanges = signal.subscribe()
        let secondChanges = signal.subscribe()
        var first = firstChanges.makeAsyncIterator()
        var second = secondChanges.makeAsyncIterator()
        signal.fire()
        #expect(await first.next() != nil)
        #expect(await second.next() != nil)
    }

    @Test func pendingFiresCoalesceIntoOne() async throws {
        var signal: Signal? = Signal()
        let changes = signal!.subscribe()
        for _ in 0..<3 {
            signal!.fire()
        }
        signal = nil
        #expect(try await count(changes, within: .seconds(10)) == 1)
    }

    @Test func aSubscriptionSeesOnlyLaterFires() async throws {
        var signal: Signal? = Signal()
        signal!.fire()
        let changes = signal!.subscribe()
        signal = nil
        #expect(try await count(changes, within: .seconds(10)) == 0)
    }

    @Test func subscriptionsFinishWhenTheSignalGoesAway() async throws {
        var signal: Signal? = Signal()
        let changes = signal!.subscribe()
        signal = nil
        #expect(try await count(changes, within: .seconds(10)) == 0)   // nil: still waiting
    }

    @Test func waitReturnsAtOnceWhenTheConditionAlreadyHolds() async throws {
        #expect(try await Signal().wait(timeout: .seconds(60)) { true })
    }

    @Test func aConditionThatAlreadyHoldsWinsOverAnElapsedDeadline() async throws {
        let signal = Signal()
        for _ in 0..<100 {
            #expect(try await signal.wait(timeout: .zero) { true })
        }
    }

    @Test func waitChecksOnceAndThenOnlyAfterAFire() async throws {
        let signal = Signal()
        let checks = Counter()
        let target = Counter()
        let checkedOnce = OneShot<Void>()
        async let met = signal.wait(timeout: .seconds(60)) {
            checks.increment()
            checkedOnce.fire()
            return target.current >= 1
        }
        try await checkedOnce.wait()           // subscribed and checked: a fire now can't be missed
        target.increment()
        signal.fire()
        #expect(try await met)
        #expect(checks.current == 2)
    }

    @Test func waitDoesNotPoll() async throws {
        let checks = Counter()
        let met = try await Signal().wait(timeout: .milliseconds(100)) {
            checks.increment()
            return false
        }
        #expect(!met)
        #expect(checks.current == 1)
    }

    @Test func aFireRacingTheFirstCheckIsNotLost() async throws {
        // If the fire lands between the first check and the subscription, the wait would hang
        // until its deadline.
        for _ in 0..<200 {
            let signal = Signal()
            let flag = Counter()
            async let fired: Void = { [weak signal, weak flag] in
                flag?.increment()
                signal?.fire()
            }()
            let met = try await signal.wait(timeout: .seconds(10)) {
                flag.current >= 1
            }
            await fired
            #expect(met)
        }
    }

    @Test func aCancelledWaitThrowsPromptly() async {
        let signal = Signal()
        let start = ContinuousClock.now
        let waiter = Task { [weak signal] in
            try await signal?.wait(timeout: .seconds(60)) { false }
        }
        waiter.cancel()
        await #expect(throws: CancellationError.self) {
            try await waiter.value
        }
        #expect(ContinuousClock.now - start < .seconds(10))
    }

    /// The number of elements `stream` delivers before it finishes, or nil if it doesn't finish
    /// within `timeout`.
    private func count(_ stream: AsyncStream<Void>, within timeout: Duration) async throws -> Int? {
        let total = OneShot<Int>()
        let reader = Task { [weak total] in
            var n = 0
            for await _ in stream {
                n += 1
            }
            total?.fire(n)
        }
        defer {
            reader.cancel()
        }
        return try await total.wait(timeout: timeout)
    }

    /// A shared count; a class so closures can capture it weakly.
    final class Counter: Sendable {
        private let value = Mutex(0)
        var current: Int {
            value.withLock { $0 }
        }

        func increment() {
            value.withLock { count in
                count += 1
            }
        }
    }
}
