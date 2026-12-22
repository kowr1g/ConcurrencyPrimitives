import Synchronization

/// Tells any number of subscribers that something changed, without saying what.
///
/// Use it when waiters re-read some state themselves and only need to know when to look
/// again: a store that was written, a model that was updated. Readers that fall behind never
/// build a backlog.
///
/// The contract:
/// - **Firing:** ``fire()`` never suspends and reaches every subscription that exists at that
///   moment. A subscription doesn't see fires from before it was made.
/// - **Coalescing:** each subscription holds at most one pending notification, so several fires
///   between two reads arrive as one: "changed since you last looked".
/// - **Lifetime:** a subscription ends when its reader's task is cancelled, when the stream is
///   dropped, or when the `Signal` itself is deallocated (nothing can fire it any more).
/// - **Waiting for a condition:** ``wait(timeout:until:)`` checks a condition now and again
///   after each fire, never on a timer.
public final class Signal: Sendable {
    private let subscribers = Mutex<[UInt64: AsyncStream<Void>.Continuation]>([:])
    private let nextID = Atomic<UInt64>(0)

    /// Creates a signal with no subscribers.
    public init() {}

    deinit {
        // Nothing can fire a deallocated signal: end its subscriptions instead of leaving their
        // readers waiting forever.
        let remaining = subscribers.withLock { s in
            let all = Array(s.values)
            s.removeAll()
            return all
        }
        for c in remaining {
            c.finish()
        }
    }

    /// A stream with one element per fire from now on, coalesced to at most one pending.
    ///
    /// To wait for some state to change, subscribe *before* checking it, so a change in between
    /// isn't missed. The stream finishes when the signal is deallocated; cancelling the task that
    /// iterates it, or dropping it, ends the subscription.
    public func subscribe() -> AsyncStream<Void> {
        let id = nextID.add(1, ordering: .relaxed).newValue
        let (stream, cont) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
        subscribers.withLock { s in
            s[id] = cont
        }
        // Weak: this Signal holds the continuation, which holds this closure.
        cont.onTermination = { [weak self, id] _ in
            self?.unsubscribe(id)
        }
        return stream
    }

    private func unsubscribe(_ id: UInt64) {
        _ = subscribers.withLock { s in
            s.removeValue(forKey: id)
        }
    }

    /// Notifies every current subscription. Never suspends; safe to call from any thread,
    /// including from synchronous callbacks.
    public func fire() {
        let current = subscribers.withLock { Array($0.values) }
        for c in current {
            c.yield()
        }
    }
}

extension Signal {
    /// Waits until `condition` holds, checking it now and again after each fire, at most
    /// `timeout`.
    ///
    /// The condition is checked once right away; if it holds, this returns `true` whatever the
    /// timeout. After that it is checked only after a fire, never on a timer, and fires that land
    /// while a check runs coalesce into one more check. It subscribes before the first check, so
    /// a fire between that check and the wait isn't lost.
    ///
    /// `condition` doesn't escape: it runs in a child task that ends before this returns. A check
    /// already running when the deadline passes or the task is cancelled is awaited, not
    /// abandoned, so a slow condition can make this return later than `timeout`.
    /// - Returns: `true` once the condition holds; `false` if the timeout passes first.
    /// - Throws: `CancellationError` if the task is cancelled before either.
    public func wait(timeout: Duration, until condition: @Sendable () async -> Bool) async throws(CancellationError) -> Bool {
        let deadline = ContinuousClock.now.advanced(by: timeout)
        let changes = subscribe()
        if await condition() {
            return true
        }
        let met = OneShot<Void>()
        let result = await withoutActuallyEscaping(condition) { condition in
            await withTaskGroup(of: Void.self) { group -> Result<Bool, CancellationError> in
                group.addTask { [weak met] in
                    for await _ in changes {
                        if await condition() {
                            met?.fire()
                            return
                        }
                    }
                }
                defer {
                    group.cancelAll()     // the group awaits its (cancelled) child before returning
                }
                do throws(CancellationError) {
                    let fired: Void? = try await met.wait(timeout: ContinuousClock.now.duration(to: deadline))
                    return .success(fired != nil)
                } catch {
                    return .failure(error)
                }
            }
        }
        return try result.get()
    }
}
