import Synchronization

/// A value that is set once and can be awaited by any number of tasks.
///
/// Use it to hand one event (a process exiting, a reply arriving, a handshake finishing) to
/// everyone waiting for it, whether they started waiting before or after it happened.
///
/// The contract:
/// - **Firing:** the first ``fire(_:)`` sets the value and resumes every waiter. Later fires
///   change nothing and return `false`.
/// - **Waiting after the fire** returns the value immediately.
/// - **Cancellation:** a waiter whose task is cancelled is resumed at once and forgotten:
///   ``wait()`` and ``wait(timeout:)`` throw `CancellationError`. A value that is already set
///   wins over cancellation.
/// - **Timeout:** ``wait(timeout:)`` returns `nil` if the value isn't set before the deadline,
///   and leaves nothing registered behind.
///
/// Every waiter is resumed exactly once. No method blocks a thread for longer than a short
/// critical section.
public final class OneShot<Value: Sendable>: Sendable {
    private struct State {
        var value: Value?
        var waiters: [UInt64: CheckedContinuation<Value?, Never>] = [:]
        var nextID: UInt64 = 0
    }
    private let state = Mutex(State())

    /// Creates a shot with no value.
    public init() {}

    /// The value, or `nil` while it hasn't been fired.
    public var value: Value? {
        state.withLock { $0.value }
    }

    /// Sets the value, if it isn't set yet, and resumes every waiter with it.
    ///
    /// Never suspends; safe to call from any thread, including from synchronous callbacks.
    /// - Returns: `true` if this call set the value, `false` if it was already set (the value
    ///   is unchanged and nobody is resumed).
    @discardableResult
    public func fire(_ value: Value) -> Bool {
        let waiters: [CheckedContinuation<Value?, Never>]? = state.withLock { s in
            guard s.value == nil else {
                return nil
            }
            s.value = value
            let waiting = Array(s.waiters.values)
            s.waiters.removeAll()
            return waiting
        }
        guard let waiters else {
            return false
        }
        for waiter in waiters {
            waiter.resume(returning: value)
        }
        return true
    }

    /// Waits for the value.
    ///
    /// Returns immediately if the value is already set, even when the task is cancelled.
    /// - Throws: `CancellationError` if the task is cancelled before the value is set; the
    ///   waiter is resumed at once and forgotten, so a later ``fire(_:)`` is unaffected.
    public func wait() async throws(CancellationError) -> Value {
        guard let v = await waitOrNil() else {
            throw CancellationError()
        }
        return v
    }

    /// Waits for the value, at most `timeout`.
    ///
    /// Returns immediately if the value is already set, whatever the timeout and even when the
    /// task is cancelled.
    /// - Returns: the value, or `nil` if the timeout passes first. With a zero or negative
    ///   timeout it returns the value only if it is already set.
    /// - Throws: `CancellationError` if the task is cancelled before either.
    public func wait(timeout: Duration) async throws(CancellationError) -> Value? {
        if let v = value {
            return v
        }
        let first = await withTaskGroup(of: TimedWait.self) { group in
            group.addTask { [self] in // strong: the group ends before this method returns
                guard let v = await waitOrNil() else {
                    return .cancelled
                }
                return .fired(v)
            }
            group.addTask { [] in
                do {
                    try await Task.sleep(for: timeout)
                } catch {
                    // The value came first, or the caller was cancelled.
                    return .cancelled
                }
                return .timedOut
            }
            let first = await group.next() ?? .cancelled
            group.cancelAll()
            return first
        }
        switch first {
        case .fired(let v):
            return v
        case .timedOut:
            return nil
        case .cancelled:
            throw CancellationError()
        }
    }

    /// How a wait with a timeout ended.
    private enum TimedWait: Sendable {
        case fired(Value)
        case timedOut
        case cancelled
    }

    private func waitOrNil() async -> Value? {
        let id = state.withLock { s in
            let next = s.nextID
            s.nextID += 1
            return next
        }
        return await withTaskCancellationHandler {
            await withCheckedContinuation { (c: CheckedContinuation<Value?, Never>) in
                let ready: Value?? = state.withLock { s in
                    if let v = s.value {
                        return .some(v)
                    }
                    if Task.isCancelled {
                        return .some(nil)
                    }
                    s.waiters[id] = c
                    return .none
                }
                if case .some(let v) = ready {
                    c.resume(returning: v)
                }
            }
        } onCancel: {
            // Removal under the lock makes resume exactly-once against `fire`.
            let waiter = state.withLock { s in
                s.waiters.removeValue(forKey: id)
            }
            waiter?.resume(returning: nil)
        }
    }
}

extension OneShot where Value == Void {
    /// Fires a shot that carries no value: `fire()` rather than `fire(())`. Same contract as
    /// ``fire(_:)``.
    @discardableResult
    public func fire() -> Bool {
        fire(())
    }
}
