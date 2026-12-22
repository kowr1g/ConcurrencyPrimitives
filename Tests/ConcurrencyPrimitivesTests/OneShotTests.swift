import ConcurrencyPrimitives
import Testing

@Suite struct OneShotTests {
    @Test func theFirstFireSetsTheValueAndLaterFiresAreIgnored() {
        let shot = OneShot<Int>()
        #expect(shot.value == nil)
        #expect(shot.fire(1))
        #expect(!shot.fire(2))
        #expect(shot.value == 1)
    }

    @Test func aVoidShotFiresWithoutAnArgument() async throws {
        let shot = OneShot<Void>()
        #expect(shot.fire())
        #expect(!shot.fire())
        try await shot.wait()
    }

    @Test func everyWaiterGetsTheValue() async throws {
        // Waiters register before or after the fire depending on scheduling; both must deliver,
        // so this repeats rather than trying to force one order.
        for _ in 0..<100 {
            let shot = OneShot<Int>()
            try await withThrowingTaskGroup(of: Int?.self) { group in
                for _ in 0..<4 {
                    group.addTask { [weak shot] in
                        try await shot?.wait()
                    }
                    group.addTask { [weak shot] in
                        try await shot?.wait(timeout: .seconds(60))
                    }
                }
                shot.fire(7)
                for try await value in group {
                    #expect(value == 7)
                }
            }
        }
    }

    @Test func waitingAfterTheFireReturnsAtOnce() async throws {
        let shot = OneShot<String>()
        shot.fire("done")
        #expect(try await shot.wait() == "done")
        #expect(try await shot.wait(timeout: .zero) == "done")
    }

    @Test func aSetValueWinsOverCancellation() async throws {
        let shot = OneShot<Int>()
        shot.fire(1)
        let waiter = Task { [weak shot] in
            withUnsafeCurrentTask { task in
                task?.cancel()
            }
            let plain = try await shot?.wait()
            let timed = try await shot?.wait(timeout: .seconds(60))
            return [plain, timed]
        }
        #expect(try await waiter.value == [1, 1])
    }

    @Test func aWaiterCancelledBeforeWaitingThrows() async throws {
        let shot = OneShot<Int>()
        let waiter = Task { [weak shot] in
            withUnsafeCurrentTask { task in
                task?.cancel()
            }
            return try await shot?.wait()
        }
        await #expect(throws: CancellationError.self) {
            try await waiter.value
        }
        #expect(shot.fire(3))
        #expect(try await shot.wait() == 3)
    }

    @Test func aWaiterCancelledWhileWaitingThrowsAndTheShotStillFires() async throws {
        for _ in 0..<200 {
            let shot = OneShot<Int>()
            let waiter = Task { [weak shot] in
                try await shot?.wait()
            }
            waiter.cancel()
            await #expect(throws: CancellationError.self) {
                try await waiter.value
            }
            #expect(shot.fire(3))
            #expect(try await shot.wait() == 3)
        }
    }

    @Test func aFireRacingCancellationResumesTheWaiterExactlyOnce() async {
        // A continuation resumed twice traps; one never resumed hangs the test.
        for _ in 0..<500 {
            let shot = OneShot<Int>()
            let waiter = Task { [weak shot] in
                try await shot?.wait()
            }
            async let cancelled: Void = waiter.cancel()
            shot.fire(1)
            await cancelled
            switch await waiter.result {
            case .success(let value):
                #expect(value == 1)
            case .failure(let error):
                #expect(error is CancellationError)
            }
        }
    }

    @Test func aTimedWaitReturnsNilWhenTheDeadlinePasses() async throws {
        let shot = OneShot<Int>()
        let start = ContinuousClock.now
        #expect(try await shot.wait(timeout: .milliseconds(50)) == nil)
        let elapsed = ContinuousClock.now - start
        #expect(elapsed >= .milliseconds(50))
        #expect(elapsed < .seconds(10))
        #expect(shot.fire(1))                  // the timed-out waiter left nothing behind
    }

    /// Many times: the cancellation reaches both the waiter and the timer, in either order.
    @Test func aCancelledTimedWaitThrowsPromptly() async {
        let start = ContinuousClock.now
        for _ in 0..<200 {
            let shot = OneShot<Int>()
            let waiter = Task { [weak shot] in
                try await shot?.wait(timeout: .seconds(60))
            }
            waiter.cancel()
            await #expect(throws: CancellationError.self) {
                try await waiter.value
            }
        }
        #expect(ContinuousClock.now - start < .seconds(10))
    }
}
