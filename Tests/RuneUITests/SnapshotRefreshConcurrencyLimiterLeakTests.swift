@testable import RuneUI
import XCTest

/// A snapshot load is cancelled whenever the user moves on while it runs.
/// Its queued reads are cancelled just as the running ones hand their
/// permits over; no permit may be lost in that hand-over, or after a few of
/// them nothing loads any more.
final class SnapshotRefreshConcurrencyLimiterLeakTests: XCTestCase {
    func testInterruptedLoadsNeverLoseAPermit() async throws {
        let limit = 2
        let limiter = SnapshotRefreshConcurrencyLimiter(limit: limit)

        for _ in 0..<200 {
            let load = Task {
                await withTaskGroup(of: Void.self) { group in
                    for _ in 0..<8 {
                        group.addTask {
                            try? await limiter.withPermit {
                                try await Task.sleep(nanoseconds: 300_000)
                            }
                        }
                    }
                }
            }
            try await Task.sleep(nanoseconds: 150_000)
            load.cancel()
            await load.value
        }

        // Every permit must still be there: `limit` operations run at once.
        let allRunning = expectation(description: "all permits granted at the same time")
        let gate = PermitGate(expected: limit, allRunning: allRunning)
        let holders = (0..<limit).map { _ in
            Task {
                try await limiter.withPermit {
                    await gate.enterAndWait()
                }
            }
        }
        let outcome = await XCTWaiter().fulfillment(of: [allRunning], timeout: 2)
        if outcome != .completed {
            XCTFail("Interrupted loads lost permits: \(limit) operations could no longer run at once.")
            holders.forEach { $0.cancel() }
        }
        await gate.open()
        for holder in holders {
            _ = await holder.result
        }
    }
}

private actor PermitGate {
    private let expected: Int
    private let allRunning: XCTestExpectation
    private var running = 0
    private var isOpen = false
    private var waiters: [CheckedContinuation<Void, Never>] = []

    init(expected: Int, allRunning: XCTestExpectation) {
        self.expected = expected
        self.allRunning = allRunning
    }

    func enterAndWait() async {
        running += 1
        if running == expected {
            allRunning.fulfill()
        }
        guard !isOpen else { return }
        await withCheckedContinuation { waiters.append($0) }
    }

    func open() {
        isOpen = true
        waiters.forEach { $0.resume() }
        waiters.removeAll()
    }
}
