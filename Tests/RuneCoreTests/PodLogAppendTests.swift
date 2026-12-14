import Combine
import XCTest
@testable import RuneCore

/// Lines a streamed read brings are added after the log on screen: the text
/// only grows, so the view draws just the new lines, and the per-resource
/// cache is written when it is next read, not with every batch.
@MainActor
final class PodLogAppendTests: XCTestCase {
    func testAddedLinesKeepTheShownTextAsItsStart() {
        let state = RuneAppState()
        read("line 1\nline 2", into: state)
        let shown = state.podLogs

        append("line 3\nline 4", into: state)

        XCTAssertTrue(state.podLogs.hasPrefix(shown))
        XCTAssertEqual(String(state.podLogs.dropFirst(shown.count)), "\nline 3\nline 4")
    }

    func testAddedLinesAreCachedWhenTheCacheIsNextReadNotWithEveryBatch() {
        let state = RuneAppState()
        read("line 1", into: state)
        var cachePublishes = 0
        let observation = state.$sessionLogCache.dropFirst().sink { _ in cachePublishes += 1 }
        defer { observation.cancel() }

        for index in 2...20 {
            append("line \(index)", into: state)
        }
        XCTAssertEqual(cachePublishes, 0)

        let cached = state.cachedLogs(contextName: "sample-context", namespace: "default", kind: .pod, resourceName: "sample-pod")
        XCTAssertTrue(cached.hasSuffix("line 19\nline 20"))
        XCTAssertEqual(cachePublishes, 1)
    }

    func testLinesAfterAnEmptyReadTakeThePlaceOfItsNote() {
        let state = RuneAppState()
        read("", into: state)
        XCTAssertTrue(state.podLogs.hasSuffix("[no log lines returned]"))

        append("line 1", into: state)

        XCTAssertTrue(state.podLogs.hasSuffix("Sources: sample-pod\n────────────────────────────────────────────────────────────\nline 1"))
        XCTAssertFalse(state.podLogs.contains("[no log lines returned]"))
    }

    func testAnEmptyLineIsAdded() {
        let state = RuneAppState()
        read("line 1", into: state)

        append("", into: state)
        append("line 3", into: state)

        XCTAssertTrue(state.podLogs.hasSuffix("line 1\n\nline 3"))
    }

    func testLinesForAPodNotOnScreenStartItsOwnRead() {
        let state = RuneAppState()
        read("line 1", into: state)

        state.appendPodLogLines("other 1", contextName: "sample-context", namespace: "default", podName: "other-pod")

        XCTAssertTrue(state.podLogs.contains("default/other-pod"))
        XCTAssertTrue(state.podLogs.hasSuffix("other 1"))
        XCTAssertFalse(state.podLogs.contains("line 1"))
    }

    /// A whole read is kept however long; a log followed for long keeps its
    /// newest part.
    func testAReadIsKeptWholeAndALongFollowKeepsItsNewestLines() {
        let state = RuneAppState()
        read("first", into: state)
        let line = String(repeating: "x", count: 1_000)
        let megabyte = Array(repeating: line, count: 1_000).joined(separator: "\n")

        for _ in 0..<20 {
            append(megabyte, into: state, continuingRead: true)
        }
        XCTAssertTrue(state.podLogs.contains("first"))
        XCTAssertGreaterThan(state.podLogs.utf8.count, 20_000_000)

        for index in 0..<25 {
            append(megabyte + "\nfollowed \(index)", into: state)
        }
        XCTAssertFalse(state.podLogs.contains("first"))
        XCTAssertTrue(state.podLogs.contains("[earlier lines of this followed log dropped]"))
        XCTAssertTrue(state.podLogs.hasSuffix("followed 24"))
        XCTAssertTrue(state.podLogs.contains("Context: sample-context"), "The header stays.")
        XCTAssertLessThanOrEqual(state.podLogs.utf8.count, 2 * 20_100_000)
    }

    private func read(_ logs: String, into state: RuneAppState) {
        state.replacePodLogRead(logs, contextName: "sample-context", namespace: "default", podName: "sample-pod")
    }

    private func append(_ lines: String, into state: RuneAppState, continuingRead: Bool = false) {
        state.appendPodLogLines(
            lines,
            contextName: "sample-context",
            namespace: "default",
            podName: "sample-pod",
            continuingRead: continuingRead
        )
    }
}
