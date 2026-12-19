import AppKit
import Foundation
import RuneCore
import RuneFakeK8sSupport
@testable import RuneKube
import RuneSecurity
import RuneSharedCore
import RuneStore
@testable import RuneUI
import SwiftUI
import XCTest

/// KPIs for the log paths people watch: bytes of a streamed read turned
/// into lines, lines added to a long followed log, level and regex filters
/// over it, and a burst of followed lines from the server to the screen.
final class LogStreamKPITests: XCTestCase {
    /// Lines as the kubelet sends them with `timestamps=true`, a tenth of a
    /// millisecond apart.
    private static func kubeletLines(_ range: Range<Int>) -> String {
        var text = ""
        text.reserveCapacity(range.count * 130)
        for index in range {
            let second = index / 10_000
            let fraction = (index % 10_000) * 100_000
            text += String(
                format: "2026-04-26T10:%02d:%02d.%09dZ ",
                (second / 60) % 60, second % 60, fraction
            )
            text += index.isMultiple(of: 40)
                ? "level=error component=api request=\(index) message=\"synthetic failure while calling upstream\" duration=\(index % 900)ms\n"
                : "level=info component=worker request=\(index) message=\"synthetic ok response from the backend\" duration=\(index % 900)ms\n"
        }
        return text
    }

    private static func shownLines(_ range: Range<Int>) -> String {
        range.map { index in
            index.isMultiple(of: 40)
                ? "level=error component=api request=\(index) message=\"synthetic failure while calling upstream\" duration=\(index % 900)ms"
                : index.isMultiple(of: 7)
                    ? "W1214 10:00:00.000000 1 reflector.go:\(index % 500)] synthetic watch of request \(index) ended"
                    : "level=info component=worker request=\(index) message=\"synthetic ok response from the backend\" duration=\(index % 900)ms"
        }.joined(separator: "\n")
    }

    private func median(_ samples: [Double]) -> Double {
        samples.sorted()[samples.count / 2]
    }

    private func timed(_ work: () throws -> Void) rethrows -> Double {
        let started = ContinuousClock.now
        try work()
        return RuneBenchmarkRecord.seconds(started.duration(to: .now))
    }

    // MARK: Bytes to lines

    /// A large window arrives in the pieces the network delivers. Turning
    /// them into lines must stay far faster than any network brings them.
    func testLineReaderBulkThroughputKPI() throws {
        let body = Data(Self.kubeletLines(0..<250_000).utf8)
        let pieceSize = 64 * 1024
        let pieces = stride(from: 0, to: body.count, by: pieceSize).map {
            body.subdata(in: $0..<min($0 + pieceSize, body.count))
        }

        var samples: [Double] = []
        var lastCursor: PodLogLineCursor?
        for _ in 0..<5 {
            let reader = PodLogLineReader(label: nil, keepTimestamps: false)
            var shownBytes = 0
            samples.append(timed {
                for piece in pieces {
                    if let text = reader.read(piece) { shownBytes += text.utf8.count }
                }
                if let text = reader.finish() { shownBytes += text.utf8.count }
            })
            XCTAssertGreaterThan(shownBytes, body.count * 2 / 3)
            lastCursor = reader.cursor
        }
        RuneBenchmarkRecord.emit("log_line_reader_bulk", samplesSeconds: samples)
        let megabytesPerSecond = Double(body.count) / 1_000_000 / median(samples)
        print("KPI log line reader bulk MB/s:", Int(megabytesPerSecond), "samples ms:", samples.map { Int($0 * 1_000) })

        // Not timed: every line comes out once, in order, without its time.
        let reader = PodLogLineReader(label: nil, keepTimestamps: false)
        var lineFeeds = 0
        var lastLine = Substring()
        for piece in pieces {
            guard let text = reader.read(piece) else { continue }
            lineFeeds += text.utf8.reduce(into: 1) { count, byte in if byte == 0x0A { count += 1 } }
            lastLine = text[(text.lastIndex(of: "\n").map(text.index(after:)) ?? text.startIndex)...]
        }
        XCTAssertNil(reader.finish())
        XCTAssertTrue(lastLine.hasPrefix("level=info component=worker request=249999 "), String(lastLine))

        XCTAssertEqual(lineFeeds, 250_000, "every line is handed on once")
        XCTAssertEqual(try XCTUnwrap(lastCursor).sinceTime.prefix(19), "2026-04-26T10:00:24")
        #if DEBUG
        let minimum = 4.0
        #else
        let minimum = 60.0
        #endif
        XCTAssertGreaterThan(megabytesPerSecond, minimum, "a streamed log window is read at \(Int(megabytesPerSecond)) MB/s")
    }

    /// A followed log brings its lines one at a time. A read that goes on
    /// from a place first gets lines already shown and leaves them out.
    func testLineReaderFollowedLinesKPI() throws {
        let shown = Data(Self.kubeletLines(0..<2_000).utf8)
        let first = PodLogLineReader(label: nil, keepTimestamps: false)
        _ = first.read(shown)
        let cursor = try XCTUnwrap(first.cursor)
        let newLines = Self.kubeletLines(2_000..<22_000).split(separator: "\n").map { Data(($0 + "\n").utf8) }

        var samples: [Double] = []
        var handedOn = 0
        for _ in 0..<5 {
            let reader = PodLogLineReader(label: "api", keepTimestamps: false, resumingAfter: cursor)
            handedOn = 0
            samples.append(timed {
                // The server sends the last second again.
                XCTAssertNil(reader.read(shown.suffix(40_000).drop { $0 != 0x0A }.dropFirst()))
                for line in newLines where reader.read(line) != nil {
                    handedOn += 1
                }
            })
        }
        RuneBenchmarkRecord.emit("log_line_reader_followed_lines", samplesSeconds: samples, iterations: newLines.count)
        let microsecondsPerLine = median(samples) / Double(newLines.count) * 1_000_000
        print("KPI log line reader followed line µs:", String(format: "%.2f", microsecondsPerLine))

        XCTAssertEqual(handedOn, 20_000, "lines already shown are left out and every new line is handed on")
        #if DEBUG
        let budget = 60.0
        #else
        let budget = 8.0
        #endif
        XCTAssertLessThan(microsecondsPerLine, budget, "a followed line costs \(microsecondsPerLine) µs to read")
    }

    // MARK: Lines onto a long log

    /// Follow mode adds lines ten times a second, however long the log on
    /// screen. Each addition runs on the main thread.
    @MainActor
    func testAppendingToALongFollowedLogKPI() {
        let state = RuneAppState()
        state.replacePodLogRead(
            Self.shownLines(0..<130_000),
            contextName: "sample-context", namespace: "default", podName: "sample-pod"
        )
        let megabytes = Double(state.podLogs.utf8.count) / 1_000_000
        XCTAssertGreaterThan(megabytes, 10)

        var samples: [Double] = []
        var next = 130_000
        for _ in 0..<40 {
            let added = Self.shownLines(next..<(next + 200))
            next += 200
            samples.append(timed {
                state.appendPodLogLines(added, contextName: "sample-context", namespace: "default", podName: "sample-pod")
            })
        }
        RuneBenchmarkRecord.emit("log_follow_state_append_long_log", samplesSeconds: samples)
        let medianMilliseconds = median(samples) * 1_000
        let slowest = (samples.max() ?? 0) * 1_000
        print("KPI append to a \(Int(megabytes)) MB followed log ms median:", String(format: "%.2f", medianMilliseconds),
              "slowest:", String(format: "%.2f", slowest))

        XCTAssertTrue(state.podLogs.hasSuffix("\n" + Self.shownLines((next - 1)..<next)))
        #if DEBUG
        let budget = 30.0
        #else
        let budget = 8.0
        #endif
        XCTAssertLessThan(medianMilliseconds, budget, "adding 200 lines to a \(Int(megabytes)) MB log takes \(medianMilliseconds) ms on the main thread")
    }

    /// With every batch of new lines the log pane asks, on the main thread,
    /// whether the search result on screen is still of the start of the
    /// log. A pod's log starts with its header, so it is never plain ASCII.
    @MainActor
    func testSnapshotChecksOnALongFollowedLogKPI() {
        let state = RuneAppState()
        state.replacePodLogRead(
            Self.shownLines(0..<130_000),
            contextName: "sample-context", namespace: "default", podName: "sample-pod"
        )
        let result = ResourceLogSearchResult.makeForInspector(text: state.podLogs, query: "")
        state.appendPodLogLines(
            Self.shownLines(130_000..<130_200),
            contextName: "sample-context", namespace: "default", podName: "sample-pod"
        )
        let grown = state.podLogs
        XCTAssertFalse(grown.utf8.allSatisfy { $0 < 0x80 }, "the header makes the log more than ASCII")

        var samples: [Double] = []
        for _ in 0..<5 {
            samples.append(timed {
                XCTAssertTrue(result.isRenderableSnapshot(for: grown))
                XCTAssertTrue(result.isSearchNavigableSnapshot(for: grown, options: ResourceLogSearchOptions()))
            })
        }
        RuneBenchmarkRecord.emit("log_follow_snapshot_checks_long_log", samplesSeconds: samples)
        let medianMilliseconds = median(samples) * 1_000
        print("KPI snapshot checks on a \(grown.utf8.count / 1_000_000) MB followed log ms:", samples.map { String(format: "%.2f", $0 * 1_000) })

        XCTAssertFalse(result.isRenderableSnapshot(for: "another log"))
        XCTAssertFalse(result.isRenderableSnapshot(for: String(grown.dropFirst())))
        #if DEBUG
        let budget = 20.0
        #else
        let budget = 4.0
        #endif
        XCTAssertLessThan(medianMilliseconds, budget, "asking whether the shown result is of the start of the log takes \(medianMilliseconds) ms")
    }

    /// The whole pane with a long log that is followed: lines arrive ten
    /// times a second and the main thread stays free between them.
    @MainActor
    func testFollowingALongLogInThePaneKeepsTheMainThreadFreeKPI() async throws {
        let state = RuneAppState()
        state.replacePodLogRead(
            Self.shownLines(0..<130_000),
            contextName: "sample-context", namespace: "default", podName: "sample-pod"
        )
        let model = FollowedLogText(state.podLogs)
        let host = NSHostingController(rootView: FollowedLogPaneHost(model: model))
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1_100, height: 640),
            styleMask: [.titled], backing: .buffered, defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: 1_100, height: 640))
        window.orderFront(nil)
        defer { RuneTestWindow.close(window) }
        // The first mount and the first index of the log are not measured.
        try await Task.sleep(nanoseconds: 2_000_000_000)

        let stall = MainThreadStallProbe()
        stall.start()
        var next = 130_000
        for _ in 0..<20 {
            state.appendPodLogLines(
                Self.shownLines(next..<(next + 200)),
                contextName: "sample-context", namespace: "default", podName: "sample-pod"
            )
            next += 200
            model.text = state.podLogs
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        let longestStall = stall.stop()
        RuneBenchmarkRecord.emit("log_follow_long_log_pane_main_thread_stall", samplesSeconds: [longestStall])
        print("KPI following a \(model.text.utf8.count / 1_000_000) MB log in the pane, longest main thread stall ms:", Int(longestStall * 1_000))

        #if DEBUG
        let budget = 0.40
        #else
        let budget = 0.10
        #endif
        XCTAssertLessThan(longestStall, budget, "the main thread stalled for \(Int(longestStall * 1_000)) ms while a long log was followed")

        // It is cheap to stand still: the end must have been in view.
        func scrollViews(_ view: NSView) -> [NSScrollView] { ((view as? NSScrollView).map { [$0] } ?? []) + view.subviews.flatMap(scrollViews) }
        try await Task.sleep(nanoseconds: 500_000_000)
        let log = try XCTUnwrap(window.contentView.map(scrollViews)?.max { ($0.documentView?.frame.height ?? 0) < ($1.documentView?.frame.height ?? 0) })
        XCTAssertEqual(log.contentView.bounds.maxY, log.documentView?.frame.height ?? 0, accuracy: 40, "the newest line is in view")
    }

    // MARK: Levels and filters

    func testLineLevelsOfALongLogKPI() {
        let index = RuneLargeTextIndex(text: Self.shownLines(0..<120_000))
        var samples: [Double] = []
        var levels: [RuneLogLineLevel?] = []
        for _ in 0..<5 {
            samples.append(timed {
                levels = ResourceLogSearchResult.lineLevels(in: index, cancellationCheck: {})
            })
        }
        RuneBenchmarkRecord.emit("log_line_levels_120k_lines", samplesSeconds: samples, iterations: index.lineCount)
        let nanosecondsPerLine = median(samples) / Double(index.lineCount) * 1e9
        print("KPI log line level ns per line:", Int(nanosecondsPerLine), "total ms:", Int(median(samples) * 1_000))

        XCTAssertEqual(levels.count, 120_000)
        XCTAssertEqual(levels.filter { $0 == .error }.count, 3_000)
        XCTAssertEqual(levels[7], .warning)
        XCTAssertEqual(levels[1], .info)
        #if DEBUG
        let budget = 12_000.0
        #else
        let budget = 1_500.0
        #endif
        XCTAssertLessThan(nanosecondsPerLine, budget, "finding a line's level takes \(Int(nanosecondsPerLine)) ns")
    }

    /// Every batch of new lines of a followed log makes the search result
    /// anew: the lines shown, the matches on them and, with a filter, which
    /// lines are kept. How long that takes is how far a large log on screen
    /// trails the pod. The result on screen is carried over and only the
    /// new lines are read.
    func testFollowedLogRefreshKPI() {
        for (name, options) in [
            ("log_filter_followed_refresh", ResourceLogSearchOptions(shownLevels: [.error, .warning])),
            ("log_search_followed_refresh", ResourceLogSearchOptions(query: "level=error"))
        ] {
            var text = "────────────────────────────\nsample-pod\n" + Self.shownLines(0..<110_000)
            var shown = ResourceLogSearchResult.makeForInspector(text: text, options: options)

            var samples: [Double] = []
            var next = 110_000
            for _ in 0..<12 {
                text += "\n" + Self.shownLines(next..<(next + 200))
                next += 200
                let previous = shown
                samples.append(timed {
                    shown = ResourceLogSearchResult.makeForInspector(text: text, previous: previous, options: options)
                })
            }
            RuneBenchmarkRecord.emit(name, samplesSeconds: samples)
            let medianMilliseconds = median(samples) * 1_000
            print("KPI followed log refresh (\(name)) ms:", samples.map { String(format: "%.1f", $0 * 1_000) })

            var anew = shown
            let anewSeconds = timed { anew = ResourceLogSearchResult.makeForInspector(text: text, options: options) }
            print("KPI the same result made anew ms:", Int(anewSeconds * 1_000))
            XCTAssertEqual(shown, anew, "\(name): carried over, the result is the one made anew")
            XCTAssertEqual(shown.totalLineCount, next + 2)
            #if DEBUG
            let budget = 250.0
            #else
            let budget = 40.0
            #endif
            XCTAssertLessThan(medianMilliseconds, budget, "new lines reach a followed \(text.utf8.count / 1_000_000) MB log after \(Int(medianMilliseconds)) ms (\(name))")
        }
    }

    // MARK: Regular expressions

    func testRegexSafetyCheckKPI() {
        var patterns = [
            "error.*timeout", "^\\d{4}-\\d{2}-\\d{2}T", "level=(error|warn)", "(a+)+$", "(a|aa)+$",
            "status=[45]\\d\\d", "\\bfailed\\b", "request=\\d+ .*upstream", "(?i)x", "a{1,200}"
        ]
        // The longest patterns allowed, built to make every check walk far.
        patterns.append(String(repeating: "(?:ab|cd)", count: 110))
        patterns.append(String(repeating: "[a-z]{2}x", count: 110))
        patterns.append(String(repeating: "a{", count: 500))
        patterns.append(String(repeating: "(", count: 1_000))
        patterns.append(String(repeating: "\\d+\\.", count: 200))

        var verdicts: [Bool] = []
        let elapsed = timed {
            for _ in 0..<50 {
                verdicts = patterns.map(RuneLogRegexSafety.usesSafeSubset)
            }
        }
        RuneBenchmarkRecord.emit("log_regex_safety_check", samplesSeconds: [elapsed], iterations: 50 * patterns.count)
        let microsecondsPerPattern = elapsed / Double(50 * patterns.count) * 1_000_000
        print("KPI regex safety check µs per pattern:", String(format: "%.1f", microsecondsPerPattern))

        XCTAssertTrue(verdicts[0])
        XCTAssertFalse(verdicts[3])
        XCTAssertFalse(verdicts[4])
        #if DEBUG
        let budget = 4_000.0
        #else
        let budget = 500.0
        #endif
        XCTAssertLessThan(microsecondsPerPattern, budget, "judging a pattern takes \(microsecondsPerPattern) µs")
    }

    /// The slowest kind of pattern the safe subset lets through: one that
    /// starts with a common letter and ends with text no line holds, run on
    /// long lines. The search must end in a time a person waits for, with
    /// its matches or with word that the pattern is too slow.
    func testSlowestAllowedRegexEndsInTimeKPI() {
        let line = String(repeating: "{\"service\":\"checkout\",\"event\":\"request handled\",\"detail\":\"synthetic line\"},", count: 110)
        let text = Array(repeating: line, count: 1_500).joined(separator: "\n")
        let options = ResourceLogSearchOptions(query: "e.*QQQ", usesRegex: true)
        XCTAssertTrue(RuneLogRegexSafety.usesSafeSubset(options.query))
        let base = ResourceLogSearchResult.makeForInspector(text: text, query: "")

        var result = base
        let elapsed = timed {
            result = ResourceLogSearchResult.makeForInspector(text: text, textIndex: base.fullTextIndex, options: options)
        }
        RuneBenchmarkRecord.emit("log_regex_slowest_allowed_pattern", samplesSeconds: [elapsed])
        print("KPI slowest allowed regex on \(text.utf8.count / 1_000_000) MB of long lines s:", String(format: "%.2f", elapsed),
              "problem:", String(describing: result.patternProblem))

        XCTAssertFalse(result.hasMatches)
        XCTAssertEqual(result.patternProblem, .unsafe, "the search is given up and the pattern named as too slow")
        XCTAssertLessThan(elapsed, 8, "a regular expression search ended after \(elapsed) s")
    }

    // MARK: Server to screen

    /// A busy pod: 4,000 lines in a burst through one followed read. They
    /// all show, once each, and the main thread never stalls while they do.
    @MainActor
    func testFollowedLogBurstStaysResponsiveKPI() async throws {
        let namespace = "alpha-zone"
        let podName = "orbit-lens-6f58d7d89b-hx9q2"
        var fixture = RuneFakeK8sFixture()
        fixture.podLogExtraLineCount = [podName: 20]
        let harness = try await FollowHarness(namespace: namespace, podName: podName, container: "lens", fixture: fixture)
        defer { harness.close() }
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("one open read") {
            harness.server.requestLines().contains { $0.contains("follow=true") }
        }
        harness.server.appendLogLine("burst warm-up", namespace: namespace, pod: podName)
        try await waitUntil("the warm-up line") { harness.state.podLogs.contains("burst warm-up") }

        // The longest the main thread goes without running a short task.
        let stall = MainThreadStallProbe()
        stall.start()
        let lineCount = 4_000
        let server = harness.server
        let started = ContinuousClock.now
        Task.detached {
            for index in 0..<lineCount {
                server.appendLogLine("burst line \(index) level=info request handled status=200", namespace: namespace, pod: podName)
            }
        }
        try await waitUntil("the last line of the burst", timeoutSeconds: 20) {
            harness.state.podLogs.hasSuffix("burst line \(lineCount - 1) level=info request handled status=200")
        }
        let total = RuneBenchmarkRecord.seconds(started.duration(to: .now))
        let longestStall = stall.stop()
        RuneBenchmarkRecord.emit("log_follow_burst_4000_lines", samplesSeconds: [total])
        RuneBenchmarkRecord.emit("log_follow_burst_main_thread_stall", samplesSeconds: [longestStall])
        print("KPI followed burst of \(lineCount) lines ms:", Int(total * 1_000), "longest main thread stall ms:", Int(longestStall * 1_000))

        let shown = harness.state.podLogs.components(separatedBy: "\n").filter { $0.hasPrefix("burst line ") }
        XCTAssertEqual(shown.count, lineCount, "every line of the burst shows once")
        XCTAssertEqual(shown.first, "burst line 0 level=info request handled status=200")
        XCTAssertEqual(Set(shown).count, lineCount)
        XCTAssertEqual(
            harness.server.requestLines().filter { $0.contains("follow=true") }.count, 1,
            "the burst came through the one open read"
        )
        #if DEBUG
        let (totalBudget, stallBudget) = (6.0, 0.25)
        #else
        let (totalBudget, stallBudget) = (3.0, 0.10)
        #endif
        XCTAssertLessThan(total, totalBudget, "a burst of \(lineCount) followed lines took \(total) s to show")
        XCTAssertLessThan(longestStall, stallBudget, "the main thread stalled for \(Int(longestStall * 1_000)) ms during the burst")
        harness.viewModel.isLogTailModeEnabled = false
    }

    @MainActor
    private func waitUntil(
        _ what: String,
        timeoutSeconds: Double = 8,
        condition: @escaping @MainActor () -> Bool
    ) async throws {
        let start = ContinuousClock.now
        while !condition() {
            if start.duration(to: .now) > .seconds(timeoutSeconds) {
                XCTFail("Timed out waiting for \(what).")
                throw LogStreamKPITimedOut()
            }
            try await Task.sleep(nanoseconds: 2_000_000)
        }
    }
}

private struct LogStreamKPITimedOut: Error {}

/// Measures the longest gap between runs of a task that asks for the main
/// thread every few milliseconds.
@MainActor
private final class MainThreadStallProbe {
    private var task: Task<Void, Never>?
    private var longest: Duration = .zero

    func start() {
        task = Task { @MainActor [weak self] in
            var last = ContinuousClock.now
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: 2_000_000)
                let now = ContinuousClock.now
                guard let self else { return }
                self.longest = max(self.longest, last.duration(to: now))
                last = now
            }
        }
    }

    /// The longest stall in seconds.
    func stop() -> Double {
        task?.cancel()
        task = nil
        return RuneBenchmarkRecord.seconds(longest)
    }
}

@MainActor
private final class FollowHarness {
    let server: RuneFakeK8sRESTServer
    let state = RuneAppState()
    let viewModel: RuneAppViewModel
    private let kubeconfig: URL
    private let suiteName: String

    init(namespace: String, podName: String, container: String, fixture: RuneFakeK8sFixture) async throws {
        server = try await RuneFakeK8sRESTServer.start(fixture: fixture)
        kubeconfig = FileManager.default.temporaryDirectory
            .appendingPathComponent("log-stream-kpi-\(UUID().uuidString).yaml")
        try server.kubeconfigYAML().write(to: kubeconfig, atomically: true, encoding: .utf8)
        suiteName = TestDefaultsSuite.name("LogStreamKPITests.\(UUID().uuidString)")
        let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))

        let pod = PodSummary(name: podName, namespace: namespace, status: "Running", containerNamesLine: container)
        state.setSources([KubeConfigSource(url: kubeconfig)])
        state.selectedContext = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
        state.selectedNamespace = namespace
        state.selectedWorkloadKind = .pod
        state.setPods([pod])
        state.setSelectedPod(pod)
        viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: BookmarkManager.inMemory(),
            contextPreferences: UserDefaultsContextPreferencesStore(defaults: defaults),
            savedWorkspaceStore: NoSavedWorkspacesForLogKPIs(),
            overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
            namespaceListPersistence: NoopNamespaceListPersistenceStore()
        )
        viewModel.selectedLogContainer = container
    }

    func close() {
        viewModel.isLogTailModeEnabled = false
        server.stop()
        try? FileManager.default.removeItem(at: kubeconfig)
        UserDefaults(suiteName: suiteName)?.removeTestSuite(named: suiteName)
    }
}

private final class FollowedLogText: ObservableObject {
    @Published var text: String
    init(_ text: String) { self.text = text }
}

private struct FollowedLogPaneHost: View {
    @ObservedObject var model: FollowedLogText

    var body: some View {
        PodLogsInspectorPane(
            selectedLogPreset: .constant(.recentLines),
            includePreviousLogs: .constant(false),
            selectedContainer: .constant(""),
            isTailModeEnabled: .constant(true),
            isStreamPaused: .constant(false),
            isLoadingLogs: false,
            isLoadingResources: false,
            errorMessage: nil,
            statusText: "Last updated 12:00:00",
            containerOptions: [],
            logText: model.text,
            readOnlyResetID: "log-stream-kpi",
            onReload: {},
            onSave: {},
            onSaveVisibleZip: { _ in },
            onSaveFullZip: {},
            onSaveAllPodsZip: {},
            onCopySelection: {},
            onCopyAll: {},
            onToggleStreamPause: {}
        )
        .frame(width: 1_100, height: 640)
    }
}

private struct NoSavedWorkspacesForLogKPIs: SavedWorkspaceStoring {
    func loadSavedWorkspaces() -> [SavedWorkspaceSnapshot] { [] }
    func saveSavedWorkspaces(_ workspaces: [SavedWorkspaceSnapshot]) {}
}
