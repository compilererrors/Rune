import Foundation
import RuneCore
import RuneFakeK8sSupport
import RuneSecurity
import RuneStore
@testable import RuneUI
import XCTest

/// A followed log is one open read the server adds lines to, and a large log
/// is shown as its first part arrives, not when the whole body is in.
@MainActor
final class LogStreamingFakeServerTests: LogStreamingTestCase {
    private let namespace = "alpha-zone"
    private let podName = "orbit-lens-6f58d7d89b-hx9q2"
    private let twoContainerPodName = "ember-gate-75c9f746b8-kq2wm"

    /// Logs long enough to be followed by one open read.
    private var longerLogs: RuneFakeK8sFixture {
        var fixture = RuneFakeK8sFixture()
        fixture.podLogExtraLineCount = [podName: 20, twoContainerPodName: 20]
        return fixture
    }

    func testAFollowedLogShowsANewLineWithoutPollingKPI() async throws {
        let harness = try await Harness(podName: podName, containers: "lens", fixture: longerLogs)
        defer { harness.close() }
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("the first read") { harness.state.podLogs.contains("synthetic REST fake log") }
        // Opening the stream is not part of what is measured.
        try await Task.sleep(nanoseconds: 300_000_000)

        var samples: [Double] = []
        for index in 0..<8 {
            let line = "streamed request \(index) handled"
            let started = ContinuousClock.now
            harness.server.appendLogLine(line, namespace: namespace, pod: podName)
            try await waitUntil("streamed line \(index)") { harness.state.podLogs.contains(line) }
            samples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
        }
        RuneBenchmarkRecord.emit("log_follow_stream_line_latency", samplesSeconds: samples)
        let median = samples.sorted()[samples.count / 2] * 1_000
        print("KPI followed log line latency ms:", samples.map { Int($0 * 1_000) })
        XCTAssertLessThan(median, 250, "a new line of a followed log takes \(Int(median)) ms to show")
        XCTAssertLessThanOrEqual(
            harness.logReads(of: podName),
            2,
            "following reads the log once and then keeps one read open: \(harness.server.requestLines())"
        )
        for index in 0..<8 {
            XCTAssertEqual(occurrences(of: "streamed request \(index) handled", in: harness.state.podLogs), 1)
        }
        XCTAssertNil(harness.state.lastLogFetchError)
        harness.viewModel.isLogTailModeEnabled = false
    }

    /// A server ends a followed read now and then. The next read starts
    /// from the last line's time; the server cuts that time to the second
    /// and sends lines already shown again, which are left out.
    func testAFollowedLogGoesOnAfterTheServerEndsTheReadWithoutRepeatingLines() async throws {
        let harness = try await Harness(podName: podName, containers: "lens", fixture: longerLogs)
        defer { harness.close() }
        harness.viewModel.tailLogsReloadNanoseconds = 50_000_000
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("the first read") { harness.state.podLogs.contains("synthetic REST fake log") }

        for index in 0..<3 {
            harness.server.appendLogLine("before end \(index)", namespace: namespace, pod: podName)
        }
        try await waitUntil("the lines before the end") { harness.state.podLogs.contains("before end 2") }
        harness.server.endLogStreams()
        // Lines that come while no read is open arrive with the next one.
        harness.server.appendLogLine("while reconnecting", namespace: namespace, pod: podName)
        try await waitUntil("the line sent while reconnecting") { harness.state.podLogs.contains("while reconnecting") }
        harness.server.appendLogLine("after end", namespace: namespace, pod: podName)
        try await waitUntil("the line after the end") { harness.state.podLogs.contains("after end") }

        for line in ["before end 0", "before end 1", "before end 2", "while reconnecting", "after end"] {
            XCTAssertEqual(occurrences(of: line, in: harness.state.podLogs), 1, "\(line) shown once: \(harness.state.podLogs)")
        }
        XCTAssertEqual(occurrences(of: "pod=\(podName) synthetic REST fake log", in: harness.state.podLogs), 1)
        XCTAssertEqual(occurrences(of: "lens bulk line 19 of 20", in: harness.state.podLogs), 1)
        XCTAssertTrue(
            harness.server.requestLines().contains { $0.contains("/pods/\(podName)/log") && $0.contains("sinceTime=") },
            "the next read starts from the last line's time"
        )
        XCTAssertNil(harness.state.lastLogFetchError)
        harness.viewModel.isLogTailModeEnabled = false
    }

    func testRestartLinkReadsOnlyThePreviousInstanceAndLeavesCurrentLogCacheAlone() async throws {
        let harness = try await Harness(podName: twoContainerPodName, containers: "gate, metrics", fixture: longerLogs)
        defer { harness.close() }
        let state = harness.state
        let model = harness.viewModel
        let pod = try XCTUnwrap(state.selectedPod)
        let context = try XCTUnwrap(state.selectedContext?.name)
        state.replacePodLogRead("current sample", contextName: context, namespace: namespace, podName: pod.name)
        XCTAssertFalse(model.openPreviousLogs(podID: "different", container: "metrics"))
        XCTAssertFalse(model.openPreviousLogs(podID: pod.id, container: "missing"))
        XCTAssertTrue(model.openPreviousLogs(podID: pod.id, container: "metrics"))
        model.showLogsForSelection()
        XCTAssertFalse(state.podLogs.contains("current sample"))
        try await waitUntil("previous log read") { !state.isLoadingLogs }
        let reads = harness.server.requestLines().filter { $0.contains("/pods/\(pod.name)/log") }
        XCTAssertEqual(reads.count, 1)
        XCTAssertTrue(reads.first?.contains("previous=true") == true)
        XCTAssertTrue(reads.first?.contains("container=metrics") == true)
        XCTAssertTrue(state.cachedLogs(contextName: context, namespace: namespace, kind: .pod, resourceName: pod.name).contains("current sample"))
    }

    /// Opening the Logs tab or a change to the pod on the server leaves an
    /// open read alone: reading the log again would cut it back to its window.
    func testOpeningTheLogsTabOrAPodChangeLeavesAFollowedLogOpen() async throws {
        let harness = try await Harness(podName: podName, containers: "lens", fixture: longerLogs)
        defer { harness.close() }
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("one open read") {
            harness.server.requestLines().contains { $0.contains("follow=true") }
        }
        harness.server.appendLogLine("before the tab opens", namespace: namespace, pod: podName)
        try await waitUntil("the first followed line") { harness.state.podLogs.contains("before the tab opens") }
        let reads = harness.logReads(of: podName)

        harness.viewModel.showLogsForSelection()
        harness.viewModel.reloadLogsAfterResourceChange()
        harness.server.appendLogLine("after the tab opens", namespace: namespace, pod: podName)
        try await waitUntil("the next followed line") { harness.state.podLogs.contains("after the tab opens") }

        XCTAssertEqual(harness.logReads(of: podName), reads, "\(harness.server.requestLines())")
        XCTAssertEqual(occurrences(of: "before the tab opens", in: harness.state.podLogs), 1)
        harness.viewModel.isLogTailModeEnabled = false
    }

    /// Each container's new lines are followed and carry the container's name.
    func testEveryContainerOfAFollowedPodIsFollowed() async throws {
        let harness = try await Harness(podName: twoContainerPodName, containers: "gate, metrics", fixture: longerLogs)
        defer { harness.close() }
        harness.viewModel.selectedLogContainer = ""
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("the first read") {
            harness.state.podLogs.contains("[gate]") && harness.state.podLogs.contains("[metrics]")
        }

        harness.server.appendLogLine("gate line", namespace: namespace, pod: twoContainerPodName, container: "gate")
        harness.server.appendLogLine("metrics line", namespace: namespace, pod: twoContainerPodName, container: "metrics")
        try await waitUntil("both containers' new lines") {
            harness.state.podLogs.contains("[gate] gate line") && harness.state.podLogs.contains("[metrics] metrics line")
        }
        XCTAssertEqual(occurrences(of: "gate line", in: harness.state.podLogs), 1)
        XCTAssertEqual(occurrences(of: "metrics line", in: harness.state.podLogs), 1)
        XCTAssertEqual(
            harness.server.requestLines().filter { $0.contains("follow=true") }.count,
            2,
            "one open read for each container"
        )
        harness.viewModel.isLogTailModeEnabled = false
    }

    /// A container that is not running (an init container, one that
    /// crashed) ends its followed read at once. The other containers keep
    /// their own open reads and go on showing lines as they come.
    func testAContainerThatIsNotRunningLeavesTheOthersFollowedKPI() async throws {
        var fixture = longerLogs
        fixture.podLogEndedContainers = [twoContainerPodName: ["metrics"]]
        let harness = try await Harness(podName: twoContainerPodName, containers: "gate, metrics", fixture: fixture)
        defer { harness.close() }
        harness.viewModel.selectedLogContainer = ""
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("the first read") {
            harness.state.podLogs.contains("[gate]") && harness.state.podLogs.contains("[metrics]")
        }
        func followedReads(of container: String) -> Int {
            harness.server.requestLines().filter { $0.contains("follow=true") && $0.contains("container=\(container)") }.count
        }
        try await waitUntil("both containers' followed reads") {
            followedReads(of: "gate") >= 1 && followedReads(of: "metrics") >= 1
        }
        // The read of the container that is not running has ended by now.
        try await Task.sleep(nanoseconds: 300_000_000)

        var samples: [Double] = []
        for index in 0..<6 {
            let line = "gate line \(index) after the other container ended"
            let started = ContinuousClock.now
            harness.server.appendLogLine(line, namespace: namespace, pod: twoContainerPodName, container: "gate")
            try await waitUntil("followed line \(index)") { harness.state.podLogs.contains("[gate] \(line)") }
            samples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
        }
        RuneBenchmarkRecord.emit("log_follow_beside_ended_container_line_latency", samplesSeconds: samples)
        let median = samples.sorted()[samples.count / 2] * 1_000
        print("KPI followed line beside an ended container ms:", samples.map { Int($0 * 1_000) })
        XCTAssertLessThan(median, 250, "a new line takes \(Int(median)) ms to show while another container is not running")
        XCTAssertEqual(followedReads(of: "gate"), 1, "the running container keeps its one open read: \(harness.server.requestLines())")
        XCTAssertLessThanOrEqual(followedReads(of: "metrics"), 2, "the container that is not running is asked again only after a wait")
        for index in 0..<6 {
            XCTAssertEqual(occurrences(of: "gate line \(index) after", in: harness.state.podLogs), 1)
        }
        XCTAssertEqual(occurrences(of: "metrics bulk line 19 of 20", in: harness.state.podLogs), 1)
        XCTAssertNil(harness.state.lastLogFetchError)
        harness.viewModel.isLogTailModeEnabled = false
    }

    /// URLSession holds back the first 512 bytes of a plain-text body, so a
    /// log shorter than that is read again now and then, and followed by one
    /// open read once it has grown.
    func testAShortLogIsReadAgainUntilItIsLongEnoughToFollow() async throws {
        let harness = try await Harness(podName: podName, containers: "lens")
        defer { harness.close() }
        harness.viewModel.tailLogsReloadNanoseconds = 50_000_000
        harness.viewModel.isLogTailModeEnabled = true
        try await waitUntil("the first read") { harness.state.podLogs.contains("synthetic REST fake log") }

        harness.server.appendLogLine("short log line", namespace: namespace, pod: podName)
        try await waitUntil("the new line") { harness.state.podLogs.contains("short log line") }
        XCTAssertFalse(harness.server.requestLines().contains { $0.contains("follow=true") })

        for index in 0..<20 {
            harness.server.appendLogLine("growing log line \(index) with some text to make it longer", namespace: namespace, pod: podName)
        }
        try await waitUntil("one open read") {
            harness.server.requestLines().contains { $0.contains("follow=true") }
        }
        harness.server.appendLogLine("followed at last", namespace: namespace, pod: podName)
        try await waitUntil("the followed line") { harness.state.podLogs.contains("followed at last") }
        for index in 0..<20 {
            XCTAssertEqual(occurrences(of: "growing log line \(index) with", in: harness.state.podLogs), 1)
        }
        XCTAssertEqual(occurrences(of: "followed at last", in: harness.state.podLogs), 1)
        XCTAssertEqual(occurrences(of: "short log line", in: harness.state.podLogs), 1)
        harness.viewModel.isLogTailModeEnabled = false
    }

    /// A large log whose end comes late: its first lines show long before.
    func testTheFirstLinesOfALargeLogShowBeforeTheWholeBodyArrivesKPI() async throws {
        var fixture = RuneFakeK8sFixture()
        fixture.podLogExtraLineCount = [podName: 60_000]
        fixture.podLogSlowTailNanoseconds = 1_500_000_000
        let harness = try await Harness(podName: podName, containers: "lens", fixture: fixture)
        defer { harness.close() }
        harness.viewModel.selectedLogPreset = .largeTail

        let started = ContinuousClock.now
        harness.viewModel.reloadLogsForSelection()
        try await waitUntil("the first lines") { harness.state.podLogs.contains("lens bulk line 0 of") }
        let firstPaint = RuneBenchmarkRecord.seconds(started.duration(to: .now))
        try await waitUntil("the whole log") {
            harness.state.podLogs.contains("lens bulk line 59999 of") && !harness.state.isLoadingLogs
        }
        let whole = RuneBenchmarkRecord.seconds(started.duration(to: .now))
        RuneBenchmarkRecord.emit("log_large_first_paint", samplesSeconds: [firstPaint])
        RuneBenchmarkRecord.emit("log_large_whole_body", samplesSeconds: [whole])
        print("KPI large log first lines ms:", Int(firstPaint * 1_000), "whole log ms:", Int(whole * 1_000))
        XCTAssertLessThan(firstPaint, 0.75, "the first lines of a large log took \(Int(firstPaint * 1_000)) ms")
        XCTAssertGreaterThanOrEqual(whole, 1.5)
        XCTAssertEqual(occurrences(of: "lens bulk line 30000 of", in: harness.state.podLogs), 1)
        XCTAssertNil(harness.state.lastLogFetchError)
    }

    private func occurrences(of needle: String, in text: String) -> Int {
        text.components(separatedBy: needle).count - 1
    }
}

@MainActor
class LogStreamingTestCase: XCTestCase {
    func waitUntil(
        _ what: String,
        timeoutSeconds: Double = 8,
        condition: @escaping @MainActor () -> Bool
    ) async throws {
        let start = ContinuousClock.now
        while !condition() {
            if start.duration(to: .now) > .seconds(timeoutSeconds) {
                XCTFail("Timed out waiting for \(what).")
                throw TimedOut()
            }
            try await Task.sleep(nanoseconds: 2_000_000)
        }
    }

    @MainActor
    final class Harness {
        let server: RuneFakeK8sRESTServer
        let state = RuneAppState()
        let viewModel: RuneAppViewModel
        private let kubeconfig: URL
        private let suiteName: String

        init(
            podName: String,
            containers: String,
            fixture: RuneFakeK8sFixture = RuneFakeK8sFixture()
        ) async throws {
            server = try await RuneFakeK8sRESTServer.start(fixture: fixture)
            kubeconfig = FileManager.default.temporaryDirectory
                .appendingPathComponent("log-streaming-\(UUID().uuidString).yaml")
            try server.kubeconfigYAML().write(to: kubeconfig, atomically: true, encoding: .utf8)
            suiteName = TestDefaultsSuite.name("LogStreamingFakeServerTests.\(UUID().uuidString)")
            let defaults = try XCTUnwrap(UserDefaults(suiteName: suiteName))

            let pod = PodSummary(name: podName, namespace: "alpha-zone", status: "Running", containerNamesLine: containers)
            state.setSources([KubeConfigSource(url: kubeconfig)])
            state.selectedContext = KubeContext(name: RuneFakeK8sFixture.defaultContextName)
            state.selectedNamespace = "alpha-zone"
            state.selectedWorkloadKind = .pod
            state.setPods([pod])
            state.setSelectedPod(pod)
            viewModel = RuneAppViewModel(
                state: state,
                bookmarkManager: BookmarkManager.inMemory(),
                contextPreferences: UserDefaultsContextPreferencesStore(defaults: defaults),
                savedWorkspaceStore: NoSavedWorkspaces(),
                overviewSnapshotPersistence: NoopOverviewSnapshotCacheStore(),
                namespaceListPersistence: NoopNamespaceListPersistenceStore()
            )
            if !containers.contains(",") {
                viewModel.selectedLogContainer = containers
            }
        }

        func logReads(of podName: String) -> Int {
            server.requestLines().filter { $0.contains("/pods/\(podName)/log") }.count
        }

        func close() {
            viewModel.isLogTailModeEnabled = false
            viewModel.cancelPendingLogReload()
            server.stop()
            try? FileManager.default.removeItem(at: kubeconfig)
            UserDefaults(suiteName: suiteName)?.removeTestSuite(named: suiteName)
        }
    }
}

private struct TimedOut: Error {}

private struct NoSavedWorkspaces: SavedWorkspaceStoring {
    func loadSavedWorkspaces() -> [SavedWorkspaceSnapshot] { [] }
    func saveSavedWorkspaces(_ workspaces: [SavedWorkspaceSnapshot]) {}
}
