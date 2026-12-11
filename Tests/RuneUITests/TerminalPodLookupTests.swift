import Foundation
@testable import RuneCore
@testable import RuneUI
import XCTest

/// The terminal looks pods up, and lists them for its log picker, on every
/// update of the root view. Both are worked out once for a pod list.
@MainActor
final class TerminalPodLookupTests: XCTestCase {
    func testLogPodOptionsListFavouritesFirstThenNamespaceAndName() throws {
        let (state, viewModel) = make()
        state.setPods([
            pod("worker-1", "team-b"),
            pod("api-2", "team-a"),
            pod("Api-1", "team-a"),
            pod("cache-0", "Team-A"),
            pod("worker-0", "team-b")
        ])

        XCTAssertEqual(
            viewModel.terminalLogPodOptions.map(\.id),
            ["team-a/Api-1", "team-a/api-2", "Team-A/cache-0", "team-b/worker-0", "team-b/worker-1"]
        )

        let favouriteID = try XCTUnwrap(viewModel.favoriteResourceID(kind: .pod, namespace: "team-b", name: "worker-1"))
        state.toggleFavoriteResource(id: favouriteID)
        XCTAssertEqual(viewModel.terminalLogPodOptions.first?.id, "team-b/worker-1")
        XCTAssertEqual(viewModel.terminalLogPodOptions.count, 5)
    }

    func testAskingAgainGivesTheSameOptionsIDsAndIndexUntilThePodsChange() {
        let (state, viewModel) = make()
        state.setPods((0..<50).map { pod("sample-pod-\($0)", "default") })

        XCTAssertTrue(runeArraysShareStorage(viewModel.terminalLogPodOptions, viewModel.terminalLogPodOptions))
        XCTAssertTrue(runeArraysShareStorage(viewModel.podIDs, viewModel.podIDs))
        XCTAssertEqual(viewModel.podIDs, state.pods.map(\.id))
        XCTAssertEqual(viewModel.pod(withID: "default/sample-pod-7")?.name, "sample-pod-7")
        XCTAssertNil(viewModel.pod(withID: "default/sample-pod-70"))
        XCTAssertNil(viewModel.pod(withID: ""))

        state.setPods([pod("sample-pod-70", "default")])

        XCTAssertEqual(viewModel.podIDs, ["default/sample-pod-70"])
        XCTAssertEqual(viewModel.terminalLogPodOptions.map(\.id), ["default/sample-pod-70"])
        XCTAssertNil(viewModel.pod(withID: "default/sample-pod-7"))
        XCTAssertEqual(viewModel.pod(withID: "default/sample-pod-70")?.name, "sample-pod-70")
    }

    func testARefreshWithTheSamePodsKeepsTheOrderAndShowsTheNewStatuses() {
        let (state, viewModel) = make()
        let names = ["worker-1", "api-2", "Api-1", "cache-0", "worker-0"]
        state.setPods(names.map { pod($0, "team-a") })
        let before = viewModel.terminalLogPodOptions

        state.setPods(names.map { PodSummary(name: $0, namespace: "team-a", status: "Pending") })
        let after = viewModel.terminalLogPodOptions

        XCTAssertEqual(after.map(\.id), before.map(\.id))
        XCTAssertEqual(after.map(\.name), ["Api-1", "api-2", "cache-0", "worker-0", "worker-1"])
        XCTAssertTrue(after.allSatisfy { $0.status == "Pending" })

        state.setPods((names + ["aaa-0"]).map { pod($0, "team-a") })
        XCTAssertEqual(viewModel.terminalLogPodOptions.first?.name, "aaa-0")
    }

    func testTabPresentationsAreTheSameFromTheKeptIndexAsFromThePods() {
        let (state, viewModel) = make()
        let pods = (0..<30).map { pod("sample-pod-\($0)", $0.isMultiple(of: 2) ? "team-a" : "team-b") }
        state.setPods(pods)
        var tabs = TerminalPodLogTabState()
        for pod in [pods[3], pods[8], pods[21]] {
            tabs.add(preferredPod: pod)
        }
        let isFavorite: (PodSummary) -> Bool = { $0.name == "sample-pod-8" }

        let fromIndex = tabs.presentations(podsByID: viewModel.podsByID, isFavorite: isFavorite)

        XCTAssertEqual(fromIndex, tabs.presentations(pods: pods, isFavorite: isFavorite))
        XCTAssertEqual(fromIndex.first?.title, "sample-pod-8", "A pinned tab sits first.")
        XCTAssertEqual(tabs.activePod(in: pods, fallback: nil)?.id, pods[21].id)
    }

    func testThereAreContextsToOfferExactlyWhenTheMenuHasAny() {
        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        XCTAssertEqual(viewModel.hasContextMenuOptions, !viewModel.contextMenuOptions.isEmpty)

        // The demo context counts only while the demo cluster is switched on.
        state.setContexts([KubeContext(name: viewModel.demoContextName)])
        XCTAssertEqual(viewModel.hasContextMenuOptions, !viewModel.contextMenuOptions.isEmpty)

        state.setContexts([KubeContext(name: "sample-context")])
        XCTAssertTrue(viewModel.hasContextMenuOptions)
        XCTAssertEqual(viewModel.hasContextMenuOptions, !viewModel.contextMenuOptions.isEmpty)
    }

    /// 5,000 pods: what the Terminal section asks for in one update of the
    /// root view (options, ids, three lookups) once the pod list is known.
    func testWhatTheTerminalAsksPerUpdateStaysCheapWithFiveThousandPods() {
        let (state, viewModel) = make()
        state.setPods((0..<5_000).map { pod(String(format: "sample-workload-7c9db-%05d", $0), "team-\($0 % 12)") })
        let clock = ContinuousClock()

        var start = clock.now
        let options = viewModel.terminalLogPodOptions
        _ = viewModel.podIDs
        _ = viewModel.pod(withID: "team-3/sample-workload-7c9db-00003")
        let firstSeconds = RuneBenchmarkRecord.seconds(clock.now - start)
        XCTAssertEqual(options.count, 5_000)

        var samples: [Double] = []
        for _ in 0..<40 {
            start = clock.now
            _ = viewModel.terminalLogPodOptions
            _ = viewModel.podIDs
            _ = viewModel.pod(withID: "team-3/sample-workload-7c9db-00003")
            _ = viewModel.pod(withID: "team-4/sample-workload-7c9db-04000")
            _ = viewModel.pod(withID: "team-0/gone")
            samples.append(RuneBenchmarkRecord.seconds(clock.now - start))
        }
        samples.sort()
        RuneBenchmarkRecord.emit("terminal-pod-lookups-5000-first", samplesSeconds: [firstSeconds])
        RuneBenchmarkRecord.emit("terminal-pod-lookups-5000-per-update", samplesSeconds: samples)

        XCTAssertLessThan(
            samples[samples.count / 2],
            0.000_2,
            "KPI: the terminal's pod lookups for an unchanged list of 5,000 pods should cost under 0.2 ms per update (median of 40)."
        )
    }

    private func make() -> (RuneAppState, RuneAppViewModel) {
        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-context")])
        state.selectedContext = KubeContext(name: "sample-context")
        return (state, RuneAppViewModel(state: state, bookmarkManager: .inMemory()))
    }

    private func pod(_ name: String, _ namespace: String) -> PodSummary {
        PodSummary(name: name, namespace: namespace, status: "Running")
    }
}
