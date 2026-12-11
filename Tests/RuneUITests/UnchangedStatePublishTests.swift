import Combine
import Foundation
@testable import RuneCore
import RuneSecurity
@testable import RuneUI
import XCTest

/// Every publish of the app state or of the view model runs the whole root
/// view again. Setting a value to what it already is must publish nothing.
@MainActor
final class UnchangedStatePublishTests: XCTestCase {
    func testSettingTheSameStateAgainPublishesNothing() {
        let state = RuneAppState()
        let updatedAt = Date(timeIntervalSince1970: 1_800_000_000)
        func apply() {
            state.setNamespaces(["team-b", "team-a"])
            state.markResourceListsLive([.pods, .deployments], updatedAt: updatedAt)
            state.setSnapshotFreshness(RuneSnapshotFreshness(status: .live, updatedAt: updatedAt, message: "Live"))
            state.setOverviewClusterUsage(cpuPercent: 12, memoryPercent: 34)
            state.clearError()
        }
        apply()
        var publishes = 0
        let observation = state.objectWillChange.sink { publishes += 1 }
        defer { observation.cancel() }

        apply()
        XCTAssertEqual(publishes, 0)

        state.setNamespaces(["team-c"])
        XCTAssertEqual(publishes, 1, "A changed value still publishes.")
        XCTAssertEqual(state.namespaces, ["team-c"])
    }

    func testMarkingSeveralListFamiliesPublishesOnce() {
        let state = RuneAppState()
        var publishes = 0
        let observation = state.objectWillChange.sink { publishes += 1 }
        defer { observation.cancel() }

        state.markResourceListsRefreshing([.pods, .deployments, .services, .events])
        XCTAssertEqual(publishes, 1)
        XCTAssertEqual(state.freshness(for: .services).status, .refreshing)

        state.markResourceListsRefreshing([.pods, .deployments, .services, .events])
        XCTAssertEqual(publishes, 1)

        state.markResourceListsFailed([.events], message: "events is forbidden")
        XCTAssertEqual(publishes, 2)
        XCTAssertEqual(state.freshness(for: .events).status, .failed)
        XCTAssertEqual(state.freshness(for: .events).message, "events is forbidden")
        XCTAssertEqual(state.freshness(for: .pods).status, .refreshing)
    }

    /// The kubeconfig files are checked every two seconds. A check that finds
    /// nothing new must leave the window alone.
    func testAKubeconfigCheckThatFindsNothingNewPublishesNothing() async throws {
        let state = RuneAppState()
        let viewModel = RuneAppViewModel(
            state: state,
            bookmarkManager: .inMemory(),
            kubeConfigDiscoverer: NothingToDiscover()
        )
        _ = try await viewModel.syncKubeConfigSourcesFromDiscovery(reason: "synthetic-first")
        var publishes = 0
        let observation = viewModel.objectWillChange.sink { publishes += 1 }
        defer { observation.cancel() }

        for _ in 0..<3 {
            let reloaded = try await viewModel.syncKubeConfigSourcesFromDiscovery(reason: "synthetic-idle")
            XCTAssertFalse(reloaded)
        }

        XCTAssertEqual(publishes, 0)
        XCTAssertFalse(viewModel.isKubeConfigScopeReloadPending)
    }

    func testSelectingAnotherPodDoesNotPublishTheKindAgain() {
        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory(), kubeConfigDiscoverer: NothingToDiscover())
        let pods = (0..<3).map { PodSummary(name: "sample-pod-\($0)", namespace: "default", status: "Running") }
        state.setPods(pods)
        viewModel.selectPod(pods[0])
        var kindPublishes = 0
        let observation = state.$selectedWorkloadKind.dropFirst().sink { _ in kindPublishes += 1 }
        defer { observation.cancel() }

        viewModel.selectPod(pods[1])
        viewModel.selectPod(pods[2])

        XCTAssertEqual(kindPublishes, 0)
        XCTAssertEqual(state.selectedPod?.id, pods[2].id)
        XCTAssertEqual(state.selectedWorkloadKind, .pod)
    }
}

private struct NothingToDiscover: KubeConfigDiscovering {
    func discoverCandidateFiles() -> [URL] { [] }
}
