import Foundation
@testable import RuneCore
@testable import RuneUI
import XCTest

/// The RBAC list and the "all selected" question are both asked several
/// times in one update of the root view.
@MainActor
final class BulkSelectionAndRBACListTests: XCTestCase {
    func testAskingForTheRBACListAgainGivesTheSameListUntilSomethingChanges() {
        let (state, viewModel) = make()
        state.selectedSection = .rbac
        state.selectedWorkloadKind = .clusterRole
        setClusterRoles((0..<120).map { clusterRole(String(format: "sample-role-%03d", $0)) }, in: state)

        let first = viewModel.visibleRBACResources
        XCTAssertEqual(first.count, 120)
        XCTAssertEqual(first.first?.name, "sample-role-000")
        XCTAssertTrue(runeArraysShareStorage(first, viewModel.visibleRBACResources))

        viewModel.setResourceSearchQuery("sample-role-04")
        XCTAssertEqual(viewModel.visibleRBACResources.count, 10)

        viewModel.setResourceSearchQuery("")
        setClusterRoles([clusterRole("sample-role-b"), clusterRole("sample-role-a")], in: state)
        XCTAssertEqual(viewModel.visibleRBACResources.map(\.name), ["sample-role-a", "sample-role-b"])

        state.selectedWorkloadKind = .role
        XCTAssertTrue(viewModel.visibleRBACResources.isEmpty)
    }

    func testAllVisiblePodsAreSelectedOnlyWhenEveryShownPodIs() {
        let (state, viewModel) = make()
        let pods = (0..<6).map { PodSummary(name: "sample-pod-\($0)", namespace: "default", status: "Running") }
        state.setPods(pods)
        XCTAssertFalse(viewModel.areAllVisiblePodsSelectedForBulkActions)

        state.setSelectedPodIDs(Set(pods.prefix(5).map(\.id)))
        XCTAssertFalse(viewModel.areAllVisiblePodsSelectedForBulkActions)

        state.setSelectedPodIDs(Set(pods.map(\.id)).union(["default/gone"]))
        XCTAssertTrue(viewModel.areAllVisiblePodsSelectedForBulkActions)

        viewModel.setResourceSearchQuery("no-such-pod")
        XCTAssertFalse(viewModel.areAllVisiblePodsSelectedForBulkActions, "Nothing shown is not everything selected.")
    }

    func testAllVisibleGenericResourcesAreSelectedOnlyWhenEveryShownOneIs() {
        let (state, viewModel) = make()
        state.selectedSection = .rbac
        state.selectedWorkloadKind = .clusterRole
        let roles = (0..<4).map { clusterRole("sample-role-\($0)") }
        setClusterRoles(roles, in: state)
        XCTAssertFalse(viewModel.areAllVisibleGenericResourcesSelectedForBulkActions)

        state.setSelectedGenericResourceIDs(Set(roles.dropLast().map(\.id)), validIDs: Set(roles.map(\.id)))
        XCTAssertFalse(viewModel.areAllVisibleGenericResourcesSelectedForBulkActions)

        state.setSelectedGenericResourceIDs(Set(roles.map(\.id)), validIDs: Set(roles.map(\.id)))
        XCTAssertTrue(viewModel.areAllVisibleGenericResourcesSelectedForBulkActions)
    }

    private func make() -> (RuneAppState, RuneAppViewModel) {
        let state = RuneAppState()
        return (state, RuneAppViewModel(state: state, bookmarkManager: .inMemory()))
    }

    private func setClusterRoles(_ roles: [ClusterResourceSummary], in state: RuneAppState) {
        state.setRBACData(roles: [], serviceAccounts: [], roleBindings: [], clusterRoles: roles, clusterRoleBindings: [])
    }

    private func clusterRole(_ name: String) -> ClusterResourceSummary {
        ClusterResourceSummary(kind: .clusterRole, name: name, namespace: nil, primaryText: "3 rules", secondaryText: "")
    }
}
