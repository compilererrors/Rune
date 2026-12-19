import RuneCore
@testable import RuneUI
import XCTest

/// The replica field belongs to the workload on screen. It once took the
/// selected Deployment's count with every refresh, also under a StatefulSet,
/// and lost a number someone was dialling in.
@MainActor
final class ReplicaScaleFieldTests: XCTestCase {
    func testAStatefulSetShowsItsOwnCountWhateverDeploymentIsSelected() {
        let model = makeModel()
        model.state.selectedWorkloadKind = .statefulSet
        model.state.setSelectedStatefulSet(model.state.statefulSets.first)

        XCTAssertEqual(model.state.selectedDeployment?.desiredReplicas, 10)
        XCTAssertEqual(model.scaleReplicaInput, 3)
        model.requestScaleSelectedStatefulSet()
        XCTAssertEqual(model.pendingWriteAction, .scaleStatefulSet(name: "ledger", replicas: 3))
    }

    func testARefreshKeepsTheNumberBeingDialledIn() {
        let model = makeModel()
        model.selectDeployment(model.state.deployments.first)
        model.scaleReplicaInput = 12

        // The same list again, as each refresh brings it.
        model.state.setDeployments([deployment(desired: 10), deployment("worker", desired: 2)])
        XCTAssertEqual(model.scaleReplicaInput, 12)

        // Another count from the cluster leaves the number alone too.
        model.state.setDeployments([deployment(desired: 11), deployment("worker", desired: 2)])
        XCTAssertEqual(model.scaleReplicaInput, 12)
        model.requestScaleSelectedDeployment()
        XCTAssertEqual(model.pendingWriteAction, .scale(deploymentName: "api", replicas: 12))
    }

    func testSameWorkloadNameInAnotherSourceDoesNotInheritReplicaDraft() throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let first = KubeConfigSource(url: directory.appendingPathComponent("first.yaml"))
        let second = KubeConfigSource(url: directory.appendingPathComponent("second.yaml"))
        let model = makeModel()
        model.state.setSources([first])
        model.scaleReplicaInput = 12
        model.state.setSources([second])
        model.state.setDeployments([deployment(desired: 4)])
        XCTAssertEqual(model.scaleReplicaInput, 4)
        model.latestKubeConfigSourceFingerprint = model.kubeConfigSourceFingerprint(for: [second])
        model.scaleReplicaInput = 15
        try "kind: Config".write(to: second.url, atomically: true, encoding: .utf8)
        model.latestKubeConfigSourceFingerprint = model.kubeConfigSourceFingerprint(for: [second])
        XCTAssertEqual(model.scaleReplicaInput, 4)
        model.requestScaleSelectedDeployment()
        XCTAssertEqual(model.pendingWriteAction, .scale(deploymentName: "api", replicas: 4))
        model.cancelPendingWriteAction()

        // Same path, same length, changed before the file watcher fired.
        model.scaleReplicaInput = 20
        try "kind: Other!".write(to: second.url, atomically: true, encoding: .utf8)
        model.requestScaleSelectedDeployment()
        XCTAssertNil(model.pendingWriteAction)
        XCTAssertEqual(model.scaleReplicaInput, 4)
    }

    func testAutomaticReselectionDoesNotReviveAnOldScaleDraft() {
        let model = makeModel()
        model.scaleReplicaInput = 0
        model.state.setDeployments([])
        XCTAssertNil(model.state.selectedDeployment)
        model.state.setDeployments([deployment(desired: 4)])
        XCTAssertEqual(model.scaleReplicaInput, 4)
        model.requestScaleSelectedDeployment()
        XCTAssertEqual(model.pendingWriteAction, .scale(deploymentName: "api", replicas: 4))
    }

    func testANumberNeverFollowsToAnotherWorkload() {
        let model = makeModel()
        model.selectDeployment(model.state.deployments.first)
        model.scaleReplicaInput = 12

        // The list drops the Deployment and another takes its place.
        model.state.setDeployments([deployment("worker", desired: 2)])
        XCTAssertEqual(model.state.selectedDeployment?.name, "worker")
        XCTAssertEqual(model.scaleReplicaInput, 2)
        model.requestScaleSelectedDeployment()
        XCTAssertEqual(model.pendingWriteAction, .scale(deploymentName: "worker", replicas: 2))

        model.state.selectedWorkloadKind = .statefulSet
        model.state.setSelectedStatefulSet(model.state.statefulSets.first)
        XCTAssertEqual(model.scaleReplicaInput, 3)
    }

    func testTheClustersCountShowsAgainOnceTheNumberIsBackOnIt() {
        let model = makeModel()
        model.selectDeployment(model.state.deployments.first)
        model.scaleReplicaInput = 12
        model.scaleReplicaInput = 10
        model.state.setDeployments([deployment(desired: 4)])
        XCTAssertEqual(model.scaleReplicaInput, 4, "nothing is being dialled in")

        model.scaleReplicaInput = -1
        XCTAssertEqual(model.scaleReplicaInput, 0)
        model.selectDeployment(model.state.deployments.first)
        XCTAssertEqual(model.scaleReplicaInput, 4, "choosing the Deployment again starts over")
    }

    /// The dialog says what the write will do: an edited live object is
    /// replaced, a manifest from elsewhere leaves out what it does not name.
    func testTheApplyDialogTellsALiveObjectFromAManifest() {
        let baseline = "kind: ConfigMap\nmetadata:\n  name: settings\n  resourceVersion: \"7\"\ndata:\n  A: \"1\""
        let live = PendingWriteAction.apply(kind: .configMap, name: "settings", yaml: baseline + "\n  B: \"2\"", baseline: baseline)
        let manifest = PendingWriteAction.apply(kind: .configMap, name: "settings", yaml: "kind: ConfigMap\nmetadata:\n  name: settings", baseline: baseline)
        let note = RuneLanguage.current.text(.writeApplyManifestKeepsOtherFields)

        XCTAssertFalse(live.message.contains(note))
        XCTAssertTrue(live.kubectlCommand(contextName: "c", namespace: "n").contains(" replace --field-manager=rune --validate=strict "))
        XCTAssertTrue(manifest.message.hasPrefix(note))
        XCTAssertTrue(manifest.kubectlCommand(contextName: "c", namespace: "n").contains(" apply --server-side "))
    }

    private func deployment(_ name: String = "api", desired: Int) -> DeploymentSummary {
        DeploymentSummary(name: name, namespace: "team-alpha", readyReplicas: desired, desiredReplicas: desired)
    }

    private func makeModel() -> RuneAppViewModel {
        let state = RuneAppState()
        let context = KubeContext(name: "sample-cluster")
        state.setContexts([context])
        state.selectedContext = context
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .workloads
        state.selectedWorkloadKind = .deployment
        state.setDeployments([deployment(desired: 10), deployment("worker", desired: 2)])
        state.setStatefulSets([
            ClusterResourceSummary(kind: .statefulSet, name: "ledger", namespace: "team-alpha", primaryText: "3/3 ready", secondaryText: "2d")
        ])
        return RuneAppViewModel(state: state, bookmarkManager: .inMemory())
    }
}
