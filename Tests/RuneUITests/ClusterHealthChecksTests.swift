import XCTest
import RuneCore
@testable import RuneKube
@testable import RuneSecurity
@testable import RuneUI

final class ClusterHealthChecksTests: XCTestCase {
    private let projector = ClusterHealthChecks(language: .english)

    private func partialUpgrade() throws -> AKSClusterHealth {
        let data = Data(#"""
        {"properties":{
          "fqdn":"sample.invalid","powerState":{"code":"Running"},"provisioningState":"Failed",
          "currentKubernetesVersion":"1.32.4","kubernetesVersion":"1.32.4",
          "status":{"provisioningError":{"code":"ResourceOperationFailure","details":[
            {"code":"RequestDisallowedByPolicy","message":"Missing required tag synthetic-only"}
          ]}},
          "agentPoolProfiles":[
            {"name":"first","currentOrchestratorVersion":"1.32.4","provisioningState":"Succeeded"},
            {"name":"second","currentOrchestratorVersion":"1.31.5","orchestratorVersion":"1.32.4",
             "provisioningState":"Failed","status":{"provisioningError":{"code":"InvalidTagValue"}}}
          ]
        }}
        """#.utf8)
        return try AKSClusterHealth(data: data, expectedHost: "sample.invalid")
    }

    func testOperationFailureIsIndependentOfPowerAndIncludesOnlySafePolicyHint() throws {
        let health = try partialUpgrade()
        let checks = projector.azureChecks(health)
        let operation = try XCTUnwrap(checks.first { $0.id == "health-aks-operation" })
        XCTAssertEqual(operation.status, .failed)
        XCTAssertTrue(operation.message.contains("Failed"))
        XCTAssertTrue(operation.message.contains("RequestDisallowedByPolicy"))
        XCTAssertTrue(operation.message.contains("tags"))
        XCTAssertTrue(checks.contains { $0.id == "health-aks-power" && $0.status == .passed && $0.message == "Running" })
        let pools = try XCTUnwrap(checks.first { $0.id == "health-aks-pools" })
        XCTAssertEqual(pools.status, .failed)
        XCTAssertTrue(pools.detail?.hasPrefix("second · Failed") == true)
        XCTAssertTrue(pools.detail?.contains("InvalidTagValue") == true)
        let report = try XCTUnwrap(AuthDoctorIssueReport.text(checks: checks, context: nil, namespace: nil))
        XCTAssertFalse(report.contains("synthetic-only"))
        XCTAssertFalse(report.contains("second"))
        XCTAssertFalse(report.contains("sample.invalid"))
        XCTAssertFalse(String(describing: checks).contains("synthetic-only"))
    }

    func testHealthyPoolDoesNotHideOlderPoolOrMixedNodes() throws {
        let nodes = [
            ClusterNodeVersion(name: "one", version: "v1.32.4", pool: "first"),
            ClusterNodeVersion(name: "two", version: "v1.31.5", pool: "second")
        ]
        let check = try projector.versionCheck(server: "v1.32.4", nodes: nodes, azure: partialUpgrade())
        XCTAssertEqual(check.status, .warning)
        XCTAssertTrue(check.detail?.contains("1.31.5 → 1.32.4 · second") == true)
        XCTAssertTrue(check.detail?.contains("second/two") == true)
        XCTAssertFalse(check.message.contains("second/two"))
        let withoutAzure = projector.versionCheck(server: nil, nodes: nodes, azure: nil)
        XCTAssertTrue(withoutAzure.message.contains("Versions differ"))
        XCTAssertTrue(withoutAzure.message.contains("1.31.5 × 1"))
    }

    func testMatchesVersionsByReleaseAndComparesRequestedVersions() throws {
        let nodes = [ClusterNodeVersion(name: "one", version: "v1.32.2+fake")]
        let azure = try AKSClusterHealth(data: Data(#"""
            {"fqdn":"sample.invalid","currentKubernetesVersion":"1.32.2","kubernetesVersion":"1.32",
             "agentPoolProfiles":[{"name":"first","currentOrchestratorVersion":"1.32.2","orchestratorVersion":"1.32"}]}
            """#.utf8), expectedHost: "sample.invalid")
        XCTAssertEqual(projector.versionCheck(server: "1.32.2-fake", nodes: nodes, azure: azure).status, .passed)
        XCTAssertEqual(projector.versionCheck(server: "v1.32.3", nodes: nodes, azure: azure).status, .warning)
        let target = try AKSClusterHealth(data: Data(#"""
            {"fqdn":"sample.invalid","currentKubernetesVersion":"1.32.2","kubernetesVersion":"1.33"}
            """#.utf8), expectedHost: "sample.invalid")
        let mismatch = projector.versionCheck(server: "1.32.2", nodes: nodes, azure: target)
        XCTAssertEqual(mismatch.status, .warning)
        XCTAssertTrue(mismatch.message.contains("→ 1.33"))
    }

    func testImageDifferencesAreScopedToOnePoolAndComparedWithItsAzureImage() throws {
        var nodes = [
            ClusterNodeVersion(name: "one", version: "v1.32.0", pool: "first", image: "image-a"),
            ClusterNodeVersion(name: "two", version: "v1.32.0", pool: "other", image: "image-b")
        ]
        XCTAssertNil(projector.imageMismatch(nodes: nodes, azure: nil))
        let azure = try AKSClusterHealth(data: Data(#"""
            {"fqdn":"sample.invalid","agentPoolProfiles":[{"name":"first","nodeImageVersion":"image-c"}]}
            """#.utf8), expectedHost: "sample.invalid")
        let check = try XCTUnwrap(projector.imageMismatch(nodes: nodes, azure: azure))
        XCTAssertEqual(check.status, .warning)
        XCTAssertEqual(check.detail, "first · image-a, image-c")
        nodes.append(.init(name: "three", version: "v1.32.0", pool: "first", image: "image-c"))
        XCTAssertEqual(projector.imageMismatch(nodes: nodes, azure: nil), check)
    }

    func testMissingDataIsNotAConfirmedMismatchOrFailure() throws {
        let unknown = try AKSClusterHealth(data: Data(#"{"fqdn":"sample.invalid"}"#.utf8), expectedHost: "sample.invalid")
        XCTAssertTrue(projector.azureChecks(unknown).allSatisfy { $0.status == .warning })
        for nodes: [ClusterNodeVersion]? in [nil, [], [.init(name: "one", version: "Unknown version")]] {
            let check = projector.versionCheck(server: "v1.31.0", nodes: nodes, azure: nil)
            XCTAssertEqual(check.status, .warning)
            XCTAssertFalse(check.message.contains("Versions differ"))
        }
    }

    func testNodeVersionParsingKeepsOnlyThePoolAndSubscriptionNeededForMatching() throws {
        let nodes = try ClusterNodeVersion.parse(#"""
            {"items":[
              {"metadata":{"name":"one","labels":{"kubernetes.azure.com/agentpool":"first"}},
               "spec":{"providerID":"azure:///subscriptions/11111111-1111-4111-8111-111111111111/resourceGroups/synthetic"},
               "status":{"nodeInfo":{"kubeletVersion":"v1.31.0"}}},
              {"metadata":{"name":"two"}}
            ]}
            """#)
        XCTAssertEqual(nodes.first?.version, "v1.31.0")
        XCTAssertEqual(nodes.first?.pool, "first")
        XCTAssertEqual(nodes.first?.subscription, UUID(uuidString: "11111111-1111-4111-8111-111111111111"))
        XCTAssertNil(nodes.last?.subscription)
        XCTAssertNil(nodes.last?.version)
    }

    @MainActor
    func testCriticalOperationIsFirstAndClusterSignalsFollowContextNotNamespace() throws {
        let state = RuneAppState()
        let model = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        state.selectedContext = KubeContext(name: "synthetic")
        model.clusterHealthChecks = try projector.azureChecks(partialUpgrade())
        state.selectedNamespace = "test"
        XCTAssertEqual(model.overviewUnhealthyItems.first?.id, "health-aks-operation")
        XCTAssertEqual(model.overviewUnhealthyItems.first?.severity, .critical)
        XCTAssertFalse(model.overviewUnhealthyItems.contains { $0.id == "health-aks-power" })
        state.setSources([KubeConfigSource(url: URL(fileURLWithPath: "/synthetic/config"))])
        XCTAssertTrue(model.overviewUnhealthyItems.isEmpty)
    }
}
