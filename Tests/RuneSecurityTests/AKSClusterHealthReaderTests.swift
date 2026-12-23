import XCTest
@testable import RuneSecurity

final class AKSClusterHealthReaderTests: XCTestCase {
    private let subscription = UUID(uuidString: "11111111-1111-4111-8111-111111111111")!

    private func context(
        host: String = "synthetic.azmk8s.io", user: String = "clusterUser_group_a_cluster_b"
    ) -> KubernetesNativeAuthContextDescriptor {
        .init(
            contextName: "alias", clusterName: "cluster_b", userName: user, namespace: nil,
            cluster: .init(name: "cluster_b", server: "https://\(host):443"),
            exec: nil, authProvider: nil, provider: nil, bindingID: nil
        )
    }

    func testReadsTheSelectedSubscriptionAndProjectsPolicyEvidenceWithoutValues() async throws {
        let runner = HealthCommandStub(outputs: [
            #"{"privateFQDN":"SYNTHETIC.azmk8s.io","provisioningState":"Failed"}"#,
            #"""
            {"operationName":"Upgrade","status":"Failed","endTime":"2026-04-20T12:15:12.123Z","error":{
              "code":"RequestDisallowedByPolicy","message":"Denied","additionalInfo":[
                {"type":"PolicyViolation","info":{"evaluationDetails":{"evaluatedExpressions":[
                  {"expression":"tags['synthetic-only']","expressionValue":"not-for-display"}
                ]}}}
              ]
            }}
            """#
        ])
        let result = try await AKSClusterHealthReader(native: nil, cli: runner).read(
            context: context(), subscriptions: [subscription]
        )
        let health = try XCTUnwrap(result)
        XCTAssertEqual(health.state, "Failed")
        XCTAssertEqual(health.latestOperation, "Upgrade")
        XCTAssertEqual(health.operationTime, "2026-04-20T12:15:12Z")
        XCTAssertEqual(health.latestFailure?.code, "RequestDisallowedByPolicy")
        XCTAssertEqual(health.latestFailure?.mentionsTags, true)
        XCTAssertFalse(String(describing: health).contains("synthetic-only"))
        XCTAssertFalse(String(describing: health).contains("not-for-display"))
        let commands = await runner.commands
        XCTAssertEqual(commands.count, 2)
        for command in commands {
            XCTAssertEqual(command.executable, "az")
            XCTAssertEqual(Array(command.arguments.prefix(4)), ["rest", "--method", "get", "--url"])
            XCTAssertTrue(command.arguments.contains(subscription.uuidString))
            XCTAssertTrue(command.arguments[4].hasPrefix(
                "https://management.azure.com/subscriptions/\(subscription.uuidString)/resourceGroups/group_a/providers/Microsoft.ContainerService/managedClusters/cluster_b"
            ))
            XCTAssertFalse(command.displayCommand.contains("cluster_b"))
        }
        XCTAssertTrue(commands.last?.arguments[4].contains("/operations/latest?") == true)
    }

    func testMissingNodeAccessCanUseActiveSubscriptionOnlyWithMatchingEndpoint() async throws {
        let runner = HealthCommandStub(outputs: [
            #"{"fqdn":"synthetic.azmk8s.io","provisioningState":"Succeeded"}"#,
            #"{"fqdn":"other.invalid","provisioningState":"Failed"}"#
        ])
        let reader = AKSClusterHealthReader(native: nil, cli: runner)
        let result = try await reader.read(context: context(), subscriptions: [])
        XCTAssertEqual(result?.state, "Succeeded")
        do {
            _ = try await reader.read(context: context(), subscriptions: [])
            XCTFail("Must reject a different AKS resource")
        } catch AKSHealthError.unmatched {}
        let commands = await runner.commands
        XCTAssertEqual(commands.count, 2)
        XCTAssertEqual(Array(commands[0].arguments.prefix(6)), [
            "aks", "show", "--resource-group", "group_a", "--name", "cluster_b"
        ])
    }

    func testNeverLaunchesAzureForAnUnrelatedOrAmbiguousTarget() async throws {
        let runner = HealthCommandStub(outputs: [])
        let reader = AKSClusterHealthReader(native: nil, cli: runner)
        let unrelated = try await reader.read(context: context(host: "synthetic.azmk8s.io.invalid"), subscriptions: [])
        XCTAssertNil(unrelated)
        for user in ["unrelated", "clusterUser_../other_cluster_b", "clusterUser_--other_cluster_b"] {
            do {
                _ = try await reader.read(context: context(user: user), subscriptions: [subscription])
                XCTFail("Unsafe or ambiguous resource group")
            } catch {}
        }
        do {
            _ = try await reader.read(context: context(), subscriptions: [subscription, UUID()])
            XCTFail("Conflicting subscriptions")
        } catch AKSHealthError.unmatched {}
        let commands = await runner.commands
        XCTAssertTrue(commands.isEmpty)
    }
}

private actor HealthCommandStub: CloudKubeConfigCommandRunning {
    var outputs: [String]
    var commands: [CloudKubeConfigCommandPreview] = []

    init(outputs: [String]) { self.outputs = outputs }

    func run(_ command: CloudKubeConfigCommandPreview, timeout: TimeInterval) async throws -> CloudKubeConfigCommandResult {
        commands.append(command)
        guard !outputs.isEmpty else { throw AKSHealthError.unavailable }
        return .init(exitCode: 0, stdout: outputs.removeFirst(), stderr: "")
    }
}
