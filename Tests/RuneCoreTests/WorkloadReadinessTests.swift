import XCTest
@testable import RuneCore

final class WorkloadReadinessTests: XCTestCase {
    func testReadinessFollowsReadyAgainstDesiredReplicas() {
        XCTAssertEqual(WorkloadReadiness(ready: 0, desired: 0), .scaledToZero)
        XCTAssertEqual(WorkloadReadiness(ready: 3, desired: 3), .ready)
        XCTAssertEqual(WorkloadReadiness(ready: 1, desired: 3), .partial)
        XCTAssertEqual(WorkloadReadiness(ready: 0, desired: 3), .unavailable)
    }

    /// During a rollout more pods can be ready than wanted.
    func testSurplusReadyReplicasCountAsReady() {
        XCTAssertEqual(WorkloadReadiness(ready: 4, desired: 3), .ready)
    }

    func testDeploymentReportsItsReadiness() {
        let deployment = DeploymentSummary(name: "api", namespace: "default", readyReplicas: 1, desiredReplicas: 2)

        XCTAssertEqual(deployment.readiness, .partial)
    }
}
