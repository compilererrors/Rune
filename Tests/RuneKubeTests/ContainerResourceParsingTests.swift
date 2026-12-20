import RuneCore
@testable import RuneKube
import XCTest

final class ContainerResourceParsingTests: XCTestCase {
    func testRequestsAndLimitsAreReadFromThePodList() throws {
        let json = """
        {"kind": "PodList", "items": [{
          "metadata": {"name": "sample-api", "namespace": "default"},
          "spec": {
            "containers": [
              {"name": "app", "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": 1, "memory": "1Gi"}}},
              {"name": "bare"},
              {"name": "zero", "resources": {"limits": {"cpu": "0", "memory": "not a quantity"}}}
            ],
            "initContainers": [
              {"name": "proxy", "restartPolicy": "Always", "resources": {"limits": {"memory": "128Mi"}}},
              {"name": "migrate", "resources": {"limits": {"memory": "2Gi"}}}
            ]
          },
          "status": {"phase": "Running"}
        }]}
        """
        let parser = KubernetesOutputParser()
        let pod = try XCTUnwrap(try parser.parsePodsListJSON(namespace: "default", from: json).first)
        let containers = try XCTUnwrap(pod.containerResources)
        XCTAssertEqual(containers.map(\.name), ["app", "bare", "zero", "proxy"], "a sidecar runs with the pod, an init container does not")
        XCTAssertEqual(containers[0].cpu, .init(request: 100, limit: 1_000))
        XCTAssertEqual(containers[0].memory, .init(request: 64 << 20, limit: 1 << 30))
        XCTAssertEqual(containers[1], ContainerResourceUse(name: "bare"))
        XCTAssertEqual(containers[2], ContainerResourceUse(name: "zero"), "zero and nonsense are no limit")
        XCTAssertEqual(containers[3].memory.limit, 128 << 20)
        XCTAssertNil(pod.memoryShare, "nothing is used until metrics arrive")
    }
}
