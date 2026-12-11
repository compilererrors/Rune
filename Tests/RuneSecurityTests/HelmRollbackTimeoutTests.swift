import RuneCore
@testable import RuneSecurity
import XCTest

/// Helm waits as long as its own `--timeout`; the process around it must
/// not be killed sooner, or the release is left in `pending-rollback`.
final class HelmRollbackTimeoutTests: XCTestCase {
    func testAWaitingRollbackGetsHelmsTimeoutAndAMargin() {
        let timeout = ProcessHelmCommandRunner.processTimeout(for: request(wait: true, timeout: "5m"), requested: 120)

        XCTAssertEqual(timeout, 330)
    }

    func testAWaitingRollbackWithoutATimeoutGetsHelmsDefault() {
        let timeout = ProcessHelmCommandRunner.processTimeout(for: request(wait: true, timeout: " "), requested: 120)

        XCTAssertEqual(timeout, 330)
    }

    func testAShortHelmTimeoutNeverShortensTheRequestedOne() {
        let timeout = ProcessHelmCommandRunner.processTimeout(for: request(wait: true, timeout: "20s"), requested: 120)

        XCTAssertEqual(timeout, 120)
    }

    func testRollbacksThatDoNotWaitKeepTheRequestedTimeout() {
        XCTAssertEqual(
            ProcessHelmCommandRunner.processTimeout(for: request(wait: false, timeout: "30m"), requested: 120),
            120
        )
        XCTAssertEqual(
            ProcessHelmCommandRunner.processTimeout(for: request(wait: true, timeout: "30m", dryRun: true), requested: 120),
            120
        )
    }

    func testGoDurationsAreReadAsHelmReadsThem() {
        XCTAssertEqual(ProcessHelmCommandRunner.goDurationSeconds("5m"), 300)
        XCTAssertEqual(ProcessHelmCommandRunner.goDurationSeconds("90s"), 90)
        XCTAssertEqual(ProcessHelmCommandRunner.goDurationSeconds("1h30m"), 5_400)
        XCTAssertEqual(ProcessHelmCommandRunner.goDurationSeconds("5m0s"), 300)
        XCTAssertEqual(ProcessHelmCommandRunner.goDurationSeconds("1.5m"), 90)
        XCTAssertEqual(ProcessHelmCommandRunner.goDurationSeconds("500ms"), 0.5)
    }

    func testAnythingElseIsNotADuration() {
        for text in ["", "5", "m", "five minutes", "5x", "-5m", "5 m", "1e30h"] {
            XCTAssertNil(ProcessHelmCommandRunner.goDurationSeconds(text), text)
        }
    }

    private func request(wait: Bool, timeout: String, dryRun: Bool = false) -> HelmRollbackRequest {
        HelmRollbackRequest(
            sources: [KubeConfigSource(url: URL(fileURLWithPath: "/synthetic/config"))],
            contextName: "context",
            namespace: "default",
            releaseName: "release",
            revision: 2,
            wait: wait,
            timeout: timeout,
            cleanupOnFail: false,
            dryRun: dryRun
        )
    }
}
