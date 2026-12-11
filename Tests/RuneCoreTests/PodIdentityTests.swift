import XCTest
@testable import RuneCore

final class PodIdentityTests: XCTestCase {
    func testHasIDAgreesWithTheIDForEveryCandidate() {
        let pods = [
            PodSummary(name: "sample-api-0", namespace: "team-a", status: "Running"),
            PodSummary(name: "sample-api-0", namespace: "team-b", status: "Running"),
            PodSummary(name: "api-0", namespace: "team-a-sample", status: "Running"),
            PodSummary(name: "a", namespace: "", status: "Running"),
            PodSummary(name: "", namespace: "team-a", status: "Running"),
            PodSummary(name: "", namespace: "", status: "Running")
        ]
        let candidates = pods.map(\.id) + [
            "",
            "/",
            "team-a",
            "team-a/",
            "/sample-api-0",
            "team-a/sample-api-0 ",
            "team-a-sample-api-0",
            "team-a/sample-api-1",
            "TEAM-A/sample-api-0"
        ]

        for pod in pods {
            for candidate in candidates {
                XCTAssertEqual(
                    pod.hasID(candidate),
                    pod.id == candidate,
                    "\(pod.id) against \(candidate)"
                )
            }
        }
    }

    func testATranscriptHasTextWhenAnythingButWhiteSpaceIsInIt() {
        func session(_ transcript: String) -> PodTerminalSession {
            PodTerminalSession(
                id: "sample-session",
                contextName: "sample",
                namespace: "default",
                podName: "sample-pod",
                shell: "/bin/sh",
                transcript: transcript,
                status: .disconnected
            )
        }

        for transcript in ["", " ", "\n\n\t  \r\n", "\u{00A0}\u{2028}"] {
            XCTAssertFalse(session(transcript).hasTranscriptText, "\(transcript.debugDescription)")
            XCTAssertTrue(transcript.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
        }
        for transcript in ["$", "\n\n  $ ls\n", String(repeating: " ", count: 4_000) + "x"] {
            XCTAssertTrue(session(transcript).hasTranscriptText, "\(transcript.debugDescription)")
            XCTAssertFalse(transcript.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
        }
    }
}
