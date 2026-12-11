@testable import RuneDiagnostics
import XCTest

/// What the bundle may not carry, in the forms it turns up in: logs, exec
/// output, describe JSON and error messages.
final class SupportBundleSanitizerTests: XCTestCase {
    private typealias Sanitizer = SupportBundleRequest.SupportBundleSanitizer

    func testSecretsAreRedactedInEveryFormTheyAreWrittenIn() {
        let sanitizer = Sanitizer(redactedIdentifiers: [])
        let inputs = [
            "password: synthetic-secret",
            "  \"password\" : \"synthetic-secret\",",
            "{\"token\":\"synthetic-secret\"}",
            "DB_PASSWORD=synthetic-secret",
            "AWS_SECRET_ACCESS_KEY=synthetic-secret",
            "helper --token=synthetic-secret --verbose",
            "client_secret: 'synthetic-secret'",
            "apiKey = synthetic-secret",
            "2026-01-01T10:00:00Z INFO Authorization: Bearer synthetic-secret.payload.signature"
        ]

        for input in inputs {
            let output = sanitizer.sanitizedText(input)

            XCTAssertFalse(output.contains("synthetic-secret"), "\(input) became \(output)")
            XCTAssertTrue(output.contains("<redacted>"), "\(input) became \(output)")
        }
    }

    func testOrdinaryTextThatMentionsTheseWordsIsLeftAlone() {
        let sanitizer = Sanitizer(redactedIdentifiers: [])
        let inputs = [
            "secretKeyRef:",
            "  secretName: registry-credentials",
            "type: kubernetes.io/service-account-token",
            "auth=bearer kubeconfigs=configured(2)",
            "tokenReviews.authentication.k8s.io is forbidden"
        ]

        for input in inputs {
            XCTAssertEqual(sanitizer.sanitizedText(input), input)
        }
    }

    func testOtherContextsAreRedactedWithTheSelectedOne() {
        let sanitizer = Sanitizer(
            redactedIdentifiers: ["context-selected"],
            otherContextNames: ["arn:aws:eks:eu-north-1:000000000000:cluster/context-other", "context-selected"]
        )

        XCTAssertEqual(sanitizer.sanitizedContextName("context-selected"), "<context-name>")
        XCTAssertEqual(
            sanitizer.sanitizedContextName("arn:aws:eks:eu-north-1:000000000000:cluster/context-other"),
            "<other-context>"
        )
        XCTAssertEqual(sanitizer.sanitizedContextName("context-never-listed"), "<other-context>")
        XCTAssertEqual(
            sanitizer.sanitizedText("applied in arn:aws:eks:eu-north-1:000000000000:cluster/context-other, then context-selected"),
            "applied in <other-context>, then <context-name>"
        )
    }

    /// A context is often called `default` or `dev`; those letters inside
    /// another word are not its name.
    func testAContextNameInsideALongerWordIsNotReplaced() {
        let sanitizer = Sanitizer(redactedIdentifiers: ["dev"], otherContextNames: ["default"])

        XCTAssertEqual(
            sanitizer.sanitizedText("devices in device-plugin use defaultMode 420"),
            "devices in device-plugin use defaultMode 420"
        )
        XCTAssertEqual(
            sanitizer.sanitizedText("context dev, namespace default, host api.dev.example.test"),
            "context <context-name>, namespace <other-context>, host api.<context-name>.example.test"
        )
    }

    func testHomeFolderPathsAreRedactedWhereverTheyStand() {
        let sanitizer = Sanitizer(redactedIdentifiers: [])
        let inputs = [
            "open /Users/synthetic/.kube/config failed",
            "KUBECONFIG=/Users/synthetic/.kube/config",
            "helper --kubeconfig=/Users/synthetic/.kube/config",
            "source file:///Users/synthetic/.kube/config",
            "reading /Users/synthetic user/Library/Application Support/Rune/x.yaml"
        ]

        for input in inputs {
            let output = sanitizer.sanitizedText(input)

            XCTAssertFalse(output.contains("synthetic"), "\(input) became \(output)")
            XCTAssertFalse(output.contains("Library"), "\(input) became \(output)")
            XCTAssertTrue(output.contains("<local-path>"), "\(input) became \(output)")
        }
        XCTAssertEqual(
            sanitizer.sanitizedText("KUBECONFIG=/Users/synthetic/.kube/config"),
            "KUBECONFIG=<local-path>"
        )
    }
}
