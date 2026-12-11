import XCTest
@testable import RuneSecurity

/// The layouts kubectl and the cloud CLIs write, which sort keys by name:
/// a nested block can come before the sibling keys the review needs.
final class KubeConfigImportValidatorLayoutTests: XCTestCase {
    private let validator = KubeConfigImportValidator(fileExists: { _ in true }, executableSearchPaths: ["/synthetic/bin"])

    func testMinikubeLayoutWithExtensionsBeforeServerIsReadInFull() {
        let review = validator.validate(raw: """
        apiVersion: v1
        clusters:
        - cluster:
            certificate-authority: /synthetic/.minikube/ca.crt
            extensions:
            - extension:
                last-update: Mon, 01 Jan 2026 10:00:00 CET
                provider: minikube.sigs.k8s.io
                version: v1.36.0
              name: cluster_info
            server: https://127.0.0.1:52000
          name: minikube
        contexts:
        - context:
            cluster: minikube
            extensions:
            - extension:
                last-update: Mon, 01 Jan 2026 10:00:00 CET
                provider: minikube.sigs.k8s.io
                version: v1.36.0
              name: context_info
            namespace: team-a
            user: minikube
          name: minikube
        current-context: minikube
        kind: Config
        users:
        - name: minikube
          user:
            client-certificate: /synthetic/.minikube/profiles/minikube/client.crt
            client-key: /synthetic/.minikube/profiles/minikube/client.key
        """)

        XCTAssertTrue(review.isValid, "\(review.issues)")
        let context = review.contexts.first
        XCTAssertEqual(review.contexts.map(\.name), ["minikube"])
        XCTAssertEqual(context?.clusterName, "minikube")
        XCTAssertEqual(context?.serverHost, "127.0.0.1")
        XCTAssertEqual(context?.userName, "minikube")
        XCTAssertEqual(context?.namespace, "team-a")
        XCTAssertEqual(context?.authType, "Client certificate")
    }

    func testExecCommandAfterItsArgumentsIsFound() {
        let review = validator.validate(raw: """
        apiVersion: v1
        clusters:
        - cluster:
            certificate-authority-data: Q0E=
            server: https://kube.example.test
          name: demo
        contexts:
        - context:
            cluster: demo
            user: demo
          name: demo
        current-context: demo
        kind: Config
        users:
        - name: demo
          user:
            exec:
              apiVersion: client.authentication.k8s.io/v1beta1
              args:
              - get-token
              - --cluster-name
              - demo
              command: synthetic-auth-helper
              env:
              - name: SYNTHETIC_PROFILE
                value: demo
              interactiveMode: IfAvailable
        """)

        XCTAssertTrue(review.isValid, "\(review.issues)")
        XCTAssertEqual(review.contexts.first?.authType, "Exec plugin")
    }

    func testKeysAfterANestedBlockStillBelongToTheUser() {
        let review = validator.validate(raw: """
        apiVersion: v1
        current-context: demo
        clusters:
        - name: demo
          cluster:
            server: https://kube.example.test
        contexts:
        - name: demo
          context:
            cluster: demo
            user: demo
        users:
        - name: demo
          user:
            auth-provider:
              config:
                idp-issuer-url: https://issuer.example.test
              name: oidc
            token: synthetic
        """)

        XCTAssertTrue(review.isValid, "\(review.issues)")
        XCTAssertEqual(review.contexts.first?.authType, "OIDC")
    }

    func testListsIndentedUnderTheirSectionAreRead() {
        let review = validator.validate(raw: """
        apiVersion: v1
        current-context: demo
        clusters:
          - cluster:
              server: https://kube.example.test
            name: demo
        contexts:
          - context:
              cluster: demo
              namespace: team-a
              user: demo
            name: demo
        users:
          - user:
              exec:
                apiVersion: client.authentication.k8s.io/v1beta1
                args:
                  - get-token
                command: synthetic-auth-helper
            name: demo
        """)

        XCTAssertTrue(review.isValid, "\(review.issues)")
        XCTAssertEqual(review.contexts.map(\.name), ["demo"])
        XCTAssertEqual(review.contexts.first?.serverHost, "kube.example.test")
        XCTAssertEqual(review.contexts.first?.namespace, "team-a")
        XCTAssertEqual(review.contexts.first?.authType, "Exec plugin")
    }

    func testJSONKubeconfigIsRead() {
        let review = validator.validate(raw: """
        {"apiVersion":"v1","kind":"Config","current-context":"demo",
         "clusters":[{"name":"demo","cluster":{"server":"https://kube.example.test"}}],
         "contexts":[{"name":"demo","context":{"cluster":"demo","user":"demo","namespace":"team-a"}}],
         "users":[{"name":"demo","user":{"token":"synthetic-json-token"}}]}
        """)

        XCTAssertTrue(review.isValid, "\(review.issues)")
        XCTAssertEqual(review.contexts.map(\.name), ["demo"])
        XCTAssertEqual(review.contexts.first?.serverHost, "kube.example.test")
        XCTAssertEqual(review.contexts.first?.namespace, "team-a")
        XCTAssertEqual(review.contexts.first?.authType, "Token")
        XCTAssertFalse(review.redactedPreview.contains("synthetic-json-token"))
    }

    func testQuotedKeysAreRead() {
        let review = validator.validate(raw: """
        "apiVersion": "v1"
        "kind": "Config"
        "current-context": "demo"
        "clusters":
        - "cluster":
            "server": "https://kube.example.test"
          "name": "demo"
        "contexts":
        - "context":
            "cluster": "demo"
            "user": "demo"
          "name": "demo"
        "users":
        - "name": "demo"
          "user":
            "token": "synthetic-quoted-token"
        """)

        XCTAssertTrue(review.isValid, "\(review.issues)")
        XCTAssertEqual(review.contexts.first?.serverHost, "kube.example.test")
        XCTAssertEqual(review.contexts.first?.authType, "Token")
        XCTAssertFalse(review.redactedPreview.contains("synthetic-quoted-token"))
    }

    /// A file saved with Windows line endings reached the line-based
    /// redaction as one line and was shown whole.
    func testPreviewOfAFileWithWindowsLineEndingsHidesItsSecrets() {
        let lines = [
            "apiVersion: v1",
            "kind: Config",
            "current-context: demo",
            "clusters:",
            "- name: demo",
            "  cluster:",
            "    server: https://kube.example.test",
            "contexts:",
            "- name: demo",
            "  context:",
            "    cluster: demo",
            "    user: demo",
            "users:",
            "- name: demo",
            "  user:",
            "    token: synthetic-crlf-token",
            "    client-key-data: synthetic-crlf-key",
            ""
        ]

        for separator in ["\r\n", "\r"] {
            let review = validator.validate(raw: lines.joined(separator: separator))

            XCTAssertFalse(review.redactedPreview.contains("synthetic-crlf-token"), "separator \(separator.debugDescription)")
            XCTAssertFalse(review.redactedPreview.contains("synthetic-crlf-key"), "separator \(separator.debugDescription)")
        }
    }

    func testPreviewOfAFileWithNonASCIITextHidesItsSecrets() {
        let review = validator.validate(raw: """
        apiVersion: v1
        kind: Config
        clusters:
        - name: démo
          cluster:
            server: https://kube.example.test
        contexts:
        - name: démo
          context:
            cluster: démo
            user: démo
        users:
        - name: démo
          user:
            token: synthetic-unicode-token
        """)

        XCTAssertFalse(review.redactedPreview.contains("synthetic-unicode-token"))
        XCTAssertTrue(review.redactedPreview.contains("démo"))
    }
}
