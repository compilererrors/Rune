import Foundation
import RuneCore
import RuneFakeK8sSupport
@testable import RuneKube
import XCTest

/// What is sent when someone applies edited YAML or rolls a Deployment back:
/// the object must become what they asked for, with what they took out gone.
final class ResourceWriteTests: XCTestCase {
    private let context = KubeContext(name: RuneFakeK8sFixture.defaultContextName)

    /// A ConfigMap as the cluster gives it, with one key taken out.
    private let editedLiveYAML = """
    apiVersion: v1
    data:
      KEEP: "1"
    kind: ConfigMap
    metadata:
      managedFields:
      - apiVersion: v1
        fieldsType: FieldsV1
        manager: kubectl-create
      name: orbit-lens-settings
      namespace: alpha-zone
      resourceVersion: "241"
      uid: 7e7fa36f-b6da-4e1d-8ed1-db265be1096f
    """

    func testAnEditedLiveObjectIsSentBackWhole() async throws {
        let (server, sources) = try await startServer()
        defer { server.stop() }
        let client = KubernetesClient(commandTimeout: 5)

        let issues = try await client.validateResourceYAML(from: sources, context: context, namespace: "alpha-zone", yaml: editedLiveYAML)
        try await client.applyYAML(from: sources, context: context, namespace: "alpha-zone", yaml: editedLiveYAML)

        XCTAssertTrue(issues.isEmpty, "\(issues)")
        let writes = server.requests().filter { !$0.requestLine.hasPrefix("GET ") }
        let target = "PUT /api/v1/namespaces/alpha-zone/configmaps/orbit-lens-settings?fieldManager=rune&fieldValidation=Strict"
        XCTAssertEqual(writes.map { $0.requestLine.components(separatedBy: " HTTP/").first }, ["\(target)&dryRun=All", target])
        for write in writes {
            let body = try XCTUnwrap(write.body)
            XCTAssertFalse(body.contains("managedFields"), "the server keeps its own record of who set what")
            XCTAssertTrue(body.contains("resourceVersion: \"241\""), "the server refuses the write when the object has changed")
            XCTAssertTrue(body.contains("KEEP"))
        }
    }

    func testOnlyDirectManagedFieldsAreRemovedAndVersionDeterminesWriteMethod() async throws {
        let (server, sources) = try await startServer()
        defer { server.stop() }
        let client = KubernetesClient(commandTimeout: 5)
        for (version, method) in [("'7'", "PUT"), ("null", "PATCH"), ("~", "PATCH")] {
            let yaml = """
            apiVersion: v1
            kind: ConfigMap
            metadata: {name: orbit-lens-settings, 'resourceVersion': \(version), managedFields: [], labels: {managedFields: keep}, annotations: {managedFields: note}}
            data:
              managedFields: payload
            """
            try await client.applyYAML(from: sources, context: context, namespace: "alpha-zone", yaml: yaml)
            let write = try XCTUnwrap(server.requests().last)
            XCTAssertTrue(write.requestLine.hasPrefix(method + " "), write.requestLine)
            let body = try XCTUnwrap(write.body)
            XCTAssertEqual(body.components(separatedBy: "managedFields").count - 1, 3)
            for value in ["keep", "note", "payload"] { XCTAssertTrue(body.contains(value)) }
        }
        let nested = """
        metadata:
          labels:
            managedFields: keep
          name: settings
          resourceVersion: "1"
        """
        XCTAssertEqual(try KubernetesRESTClient._testServerSideApplyYAML(from: nested), nested)
    }

    /// A file from elsewhere says only what it is about; an update would
    /// reset the rest, such as the replicas an autoscaler has set.
    func testAManifestFromElsewhereIsStillApplied() async throws {
        let (server, sources) = try await startServer()
        defer { server.stop() }
        let manifest = """
        apiVersion: apps/v1
        kind: Deployment
        metadata:
          name: orbit-lens
          namespace: alpha-zone
        spec:
          template:
            spec:
              containers:
              - name: lens
                image: registry.example.test/lens:2
        """

        try await KubernetesClient(commandTimeout: 5).applyYAML(from: sources, context: context, namespace: "alpha-zone", yaml: manifest)

        let writes = server.requestLines().filter { !$0.hasPrefix("GET ") }
        XCTAssertEqual(writes.count, 1)
        XCTAssertTrue(try XCTUnwrap(writes.first).hasPrefix(
            "PATCH /apis/apps/v1/namespaces/alpha-zone/deployments/orbit-lens?fieldManager=rune&force=true "
        ), "\(writes)")
    }

    /// Only with its version does the server refuse to overwrite someone
    /// else's change, so nothing less is sent as an update.
    func testOnlyAResourceVersionMakesAManifestALiveObject() {
        let live = [
            editedLiveYAML,
            "metadata: {name: sample, resourceVersion: '7'}",
            "metadata:\n  'resourceVersion': '7'",
            "metadata:\n    name: a\n\n    # kept\n    resourceVersion: 12",
            #"{"metadata": {"name": "a", "resourceVersion": "12"}}"#,
            "kind: Pod\r\nmetadata:\r\n  resourceVersion: \"12\"\r\n"
        ]
        for yaml in live { XCTAssertTrue(KubernetesManifestIdentity.isLiveObject(yaml: yaml), yaml) }
        let manifests = [
            "",
            "apiVersion: v1\nkind: Pod\nmetadata:\n  name: a\nspec: {}",
            "apiVersion: v1\nkind: Pod\nmetadata:\n  name: a\n  uid: abc\nspec: {}",
            "metadata:\n  name: a\n  resourceVersion: \"\"\n  uid: abc",
            "metadata:\n  name: a\n  # resourceVersion: \"1\"",
            "metadata:\n  name: a\n  annotations:\n    resourceVersion: \"1\"",
            "metadata:\n  name: a\nspec:\n  resourceVersion: \"1\"",
            "data:\n  resourceVersion: \"1\"\nmetadata:\n  name: a",
            #"{"metadata": {"name": "a", "uid": "abc"}, "resourceVersion": "1"}"#
        ]
        for yaml in manifests { XCTAssertFalse(KubernetesManifestIdentity.isLiveObject(yaml: yaml), yaml) }
    }

    func testVersionUpdatePreservesCommentsAndOnlyChangesTheReviewedObject() throws {
        let original = try KubernetesManifestIdentity.parse(yaml: editedLiveYAML, defaultNamespace: "alpha-zone")
        let change = KubernetesManifestVersionChange(original: original, version: "242")
        let editing = editedLiveYAML + "\n# still editing\n"
        XCTAssertEqual(change.updating(editing), editing.replacingOccurrences(of: "\"241\"", with: "\"242\""))
        XCTAssertNil(change.updating(editing.replacingOccurrences(of: "241", with: "245")))
        XCTAssertNil(change.updating(editing.replacingOccurrences(of: "orbit-lens-settings", with: "other")))
    }

    func testServerAndDraftCanAddIndependentKeysToANewMapping() throws {
        let submitted = """
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: settings
          resourceVersion: "1"
        """
        let original = try KubernetesManifestIdentity.parse(yaml: submitted, defaultNamespace: "default")
        let saved = submitted.replacingOccurrences(of: "\"1\"", with: "\"2\"") + "\n  annotations:\n    server: added"
        let draft = submitted + "\n  annotations:\n    draft: typing"
        let change = KubernetesManifestVersionChange(original: original, version: "2", submitted: submitted, saved: saved)
        let result = try XCTUnwrap(change.updating(draft))
        XCTAssertTrue(result.contains("server: added"))
        XCTAssertTrue(result.contains("draft: typing"))
        XCTAssertNil(change.updating(draft + " # preserve this note"))
    }

    func testConcurrentServerEditToSameFieldDoesNotAdvanceDraft() throws {
        let original = try KubernetesManifestIdentity.parse(yaml: editedLiveYAML, defaultNamespace: "alpha-zone")
        let saved = editedLiveYAML.replacingOccurrences(of: "241", with: "242")
            .replacingOccurrences(of: "KEEP:", with: "REPLACED:")
        let change = KubernetesManifestVersionChange(original: original, version: "242", submitted: editedLiveYAML, saved: saved)
        let draft = editedLiveYAML.replacingOccurrences(of: "KEEP: \"1\"", with: "KEEP: \"2\"")
        XCTAssertNil(change.updating(draft))
        XCTAssertEqual(change.savedYAML, saved)
    }

    /// A merge kept every container, variable and probe added after the
    /// revision, and the rollback was still reported as done.
    func testRollbackReplacesTheWholePodTemplate() async throws {
        let (server, sources) = try await startServer()
        defer { server.stop() }

        try await KubernetesClient(commandTimeout: 5).rollbackDeploymentRollout(
            from: sources, context: context, namespace: "alpha-zone", deploymentName: "orbit-lens", revision: 1
        )

        let patch = try XCTUnwrap(server.requests().first { $0.requestLine.hasPrefix("PATCH ") })
        let body = try JSONSerialization.jsonObject(with: Data(XCTUnwrap(patch.body).utf8))
        let operations = try XCTUnwrap(body as? [[String: Any]], "a JSON patch is a list of operations")
        XCTAssertEqual(operations.compactMap { $0["op"] as? String }, ["test", "test", "replace"])
        XCTAssertEqual(operations.compactMap { $0["path"] as? String },
                       ["/metadata/uid", "/metadata/generation", "/spec/template"],
                       "a status update changes the resourceVersion and must not refuse the rollback")
        XCTAssertEqual(operations[0]["value"] as? String, "synthetic-orbit-lens")
        XCTAssertEqual(operations[1]["value"] as? Int, 2)
        let template = try XCTUnwrap(operations.last?["value"] as? [String: Any])
        XCTAssertNotNil(template["spec"])
        let labels = (template["metadata"] as? [String: Any])?["labels"] as? [String: Any]
        XCTAssertEqual(labels?["app"] as? String, "orbit-lens")
        XCTAssertNil(labels?["pod-template-hash"], "the controller's own label stays on the ReplicaSet")
    }

    /// The ReplicaSets of a canary carry every label its stable Deployment
    /// selects on. Rolling back to one would run the canary's pods.
    func testOnlyTheDeploymentsOwnReplicaSetsAreItsRevisions() async throws {
        func replicaSet(_ name: String, revision: Int, owner: String?) -> String {
            let owners = owner.map { uid in
                "\"ownerReferences\": [{\"kind\": \"Deployment\", \"name\": \"x\", \"uid\": \"\(uid)\", \"controller\": true}],"
            } ?? ""
            return """
            {"metadata": {"name": "\(name)", \(owners) "annotations": {"deployment.kubernetes.io/revision": "\(revision)"}},
             "spec": {"template": {"spec": {"containers": [{"name": "\(name)"}]}}}}
            """
        }
        let replicaSets = """
        {"items": [\(replicaSet("web-5", revision: 5, owner: "uid-web")),
                   \(replicaSet("web-canary-6", revision: 6, owner: "uid-canary")),
                   \(replicaSet("stray-4", revision: 4, owner: nil)),
                   \(replicaSet("web-7", revision: 7, owner: "uid-web"))]}
        """
        let deployment = """
        {"apiVersion":"apps/v1","kind":"Deployment","metadata": {"name": "web", "uid": "uid-web", "resourceVersion":"23", "generation": 7, "annotations": {"deployment.kubernetes.io/revision": "7"}},
         "spec": {"selector": {"matchLabels": {"app": "web"}}}}
        """
        let server = try await HeaderRecordingServer.start(reply: { $0.contains("/replicasets") ? replicaSets : deployment })
        defer { server.stop() }
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("rune-resource-write-\(UUID().uuidString).yaml")
        try """
        apiVersion: v1
        kind: Config
        current-context: synthetic
        clusters: [{name: synthetic, cluster: {server: "http://127.0.0.1:\(server.port)"}}]
        contexts: [{name: synthetic, context: {cluster: synthetic, user: synthetic}}]
        users: [{name: synthetic, user: {token: synthetic-token}}]
        """.write(to: url, atomically: true, encoding: .utf8)
        defer { try? FileManager.default.removeItem(at: url) }
        let sources = [KubeConfigSource(url: url)]
        let synthetic = KubeContext(name: "synthetic")
        let client = KubernetesClient(commandTimeout: 3)

        let history = try await client.deploymentRolloutHistory(from: sources, context: synthetic, namespace: "default", deploymentName: "web")
        XCTAssertTrue(history.contains("web-5") && history.contains("web-7"), history)
        XCTAssertFalse(history.contains("canary") || history.contains("stray"), history)

        do {
            try await client.rollbackDeploymentRollout(from: sources, context: synthetic, namespace: "default", deploymentName: "web", revision: 6)
            XCTFail("rolled back to the canary's pods")
        } catch {
            XCTAssertTrue(error.localizedDescription.contains("No matching ReplicaSet revision"), error.localizedDescription)
        }
        XCTAssertFalse(server.requests.contains { $0.hasPrefix("PATCH ") })

        try await client.rollbackDeploymentRollout(from: sources, context: synthetic, namespace: "default", deploymentName: "web", revision: 5)
        XCTAssertTrue(server.requests.contains { $0.hasPrefix("PATCH ") }, "its own revision is still there to go back to")
    }

    /// A refused update says what the server said, at the line it is about.
    func testARefusedUpdateNamesTheFieldInTheServersWords() throws {
        let yaml = "apiVersion: apps/v1\nkind: Deployment\nspec:\n  replicas: \"two\"\n  replica: 2"
        let wrongType = "HTTP 400 BadRequest: Deployment in version \"v1\" cannot be handled as a Deployment: json: cannot unmarshal string into Go struct field DeploymentSpec.spec.replicas of type int32"
        let typed = KubernetesClient.parseValidationIssues(from: wrongType, yaml: yaml)
        XCTAssertEqual(typed.count, 1)
        XCTAssertEqual(typed.first?.line, 4)
        XCTAssertEqual(typed.first?.severity, .error)
        XCTAssertEqual(typed.first?.source, .kubernetes)
        XCTAssertTrue(try XCTUnwrap(typed.first).message.contains("cannot unmarshal string into Go struct field DeploymentSpec.spec.replicas of type int32"))

        let unknown = "Deployment in version \"v1\" cannot be handled as a Deployment: strict decoding error: unknown field \"spec.replica\", unknown field \"spec.foo\""
        let strict = KubernetesClient.parseValidationIssues(from: unknown, yaml: yaml)
        XCTAssertEqual(strict.map(\.message), ["unknown field \"spec.replica\"", "unknown field \"spec.foo\""])
        XCTAssertEqual(strict.map(\.line), [5, nil])
    }

    func testValidationFollowsNestedPathAndListIndexInsteadOfFirstLeaf() {
        let yaml = """
        metadata:
          labels:
            replica: ignored
        spec:
          replica: 2
          containers:
          - image: first
          - image: second
        """
        let error = #"Pod cannot be handled as a Pod: strict decoding error: unknown field "spec.replica", unknown field "spec.containers[1].image", unknown field "spec.other.image""#
        XCTAssertEqual(KubernetesClient.parseValidationIssues(from: error, yaml: yaml).map(\.line), [5, 8, nil])
    }

    /// Server-side apply names a list item by its keys, not its index.
    func testValidationFindsTheListItemServerSideApplyNames() {
        let yaml = """
        spec:
          containers:
          - name: proxy
            image: proxy:1
          - name: "a],b"
            image: 2
            ports:
            - containerPort: 80
              hostPort: "x"
            - containerPort: 80
              protocol: UDP
              hostPort: "y"
        """
        func line(_ path: String) -> Int? {
            let error = "failed to create typed patch object: \(path): expected numeric (int or float), got string"
            return KubernetesClient.parseValidationIssues(from: error, yaml: yaml).first?.line
        }
        XCTAssertEqual(line(#".spec.containers[name="a],b"].image"#), 6)
        XCTAssertEqual(line(#".spec.containers[name="proxy"].image"#), 4)
        XCTAssertEqual(line(#".spec.containers[name="a],b"].ports[containerPort=80,protocol="TCP"].hostPort"#), 9,
                       "the server fills in the protocol the manifest leaves out")
        XCTAssertNil(line(#".spec.containers[name="other"].image"#))
        XCTAssertNil(line(#".spec.containers[name="proxy"#))
    }

    /// The answer to a save becomes the editor's baseline. As JSON, every
    /// line of the next diff was a change.
    func testASavedObjectComesBackInTheFormatItWasLoadedIn() async throws {
        let edited = """
        apiVersion: apps/v1
        kind: Deployment
        metadata:
          generation: 1
          managedFields:
          - manager: old
          name: web
          namespace: default
          resourceVersion: "1"
          uid: uid-web
        spec:
          replicas: 2
        """
        let answer = edited.replacingOccurrences(of: "generation: 1", with: "generation: 2")
            .replacingOccurrences(of: "manager: old", with: "manager: rune")
            .replacingOccurrences(of: "\"1\"", with: "\"2\"")
        let server = try await HeaderRecordingServer.start(reply: { _ in answer })
        defer { server.stop() }
        let (sources, synthetic) = try syntheticSources(port: server.port)

        let applied = try await KubernetesClient(commandTimeout: 3).applyYAMLReturningVersion(
            from: sources, context: synthetic, namespace: "default", yaml: edited
        )

        let change = try XCTUnwrap(applied)
        XCTAssertTrue(try XCTUnwrap(server.requests.first).contains("Accept: application/yaml"), "\(server.requests)")
        XCTAssertEqual(change.savedYAML, answer)
        let draft = edited.replacingOccurrences(of: "replicas: 2", with: "replicas: 3")
        XCTAssertEqual(
            change.updating(draft)?.trimmingCharacters(in: .newlines),
            answer.replacingOccurrences(of: "replicas: 2", with: "replicas: 3"),
            "only the line being edited differs from the baseline"
        )
    }

    func testARefusalInYAMLShowsTheServersWords() {
        let body = "apiVersion: v1\nkind: Status\nmessage: 'deployments.apps \"web\" is forbidden: synthetic'\nstatus: Failure\n"
        XCTAssertEqual(
            KubernetesRESTErrorMessageFormatter.httpErrorMessage(statusCode: 403, responseBody: body),
            #"HTTP 403: deployments.apps "web" is forbidden: synthetic"#
        )
    }

    func testFetchedYAMLMovesOnlyToTheVersionOfTheSameObject() {
        let live = editedLiveYAML.replacingOccurrences(of: "241", with: "260").replacingOccurrences(of: "KEEP", with: "OTHER")
        func moved(to live: String) -> String? {
            KubernetesManifestVersionChange.yaml(editedLiveYAML, atVersionOf: live, defaultNamespace: "alpha-zone")
        }
        XCTAssertEqual(moved(to: live), editedLiveYAML.replacingOccurrences(of: "241", with: "260"))
        XCTAssertEqual(moved(to: editedLiveYAML), editedLiveYAML)
        XCTAssertNil(moved(to: live.replacingOccurrences(of: "uid: 7e", with: "uid: 8e")), "a recreated object")
    }

    private func syntheticSources(port: UInt16) throws -> ([KubeConfigSource], KubeContext) {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("rune-resource-write-\(UUID().uuidString).yaml")
        try """
        apiVersion: v1
        kind: Config
        current-context: synthetic
        clusters: [{name: synthetic, cluster: {server: "http://127.0.0.1:\(port)"}}]
        contexts: [{name: synthetic, context: {cluster: synthetic, user: synthetic}}]
        users: [{name: synthetic, user: {token: synthetic-token}}]
        """.write(to: url, atomically: true, encoding: .utf8)
        addTeardownBlock { try? FileManager.default.removeItem(at: url) }
        return ([KubeConfigSource(url: url)], KubeContext(name: "synthetic"))
    }

    private func startServer() async throws -> (RuneFakeK8sRESTServer, [KubeConfigSource]) {
        let server = try await RuneFakeK8sRESTServer.start()
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("rune-resource-write-\(UUID().uuidString).yaml")
        try server.kubeconfigYAML().write(to: url, atomically: true, encoding: .utf8)
        addTeardownBlock { try? FileManager.default.removeItem(at: url) }
        return (server, [KubeConfigSource(url: url)])
    }
}
