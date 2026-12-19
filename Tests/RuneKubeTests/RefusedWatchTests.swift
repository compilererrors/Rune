import Foundation
import RuneCore
@testable import RuneKube
import XCTest

final class RefusedWatchTests: XCTestCase {
    /// The status is known before the body. A body that is cut short once
    /// turned a refusal into a lost connection.
    func testARefusalWithACutOffBodyKeepsItsStatus() async throws {
        let server = try await HeaderRecordingServer.start(
            status: { _ in "403 Forbidden\r\nTransfer-Encoding: chunked" },
            reply: { _ in "1000\r\nsynthetic refusal" }
        )
        defer { server.stop() }
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("rune-refused-watch-\(UUID().uuidString).yaml")
        try """
        apiVersion: v1
        kind: Config
        current-context: synthetic
        clusters: [{name: synthetic, cluster: {server: "http://127.0.0.1:\(server.port)"}}]
        contexts: [{name: synthetic, context: {cluster: synthetic, user: synthetic}}]
        users: [{name: synthetic, user: {token: synthetic-token}}]
        """.write(to: url, atomically: true, encoding: .utf8)
        defer { try? FileManager.default.removeItem(at: url) }

        do {
            let events = try await KubernetesRESTClient().watchCollection(
                environment: ["KUBECONFIG": url.path], contextName: "synthetic", resource: "pods",
                namespace: "default", resourceVersion: nil, timeoutSeconds: 30, includeConnectionEvent: false
            )
            for try await _ in events {}
            XCTFail("The watch was refused")
        } catch {
            XCTAssertTrue(error.localizedDescription.contains("403"), error.localizedDescription)
        }
    }
}
