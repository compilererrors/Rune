import Foundation
import Network
import RuneCore
@testable import RuneKube
import XCTest

/// A shell, a command or a port-forward the server refuses says why in the
/// server's own words, and asking for them never runs anything.
final class RefusedShellTests: XCTestCase {
    private static let denied = "pods \"web-0\" is forbidden: User \"synthetic-user\" cannot get resource \"pods/exec\" in API group \"\" in the namespace \"default\""

    func testARefusedShellShowsTheServersWords() async throws {
        let server = try await HeaderRecordingServer.start(
            status: { _ in "403 Forbidden" },
            reply: { _ in Self.status(403, Self.denied) }
        )
        defer { server.stop() }

        let transcript = try await ShellTranscript.ofShell(KubernetesRESTClient(), environment: try environment(port: server.port))

        XCTAssertTrue(transcript.contains("[rune] Could not open a shell (HTTP 403): not allowed to exec into this pod."), transcript)
        XCTAssertTrue(transcript.contains("HTTP 403: \(Self.denied)"), transcript)
        XCTAssertTrue(transcript.hasSuffix("[ended 1]"), transcript)
        // The first asks for a shell. The second must not be able to get one.
        let requests = server.requests
        guard requests.count == 2 else { return XCTFail("\(requests)") }
        XCTAssertTrue(requests[0].lowercased().contains("upgrade: websocket"), requests[0])
        XCTAssertFalse(requests[1].lowercased().contains("upgrade"), requests[1])
        XCTAssertFalse(requests[1].lowercased().contains("sec-websocket"), requests[1])
        XCTAssertTrue(requests[1].contains("Authorization: Bearer synthetic-token"), requests[1])
        func target(_ request: String) -> String { request.components(separatedBy: " HTTP/")[0] }
        XCTAssertEqual(target(requests[0]), target(requests[1]), "a policy may depend on the command")
    }

    func testRefusalCannotControlTheTerminal() async throws {
        let server = try await HeaderRecordingServer.start(
            status: { _ in "403 Forbidden" },
            reply: { _ in Self.status(403, #"denied\u001b[2J\b\nsecond"#) }
        )
        defer { server.stop() }
        let transcript = try await ShellTranscript.ofShell(KubernetesRESTClient(), environment: try environment(port: server.port))
        XCTAssertFalse(transcript.contains("\u{1b}"))
        XCTAssertFalse(transcript.contains("\u{08}"))
        XCTAssertTrue(transcript.contains("denied[2J"))
        XCTAssertTrue(transcript.contains("[rune] The server answered: second"))
    }

    /// The right may be given between the two questions. The second answer
    /// is then about the missing upgrade, not about the refusal.
    func testAnAnswerToAnotherQuestionIsNotShownAsTheReason() async throws {
        let server = try await HeaderRecordingServer.start(
            status: { $0.lowercased().contains("upgrade: websocket") ? "403 Forbidden" : "400 Bad Request" },
            reply: { _ in Self.status(400, "Upgrade request required") }
        )
        defer { server.stop() }

        let transcript = try await ShellTranscript.ofShell(KubernetesRESTClient(), environment: try environment(port: server.port))

        XCTAssertTrue(transcript.contains("Could not open a shell (HTTP 403)"), transcript)
        XCTAssertFalse(transcript.contains("Upgrade request required"), transcript)
    }

    func testARefusedCommandShowsTheServersWords() async throws {
        let choose = "a container name must be specified for pod web-0, choose one of: [app sidecar]"
        let server = try await HeaderRecordingServer.start(
            status: { _ in "400 Bad Request" },
            reply: { _ in Self.status(400, choose) }
        )
        defer { server.stop() }

        do {
            _ = try await KubernetesRESTClient().execInPod(
                environment: try environment(port: server.port), contextName: "synthetic", namespace: "default",
                podName: "web-0", container: nil, command: ["true"], timeout: 5
            )
            XCTFail("the command was refused")
        } catch {
            XCTAssertTrue(error.localizedDescription.contains("HTTP 400: \(choose)"), error.localizedDescription)
        }
    }

    /// The server splits the address as Go does: "+" is a space, and an
    /// argument with ";" in it is dropped.
    func testACommandReachesTheServerAsItWasWritten() async throws {
        let server = try await HeaderRecordingServer.start(status: { _ in "403 Forbidden" })
        defer { server.stop() }
        let command = ["sh", "-c", "date +%s; echo a&b=c?d#e 100% \"ö\""]

        _ = try? await KubernetesRESTClient().execInPod(
            environment: try environment(port: server.port), contextName: "synthetic", namespace: "default",
            podName: "web-0", container: nil, command: command, timeout: 5
        )

        let target = try XCTUnwrap(server.requests.first?.components(separatedBy: " ")[1])
        let query = try XCTUnwrap(target.split(separator: "?", maxSplits: 1).last)
        XCTAssertFalse(query.contains(";") || query.contains("+"), String(query))
        let arguments = query.split(separator: "&").filter { $0.hasPrefix("command=") }
            .map { $0.dropFirst("command=".count).removingPercentEncoding }
        XCTAssertEqual(arguments, command)
    }

    func testARefusedPortForwardShowsTheServersWords() async throws {
        let server = try await HeaderRecordingServer.start(
            status: { _ in "403 Forbidden" },
            reply: { _ in Self.status(403, Self.denied) }
        )
        defer { server.stop() }
        let failures = ShellTranscript()
        let localPort = try KubernetesImpersonationTests.freePort()
        let forward = try await KubernetesRESTClient().startPodPortForward(
            environment: try environment(port: server.port), contextName: "synthetic", namespace: "default",
            podName: "web-0", localPort: localPort, remotePort: 80, address: "127.0.0.1",
            onReady: {}, onFailure: { failures.append($0) }
        )
        defer { forward.terminate() }
        let visitor = NWConnection(host: "127.0.0.1", port: NWEndpoint.Port(rawValue: UInt16(localPort))!, using: .tcp)
        visitor.start(queue: .global())
        visitor.send(content: Data("GET / HTTP/1.1\r\n\r\n".utf8), completion: .contentProcessed { _ in })
        defer { visitor.cancel() }

        let text = try await failures.waitUntil { !$0.isEmpty }
        XCTAssertTrue(text.contains("HTTP 403: \(Self.denied)"), text)
    }

    private static func status(_ code: Int, _ message: String) -> String {
        let escaped = message.replacingOccurrences(of: "\"", with: "\\\"")
        return #"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"\#(escaped)","code":\#(code)}"#
    }

    private func environment(port: UInt16) throws -> [String: String] {
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("rune-refused-shell-\(UUID().uuidString).yaml")
        try """
        apiVersion: v1
        kind: Config
        current-context: synthetic
        clusters: [{name: synthetic, cluster: {server: "http://127.0.0.1:\(port)"}}]
        contexts: [{name: synthetic, context: {cluster: synthetic, user: synthetic}}]
        users: [{name: synthetic, user: {token: synthetic-token}}]
        """.write(to: url, atomically: true, encoding: .utf8)
        addTeardownBlock { try? FileManager.default.removeItem(at: url) }
        return ["KUBECONFIG": url.path]
    }
}

/// What a shell has written so far.
final class ShellTranscript: @unchecked Sendable {
    private let lock = NSLock()
    private var text = ""

    func append(_ more: String) { lock.withLock { text += more } }

    func waitUntil(_ condition: (String) -> Bool) async throws -> String {
        let deadline = ContinuousClock.now + .seconds(8)
        while true {
            let current = lock.withLock { text }
            if condition(current) { return current }
            guard ContinuousClock.now < deadline else {
                throw RuneError.commandFailed(command: "test", message: "timed out with: \(current)")
            }
            try await Task.sleep(nanoseconds: 5_000_000)
        }
    }

    /// Everything a shell in `web-0` writes until it ends.
    static func ofShell(_ client: KubernetesRESTClient, environment: [String: String]) async throws -> String {
        let transcript = ShellTranscript()
        let session = try await client.startPodTerminalSession(
            environment: environment, contextName: "synthetic", namespace: "default",
            podName: "web-0", container: nil, shellCommand: ["sh"],
            onOutput: { transcript.append($0) },
            onTermination: { transcript.append("[ended \($0)]") }
        )
        defer { session.terminate() }
        return try await transcript.waitUntil { $0.contains("[ended") }
    }
}
