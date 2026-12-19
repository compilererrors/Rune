import Foundation
import Network
import RuneCore
@testable import RuneKube
import XCTest

/// A kubeconfig user with `as` asks to act as someone else, often someone
/// with fewer rights. Every request must say so, or not be sent.
final class KubernetesImpersonationTests: XCTestCase {
    private let context = KubeContext(name: "synthetic")

    func testEveryKindOfRequestActsAsTheNamedUser() async throws {
        let server = try await HeaderRecordingServer.start()
        defer { server.stop() }
        let sources = try writeKubeconfig(port: server.port, user: """
            token: synthetic-token
            as: synthetic-reader
            as-uid: synthetic-uid
            as-groups: [synthetic-viewers]
            as-user-extra:
              example.test/reason: [review]
        """)
        let client = KubernetesClient(commandTimeout: 3)

        _ = try? await client.listNamespaces(from: sources, context: context)
        try await server.waitForRequest("GET /api/v1/namespaces")
        let watch = try await client.watchResourceChanges(from: sources, context: context, namespace: "default", kind: .pod)
        let watching = Task { for try await _ in watch {} }
        try await server.waitForRequest("watch=1")
        watching.cancel()
        _ = try? await client.execInPod(from: sources, context: context, namespace: "default", podName: "pod", container: nil, command: ["id"])
        try await server.waitForRequest("/pods/pod/exec")
        // A port-forward reaches the server when something connects to it.
        let localPort = try Self.freePort()
        let forward = try await client.startPortForward(
            from: sources, context: context, namespace: "default", targetKind: .pod, targetName: "pod",
            localPort: localPort, remotePort: 80, address: "127.0.0.1", onEvent: { _ in }
        )
        let visitor = NWConnection(host: "127.0.0.1", port: NWEndpoint.Port(rawValue: UInt16(localPort))!, using: .tcp)
        visitor.start(queue: .global())
        visitor.send(content: Data("GET / HTTP/1.1\r\n\r\n".utf8), completion: .contentProcessed { _ in })
        try await server.waitForRequest("/pods/pod/portforward")
        visitor.cancel()
        await client.stopPortForward(sessionID: forward.id)

        XCTAssertGreaterThanOrEqual(server.requests.count, 4)
        for request in server.requests {
            let headers = Self.headers(of: request)
            let line = request.components(separatedBy: "\r\n").first ?? ""
            XCTAssertEqual(headers["authorization"], "Bearer synthetic-token", line)
            XCTAssertEqual(headers["impersonate-user"], "synthetic-reader", line)
            XCTAssertEqual(headers["impersonate-uid"], "synthetic-uid", line)
            XCTAssertEqual(headers["impersonate-group"], "synthetic-viewers", line)
            XCTAssertEqual(headers["impersonate-extra-example.test%2freason"], "review", line)
        }
    }

    func testAUserWithoutAsSendsNoImpersonation() async throws {
        let server = try await HeaderRecordingServer.start()
        defer { server.stop() }
        let sources = try writeKubeconfig(port: server.port, user: "    token: synthetic-token")

        _ = try? await KubernetesClient(commandTimeout: 3).listNamespaces(from: sources, context: context)

        try await server.waitForRequest("GET /api/v1/namespaces")
        XCTAssertFalse(server.requests.contains { $0.lowercased().contains("impersonate") })
    }

    /// What cannot be sent as written is refused before anything goes out:
    /// the request would otherwise run with other rights than asked for.
    func testWhatCannotBeSentAsWrittenStopsTheRequest() async throws {
        let server = try await HeaderRecordingServer.start()
        defer { server.stop() }
        for (user, word) in [
            ("as: reader\n    as-groups: [viewers, auditors]", "several as-groups"),
            ("as-groups: [viewers]", "without as"),
            ("as:", "cannot send"),
            ("as: null", "cannot send"),
            ("as: ~", "cannot send"),
            ("as: reader\n    as-user-extra: {Scope: [one], scope: [two]}", "cannot send"),
            ("as: reader\n    as-user-extra: {'': [one]}", "cannot send"),
            ("as: ''", "cannot send"),
            ("as: '   '", "cannot send"),
            ("as: 'reader '", "cannot send"),
            ("as: reader\n    as-groups: [' viewers']", "cannot send"),
            ("as: reader\n    as-uid: '  '", "cannot send"),
            ("as: reader\n    as-user-extra: {reason: ['review ']}", "cannot send"),
            ("as: \"reader\\r\\nImpersonate-Group: system:masters\"", "cannot send")
        ] {
            let sources = try writeKubeconfig(port: server.port, user: "    token: synthetic-token\n    \(user)")
            do {
                _ = try await KubernetesClient(commandTimeout: 3).listNamespaces(from: sources, context: context)
                XCTFail("\(user) was sent")
            } catch {
                XCTAssertTrue(error.localizedDescription.contains(word), error.localizedDescription)
            }
        }
        XCTAssertTrue(server.requests.isEmpty, "\(server.requests)")
    }

    func testInvalidPortsAreRejectedBeforeConnecting() async throws {
        for port in [0, 65536, 99999] {
            let sources = try writeKubeconfig(port: port, user: "    token: synthetic-token")
            do {
                _ = try await KubernetesClient(commandTimeout: 3).listNamespaces(from: sources, context: context)
                XCTFail("Accepted invalid port \(port)")
            } catch {
                XCTAssertTrue(error.localizedDescription.contains("Invalid Kubernetes server URL"), error.localizedDescription)
            }
        }
    }

    static func freePort() throws -> Int {
        let descriptor = socket(AF_INET, SOCK_STREAM, 0)
        defer { close(descriptor) }
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let result = withUnsafeMutablePointer(to: &address) { pointer in
            pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(descriptor, $0, length) == 0 && getsockname(descriptor, $0, &length) == 0
            }
        }
        guard result else { throw URLError(.cannotConnectToHost) }
        return Int(UInt16(bigEndian: address.sin_port))
    }

    private static func headers(of request: String) -> [String: String] {
        Dictionary(request.components(separatedBy: "\r\n").dropFirst().compactMap { line in
            let parts = line.split(separator: ":", maxSplits: 1)
            guard parts.count == 2 else { return nil }
            return (parts[0].lowercased(), parts[1].trimmingCharacters(in: .whitespaces))
        }, uniquingKeysWith: { first, second in first + " | " + second })
    }

    private func writeKubeconfig(port: some BinaryInteger, user: String) throws -> [KubeConfigSource] {
        let text = """
        apiVersion: v1
        kind: Config
        current-context: synthetic
        clusters:
        - name: synthetic
          cluster:
            server: http://127.0.0.1:\(port)
        contexts:
        - name: synthetic
          context: {cluster: synthetic, user: synthetic}
        users:
        - name: synthetic
          user:
        \(user)
        """
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("rune-impersonation-\(UUID().uuidString).yaml")
        try text.write(to: url, atomically: true, encoding: .utf8)
        addTeardownBlock { try? FileManager.default.removeItem(at: url) }
        return [KubeConfigSource(url: url)]
    }
}

/// Answers every request with an empty list and keeps its head as it came.
/// Keeps the head of every request and answers it with `status(head)` and
/// `reply(head)`.
final class HeaderRecordingServer: @unchecked Sendable {
    let port: UInt16
    private let listener: NWListener
    private let recorder: Recorder

    private final class Recorder: @unchecked Sendable {
        let lock = NSLock()
        var requests: [String] = []
    }

    private init(listener: NWListener, recorder: Recorder, port: UInt16) {
        self.listener = listener
        self.recorder = recorder
        self.port = port
    }

    var requests: [String] { recorder.lock.withLock { recorder.requests } }

    static func start(
        status: @escaping @Sendable (String) -> String = { _ in "200 OK" },
        reply: @escaping @Sendable (String) -> String = { _ in #"{"items":[],"metadata":{}}"# }
    ) async throws -> HeaderRecordingServer {
        let parameters = NWParameters.tcp
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        let listener = try NWListener(using: parameters)
        let recorder = Recorder()
        listener.newConnectionHandler = { connection in
            connection.start(queue: DispatchQueue(label: "rune.impersonation.connection"))
            read(connection, received: Data()) { head in
                recorder.lock.withLock { recorder.requests.append(head) }
                let body = reply(head)
                return "HTTP/1.1 \(status(head))\r\nContent-Type: application/json\r\nContent-Length: \(body.utf8.count)\r\nConnection: close\r\n\r\n\(body)"
            }
        }
        let port: UInt16 = try await withCheckedThrowingContinuation { continuation in
            let once = OnceFlag()
            listener.stateUpdateHandler = { state in
                switch state {
                case .ready where once.claim(): continuation.resume(returning: listener.port?.rawValue ?? 0)
                case let .failed(error) where once.claim(): continuation.resume(throwing: error)
                default: break
                }
            }
            listener.start(queue: DispatchQueue(label: "rune.impersonation.listener"))
        }
        listener.stateUpdateHandler = nil
        return HeaderRecordingServer(listener: listener, recorder: recorder, port: port)
    }

    /// Answers once the whole request is here. Closing with part of it unread
    /// resets the connection, and the client may never see the answer.
    private static func read(_ connection: NWConnection, received: Data, answer: @escaping @Sendable (String) -> String) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 65_536) { data, _, isComplete, error in
            let received = received + (data ?? Data())
            let parts = String(decoding: received, as: UTF8.self).components(separatedBy: "\r\n\r\n")
            let length = parts[0].components(separatedBy: "\r\n")
                .first { $0.lowercased().hasPrefix("content-length:") }
                .flatMap { Int($0.dropFirst("content-length:".count).trimmingCharacters(in: .whitespaces)) } ?? 0
            guard parts.count > 1, received.count >= parts[0].utf8.count + 4 + length else {
                if isComplete || error != nil { connection.cancel() } else { read(connection, received: received, answer: answer) }
                return
            }
            connection.send(content: Data(answer(parts[0]).utf8), completion: .contentProcessed { _ in connection.cancel() })
        }
    }

    func waitForRequest(_ fragment: String) async throws {
        let deadline = ContinuousClock.now + .seconds(5)
        while !requests.contains(where: { $0.contains(fragment) }) {
            guard ContinuousClock.now < deadline else {
                throw RuneError.commandFailed(command: "test", message: "no request with \(fragment): \(requests)")
            }
            try await Task.sleep(nanoseconds: 5_000_000)
        }
    }

    func stop() { listener.cancel() }
}
