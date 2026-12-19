import Foundation
import Network
import RuneCore
@testable import RuneKube
import Security
import XCTest

/// CFNetwork turns the API server's 403 into error -1206 ("the server
/// requires a client certificate") when the server asked for a certificate
/// during the handshake, as every API server does, and drops the answer.
/// These pin that a certificate user still sees the server's own message.
final class ClientCertificateForbiddenTests: XCTestCase {
    private static let deniedMessage = #"namespaces is forbidden: User "synthetic-user" cannot list resource "namespaces" in API group "" at the cluster scope"#

    func testDeniedReadShowsServerMessageAndIsNotCalledTemporary() async throws {
        let fixture = try await CertificateFixture.start(status: 403, message: Self.deniedMessage)
        defer { fixture.stop() }

        let message = try await failureMessage {
            _ = try await KubernetesRESTClient().listNamespaces(
                environment: fixture.environment,
                contextName: "synthetic",
                timeout: 5
            )
        }

        XCTAssertTrue(message.contains("HTTP 403: \(Self.deniedMessage)"), message)
        XCTAssertFalse(message.contains("Temporary"), message)
        XCTAssertFalse(message.contains("safely retry"), message)
    }

    func testDeniedWriteShowsServerMessageAndIsSentOnce() async throws {
        let fixture = try await CertificateFixture.start(status: 403, message: Self.deniedMessage)
        defer { fixture.stop() }

        let message = try await failureMessage {
            try await KubernetesRESTClient().deleteResource(
                environment: fixture.environment,
                contextName: "synthetic",
                namespace: "default",
                kind: .configMap,
                name: "settings",
                timeout: 5
            )
        }

        XCTAssertTrue(message.contains("HTTP 403: \(Self.deniedMessage)"), message)
        XCTAssertEqual(fixture.server.requests.filter { $0.hasPrefix("DELETE ") }.count, 1)
    }

    func testDeniedWriteWithBodyReachesServerWhole() async throws {
        let fixture = try await CertificateFixture.start(status: 403, message: Self.deniedMessage)
        defer { fixture.stop() }

        let message = try await failureMessage {
            try await KubernetesRESTClient().scaleDeployment(
                environment: fixture.environment,
                contextName: "synthetic",
                namespace: "default",
                deploymentName: "web",
                replicas: 3,
                timeout: 5
            )
        }

        XCTAssertTrue(message.contains("HTTP 403: \(Self.deniedMessage)"), message)
        let writes = fixture.server.requests.filter { $0.hasPrefix("PATCH ") }
        XCTAssertEqual(writes.count, 1)
        XCTAssertTrue(writes.first?.contains("\"replicas\":3") == true, writes.description)
    }

    func testDeniedWatchShowsServerMessage() async throws {
        let fixture = try await CertificateFixture.start(status: 403, message: Self.deniedMessage)
        defer { fixture.stop() }

        let message = try await failureMessage {
            let stream = try await KubernetesRESTClient().watchCollection(
                environment: fixture.environment,
                contextName: "synthetic",
                resource: "pods",
                namespace: "default",
                resourceVersion: nil,
                timeoutSeconds: 30,
                includeConnectionEvent: true
            )
            for try await _ in stream {}
        }

        XCTAssertTrue(message.contains("HTTP 403: \(Self.deniedMessage)"), message)
    }

    func testDeniedStreamedLogShowsServerMessage() async throws {
        let fixture = try await CertificateFixture.start(status: 403, message: Self.deniedMessage)
        defer { fixture.stop() }

        let message = try await failureMessage {
            try await KubernetesRESTClient().streamPodLogs(
                environment: fixture.environment,
                contextName: "synthetic",
                namespace: "default",
                podName: "web-0",
                container: nil,
                filter: .all,
                previous: false,
                timestamps: false,
                follow: true,
                sinceTime: nil,
                timeout: 5,
                onOpen: {},
                onChunk: { _ in }
            )
        }

        XCTAssertTrue(message.contains("HTTP 403: \(Self.deniedMessage)"), message)
    }

    func testDeniedShellAndCommandShowServerMessage() async throws {
        let fixture = try await CertificateFixture.start(status: 403, message: Self.deniedMessage)
        defer { fixture.stop() }
        let client = KubernetesRESTClient()

        let transcript = try await ShellTranscript.ofShell(client, environment: fixture.environment)
        XCTAssertTrue(transcript.contains("Could not open a shell (HTTP 403)"), transcript)
        XCTAssertTrue(transcript.contains("HTTP 403: \(Self.deniedMessage)"), transcript)

        let message = try await failureMessage {
            _ = try await client.execInPod(
                environment: fixture.environment, contextName: "synthetic", namespace: "default",
                podName: "web-0", container: nil, command: ["true"], timeout: 5
            )
        }
        XCTAssertTrue(message.contains("HTTP 403: \(Self.deniedMessage)"), message)
    }

    func testAllowedWriteOverOwnConnectionSucceeds() async throws {
        let fixture = try await CertificateFixture.start(status: 200, message: "")
        defer { fixture.stop() }

        try await KubernetesRESTClient().deleteResource(
            environment: fixture.environment,
            contextName: "synthetic",
            namespace: "default",
            kind: .configMap,
            name: "settings",
            timeout: 5
        )

        XCTAssertEqual(fixture.server.requests.filter { $0.hasPrefix("DELETE ") }.count, 1)
    }

    func testUntrustedServerReceivesNoWrite() async throws {
        for wrongCA in [true, false] {
            let fixture = try await CertificateFixture.start(
                status: 200, message: "", wrongCA: wrongCA, serverName: wrongCA ? nil : "mismatch.example.test"
            )
            defer { fixture.stop() }
            do {
                try await KubernetesRESTClient().deleteResource(
                    environment: fixture.environment, contextName: "synthetic", namespace: "default",
                    kind: .configMap, name: "settings", timeout: 5
                )
                XCTFail("Untrusted server accepted")
            } catch {
                XCTAssertTrue(fixture.server.requests.isEmpty)
            }
        }
    }

    func testCertificateTheServerRejectsGivesCertificateError() async throws {
        // A real API server answers a certificate it does not trust with 401.
        let fixture = try await CertificateFixture.start(status: 401, message: "Unauthorized")
        defer { fixture.stop() }

        let readMessage = try await failureMessage {
            _ = try await KubernetesRESTClient().listNamespaces(
                environment: fixture.environment,
                contextName: "synthetic",
                timeout: 5
            )
        }
        let writeMessage = try await failureMessage {
            try await KubernetesRESTClient().deleteResource(
                environment: fixture.environment,
                contextName: "synthetic",
                namespace: "default",
                kind: .configMap,
                name: "settings",
                timeout: 5
            )
        }

        for message in [readMessage, writeMessage] {
            XCTAssertTrue(message.contains("HTTP 401: Unauthorized"), message)
            XCTAssertTrue(message.contains("did not accept the client certificate"), message)
        }
        XCTAssertEqual(fixture.server.requests.filter { $0.hasPrefix("DELETE ") }.count, 1)
    }

    func testCertificateRefusedInTheHandshakeIsNoServerAnswer() async throws {
        let fixture = try await CertificateFixture.start(status: 200, message: "", acceptsClientCertificate: false)
        defer { fixture.stop() }

        let writeMessage = try await failureMessage {
            try await KubernetesRESTClient().deleteResource(
                environment: fixture.environment,
                contextName: "synthetic",
                namespace: "default",
                kind: .configMap,
                name: "settings",
                timeout: 5
            )
        }

        XCTAssertTrue(
            writeMessage.localizedCaseInsensitiveContains("certificate")
                || writeMessage.localizedCaseInsensitiveContains("secure connection"),
            writeMessage
        )
        XCTAssertFalse(writeMessage.contains("HTTP "), writeMessage)
        XCTAssertTrue(fixture.server.requests.isEmpty, fixture.server.requests.description)
    }

    func testClientCertificateErrorsAreNotRetried() {
        for code in [URLError.Code.clientCertificateRequired, .clientCertificateRejected] {
            let decision = KubernetesRequestRetryPolicy.classifyNetworkError(URLError(code))
            XCTAssertFalse(decision.isRetryable, "\(code)")
            XCTAssertEqual(decision.category, .notRetryable)
        }
    }

    // MARK: - Reading HTTP/1.1 answers

    func testParserReadsContentLengthBody() throws {
        let raw = Data("HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: 4\r\n\r\nbodyextra".utf8)
        XCTAssertEqual(
            try KubernetesHTTP1ResponseParser.parse(raw, ended: false),
            .complete(statusCode: 403, headers: ["content-type": "application/json", "content-length": "4"], body: Data("body".utf8))
        )
        XCTAssertEqual(try KubernetesHTTP1ResponseParser.parse(raw.prefix(50), ended: false), .needMore)
    }

    func testParserReadsChunkedBody() throws {
        let raw = Data("HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nden;\r\n3;x=y\r\nied\r\n0\r\n\r\n".utf8)
        guard case let .complete(status, _, body) = try KubernetesHTTP1ResponseParser.parse(raw, ended: false) else {
            return XCTFail("Expected a whole answer")
        }
        XCTAssertEqual(status, 403)
        XCTAssertEqual(String(decoding: body, as: UTF8.self), "den;ied")
        XCTAssertEqual(try KubernetesHTTP1ResponseParser.parse(raw.prefix(60), ended: false), .needMore)
    }

    func testParserReadsBodyUntilClose() throws {
        let raw = Data("HTTP/1.1 500 Internal Server Error\r\n\r\nall of it".utf8)
        XCTAssertEqual(try KubernetesHTTP1ResponseParser.parse(raw, ended: false), .needMore)
        XCTAssertEqual(
            try KubernetesHTTP1ResponseParser.parse(raw, ended: true),
            .complete(statusCode: 500, headers: [:], body: Data("all of it".utf8))
        )
        XCTAssertThrowsError(try KubernetesHTTP1ResponseParser.parse(Data("HTTP/1.1 403".utf8), ended: true))
    }

    func testInterimRepliesAndChunkTrailersAcrossEveryByteBoundary() throws {
        let wire = Data(("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: sample\r\n\r\n"
            + "HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\n\r\n"
            + String(repeating: "1\r\nx\r\n", count: 512) + "0\r\nExample: trailer\r\n\r\n").utf8)
        var parser = KubernetesHTTP1ResponseParser()
        for byte in wire.dropLast() {
            XCTAssertEqual(try parser.receive(Data([byte]), ended: false), .needMore)
        }
        XCTAssertEqual(
            try parser.receive(wire.suffix(1), ended: true),
            .complete(statusCode: 201, headers: ["transfer-encoding": "chunked"], body: Data(repeating: 120, count: 512))
        )
        var headOnly = KubernetesHTTP1ResponseParser(headOnlyOnSuccess: true)
        XCTAssertEqual(try headOnly.receive(wire, ended: false),
                       .complete(statusCode: 201, headers: ["transfer-encoding": "chunked"], body: Data()))
        XCTAssertThrowsError(try KubernetesHTTP1ResponseParser.parse(Data("HTTP/1.1 103 Early Hints\r\n\r\n".utf8), ended: true))
    }

    func testUpgradeKeepsFrameFollowingInterimReply() throws {
        var parser = KubernetesHTTP1ResponseParser()
        let bytes = Data("HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 101 Switching Protocols\r\n\r\nframe".utf8)
        XCTAssertEqual(try parser.receive(bytes, ended: false), .complete(statusCode: 101, headers: [:], body: Data()))
        XCTAssertEqual(parser.upgradeRemainder, Data("frame".utf8))
    }

    func testHeaderBudgetsIncludeInterimAndIncompleteReplies() throws {
        let interim = "HTTP/1.1 100 Continue\r\n" + String(repeating: "A: x\r\n", count: 255) + "\r\n"
        let reply = "HTTP/1.1 204 OK\r\nB: 1\r\nB: 2\r\n\r\n"
        XCTAssertThrowsError(try KubernetesHTTP1ResponseParser.parse(Data((interim + reply).utf8), ended: true))
        let oversized = "HTTP/1.1 200 OK\r\nA: " + String(repeating: "x", count: 65536)
        XCTAssertThrowsError(try KubernetesHTTP1ResponseParser.parse(Data(oversized.utf8), ended: false))
        guard case let .complete(_, headers, _) = try KubernetesHTTP1ResponseParser.parse(Data(reply.utf8), ended: true)
        else { return XCTFail("Missing response") }
        XCTAssertEqual(headers["b"], "1, 2")
    }

    func testInvalidChunkFramingAndResponseLimitsThrow() {
        let head = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        for chunk in [String(Int.max, radix: 16) + "\r\n", "1\r\nx!!0\r\n\r\n", "0\r\n", "m\r\n"] {
            XCTAssertThrowsError(try KubernetesHTTP1ResponseParser.parse(Data((head + chunk).utf8), ended: true))
        }
        var bounded = KubernetesHTTP1ResponseParser(maximumResponseBytes: head.utf8.count)
        XCTAssertThrowsError(try bounded.receive(Data((head + "0\r\n\r\n").utf8), ended: true))
    }

    func testRequestMessageCarriesHeadersBodyAndNoLineBreaks() throws {
        var request = URLRequest(url: URL(string: "https://127.0.0.1:6443/api/v1/namespaces/a%20b/pods?labelSelector=app%3Dweb")!)
        request.httpMethod = "PATCH"
        request.httpBody = Data("{}".utf8)
        request.setValue("application/merge-patch+json", forHTTPHeaderField: "Content-Type")
        request.setValue("synthetic-user", forHTTPHeaderField: "Impersonate-User")
        let text = String(decoding: try KubernetesHTTP1Exchange.requestMessage(for: request), as: UTF8.self)
        XCTAssertTrue(text.hasPrefix("PATCH /api/v1/namespaces/a%20b/pods?labelSelector=app%3Dweb HTTP/1.1\r\nHost: 127.0.0.1:6443\r\n"), text)
        XCTAssertTrue(text.contains("\r\nImpersonate-User: synthetic-user\r\n"), text)
        XCTAssertTrue(text.contains("\r\nContent-Length: 2\r\n"), text)
        XCTAssertTrue(text.hasSuffix("\r\nConnection: close\r\n\r\n{}"), text)

        request.setValue("a\r\nInjected: yes", forHTTPHeaderField: "Impersonate-User")
        let refused = String(decoding: try KubernetesHTTP1Exchange.requestMessage(for: request), as: UTF8.self)
        XCTAssertFalse(refused.contains("Injected"), refused)
    }

    private func failureMessage(_ body: () async throws -> Void) async throws -> String {
        do {
            try await body()
        } catch {
            return error.localizedDescription
        }
        XCTFail("Expected the request to fail")
        return ""
    }
}

/// A synthetic API server over TLS that asks for a client certificate, as a
/// real one does, with a kubeconfig for a certificate user.
private struct CertificateFixture {
    let server: CertificateAskingServer
    let directory: URL
    let environment: [String: String]

    static func start(
        status: Int,
        message: String,
        acceptsClientCertificate: Bool = true,
        wrongCA: Bool = false,
        serverName: String? = nil
    ) async throws -> CertificateFixture {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("rune-client-cert-forbidden-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        do {
            let material = try TLSMaterial.make(in: directory)
            let server = try await CertificateAskingServer.start(
                identity: material.serverIdentity,
                acceptsClientCertificate: acceptsClientCertificate,
                status: status,
                message: message
            )
            let kubeconfig = directory.appendingPathComponent("config")
            try """
            apiVersion: v1
            kind: Config
            current-context: synthetic
            clusters:
            - name: synthetic
              cluster:
                server: https://127.0.0.1:\(server.port)
                certificate-authority-data: \((wrongCA ? material.clientCertificate : material.caCertificate).base64EncodedString())
                \(serverName.map { "tls-server-name: " + $0 } ?? "")
            contexts:
            - name: synthetic
              context:
                cluster: synthetic
                user: synthetic-user
                namespace: default
            users:
            - name: synthetic-user
              user:
                client-certificate-data: \(material.clientCertificate.base64EncodedString())
                client-key-data: \(material.clientKey.base64EncodedString())
            """.write(to: kubeconfig, atomically: true, encoding: .utf8)
            return CertificateFixture(server: server, directory: directory, environment: ["KUBECONFIG": kubeconfig.path])
        } catch {
            try? FileManager.default.removeItem(at: directory)
            throw error
        }
    }

    func stop() {
        server.stop()
        try? FileManager.default.removeItem(at: directory)
    }
}

private struct TLSMaterial {
    let caCertificate: Data
    let serverIdentity: SecIdentity
    let clientCertificate: Data
    let clientKey: Data

    static func make(in directory: URL) throws -> TLSMaterial {
        func path(_ name: String) -> String { directory.appendingPathComponent(name).path }
        try openSSL(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", path("ca.key"), "-out", path("ca.crt"),
                     "-subj", "/CN=Rune Synthetic Test CA", "-days", "1"])
        try openSSL(["req", "-newkey", "rsa:2048", "-nodes", "-keyout", path("server.key"), "-out", path("server.csr"),
                     "-subj", "/CN=localhost"])
        try "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\nkeyUsage=digitalSignature,keyEncipherment\n"
            .write(toFile: path("server.ext"), atomically: true, encoding: .utf8)
        try openSSL(["x509", "-req", "-in", path("server.csr"), "-CA", path("ca.crt"), "-CAkey", path("ca.key"),
                     "-CAcreateserial", "-out", path("server.crt"), "-days", "1", "-sha256", "-extfile", path("server.ext")])
        try openSSL(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", path("client.key"), "-out", path("client.crt"),
                     "-subj", "/CN=synthetic-user", "-days", "1"])

        return TLSMaterial(
            caCertificate: try Data(contentsOf: URL(fileURLWithPath: path("ca.crt"))),
            serverIdentity: try syntheticServerIdentity(
                certificate: URL(fileURLWithPath: path("server.crt")),
                privateKey: URL(fileURLWithPath: path("server.key"))
            ),
            clientCertificate: try Data(contentsOf: URL(fileURLWithPath: path("client.crt"))),
            clientKey: try Data(contentsOf: URL(fileURLWithPath: path("client.key")))
        )
    }

    private static func openSSL(_ arguments: [String]) throws {
        let process = Process()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/env")
        process.arguments = ["openssl"] + arguments
        process.standardOutput = Pipe()
        process.standardError = Pipe()
        do {
            try process.run()
            process.waitUntilExit()
        } catch {
            throw XCTSkip("openssl is not available for synthetic TLS material")
        }
        guard process.terminationStatus == 0 else {
            throw XCTSkip("openssl could not make synthetic TLS material: \(arguments.first ?? "")")
        }
    }
}

/// Answers every request with one status and a Kubernetes Status body, and
/// records each request's line and body.
private final class CertificateAskingServer: @unchecked Sendable {
    private let listener: NWListener
    private let status: Int
    private let body: String
    private let lock = NSLock()
    private var recorded: [String] = []
    private var boundPort: UInt16 = 0

    var requests: [String] { lock.withLock { recorded } }
    var port: UInt16 { lock.withLock { boundPort } }

    private init(listener: NWListener, status: Int, body: String) {
        self.listener = listener
        self.status = status
        self.body = body
    }

    static func start(
        identity: SecIdentity,
        acceptsClientCertificate: Bool,
        status: Int,
        message: String
    ) async throws -> CertificateAskingServer {
        let tlsOptions = NWProtocolTLS.Options()
        guard let protocolIdentity = sec_identity_create(identity) else {
            throw XCTSkip("Could not use the synthetic server identity")
        }
        sec_protocol_options_set_local_identity(tlsOptions.securityProtocolOptions, protocolIdentity)
        sec_protocol_options_set_peer_authentication_required(tlsOptions.securityProtocolOptions, true)
        sec_protocol_options_set_verify_block(
            tlsOptions.securityProtocolOptions,
            { _, _, complete in complete(acceptsClientCertificate) },
            DispatchQueue(label: "rune.client-cert-forbidden.verify")
        )
        let parameters = NWParameters(tls: tlsOptions)
        parameters.requiredLocalEndpoint = .hostPort(host: "127.0.0.1", port: .any)
        let listener = try NWListener(using: parameters)
        let body: String
        if (200..<300).contains(status) {
            body = #"{"kind":"Status","apiVersion":"v1","status":"Success"}"#
        } else {
            let escaped = message.replacingOccurrences(of: "\"", with: "\\\"")
            body = #"{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"\#(escaped)","reason":"Forbidden","code":\#(status)}"#
        }

        let server = CertificateAskingServer(listener: listener, status: status, body: body)
        listener.newConnectionHandler = { [server] connection in
            connection.start(queue: DispatchQueue(label: "rune.client-cert-forbidden.connection"))
            server.read(connection, buffer: Data())
        }
        return try await withCheckedThrowingContinuation { continuation in
            let once = OnceFlag()
            listener.stateUpdateHandler = { [server] state in
                switch state {
                case .ready where once.claim():
                    guard let port = listener.port?.rawValue else {
                        continuation.resume(throwing: URLError(.cannotConnectToHost))
                        return
                    }
                    server.lock.withLock { server.boundPort = port }
                    continuation.resume(returning: server)
                case let .failed(error) where once.claim():
                    continuation.resume(throwing: error)
                default:
                    break
                }
            }
            listener.start(queue: DispatchQueue(label: "rune.client-cert-forbidden.listener"))
        }
    }

    func stop() {
        listener.cancel()
    }

    private func read(_ connection: NWConnection, buffer: Data) {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 65_536) { [self] data, _, isComplete, error in
            var buffer = buffer
            if let data { buffer.append(data) }
            guard let headEnd = buffer.firstRange(of: Data("\r\n\r\n".utf8)) else {
                if isComplete || error != nil { connection.cancel() } else { read(connection, buffer: buffer) }
                return
            }
            let head = String(decoding: buffer[..<headEnd.lowerBound], as: UTF8.self)
            let length = head.split(separator: "\r\n")
                .first { $0.lowercased().hasPrefix("content-length:") }
                .flatMap { Int($0.split(separator: ":", maxSplits: 1)[1].trimmingCharacters(in: .whitespaces)) } ?? 0
            let requestBody = buffer[headEnd.upperBound...]
            guard requestBody.count >= length else {
                read(connection, buffer: buffer)
                return
            }
            let line = head.split(separator: "\r\n").first.map(String.init) ?? ""
            lock.withLock { recorded.append(line + " " + String(decoding: requestBody.prefix(length), as: UTF8.self)) }
            let reason = (200..<300).contains(status) ? "OK" : "Forbidden"
            let response = "HTTP/1.1 \(status) \(reason)\r\nContent-Type: application/json\r\nContent-Length: \(body.utf8.count)\r\nConnection: close\r\n\r\n\(body)"
            connection.send(content: Data(response.utf8), completion: .contentProcessed { _ in connection.cancel() })
        }
    }
}
