import Foundation
import Network
import RuneCore

/// One HTTP/1.1 request and its answer, over a connection of its own.
///
/// URLSession never hands over the API server's 403 to a user with a client
/// certificate: CFNetwork turns a 403 on a connection where the server asked
/// for a certificate into error -1206, "the server requires a client
/// certificate", and drops the answer. Every API server asks, so a
/// certificate user's denied request is carried here instead, and the
/// server's own message comes through.
enum KubernetesHTTP1Exchange {
    struct Response: Sendable {
        let statusCode: Int
        /// Names in lower case.
        let headers: [String: String]
        let body: Data

        func httpURLResponse(for url: URL) -> HTTPURLResponse? {
            HTTPURLResponse(url: url, statusCode: statusCode, httpVersion: "HTTP/1.1", headerFields: headers)
        }
    }

    /// Sends `request` once and reads the answer. With `headOnlyOnSuccess` a
    /// successful answer ends at its head, so one that would stream on, such
    /// as a watch, does not keep the connection open.
    static func send(
        _ request: URLRequest,
        over connection: NWConnection,
        timeout: TimeInterval,
        maximumResponseBytes: Int = 4 * 1024 * 1024,
        headOnlyOnSuccess: Bool = false
    ) async throws -> Response {
        let message = try requestMessage(for: request)
        let exchange = Exchange(
            connection: connection,
            message: message,
            maximumResponseBytes: maximumResponseBytes,
            headOnlyOnSuccess: headOnlyOnSuccess
        )
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                exchange.start(timeout: timeout, continuation: continuation)
            }
        } onCancel: {
            exchange.cancel()
        }
    }

    static func requestMessage(for request: URLRequest) throws -> Data {
        guard let url = request.url,
              let components = URLComponents(url: url, resolvingAgainstBaseURL: false),
              let host = components.host,
              !host.isEmpty else {
            throw RuneError.invalidInput(message: "Kubernetes request has no server address.")
        }
        let method = request.httpMethod ?? "GET"
        var target = components.percentEncodedPath.isEmpty ? "/" : components.percentEncodedPath
        if let query = components.percentEncodedQuery {
            target += "?\(query)"
        }
        let bracketedHost = host.contains(":") && !host.hasPrefix("[") ? "[\(host)]" : host
        let hostHeader = components.port.map { "\(bracketedHost):\($0)" } ?? bracketedHost

        var fields: [(String, String)] = [("Host", hostHeader)]
        let given = request.allHTTPHeaderFields ?? [:]
        for name in given.keys.sorted() {
            switch name.lowercased() {
            case "host", "content-length", "connection", "transfer-encoding", "accept-encoding":
                continue
            default:
                fields.append((name, given[name] ?? ""))
            }
        }
        if !given.keys.contains(where: { $0.caseInsensitiveCompare("User-Agent") == .orderedSame }) {
            fields.append(("User-Agent", "Rune"))
        }
        if !given.keys.contains(where: { $0.caseInsensitiveCompare("Accept") == .orderedSame }) {
            fields.append(("Accept", "*/*"))
        }
        let body = request.httpBody ?? Data()
        if !body.isEmpty || !["GET", "HEAD", "DELETE", "OPTIONS"].contains(method.uppercased()) {
            fields.append(("Content-Length", String(body.count)))
        }
        fields.append(("Connection", "close"))

        for (name, value) in fields + [("", method), ("", target)] {
            guard !name.contains(where: { $0.isNewline || $0 == ":" }),
                  !value.contains(where: { $0.isNewline }) else {
                throw RuneError.invalidInput(message: "Kubernetes request header \(name) contains a line break.")
            }
        }

        var head = "\(method) \(target) HTTP/1.1\r\n"
        for (name, value) in fields {
            head += "\(name): \(value)\r\n"
        }
        head += "\r\n"
        return Data(head.utf8) + body
    }

    /// Network.framework's failure as the URLError URLSession would give,
    /// so retries and messages treat both alike; its own text stays in the
    /// description.
    static func urlError(for error: NWError) -> URLError {
        let code: URLError.Code
        switch error {
        case let .posix(posix):
            switch posix {
            case .ECONNREFUSED, .EHOSTUNREACH, .ENETUNREACH, .EHOSTDOWN, .ENETDOWN:
                code = .cannotConnectToHost
            case .ETIMEDOUT:
                code = .timedOut
            case .ECANCELED:
                code = .cancelled
            default:
                code = .networkConnectionLost
            }
        case .dns:
            code = .cannotFindHost
        case .tls:
            code = .secureConnectionFailed
        default:
            code = .networkConnectionLost
        }
        return URLError(code, userInfo: [NSLocalizedDescriptionKey: "\(error)"])
    }
}

/// Reads an HTTP/1.1 answer as it arrives.
struct KubernetesHTTP1ResponseParser {
    enum Outcome: Equatable {
        case needMore
        case complete(statusCode: Int, headers: [String: String], body: Data)
    }

    private enum Phase {
        case head, untilClose, fixed(Int), chunkSize, chunk(Int), trailers
    }

    private let limit: Int
    private let headOnlyOnSuccess: Bool
    private static let maximumHeadBytes = 64 * 1024
    private var remainingHeaderFields = 256
    private var phase = Phase.head
    private var buffer = Data()
    private var cursor = 0
    private var searchStart = 0
    private var statusCode = 0
    private var headers: [String: String] = [:]
    private var body = Data()

    init(maximumResponseBytes: Int = 4 * 1024 * 1024, headOnlyOnSuccess: Bool = false) {
        limit = maximumResponseBytes
        self.headOnlyOnSuccess = headOnlyOnSuccess
    }

    /// A protocol upgrade may already carry the beginning of the first frame.
    var upgradeRemainder: Data {
        statusCode == 101 ? Data(buffer[cursor...]) : Data()
    }

    static func parse(_ data: Data, ended: Bool) throws -> Outcome {
        var parser = Self()
        return try parser.receive(data, ended: ended)
    }

    /// Keep the cursor between receives. Only a delimiter split across two
    /// packets needs to be scanned again.
    private mutating func nextLineBlock(ending: String, through limit: Int = .max) -> String? {
        let delimiter = Data(ending.utf8)
        searchStart = max(searchStart, cursor)
        let end = min(limit, buffer.count)
        guard let range = buffer.range(of: delimiter, in: searchStart..<end) else {
            searchStart = max(cursor, end - delimiter.count + 1)
            return nil
        }
        let text = String(decoding: buffer[cursor..<range.lowerBound], as: UTF8.self)
        cursor = range.upperBound
        return text
    }

    private mutating func readHead(_ text: String) throws {
        let lines = text.components(separatedBy: "\r\n")
        let parts = lines[0].split(separator: " ", maxSplits: 2)
        guard parts.count >= 2, parts[0].hasPrefix("HTTP/1."),
              let code = Int(parts[1]), (100...599).contains(code) else {
            throw RuneError.parseError(message: "Invalid Kubernetes HTTP status line.")
        }
        remainingHeaderFields -= lines.count - 1
        guard remainingHeaderFields >= 0 else {
            throw RuneError.parseError(message: "Too many Kubernetes HTTP header fields.")
        }
        // Interim responses have their own headers and no body. A 101
        // hands the connection over to the upgraded protocol.
        if code < 200 && code != 101 { return }
        statusCode = code
        var fields: [String: [String]] = [:]
        for line in lines.dropFirst() {
            guard let colon = line.firstIndex(of: ":") else { continue }
            let name = line[..<colon].trimmingCharacters(in: .whitespaces).lowercased()
            let value = line[line.index(after: colon)...].trimmingCharacters(in: .whitespaces)
            fields[name, default: []].append(value)
        }
        headers = fields.mapValues { $0.joined(separator: ", ") }
        if code == 101 || code == 204 || code == 304 || (headOnlyOnSuccess && (200..<300).contains(code)) {
            phase = .fixed(0)
        } else if headers["transfer-encoding"]?.lowercased().contains("chunked") == true {
            phase = .chunkSize
        } else if let value = headers["content-length"] {
            guard let length = Int(value), length >= 0, length <= limit - cursor else {
                throw RuneError.parseError(message: "Invalid or oversized Kubernetes Content-Length.")
            }
            phase = .fixed(length)
        } else {
            phase = .untilClose
        }
    }

    mutating func receive(_ data: Data, ended: Bool) throws -> Outcome {
        guard data.count <= limit - buffer.count else {
            throw RuneError.parseError(message: "Kubernetes API server sent a larger answer than Rune reads here.")
        }
        buffer.append(data)
        reading: while true {
            let available = buffer.count - cursor
            switch phase {
            case .head:
                guard let head = nextLineBlock(ending: "\r\n\r\n", through: Self.maximumHeadBytes) else {
                    guard buffer.count < Self.maximumHeadBytes else {
                        throw RuneError.parseError(message: "Oversized Kubernetes HTTP headers.")
                    }
                    break reading
                }
                try readHead(head)
            case .fixed(let length):
                guard available >= length else { break reading }
                return .complete(statusCode: statusCode, headers: headers, body: Data(buffer[cursor...].prefix(length)))
            case .untilClose:
                guard ended else { break reading }
                return .complete(statusCode: statusCode, headers: headers, body: Data(buffer[cursor...]))
            case .chunkSize:
                guard let line = nextLineBlock(ending: "\r\n") else { break reading }
                let digits = line.prefix { $0 != ";" }.trimmingCharacters(in: .whitespaces)
                guard let size = Int(digits, radix: 16), size >= 0, size <= limit - cursor - 2 else {
                    throw RuneError.parseError(message: "Invalid or oversized Kubernetes HTTP chunk.")
                }
                phase = size == 0 ? .trailers : .chunk(size)
            case .chunk(let size):
                guard available >= 2, size <= available - 2 else { break reading }
                let end = cursor + size
                guard buffer[end] == 13, buffer[end + 1] == 10 else {
                    throw RuneError.parseError(message: "Missing Kubernetes HTTP chunk terminator.")
                }
                body.append(buffer[cursor..<end])
                cursor = end + 2
                phase = .chunkSize
            case .trailers:
                guard let line = nextLineBlock(ending: "\r\n") else { break reading }
                if line.isEmpty {
                    return .complete(statusCode: statusCode, headers: headers, body: body)
                }
            }
        }
        if ended {
            throw RuneError.parseError(message: "Kubernetes API server closed the connection before completing its answer.")
        }
        return .needMore
    }
}

/// One exchange's state. Everything but `start` and `cancel` runs on the
/// queue the connection reports on.
private final class Exchange: @unchecked Sendable {
    private let connection: NWConnection
    private let message: Data
    private var parser: KubernetesHTTP1ResponseParser
    private let queue = DispatchQueue(label: "rune.kube.http1-exchange")
    private var continuation: CheckedContinuation<KubernetesHTTP1Exchange.Response, Error>?
    private var sent = false
    private var cancelled = false

    init(connection: NWConnection, message: Data, maximumResponseBytes: Int, headOnlyOnSuccess: Bool) {
        self.connection = connection
        self.message = message
        parser = KubernetesHTTP1ResponseParser(maximumResponseBytes: maximumResponseBytes, headOnlyOnSuccess: headOnlyOnSuccess)
    }

    func start(timeout: TimeInterval, continuation: CheckedContinuation<KubernetesHTTP1Exchange.Response, Error>) {
        queue.async { [self] in
            guard !self.cancelled else {
                continuation.resume(throwing: CancellationError())
                return
            }
            self.continuation = continuation
            self.connection.stateUpdateHandler = { [weak self] state in
                self?.handle(state)
            }
            self.connection.start(queue: self.queue)
            self.queue.asyncAfter(deadline: .now() + max(timeout, 1)) { [weak self] in
                self?.finish(.failure(URLError(.timedOut)))
            }
        }
    }

    func cancel() {
        queue.async {
            self.cancelled = true
            self.finish(.failure(CancellationError()))
        }
    }

    private func handle(_ state: NWConnection.State) {
        switch state {
        case .ready:
            guard !sent else { return }
            sent = true
            connection.send(content: message, completion: .contentProcessed { [weak self] error in
                guard let self else { return }
                if let error {
                    self.finish(.failure(KubernetesHTTP1Exchange.urlError(for: error)))
                } else {
                    self.receive()
                }
            })
        case let .waiting(error), let .failed(error):
            // Waiting would wait for the network to change; a request fails
            // now instead, as URLSession's do.
            finish(.failure(KubernetesHTTP1Exchange.urlError(for: error)))
        case .cancelled:
            finish(.failure(CancellationError()))
        default:
            break
        }
    }

    private func receive() {
        connection.receive(minimumIncompleteLength: 1, maximumLength: 64 * 1024) { [weak self] data, _, isComplete, error in
            guard let self, self.continuation != nil else { return }
            if let error {
                self.finish(.failure(KubernetesHTTP1Exchange.urlError(for: error)))
                return
            }
            do {
                switch try self.parser.receive(data ?? Data(), ended: isComplete) {
                case let .complete(statusCode, headers, body):
                    self.finish(.success(.init(statusCode: statusCode, headers: headers, body: body)))
                case .needMore:
                    self.receive()
                }
            } catch {
                self.finish(.failure(error))
            }
        }
    }

    private func finish(_ result: Result<KubernetesHTTP1Exchange.Response, Error>) {
        guard let continuation else { return }
        self.continuation = nil
        connection.stateUpdateHandler = nil
        connection.cancel()
        continuation.resume(with: result)
    }
}
