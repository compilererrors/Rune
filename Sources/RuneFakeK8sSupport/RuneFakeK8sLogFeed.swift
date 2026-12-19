import Foundation
import Network

/// Lines a test adds to a container's log while Rune reads it, and the
/// connections that follow that log (`follow=true`).
final class RuneFakeK8sLogFeed: @unchecked Sendable {
    struct Line: Sendable {
        /// The kubelet's time for the line, in nanoseconds since 1970.
        let nanoseconds: Int64
        let text: String
    }

    private struct Follower {
        let key: String
        let connection: NWConnection
        let render: @Sendable (Line) -> String
        // Until headers go out, appended lines belong in the initial body.
        var initialBody: (@Sendable ([Line]) -> String)?
    }

    private let lock = NSLock()
    private var lines: [String: [Line]] = [:]
    private var followers: [UUID: Follower] = [:]
    private var stopped = false
    /// Added lines come after the fixture's own, five to a second, so a
    /// `sinceTime` cut to whole seconds sends some of them again.
    private var nextNanoseconds = RuneFakeK8sLogFeed.nanoseconds("2026-04-26T10:01:00Z")!

    static func key(namespace: String, pod: String, container: String) -> String {
        "\(namespace)/\(pod)/\(container)"
    }

    func append(namespace: String, pod: String, container: String, text: String) {
        let key = Self.key(namespace: namespace, pod: pod, container: container)
        lock.lock()
        defer { lock.unlock() }
        let line = Line(nanoseconds: nextNanoseconds, text: text)
        nextNanoseconds += 200_000_000
        lines[key, default: []].append(line)
        for follower in followers.values where follower.key == key && follower.initialBody == nil {
            follower.connection.sendChunk(Data((follower.render(line) + "\n").utf8))
        }
    }

    func lines(forKey key: String) -> [Line] {
        lock.lock()
        defer { lock.unlock() }
        return lines[key] ?? []
    }

    /// Sends the log so far and then each added line. Both happen under the
    /// lock, so no line falls between the two.
    func follow(_ log: RuneFakeK8sFollowedLog, connection: NWConnection, delayNanoseconds: Int) {
        let id = UUID()
        lock.lock()
        guard !stopped else {
            lock.unlock()
            connection.cancel()
            return
        }
        followers[id] = Follower(key: log.key, connection: connection, render: log.render, initialBody: log.initialBody)
        lock.unlock()

        // A client can hang up even before the first byte.
        connection.receive(minimumIncompleteLength: 1, maximumLength: 1024) { [weak self] _, _, _, _ in
            self?.stopFollowing(id)
        }
        if delayNanoseconds > 0 {
            DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + .nanoseconds(delayNanoseconds)) { [weak self] in
                self?.sendInitialBody(id)
            }
        } else {
            sendInitialBody(id)
        }
    }

    private func sendInitialBody(_ id: UUID) {
        lock.lock()
        defer { lock.unlock() }
        guard let follower = followers[id], let initialBody = follower.initialBody else { return }
        follower.connection.sendChunkedHead()
        let body = initialBody(lines[follower.key] ?? [])
        if !body.isEmpty {
            follower.connection.sendChunk(Data(body.utf8))
        }
        followers[id]?.initialBody = nil
    }

    /// Ends every followed log as a server does when a stream times out.
    func endAllStreams(stopping: Bool = false) {
        lock.lock()
        if stopping { stopped = true }
        let ended = followers
        followers.removeAll()
        lock.unlock()
        for follower in ended.values {
            guard follower.initialBody == nil else {
                follower.connection.cancel()
                continue
            }
            follower.connection.send(content: Data("0\r\n\r\n".utf8), completion: .contentProcessed { _ in
                follower.connection.cancel()
            })
        }
    }

    private func stopFollowing(_ id: UUID) {
        lock.lock()
        let follower = followers.removeValue(forKey: id)
        lock.unlock()
        follower?.connection.cancel()
    }

    static func nanoseconds(_ timestamp: String) -> Int64? {
        var whole = timestamp
        var fraction: Int64 = 0
        if let dot = timestamp.firstIndex(of: "."),
           let end = timestamp[timestamp.index(after: dot)...].firstIndex(where: { !$0.isNumber }) {
            let digits = timestamp[timestamp.index(after: dot)..<end]
            fraction = Int64(String((digits + "000000000").prefix(9))) ?? 0
            whole = String(timestamp[..<dot]) + String(timestamp[end...])
        }
        guard let date = ISO8601DateFormatter().date(from: whole) else { return nil }
        return Int64(date.timeIntervalSince1970) * 1_000_000_000 + fraction
    }

    /// RFC 3339 with nanoseconds, as the kubelet writes it.
    static func timestamp(_ nanoseconds: Int64) -> String {
        var time = time_t(nanoseconds / 1_000_000_000)
        var parts = tm()
        gmtime_r(&time, &parts)
        return String(
            format: "%04d-%02d-%02dT%02d:%02d:%02d.%09lldZ",
            Int(parts.tm_year) + 1900,
            Int(parts.tm_mon) + 1,
            Int(parts.tm_mday),
            Int(parts.tm_hour),
            Int(parts.tm_min),
            Int(parts.tm_sec),
            nanoseconds % 1_000_000_000
        )
    }
}

extension NWConnection {
    func sendChunkedHead(contentType: String = "text/plain; charset=utf-8") {
        let header = [
            "HTTP/1.1 200 OK",
            "Content-Type: \(contentType)",
            "Transfer-Encoding: chunked",
            "Connection: close",
            "",
            ""
        ].joined(separator: "\r\n")
        send(content: Data(header.utf8), completion: .contentProcessed { _ in })
    }

    func sendChunk(_ data: Data) {
        guard !data.isEmpty else { return }
        var chunk = Data(String(data.count, radix: 16).utf8)
        chunk.append(Data("\r\n".utf8))
        chunk.append(data)
        chunk.append(Data("\r\n".utf8))
        send(content: chunk, completion: .contentProcessed { _ in })
    }
}
