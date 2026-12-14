import Foundation
import RuneCore

/// Where a read of a pod's log was left, container by container: the
/// kubelet's time of the last line shown. A followed log goes on from there.
public struct PodLogStreamPosition: Sendable, Equatable {
    var cursors: [String: PodLogLineCursor] = [:]

    public init() {}

    /// Whether each of these containers can be followed by one open read.
    /// URLSession holds a plain-text body back until its first 512 bytes are
    /// in, unless the server forbids sniffing, so a followed read starts far
    /// enough back to bring that many bytes of lines already shown. A log
    /// with fewer shown lines than that is read again now and then instead.
    public func canFollow(containers: [String]) -> Bool {
        let keys = containers.isEmpty ? [""] : containers
        return keys.allSatisfy { cursors[$0]?.resumeFrom != nil }
    }

    /// Takes the newer place of each container `newer` has one for.
    public mutating func merge(_ newer: PodLogStreamPosition) {
        cursors.merge(newer.cursors) { _, newest in newest }
    }
}

/// Lines to show after those already shown, and where they leave the read.
public struct PodLogLines: Sendable {
    public let text: String
    public let position: PodLogStreamPosition
}

/// The kubelet's time of a container's last line shown, and how many lines
/// shown carry that same time. The API server cuts `sinceTime` to whole
/// seconds, so a read that goes on from here gets some of them again.
struct PodLogLineCursor: Sendable, Equatable {
    /// Bytes of lines already shown a followed read starts with: more than
    /// the 512 URLSession waits for before it hands on a plain-text body.
    static let primingBytes = 1_024

    let timestamp: KubernetesLogTimestamp
    let linesAtTimestamp: Int
    /// The time of a line at least `primingBytes` before the end; nil when
    /// fewer lines than that were shown.
    let resumeFrom: KubernetesLogTimestamp?

    /// What a followed read asks for: the lines from here on.
    var sinceTime: String {
        (resumeFrom ?? timestamp).rfc3339
    }

    /// The place after the last timestamped line of `bytes`: its time, and
    /// how many lines `bytes` ends with that have it.
    static func last(in bytes: UnsafeBufferPointer<UInt8>) -> Self? {
        var found: KubernetesLogTimestamp?
        var count = 0
        var countDone = false
        var resumeFrom: KubernetesLogTimestamp?
        var lineEnd = bytes.count
        while true {
            var start = lineEnd
            while start > 0, bytes[start - 1] != 0x0A { start -= 1 }
            if start < lineEnd,
               let timestamp = KubernetesLogTimestamp.leadingTimestamp(bytes: UnsafeBufferPointer(rebasing: bytes[start..<lineEnd])) {
                if let found {
                    if !countDone, timestamp == found {
                        count += 1
                    } else {
                        countDone = true
                    }
                } else {
                    found = timestamp
                    count = 1
                }
                if bytes.count - start >= primingBytes {
                    resumeFrom = timestamp
                }
            }
            guard start > 0, resumeFrom == nil || !countDone else { break }
            lineEnd = start - 1
        }
        return found.map { Self(timestamp: $0, linesAtTimestamp: count, resumeFrom: resumeFrom) }
    }
}

/// Turns a read's bytes into the lines to show. It is fed the pieces the
/// network delivers, one after another; a line split between two pieces
/// waits for its end. Lines are split at line feeds only, as the kubelet
/// writes them.
final class PodLogLineReader: @unchecked Sendable {
    /// The most of a line with no end yet that is kept waiting for it. A
    /// longer one (output with no line feeds at all) is handed on in parts.
    static let longestHeldLineBytes = 8 * 1024 * 1024

    private let label: String?
    private let keepTimestamps: Bool
    private var pending: [UInt8] = []
    private var lastTimestamp: KubernetesLogTimestamp?
    private var linesAtLastTimestamp = 0
    private var resumeFrom: KubernetesLogTimestamp?
    /// The newest lines shown, from `recentStart` on, with their sizes:
    /// at least `PodLogLineCursor.primingBytes` of them when there are.
    private var recent: [(timestamp: KubernetesLogTimestamp, bytes: Int)] = []
    private var recentStart = 0
    private var recentBytes = 0
    /// The lines a read that goes on from a place gets again.
    private var repeated: PodLogLineCursor?
    /// Lines at the last line's time that the current piece brought again.
    private var linesLeftOutAtPlaceInPiece = 0
    /// Set while a line too long to hold is handed on in parts: what comes
    /// before the next line feed is more of that line, and is left out when
    /// its start was.
    private var cutLineIsLeftOut: Bool?
    /// Whether this reader has handed on any line.
    private(set) var hasHandedOnLines = false

    init(label: String?, keepTimestamps: Bool, resumingAfter cursor: PodLogLineCursor? = nil) {
        self.label = label
        self.keepTimestamps = keepTimestamps
        self.lastTimestamp = cursor?.timestamp
        self.linesAtLastTimestamp = cursor?.linesAtTimestamp ?? 0
        self.resumeFrom = cursor?.resumeFrom
        self.repeated = cursor
    }

    var cursor: PodLogLineCursor? {
        lastTimestamp.map {
            PodLogLineCursor(timestamp: $0, linesAtTimestamp: linesAtLastTimestamp, resumeFrom: resumeFrom)
        }
    }

    /// The new complete lines, joined by line feeds; nil when there are
    /// none. An empty text is one empty line the container wrote.
    func read(_ data: Data) -> String? {
        guard let lastBreak = data.lastIndex(of: 0x0A) else {
            pending.append(contentsOf: data)
            guard pending.count >= Self.longestHeldLineBytes else { return nil }
            // Cut between characters, not inside one.
            var cut = pending.count
            while cut > 0, pending[cut - 1] & 0xC0 == 0x80 { cut -= 1 }
            if cut > 0, pending[cut - 1] >= 0xC0 { cut -= 1 }
            if cut == 0 { cut = pending.count }
            let held = Array(pending[cut...])
            let isStartOfLine = cutLineIsLeftOut == nil
            let text = pending[..<cut].withUnsafeBufferPointer { lines(in: $0) }
            // The rest of the line goes the way its start went: a read that
            // goes on gets a line already shown again, all of it.
            if isStartOfLine { cutLineIsLeftOut = text == nil }
            pending = held
            return text
        }
        var block = pending
        block.append(contentsOf: data[data.startIndex..<lastBreak])
        pending = Array(data[data.index(after: lastBreak)...])
        defer { cutLineIsLeftOut = nil }
        return block.withUnsafeBufferPointer { lines(in: $0) }
    }

    /// A last line the read ended without a line feed.
    func finish() -> String? {
        guard !pending.isEmpty else { return nil }
        defer {
            pending = []
            cutLineIsLeftOut = nil
        }
        return pending.withUnsafeBufferPointer { lines(in: $0) }
    }

    private func lines(in bytes: UnsafeBufferPointer<UInt8>) -> String? {
        linesLeftOutAtPlaceInPiece = 0
        var endOfCutLineIsLeftOut = cutLineIsLeftOut
        // A large piece's place is found by one look back from its end;
        // each line's time is read only for small pieces and lines a read
        // that goes on gets again.
        let isLarge = bytes.count >= PodLogLineCursor.primingBytes
        defer { if isLarge { notePlace(afterLargePiece: bytes) } }
        var output: [UInt8] = []
        output.reserveCapacity(bytes.count + 64)
        var lineCount = 0
        var hasText = false
        var start = 0
        guard let base = bytes.baseAddress else { return nil }
        while start <= bytes.count {
            var end = bytes.count
            if start < bytes.count, let found = memchr(base + start, 0x0A, bytes.count - start) {
                end = UnsafePointer<UInt8>(found.assumingMemoryBound(to: UInt8.self)) - base
            }
            var lineEnd = end
            if lineEnd > start, bytes[lineEnd - 1] == 0x0D { lineEnd -= 1 }
            if let isLeftOut = endOfCutLineIsLeftOut {
                // More of a line whose start came before: no time to read
                // and no place to note, only its text or nothing.
                endOfCutLineIsLeftOut = nil
                if !isLeftOut, lineEnd > start {
                    if let label {
                        output.append(0x5B)
                        output.append(contentsOf: label.utf8)
                        output.append(contentsOf: [0x5D, 0x20])
                    }
                    output.append(contentsOf: UnsafeBufferPointer(rebasing: bytes[start..<lineEnd]))
                    lineCount += 1
                    hasText = true
                }
            } else if let text = shownText(of: UnsafeBufferPointer(rebasing: bytes[start..<lineEnd]), notingPlace: !isLarge) {
                if lineCount > 0 { output.append(0x0A) }
                if let label {
                    output.append(0x5B)
                    output.append(contentsOf: label.utf8)
                    output.append(contentsOf: [0x5D, 0x20])
                }
                output.append(contentsOf: UnsafeBufferPointer(rebasing: text))
                lineCount += 1
                // A line the kubelet sent with its time is a line, also
                // when the container wrote nothing on it.
                hasText = hasText || !text.isEmpty || lineEnd > start
            }
            start = end + 1
        }
        guard hasText else { return nil }
        hasHandedOnLines = true
        return String(decoding: output, as: UTF8.self)
    }

    private func notePlace(afterLargePiece bytes: UnsafeBufferPointer<UInt8>) {
        guard let scanned = PodLogLineCursor.last(in: bytes) else { return }
        if let last = lastTimestamp, scanned.timestamp < last {
            // A read that goes on starts with lines already shown. A piece
            // that ends among them leaves the place where it is.
            return
        }
        if lastTimestamp == scanned.timestamp {
            // More lines of the time the place is at: those the piece ends
            // with, less the ones a read that goes on brought again.
            linesAtLastTimestamp += scanned.linesAtTimestamp - linesLeftOutAtPlaceInPiece
        } else {
            lastTimestamp = scanned.timestamp
            linesAtLastTimestamp = scanned.linesAtTimestamp
        }
        if let from = scanned.resumeFrom {
            resumeFrom = from
            recent = []
            recentStart = 0
            recentBytes = 0
        }
    }

    private func noteShown(_ timestamp: KubernetesLogTimestamp, bytes: Int) {
        recent.append((timestamp, bytes))
        recentBytes += bytes
        while recentStart < recent.count - 1,
              recentBytes - recent[recentStart].bytes >= PodLogLineCursor.primingBytes {
            recentBytes -= recent[recentStart].bytes
            recentStart += 1
        }
        if recentStart > 4_096 {
            recent.removeFirst(recentStart)
            recentStart = 0
        }
        if recentBytes >= PodLogLineCursor.primingBytes {
            resumeFrom = recent[recentStart].timestamp
        }
    }

    /// A line of a read with `timestamps=true` starts with the kubelet's
    /// time; this tells it from a line of a server that sends none.
    private static func startsWithTimestamp(_ line: UnsafeBufferPointer<UInt8>) -> Bool {
        line.count >= 20 && line[4] == 0x2D && line[7] == 0x2D && line[10] == 0x54 && line[13] == 0x3A
    }

    /// The part of a line that is shown; nil for a line left out.
    private func shownText(
        of line: UnsafeBufferPointer<UInt8>,
        notingPlace: Bool
    ) -> Slice<UnsafeBufferPointer<UInt8>>? {
        let timestamp = notingPlace || repeated != nil ? KubernetesLogTimestamp.leadingTimestamp(bytes: line) : nil
        if let skip = repeated {
            if let timestamp, timestamp < skip.timestamp { return nil }
            if let timestamp, timestamp == skip.timestamp, skip.linesAtTimestamp > 0 {
                repeated = PodLogLineCursor(
                    timestamp: skip.timestamp,
                    linesAtTimestamp: skip.linesAtTimestamp - 1,
                    resumeFrom: nil
                )
                linesLeftOutAtPlaceInPiece += 1
                return nil
            }
            repeated = nil
        }
        if notingPlace, let timestamp {
            if lastTimestamp == timestamp {
                linesAtLastTimestamp += 1
            } else {
                lastTimestamp = timestamp
                linesAtLastTimestamp = 1
            }
            noteShown(timestamp, bytes: line.count + 1)
        }

        var text = line[...]
        if !keepTimestamps, timestamp != nil || Self.startsWithTimestamp(line) {
            // The time, the space after it, and nothing else.
            var index = text.startIndex
            while index < text.endIndex, text[index] == 0x20 || text[index] == 0x09 { index += 1 }
            while index < text.endIndex, text[index] != 0x20 { index += 1 }
            text = index < text.endIndex ? text[text.index(after: index)...] : text[text.endIndex...]
        }
        // Lines merged from several containers leave out empty ones, as a
        // read of them always has.
        if label != nil, text.isEmpty { return nil }
        return text
    }
}

extension KubernetesClient {
    /// How long a followed read may bring nothing before it is opened again.
    static let followedLogIdleSeconds: TimeInterval = 300

    /// Reads the pod's log window. One container's lines are handed on as
    /// they arrive. Several containers are read at once and their lines,
    /// each marked with its container, handed on together in the order the
    /// kubelet read them.
    public func readPodLogs(
        from sources: [KubeConfigSource],
        context: KubeContext,
        namespace: String,
        podName: String,
        containers: [String],
        filter: LogTimeFilter,
        previous: Bool,
        showTimestamps: Bool,
        onLines: @escaping @Sendable (PodLogLines) async -> Void
    ) async throws {
        let environment = try kubeconfigEnvironment(from: sources)
        let containers = Self.normalizedContainerNames(containers)
        guard containers.count > 1 else {
            let key = containers.first ?? ""
            let reader = PodLogLineReader(label: nil, keepTimestamps: showTimestamps)
            @Sendable func position() -> PodLogStreamPosition {
                var position = PodLogStreamPosition()
                position.cursors[key] = reader.cursor
                return position
            }
            do {
                try await restClient.streamPodLogs(
                    environment: environment,
                    contextName: context.name,
                    namespace: namespace,
                    podName: podName,
                    container: containers.first,
                    filter: filter,
                    previous: previous,
                    timestamps: true,
                    follow: false,
                    sinceTime: nil,
                    timeout: logFetchTimeout(for: filter),
                    onOpen: {},
                    onChunk: { data in
                        if let text = reader.read(data) {
                            await onLines(PodLogLines(text: text, position: position()))
                        }
                    }
                )
            } catch {
                guard previous, isMissingPreviousLogsError(error) else { throw error }
                await onLines(PodLogLines(text: "No previous logs available for \(podName).", position: PodLogStreamPosition()))
                return
            }
            if let text = reader.finish() {
                await onLines(PodLogLines(text: text, position: position()))
            }
            return
        }

        let reads = try await withThrowingTaskGroup(of: (Int, Result<(String, PodLogLineCursor?), Error>).self) { group in
            for (index, container) in containers.enumerated() {
                group.addTask {
                    do {
                        return (index, .success(try await self.wholePodLog(
                            environment: environment,
                            context: context,
                            namespace: namespace,
                            podName: podName,
                            container: container,
                            filter: filter,
                            previous: previous
                        )))
                    } catch is CancellationError {
                        throw CancellationError()
                    } catch {
                        return (index, .failure(error))
                    }
                }
            }
            var reads = [Result<(String, PodLogLineCursor?), Error>?](repeating: nil, count: containers.count)
            for try await (index, read) in group {
                reads[index] = read
            }
            return reads.compactMap { $0 }
        }

        var lines: [TaggedLogLine] = []
        var failures: [(container: String, error: Error)] = []
        var position = PodLogStreamPosition()
        for (container, read) in zip(containers, reads) {
            switch read {
            case let .success((logs, cursor)):
                lines.append(contentsOf: taggedLines(
                    from: logs,
                    podName: podName,
                    containerName: container,
                    keepTimestamps: showTimestamps
                ))
                position.cursors[container] = cursor
            case let .failure(error):
                failures.append((container, error))
            }
        }
        if failures.count == containers.count, let first = failures.first {
            throw first.error
        }
        for failure in failures {
            lines.append(TaggedLogLine(
                podName: podName,
                containerName: failure.container,
                text: "⚠ Logs unavailable for container \(failure.container): \(failure.error.localizedDescription)",
                timestamp: nil,
                sequence: Int.max
            ))
        }
        let text = Self.orderedByKubeletTime(lines)
            .map { "[\($0.containerName ?? "container")] \($0.text)" }
            .joined(separator: "\n")
        guard !text.isEmpty else { return }
        await onLines(PodLogLines(text: text, position: position))
    }

    /// Keeps reading the pod's log from where `position` left it, each
    /// container by an open read of its own, handing on each new line as it
    /// comes. A container with no place yet is read from the start of
    /// `filter`'s window. The server ends a read now and then, and at once
    /// for a container that is not running; that read alone is opened again
    /// from its last line, after `reopenAfter` or, while it keeps ending at
    /// once, up to four times that. The others stay open. Returns only by
    /// failing or by being cancelled.
    public func followPodLogs(
        from sources: [KubeConfigSource],
        context: KubeContext,
        namespace: String,
        podName: String,
        containers: [String],
        filter: LogTimeFilter,
        showTimestamps: Bool,
        after position: PodLogStreamPosition,
        reopenAfter: Duration = .seconds(3),
        onOpen: @escaping @Sendable () async -> Void,
        onLines: @escaping @Sendable (PodLogLines) async -> Void
    ) async throws {
        let environment = try kubeconfigEnvironment(from: sources)
        let containers = Self.normalizedContainerNames(containers)
        let keys = containers.isEmpty ? [""] : containers
        let startingPlaces = position.cursors
        try await withThrowingTaskGroup(of: Void.self) { group in
            for key in keys {
                group.addTask {
                    try await self.followContainerLog(
                        key: key,
                        label: keys.count > 1 ? key : nil,
                        after: startingPlaces[key],
                        environment: environment,
                        context: context,
                        namespace: namespace,
                        podName: podName,
                        filter: filter,
                        showTimestamps: showTimestamps,
                        reopenAfter: reopenAfter,
                        onOpen: onOpen,
                        onLines: onLines
                    )
                }
            }
            // The first read to fail ends them all.
            while try await group.next() != nil {}
        }
    }

    /// A followed read that ends this soon without a new line is of a
    /// container that is not running.
    static let followedLogEndsAtOnceWithin: Duration = .seconds(10)

    /// One container's followed log: an open read, opened again from its
    /// last line each time the server ends it.
    private func followContainerLog(
        key: String,
        label: String?,
        after startingPlace: PodLogLineCursor?,
        environment: [String: String],
        context: KubeContext,
        namespace: String,
        podName: String,
        filter: LogTimeFilter,
        showTimestamps: Bool,
        reopenAfter: Duration,
        onOpen: @escaping @Sendable () async -> Void,
        onLines: @escaping @Sendable (PodLogLines) async -> Void
    ) async throws {
        var cursor = startingPlace
        var endsAtOnceInARow = 0
        while true {
            let reader = PodLogLineReader(label: label, keepTimestamps: showTimestamps, resumingAfter: cursor)
            @Sendable func position() -> PodLogStreamPosition {
                var position = PodLogStreamPosition()
                position.cursors[key] = reader.cursor
                return position
            }
            let opened = ContinuousClock.now
            try await restClient.streamPodLogs(
                environment: environment,
                contextName: context.name,
                namespace: namespace,
                podName: podName,
                container: key.isEmpty ? nil : key,
                filter: filter,
                previous: false,
                timestamps: true,
                follow: true,
                sinceTime: cursor?.sinceTime,
                timeout: Self.followedLogIdleSeconds,
                onOpen: onOpen,
                onChunk: { data in
                    if let text = reader.read(data) {
                        await onLines(PodLogLines(text: text, position: position()))
                    }
                }
            )
            if let text = reader.finish() {
                await onLines(PodLogLines(text: text, position: position()))
            }
            try Task.checkCancellation()
            cursor = reader.cursor ?? cursor

            // A container that is not running ends every read at once, so
            // it is asked less often: after the usual wait, then twice
            // that, then every four times it (3, 6, and then every 12
            // seconds), soon enough for one that starts again. A read that
            // had been open or brought lines is opened again after the
            // usual wait.
            let endedAtOnce = !reader.hasHandedOnLines
                && opened.duration(to: .now) < Self.followedLogEndsAtOnceWithin
            endsAtOnceInARow = endedAtOnce ? endsAtOnceInARow + 1 : 0
            try await Task.sleep(for: reopenAfter * (1 << min(max(endsAtOnceInARow - 1, 0), 2)))
        }
    }

    /// One container's whole window, with the kubelet's times, and the
    /// place after its last line.
    private func wholePodLog(
        environment: [String: String],
        context: KubeContext,
        namespace: String,
        podName: String,
        container: String,
        filter: LogTimeFilter,
        previous: Bool
    ) async throws -> (String, PodLogLineCursor?) {
        let body = PodLogBodyCollector()
        do {
            try await restClient.streamPodLogs(
                environment: environment,
                contextName: context.name,
                namespace: namespace,
                podName: podName,
                container: container,
                filter: filter,
                previous: previous,
                timestamps: true,
                follow: false,
                sinceTime: nil,
                timeout: logFetchTimeout(for: filter),
                onOpen: {},
                onChunk: { body.append($0) }
            )
        } catch {
            guard previous, isMissingPreviousLogsError(error) else { throw error }
            return ("No previous logs available for \(podName).", nil)
        }
        let bytes = body.bytes()
        let cursor = bytes.withUnsafeBufferPointer { PodLogLineCursor.last(in: $0) }
        return (String(decoding: bytes, as: UTF8.self), cursor)
    }
}

/// A body read whole, one piece after another.
private final class PodLogBodyCollector: @unchecked Sendable {
    private var data: [UInt8] = []

    func append(_ chunk: Data) {
        data.append(contentsOf: chunk)
    }

    func bytes() -> [UInt8] {
        data
    }
}
