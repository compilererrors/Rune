import Foundation

/// The level a log line reports, grouped the way a reader filters them:
/// fatal and critical count as errors, trace as debug.
public enum RuneLogLineLevel: Int, CaseIterable, Comparable, Hashable, Sendable {
    case error
    case warning
    case info
    case debug

    public static func < (lhs: Self, rhs: Self) -> Bool { lhs.rawValue < rhs.rawValue }
}

/// How strongly a log line is tinted for its level, on every log surface.
/// Errors and warnings are tinted; info and debug lines stay plain.
public enum RuneLogLevelTint {
    public static let errorOpacity = 0.16
    public static let warningOpacity = 0.12
}

/// Which lines a level filter keeps: one flag per level, and one for lines
/// with no level.
public struct RuneLogLevelSet: OptionSet, Hashable, Sendable {
    public let rawValue: UInt8
    public init(rawValue: UInt8) { self.rawValue = rawValue }

    public static let error = Self(rawValue: 1 << 0)
    public static let warning = Self(rawValue: 1 << 1)
    public static let info = Self(rawValue: 1 << 2)
    public static let debug = Self(rawValue: 1 << 3)
    /// Lines in which no level was found.
    public static let unleveled = Self(rawValue: 1 << 4)
    public static let all: Self = [.error, .warning, .info, .debug, .unleveled]

    public init(level: RuneLogLineLevel?) {
        switch level {
        case .error: self = .error
        case .warning: self = .warning
        case .info: self = .info
        case .debug: self = .debug
        case nil: self = .unleveled
        }
    }

    public func contains(level: RuneLogLineLevel?) -> Bool {
        contains(Self(level: level))
    }
}

/// Finds the level a log line reports from its first 512 characters,
/// skipping ANSI colour codes. A value after a `level`, `lvl` or `severity`
/// key wins, followed by a level prefix, then the most severe word (`ERROR`, `warn`,
/// `[W]`, `E/tag`). klog's `E1214 10:00:00` prefix is read as well.
public enum RuneLogLevelClassifier {
    public static let inspectedUTF16Length = 512

    public static func level(of line: String) -> RuneLogLineLevel? {
        let source = line as NSString
        return level(in: source, range: NSRange(location: 0, length: source.length))
    }

    /// The level of the line in `range` of `text`; reads at most the first
    /// 512 UTF-16 units of it.
    public static func level(in text: NSString, range: NSRange) -> RuneLogLineLevel? {
        var length = min(range.length, inspectedUTF16Length)
        guard length > 0 else { return nil }
        if length < range.length,
           UTF16.isLeadSurrogate(text.character(at: range.location + length - 1)) {
            length -= 1
        }
        return withUnsafeTemporaryAllocation(of: UInt16.self, capacity: inspectedUTF16Length) { buffer in
            text.getCharacters(buffer.baseAddress!, range: NSRange(location: range.location, length: length))
            return level(in: UnsafeBufferPointer(rebasing: buffer[0..<length]))
        }
    }

    static func level(in characters: UnsafeBufferPointer<UInt16>) -> RuneLogLineLevel? {
        let count = characters.count
        var location = 0
        // Leading colour codes before a klog prefix.
        while location < count, let end = ansiSequenceEnd(characters, from: location) {
            location = end
        }
        if let klog = klogLevel(characters, at: location) {
            return klog
        }

        var prefix: Severity?
        var best: Severity?
        var hasWord = false
        var tokenStart: Int?
        var previousTokenIsLevelKey = false

        func finishToken(at end: Int) -> RuneLogLineLevel?? {
            guard let start = tokenStart else { return nil }
            tokenStart = nil
            let severity = severity(characters, start: start, end: end)
            if previousTokenIsLevelKey, let severity {
                return .some(severity.level)
            }
            previousTokenIsLevelKey = isLevelKey(characters, start: start, end: end)
            // A level tag such as "[WARN] retry failed" describes the line.
            // Keep scanning for structured fields, which have higher priority.
            if let severity, prefix == nil {
                let bracketed = start > 0 && characters[start - 1] == 0x5B
                    && end < count && characters[end] == 0x5D
                let uppercase = characters[start] >= 0x41 && characters[start] <= 0x5A
                    && characters[start..<end].allSatisfy { $0 >= 0x41 && $0 <= 0x5A }
                if !hasWord || bracketed || (uppercase && best == nil) { prefix = severity }
            }
            if characters[start] >= 0x41 { hasWord = true }
            if let severity, best.map({ severity.rawValue < $0.rawValue }) ?? true {
                best = severity
            }
            return nil
        }

        while location <= count {
            if location < count, let end = ansiSequenceEnd(characters, from: location) {
                if let decided = finishToken(at: location) { return decided }
                location = end
                continue
            }
            if location < count, isTokenCharacter(characters[location]) {
                if tokenStart == nil { tokenStart = location }
            } else if let decided = finishToken(at: location) {
                return decided
            }
            location += 1
        }
        return (prefix ?? best)?.level
    }

    /// Severity words as Quill ranks them, most severe first.
    private enum Severity: Int {
        case fatal, error, warning, info, debug, trace

        var level: RuneLogLineLevel {
            switch self {
            case .fatal, .error: .error
            case .warning: .warning
            case .info: .info
            case .debug, .trace: .debug
            }
        }
    }

    private static func isTokenCharacter(_ character: UInt16) -> Bool {
        (character >= 0x30 && character <= 0x39)
            || (character >= 0x41 && character <= 0x5A)
            || (character >= 0x61 && character <= 0x7A)
            || character == 0x5F
            || character > 0x7F
    }

    private static func severity(_ characters: UnsafeBufferPointer<UInt16>, start: Int, end: Int) -> Severity? {
        func equals(_ literal: StaticString) -> Bool {
            tokenEquals(characters, start: start, end: end, literal: literal)
        }
        switch end - start {
        case 1:
            return shortContextualSeverity(characters, start: start)
        case 3:
            if equals("err") { return .error }
            if equals("ftl") { return .fatal }
            if equals("wrn") { return .warning }
            if equals("inf") { return .info }
            if equals("dbg") { return .debug }
            if equals("trc") || equals("vrb") { return .trace }
            return nil
        case 4:
            if equals("crit") { return .fatal }
            if equals("fail") { return .error }
            if equals("warn") { return .warning }
            if equals("info") || equals("hint") { return .info }
            return nil
        case 5:
            if equals("fatal") || equals("panic") || equals("emerg") || equals("alert") { return .fatal }
            if equals("error") { return .error }
            if equals("debug") { return .debug }
            if equals("trace") { return .trace }
            return nil
        case 6:
            if equals("failed") || equals("severe") { return .error }
            if equals("notice") { return .info }
            return nil
        case 7:
            if equals("failure") { return .error }
            if equals("warning") { return .warning }
            if equals("verbose") { return .trace }
            return nil
        case 8:
            return equals("critical") ? .fatal : nil
        case 9:
            return equals("emergency") ? .fatal : nil
        case 11:
            return equals("information") ? .info : nil
        default:
            return nil
        }
    }

    private static func isLevelKey(_ characters: UnsafeBufferPointer<UInt16>, start: Int, end: Int) -> Bool {
        func equals(_ literal: StaticString) -> Bool {
            tokenEquals(characters, start: start, end: end, literal: literal)
        }
        switch end - start {
        case 3: return equals("lvl")
        case 5: return equals("level")
        case 8: return equals("severity") || equals("loglevel")
        case 9: return equals("log_level")
        default: return false
        }
    }

    /// A one-letter level counts only as logcat's `E/tag` or a bracketed `[E]`.
    private static func shortContextualSeverity(_ characters: UnsafeBufferPointer<UInt16>, start: Int) -> Severity? {
        let end = start + 1
        let isLogcat = end < characters.count
            && characters[end] == 0x2F
            && (start == 0 || characters[start - 1] == 0x20 || characters[start - 1] == 0x09)
        let isBracketed = start > 0
            && end < characters.count
            && characters[start - 1] == 0x5B
            && characters[end] == 0x5D
        guard isLogcat || isBracketed else { return nil }
        return letterSeverity(characters[start])
    }

    private static func letterSeverity(_ character: UInt16) -> Severity? {
        var letter = character
        if letter >= 0x61, letter <= 0x7A { letter -= 0x20 }
        switch letter {
        case 0x41, 0x46: return .fatal
        case 0x45: return .error
        case 0x57: return .warning
        case 0x49: return .info
        case 0x44: return .debug
        case 0x56: return .trace
        default: return nil
        }
    }

    /// klog, which Kubernetes components write: `I1214 10:00:00.000000 1 file.go:1] …`.
    private static func klogLevel(_ characters: UnsafeBufferPointer<UInt16>, at start: Int) -> RuneLogLineLevel? {
        guard start + 6 <= characters.count else { return nil }
        let level: RuneLogLineLevel
        switch characters[start] {
        case 0x49: level = .info
        case 0x57: level = .warning
        case 0x45, 0x46: level = .error
        default: return nil
        }
        for offset in 1...4 where !(0x30...0x39).contains(characters[start + offset]) {
            return nil
        }
        return characters[start + 5] == 0x20 ? level : nil
    }

    static func ansiSequenceEnd(_ characters: UnsafeBufferPointer<UInt16>, from start: Int) -> Int? {
        let count = characters.count
        guard start + 2 < count, characters[start] == 0x1B, characters[start + 1] == 0x5B else { return nil }
        let end = min(count, start + 34)
        var location = start + 2
        while location < end {
            let character = characters[location]
            if character >= 0x40, character <= 0x7E { return location + 1 }
            guard character >= 0x20, character <= 0x3F else { return nil }
            location += 1
        }
        return nil
    }

    private static func tokenEquals(
        _ characters: UnsafeBufferPointer<UInt16>,
        start: Int,
        end: Int,
        literal: StaticString
    ) -> Bool {
        guard end - start == literal.utf8CodeUnitCount else { return false }
        return literal.withUTF8Buffer { bytes in
            for index in 0..<bytes.count {
                var character = characters[start + index]
                if character >= 0x41, character <= 0x5A { character += 0x20 }
                if character != UInt16(bytes[index]) { return false }
            }
            return true
        }
    }
}
