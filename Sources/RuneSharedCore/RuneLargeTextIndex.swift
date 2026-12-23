import Foundation

public struct RuneLargeTextLine: Equatable, Sendable {
    public let number: Int
    public let range: NSRange
    public let contentRange: NSRange
    public let text: String

    public init(number: Int, range: NSRange, contentRange: NSRange, text: String) {
        self.number = number
        self.range = range
        self.contentRange = contentRange
        self.text = text
    }
}

public struct RuneLargeTextViewport: Equatable, Sendable {
    public let startLine: Int
    public let lineLimit: Int
    public let totalLineCount: Int
    public let lines: [RuneLargeTextLine]

    public init(startLine: Int, lineLimit: Int, totalLineCount: Int, lines: [RuneLargeTextLine]) {
        self.startLine = startLine
        self.lineLimit = lineLimit
        self.totalLineCount = totalLineCount
        self.lines = lines
    }
}

public struct RuneLargeTextMatch: Equatable, Sendable {
    public let index: Int
    public let range: NSRange
    public let lineNumber: Int

    public init(index: Int, range: NSRange, lineNumber: Int) {
        self.index = index
        self.range = range
        self.lineNumber = lineNumber
    }
}

public struct RuneLargeTextSearchResult: Equatable, Sendable {
    public let query: String
    public let totalLineCount: Int
    public let matches: [RuneLargeTextMatch]

    public init(query: String, totalLineCount: Int, matches: [RuneLargeTextMatch]) {
        self.query = query
        self.totalLineCount = totalLineCount
        self.matches = matches
    }

    public var matchingLineCount: Int {
        matches.count
    }

    public func clampedMatchIndex(_ index: Int) -> Int {
        guard !matches.isEmpty else { return 0 }
        return min(max(index, 0), matches.count - 1)
    }

    public func nextMatchIndex(from index: Int) -> Int {
        guard !matches.isEmpty else { return 0 }
        return (clampedMatchIndex(index) + 1) % matches.count
    }

    public func previousMatchIndex(from index: Int) -> Int {
        guard !matches.isEmpty else { return 0 }
        return (clampedMatchIndex(index) - 1 + matches.count) % matches.count
    }
}

public struct RuneLargeTextViewportLayout: Equatable, Sendable {
    public let lineCount: Int
    public let rowHeight: Double
    public let verticalPadding: Double
    public let viewportHeight: Double

    public init(lineCount: Int, rowHeight: Double, verticalPadding: Double, viewportHeight: Double) {
        self.lineCount = max(0, lineCount)
        self.rowHeight = max(1, rowHeight)
        self.verticalPadding = max(0, verticalPadding)
        self.viewportHeight = max(1, viewportHeight)
    }

    public var contentHeight: Double {
        max(rowHeight, Double(lineCount) * rowHeight + verticalPadding * 2)
    }

    public var maxVerticalOffset: Double {
        max(0, contentHeight - viewportHeight)
    }

    public func clampedVerticalOffset(_ verticalOffset: Double) -> Double {
        min(max(0, verticalOffset), maxVerticalOffset)
    }

    public func viewportStartLine(verticalOffset: Double, overscan: Int) -> Int {
        let visibleOffset = clampedVerticalOffset(verticalOffset)
        let overscanLineCount = max(0, overscan)
        let rawStartLine = Int((max(0, visibleOffset - verticalPadding) / rowHeight).rounded(.down)) + 1
        return max(1, rawStartLine - overscanLineCount)
    }

    public func renderWindowOffset(verticalOffset: Double, strideInLines: Int) -> Double {
        let stride = rowHeight * Double(max(1, strideInLines))
        return (clampedVerticalOffset(verticalOffset) / stride).rounded(.down) * stride
    }

    public func scrollTargetLineForClampedOffset(_ verticalOffset: Double) -> Int? {
        guard lineCount > 0, verticalOffset > maxVerticalOffset + rowHeight else { return nil }
        return lineCount
    }
}

public struct RuneLargeTextIndex: Equatable, Sendable {
    public let text: String
    public let lineStartUTF16Offsets: [Int]
    public let lineContentEndUTF16Offsets: [Int]
    public let utf16Length: Int
    /// The length of the longest line, for a width that stays the same
    /// whichever lines are in view.
    public let longestLineUTF16Length: Int

    public init(text: String) {
        self.text = text
        let nsText = text as NSString
        self.utf16Length = nsText.length
        let indexed = Self.buildLineIndex(nsText, cancellationCheck: {})
        self.lineStartUTF16Offsets = indexed.starts
        self.lineContentEndUTF16Offsets = indexed.contentEnds
        self.longestLineUTF16Length = indexed.longest
    }

    public init(
        text: String,
        cancellationCheck: () throws -> Void
    ) rethrows {
        try cancellationCheck()
        self.text = text
        let nsText = text as NSString
        self.utf16Length = nsText.length
        let indexed = try Self.buildLineIndex(
            nsText,
            cancellationCheck: cancellationCheck
        )
        self.lineStartUTF16Offsets = indexed.starts
        self.lineContentEndUTF16Offsets = indexed.contentEnds
        self.longestLineUTF16Length = indexed.longest
        try cancellationCheck()
    }

    /// An index whose line offsets are already known, such as the kept
    /// lines of a `RuneLargeTextLineSelection`.
    init(
        text: String, utf16Length: Int, lineStartUTF16Offsets: [Int], lineContentEndUTF16Offsets: [Int],
        longestLineUTF16Length: Int? = nil
    ) {
        self.text = text
        self.utf16Length = utf16Length
        self.lineStartUTF16Offsets = lineStartUTF16Offsets
        self.lineContentEndUTF16Offsets = lineContentEndUTF16Offsets
        self.longestLineUTF16Length = longestLineUTF16Length
            ?? Self.longestLine(lineStartUTF16Offsets, lineContentEndUTF16Offsets)
    }

    private static func longestLine(_ starts: [Int], _ contentEnds: [Int]) -> Int {
        var longest = 0
        for index in 0..<min(starts.count, contentEnds.count) {
            longest = max(longest, contentEnds[index] - starts[index])
        }
        return longest
    }

    /// Lengths first, and the text by its bytes: an index of a log is
    /// compared whenever a view that shows it is.
    public static func == (lhs: Self, rhs: Self) -> Bool {
        lhs.utf16Length == rhs.utf16Length
            && lhs.lineStartUTF16Offsets.count == rhs.lineStartUTF16Offsets.count
            && RuneTextGrowth.isSame(lhs.text, rhs.text)
            && lhs.lineStartUTF16Offsets == rhs.lineStartUTF16Offsets
            && lhs.lineContentEndUTF16Offsets == rhs.lineContentEndUTF16Offsets
    }

    public var lineCount: Int {
        lineStartUTF16Offsets.count
    }

    /// The index of this text with a line feed and `tail`'s text after it,
    /// which is `text`. This text's lines stay as they are and are not read
    /// again; `tail`'s follow them. Each of the two holds at least one line,
    /// and this text does not end with a carriage return (with the line
    /// feed it would be one line break, not two).
    public func appending(_ tail: RuneLargeTextIndex, as text: String) -> RuneLargeTextIndex {
        let offset = utf16Length + 1
        var starts = lineStartUTF16Offsets
        var contentEnds = lineContentEndUTF16Offsets
        starts.reserveCapacity(starts.count + tail.lineCount)
        contentEnds.reserveCapacity(contentEnds.count + tail.lineCount)
        for line in 0..<tail.lineCount {
            starts.append(tail.lineStartUTF16Offsets[line] + offset)
            contentEnds.append(tail.lineContentEndUTF16Offsets[line] + offset)
        }
        return RuneLargeTextIndex(
            text: text,
            utf16Length: offset + tail.utf16Length,
            lineStartUTF16Offsets: starts,
            lineContentEndUTF16Offsets: contentEnds,
            longestLineUTF16Length: max(longestLineUTF16Length, tail.longestLineUTF16Length)
        )
    }

    /// The content of line `oneBasedLineNumber`, without its line break.
    public func contentRange(ofLine oneBasedLineNumber: Int) -> NSRange {
        let start = lineStartUTF16Offsets[oneBasedLineNumber - 1]
        return NSRange(location: start, length: max(0, lineContentEndUTF16Offsets[oneBasedLineNumber - 1] - start))
    }

    public func line(number oneBasedLineNumber: Int) -> RuneLargeTextLine? {
        line(number: oneBasedLineNumber, in: text as NSString)
    }

    private func line(number oneBasedLineNumber: Int, in nsText: NSString) -> RuneLargeTextLine? {
        guard oneBasedLineNumber >= 1, oneBasedLineNumber <= lineCount else { return nil }
        let lineIndex = oneBasedLineNumber - 1
        let start = lineStartUTF16Offsets[lineIndex]
        let nextStart = lineIndex + 1 < lineStartUTF16Offsets.count
            ? lineStartUTF16Offsets[lineIndex + 1]
            : utf16Length
        let contentEnd = lineContentEndUTF16Offsets[lineIndex]
        let fullRange = NSRange(location: start, length: max(0, nextStart - start))
        let contentRange = NSRange(location: start, length: max(0, contentEnd - start))
        return RuneLargeTextLine(
            number: oneBasedLineNumber,
            range: fullRange,
            contentRange: contentRange,
            text: nsText.substring(with: contentRange)
        )
    }

    public func viewport(startLine: Int, lineLimit: Int) -> RuneLargeTextViewport {
        guard lineLimit > 0, lineCount > 0 else {
            return RuneLargeTextViewport(
                startLine: max(1, startLine),
                lineLimit: max(0, lineLimit),
                totalLineCount: lineCount,
                lines: []
            )
        }

        let clampedStart = min(max(1, startLine), lineCount)
        let endLine = min(lineCount, clampedStart + lineLimit - 1)
        let nsText = text as NSString
        let lines = (clampedStart...endLine).compactMap { line(number: $0, in: nsText) }
        return RuneLargeTextViewport(
            startLine: clampedStart,
            lineLimit: lineLimit,
            totalLineCount: lineCount,
            lines: lines
        )
    }

    public func lineNumber(containingUTF16Location location: Int) -> Int {
        guard !lineStartUTF16Offsets.isEmpty else { return 0 }
        let clampedLocation = min(max(0, location), utf16Length)
        var lower = 0
        var upper = lineStartUTF16Offsets.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if lineStartUTF16Offsets[middle] <= clampedLocation {
                lower = middle + 1
            } else {
                upper = middle
            }
        }
        return max(1, lower)
    }

    public func search(
        query: String,
        options: NSString.CompareOptions = [.caseInsensitive, .diacriticInsensitive]
    ) -> RuneLargeTextSearchResult {
        search(query: query, options: options, cancellationCheck: {})
    }

    public func search(
        query: String,
        options: NSString.CompareOptions = [.caseInsensitive, .diacriticInsensitive],
        cancellationCheck: () throws -> Void
    ) rethrows -> RuneLargeTextSearchResult {
        let ranges = try searchRanges(
            query: query,
            options: options,
            cancellationCheck: cancellationCheck
        )
        let normalizedQuery = query.trimmingCharacters(in: .whitespacesAndNewlines)
        var matches: [RuneLargeTextMatch] = []
        matches.reserveCapacity(ranges.count)
        for (index, range) in ranges.enumerated() {
            if index.isMultiple(of: 1_024) {
                try cancellationCheck()
            }
            matches.append(RuneLargeTextMatch(
                index: index,
                range: range,
                lineNumber: lineNumber(containingUTF16Location: range.location)
            ))
        }
        try cancellationCheck()

        return RuneLargeTextSearchResult(
            query: !normalizedQuery.isEmpty && utf16Length > 0 ? normalizedQuery : "",
            totalLineCount: lineCount,
            matches: matches
        )
    }

    public func searchRanges(
        query: String,
        options: NSString.CompareOptions = [.caseInsensitive, .diacriticInsensitive]
    ) -> [NSRange] {
        searchRanges(query: query, options: options, cancellationCheck: {})
    }

    public func searchRanges(
        query: String,
        options: NSString.CompareOptions = [.caseInsensitive, .diacriticInsensitive],
        cancellationCheck: () throws -> Void
    ) rethrows -> [NSRange] {
        try cancellationCheck()
        let normalizedQuery = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalizedQuery.isEmpty, utf16Length > 0 else {
            return []
        }

        let nsText = text as NSString
        var ranges: [NSRange] = []
        let queryUTF16Length = max(1, normalizedQuery.utf16.count)
        ranges.reserveCapacity(min(utf16Length / max(1, queryUTF16Length * 8), 4_096))
        let primarySearchChunkLength = 262_144
        let overlapLength = min(
            utf16Length,
            max(1_024, queryUTF16Length > Int.max / 4 ? Int.max : queryUTF16Length * 4)
        )
        var searchLocation = 0
        while searchLocation < utf16Length {
            try cancellationCheck()
            let remainingLength = utf16Length - searchLocation
            let primaryLength = min(primarySearchChunkLength, remainingLength)
            let searchLength = primaryLength + min(overlapLength, remainingLength - primaryLength)
            let searchRange = NSRange(location: searchLocation, length: searchLength)
            let matchRange = nsText.range(of: normalizedQuery, options: options, range: searchRange)
            try cancellationCheck()
            guard matchRange.location != NSNotFound else {
                searchLocation += primaryLength
                continue
            }

            ranges.append(matchRange)
            searchLocation = max(matchRange.location + max(matchRange.length, 1), matchRange.location + 1)
        }

        try cancellationCheck()
        return ranges
    }

    /// Matches `expression` against each line on its own, so `^` and `$`
    /// mark line edges and no match spans lines. Cancellation is checked
    /// between lines and while a long line is matched.
    public func regularExpressionRanges(
        _ expression: NSRegularExpression,
        cancellationCheck: () throws -> Void
    ) rethrows -> [NSRange] {
        try regularExpressionRanges(expression, until: nil, cancellationCheck: cancellationCheck) ?? []
    }

    /// The same, given up once `deadline` has passed: nil then. A pattern
    /// can be slow on long lines however carefully it was chosen, and a
    /// search that goes on for minutes is no better than none.
    public func regularExpressionRanges(
        _ expression: NSRegularExpression,
        until deadline: ContinuousClock.Instant?,
        cancellationCheck: () throws -> Void
    ) rethrows -> [NSRange]? {
        try cancellationCheck()
        guard utf16Length > 0 else { return [] }
        let nsText = text as NSString
        var ranges: [NSRange] = []
        var cancelled = false
        var ranOutOfTime = false
        for lineIndex in 0..<lineCount {
            if lineIndex.isMultiple(of: 256) {
                try cancellationCheck()
                if let deadline, ContinuousClock.now > deadline { return nil }
            }
            let start = lineStartUTF16Offsets[lineIndex]
            let length = lineContentEndUTF16Offsets[lineIndex] - start
            guard length > 0 else { continue }
            var checks = 0
            expression.enumerateMatches(
                in: nsText as String,
                options: [.reportProgress],
                range: NSRange(location: start, length: length)
            ) { result, _, stop in
                if let result {
                    if result.range.length > 0 { ranges.append(result.range) }
                } else {
                    checks &+= 1
                    guard checks.isMultiple(of: 64) else { return }
                    if (try? cancellationCheck()) == nil {
                        cancelled = true
                        stop.pointee = true
                    } else if let deadline, ContinuousClock.now > deadline {
                        ranOutOfTime = true
                        stop.pointee = true
                    }
                }
            }
            if cancelled { try cancellationCheck() }
            if ranOutOfTime { return nil }
        }
        try cancellationCheck()
        return ranges
    }

    /// The lines `keep` accepts, joined by line feeds, with the source line
    /// each came from. `keep` is called once per line, in order.
    public func selectingLines(
        cancellationCheck: () throws -> Void,
        where keep: (Int) throws -> Bool
    ) rethrows -> RuneLargeTextLineSelection {
        try cancellationCheck()
        var sourceLines: [Int] = []
        var starts: [Int] = []
        var contentEnds: [Int] = []
        var keptUTF16Length = 0
        for lineNumber in 1...max(1, lineCount) where lineNumber <= lineCount {
            if lineNumber.isMultiple(of: 1_024) { try cancellationCheck() }
            guard try keep(lineNumber) else { continue }
            if !sourceLines.isEmpty { keptUTF16Length += 1 }
            let length = lineContentEndUTF16Offsets[lineNumber - 1] - lineStartUTF16Offsets[lineNumber - 1]
            sourceLines.append(lineNumber)
            starts.append(keptUTF16Length)
            keptUTF16Length += length
            contentEnds.append(keptUTF16Length)
        }
        if sourceLines.count == lineCount {
            return RuneLargeTextLineSelection(index: self, sourceLineNumbers: sourceLines)
        }
        let keptText = try joinedLines(sourceLines, utf16Length: keptUTF16Length, cancellationCheck: cancellationCheck)
        return RuneLargeTextLineSelection(
            index: RuneLargeTextIndex(
                text: keptText,
                utf16Length: keptUTF16Length,
                lineStartUTF16Offsets: starts,
                lineContentEndUTF16Offsets: contentEnds
            ),
            sourceLineNumbers: sourceLines
        )
    }

    private func joinedLines(
        _ lineNumbers: [Int],
        utf16Length: Int,
        cancellationCheck: () throws -> Void
    ) rethrows -> String {
        guard !lineNumbers.isEmpty else { return "" }
        // ASCII text: UTF-16 offsets are byte offsets, so copy bytes.
        if text.utf8.count == self.utf16Length,
           let joined = try text.utf8.withContiguousStorageIfAvailable({ bytes -> String in
               try String(unsafeUninitializedCapacity: utf16Length) { output in
                   var written = 0
                   for (position, lineNumber) in lineNumbers.enumerated() {
                       if position.isMultiple(of: 4_096) { try cancellationCheck() }
                       if position > 0 {
                           output[written] = 0x0A
                           written += 1
                       }
                       let range = contentRange(ofLine: lineNumber)
                       guard range.length > 0 else { continue }
                       memcpy(output.baseAddress! + written, bytes.baseAddress! + range.location, range.length)
                       written += range.length
                   }
                   return written
               }
           }) {
            return joined
        }
        var joined = ""
        joined.reserveCapacity(utf16Length)
        for (position, lineNumber) in lineNumbers.enumerated() {
            if position.isMultiple(of: 1_024) { try cancellationCheck() }
            if position > 0 { joined.append("\n") }
            let range = contentRange(ofLine: lineNumber)
            guard range.length > 0 else { continue }
            let lower = String.Index(utf16Offset: range.location, in: text)
            let upper = String.Index(utf16Offset: NSMaxRange(range), in: text)
            joined.append(contentsOf: text[lower..<upper])
        }
        return joined
    }

    private static func buildLineIndex(
        _ nsText: NSString,
        cancellationCheck: () throws -> Void
    ) rethrows -> (starts: [Int], contentEnds: [Int], longest: Int) {
        try cancellationCheck()
        let length = nsText.length
        guard length > 0 else { return ([], [], 0) }

        var starts: [Int] = []
        var contentEnds: [Int] = []
        let estimatedLineCount = min(max(1, length / 80), 50_000)
        starts.reserveCapacity(estimatedLineCount)
        contentEnds.reserveCapacity(estimatedLineCount)

        // Keep offsets in the same UTF-16 units as AppKit. A bounded read
        // also lets a search be cancelled in the middle of a very long line.
        var buffer = [UInt16](repeating: 0, count: min(length, 16_384))
        var lineStart = 0
        var longest = 0
        var afterCR = false
        var offset = 0
        while offset < length {
            try cancellationCheck()
            let count = min(buffer.count, length - offset)
            nsText.getCharacters(&buffer, range: NSRange(location: offset, length: count))
            let chunkStart = offset
            let chunkEnd = offset + count
            while offset < chunkEnd {
                let unit = buffer[offset - chunkStart]
                offset += 1
                if afterCR {
                    afterCR = false
                    if unit == 10 {
                        lineStart += 1
                        continue
                    }
                }
                let end: Int
                switch unit {
                case 10, 13:
                    end = offset - 1
                    afterCR = unit == 13
                case 0x85, 0x2028, 0x2029:
                    // Keep the existing NSString line-range semantics for
                    // Unicode separators. Only CR and LF are trimmed.
                    end = offset
                default:
                    continue
                }
                starts.append(lineStart)
                contentEnds.append(end)
                longest = max(longest, end - lineStart)
                lineStart = offset
            }
        }
        if lineStart < length || contentEnds.last != length {
            starts.append(lineStart)
            contentEnds.append(length)
            longest = max(longest, length - lineStart)
        }
        try cancellationCheck()
        return (starts, contentEnds, longest)
    }
}

/// Some lines of a log, in order, and where each came from.
public struct RuneLargeTextLineSelection: Equatable, Sendable {
    /// The kept lines joined by line feeds.
    public let index: RuneLargeTextIndex
    /// The one-based source line of each kept line.
    public let sourceLineNumbers: [Int]

    public init(index: RuneLargeTextIndex, sourceLineNumbers: [Int]) {
        self.index = index
        self.sourceLineNumbers = sourceLineNumbers
    }

    /// These lines followed by `tail`'s, which were selected from the lines
    /// a log got after its first `lineOffset`: the kept lines of the log as
    /// it is now, without selecting the old ones again. Both selections
    /// join their lines with line feeds.
    public func appending(_ tail: RuneLargeTextLineSelection, lineOffset: Int) -> RuneLargeTextLineSelection {
        guard !tail.sourceLineNumbers.isEmpty else { return self }
        let tailLines = tail.sourceLineNumbers.map { $0 + lineOffset }
        guard !sourceLineNumbers.isEmpty else {
            return RuneLargeTextLineSelection(index: tail.index, sourceLineNumbers: tailLines)
        }
        return RuneLargeTextLineSelection(
            index: index.appending(tail.index, as: index.text + "\n" + tail.index.text),
            sourceLineNumbers: sourceLineNumbers + tailLines
        )
    }

    /// The kept line that shows `sourceLine`, or the nearest kept line after
    /// it (before it at the end).
    public func lineNumber(forSourceLine sourceLine: Int) -> Int? {
        guard !sourceLineNumbers.isEmpty else { return nil }
        var lower = 0
        var upper = sourceLineNumbers.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if sourceLineNumbers[middle] < sourceLine { lower = middle + 1 } else { upper = middle }
        }
        return min(lower, sourceLineNumbers.count - 1) + 1
    }

    /// `ranges` (sorted, in the source text) moved onto the kept lines;
    /// ranges on lines that were left out are dropped.
    public func mapping(_ ranges: [NSRange], from source: RuneLargeTextIndex) -> [NSRange] {
        guard index != source else { return ranges }
        var mapped: [NSRange] = []
        mapped.reserveCapacity(ranges.count)
        var keptPosition = 0
        for range in ranges {
            let sourceLine = source.lineNumber(containingUTF16Location: range.location)
            while keptPosition < sourceLineNumbers.count, sourceLineNumbers[keptPosition] < sourceLine {
                keptPosition += 1
            }
            guard keptPosition < sourceLineNumbers.count, sourceLineNumbers[keptPosition] == sourceLine else { continue }
            let sourceContent = source.contentRange(ofLine: sourceLine)
            let keptContent = index.contentRange(ofLine: keptPosition + 1)
            let offset = range.location - sourceContent.location
            let length = min(range.length, max(0, sourceContent.length - offset))
            guard offset >= 0, length > 0 else { continue }
            mapped.append(NSRange(location: keptContent.location + offset, length: length))
        }
        return mapped
    }
}
