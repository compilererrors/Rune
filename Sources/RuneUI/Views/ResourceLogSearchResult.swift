import Foundation
import RuneCore
import RuneSharedCore

/// What the search query does to the log's lines.
enum ResourceLogLineFilterMode: String, CaseIterable, Sendable {
    /// Marks the matches and hides nothing.
    case highlight
    /// Shows only lines with a match.
    case showMatching
    /// Hides every line with a match.
    case hideMatching
}

/// Everything that decides which lines a log shows and what is marked.
struct ResourceLogSearchOptions: Equatable, Sendable {
    var query = ""
    var matchCase = false
    var usesRegex = false
    var lineFilter: ResourceLogLineFilterMode = .highlight
    var shownLevels: RuneLogLevelSet = .all

    var trimmedQuery: String {
        query.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    /// The same options with the query trimmed, as results record them.
    var normalized: Self {
        var options = self
        options.query = trimmedQuery
        return options
    }
}

/// The log as the reader sees it: the lines kept by the search and level
/// filters, the matches on them, and where each kept line came from.
/// Built off the main thread (`makeForInspector`) and cancellable.
struct ResourceLogSearchResult: Equatable, Sendable {
    /// The log as it arrived, ANSI codes included.
    let originalText: String
    /// The lines shown, without ANSI codes (`textIndex.text`).
    let displayedText: String
    let query: String
    let matchCase: Bool
    var usesRegex = false
    var lineFilter: ResourceLogLineFilterMode = .highlight
    var shownLevels: RuneLogLevelSet = .all
    /// Lines in the whole log.
    let totalLineCount: Int
    let matchingLineCount: Int
    /// Matches on the shown lines, in `textIndex` coordinates.
    let matchRanges: [NSRange]
    /// The shown lines.
    let textIndex: RuneLargeTextIndex
    /// Every line of the log without ANSI codes; reused while only the query changes.
    var sourceIndex: RuneLargeTextIndex? = nil
    /// The source line of each shown line; nil when every line shows.
    var sourceLineNumbers: [Int]? = nil
    /// What a text view shows: the kept lines of `originalText`, ANSI codes included.
    var documentText: String? = nil
    /// Why a regular expression could not be used.
    var patternProblem: RuneLogRegexSafety.Problem? = nil
    /// Lines in the whole log with a match, shown or not; counted while a
    /// line filter is on.
    var matchedSourceLineCount = 0
    /// Matches on every line of the log, in `sourceIndex` coordinates: the
    /// same as `matchRanges` while no line is hidden.
    var sourceMatchRanges: [NSRange] = []
    /// While levels are filtered: the level an indented line after the last
    /// one would take.
    var levelCarry: RuneLogLineLevel? = nil

    /// The pane holds a result as state and hands it to its views, and
    /// SwiftUI compares it with every batch of new lines: what is cheap
    /// first, and the texts by their bytes.
    static func == (lhs: Self, rhs: Self) -> Bool {
        lhs.totalLineCount == rhs.totalLineCount
            && lhs.matchingLineCount == rhs.matchingLineCount
            && lhs.matchedSourceLineCount == rhs.matchedSourceLineCount
            && lhs.matchCase == rhs.matchCase
            && lhs.usesRegex == rhs.usesRegex
            && lhs.lineFilter == rhs.lineFilter
            && lhs.shownLevels == rhs.shownLevels
            && lhs.patternProblem == rhs.patternProblem
            && lhs.query == rhs.query
            && RuneTextGrowth.isSame(lhs.originalText, rhs.originalText)
            && RuneTextGrowth.isSame(lhs.displayedText, rhs.displayedText)
            && lhs.levelCarry == rhs.levelCarry
            && lhs.matchRanges == rhs.matchRanges
            && lhs.sourceMatchRanges == rhs.sourceMatchRanges
            && lhs.sourceLineNumbers == rhs.sourceLineNumbers
            && (lhs.documentText == nil) == (rhs.documentText == nil)
            && RuneTextGrowth.isSame(lhs.documentText ?? "", rhs.documentText ?? "")
            && lhs.textIndex == rhs.textIndex
            && lhs.sourceIndex == rhs.sourceIndex
    }

    var options: ResourceLogSearchOptions {
        ResourceLogSearchOptions(
            query: query,
            matchCase: matchCase,
            usesRegex: usesRegex,
            lineFilter: lineFilter,
            shownLevels: shownLevels
        )
    }

    var fullTextIndex: RuneLargeTextIndex {
        sourceIndex ?? textIndex
    }

    var matchLineNumbers: [Int] {
        matchRanges.map { textIndex.lineNumber(containingUTF16Location: $0.location) }
    }

    var isFiltering: Bool {
        !query.isEmpty
    }

    /// Whether some lines of the log are left out.
    var hidesLines: Bool {
        sourceLineNumbers != nil
    }

    var shownLineCount: Int {
        textIndex.lineCount
    }

    var hiddenLineCount: Int {
        hidesLines ? max(0, totalLineCount - shownLineCount) : 0
    }

    /// The text a text view shows for these lines.
    var shownDocumentText: String {
        documentText ?? (hidesLines ? displayedText : originalText)
    }

    var scrollIdentityToken: String {
        "logs"
    }

    var badgeText: String {
        RuneLanguage.current.text(.logsMatchCount, count: matchingLineCount)
    }

    var hasMatches: Bool {
        !matchRanges.isEmpty
    }

    func isCurrent(text: String, query: String, matchCase: Bool) -> Bool {
        isCurrent(text: text, options: ResourceLogSearchOptions(query: query, matchCase: matchCase))
    }

    func isCurrent(text: String, options: ResourceLogSearchOptions) -> Bool {
        RuneTextGrowth.isSame(originalText, text) && self.options == options.normalized
    }

    /// Whether this result is of `text` or of its start, as it is while
    /// lines are added to a followed log. Asked on the main thread with
    /// every batch of lines, so the bytes are compared in one call.
    func isRenderableSnapshot(for text: String) -> Bool {
        originalText.isEmpty ? text.isEmpty : RuneTextGrowth.starts(text, with: originalText)
    }

    func isSearchNavigableSnapshot(for text: String, query: String, matchCase: Bool) -> Bool {
        isSearchNavigableSnapshot(for: text, options: ResourceLogSearchOptions(query: query, matchCase: matchCase))
    }

    func isSearchNavigableSnapshot(for text: String, options: ResourceLogSearchOptions) -> Bool {
        isRenderableSnapshot(for: text) && self.options == options.normalized
    }

    func matchPositionText(selectedIndex: Int, language: RuneLanguage = .english) -> String {
        let index = hasMatches ? clampedMatchIndex(selectedIndex) + 1 : 0
        return RuneLocalizedStrings.shared.string(
            .matchPosition,
            language: language,
            arguments: [
                "index": index.formatted(.number.locale(language.numberLocale)),
                "total": matchRanges.count.formatted(.number.locale(language.numberLocale))
            ]
        )
    }

    var summaryText: String {
        let language = RuneLanguage.current
        if matchingLineCount == 0 {
            return language.text(.logsNoMatchesInTotalLines, count: totalLineCount)
        }
        return language.text(.logsMatchesInTotalLines, count: matchingLineCount, [
            "total": totalLineCount.formatted(.number.locale(language.numberLocale))
        ])
    }

    func clampedMatchIndex(_ index: Int) -> Int {
        guard !matchRanges.isEmpty else { return 0 }
        return min(max(index, 0), matchRanges.count - 1)
    }

    func nextMatchIndex(from index: Int) -> Int {
        guard !matchRanges.isEmpty else { return 0 }
        return (clampedMatchIndex(index) + 1) % matchRanges.count
    }

    func previousMatchIndex(from index: Int) -> Int {
        guard !matchRanges.isEmpty else { return 0 }
        return (clampedMatchIndex(index) - 1 + matchRanges.count) % matchRanges.count
    }

    func matchLineNumber(selectedIndex: Int) -> Int? {
        guard !matchRanges.isEmpty else { return nil }
        let range = matchRanges[clampedMatchIndex(selectedIndex)]
        return textIndex.lineNumber(containingUTF16Location: range.location)
    }

    /// The source line of the selected match, to find it again once the
    /// filter changes.
    func sourceLineNumber(ofMatch selectedIndex: Int) -> Int? {
        guard let line = matchLineNumber(selectedIndex: selectedIndex) else { return nil }
        guard let sourceLineNumbers else { return line }
        return line <= sourceLineNumbers.count ? sourceLineNumbers[line - 1] : nil
    }

    /// The match at or after `sourceLine`, or the last one before it.
    func matchIndex(nearSourceLine sourceLine: Int) -> Int? {
        guard !matchRanges.isEmpty else { return nil }
        let shownLine: Int
        if let sourceLineNumbers {
            var lower = 0
            var upper = sourceLineNumbers.count
            while lower < upper {
                let middle = lower + (upper - lower) / 2
                if sourceLineNumbers[middle] < sourceLine { lower = middle + 1 } else { upper = middle }
            }
            shownLine = lower + 1
        } else {
            shownLine = sourceLine
        }
        let lineStart = shownLine <= textIndex.lineCount
            ? textIndex.contentRange(ofLine: shownLine).location
            : textIndex.utf16Length
        var lower = 0
        var upper = matchRanges.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if matchRanges[middle].location < lineStart { lower = middle + 1 } else { upper = middle }
        }
        return min(lower, matchRanges.count - 1)
    }

    func navigationRequest(selectedIndex: Int, sequence: Int) -> YAMLTextNavigationRequest? {
        guard !matchRanges.isEmpty else { return nil }
        let range = matchRanges[clampedMatchIndex(selectedIndex)]
        return YAMLTextNavigationRequest(
            issueID: "resource-log-search:\(query):\(selectedIndex)",
            sequence: sequence,
            range: YAMLValidationRange(location: range.location, length: range.length),
            line: nil,
            column: nil
        )
    }

    func largeTextNavigationRevision(selectedIndex: Int, sequence: Int) -> Int? {
        sequence &* 1_000_003 &+ clampedMatchIndex(selectedIndex)
    }

    // MARK: Building

    static func make(text: String, query: String) -> ResourceLogSearchResult {
        make(text: text, query: query, matchCase: false)
    }

    static func make(text: String, query: String, matchCase: Bool) -> ResourceLogSearchResult {
        make(textIndex: RuneLargeTextIndex(text: text), query: query, matchCase: matchCase)
    }

    static func make(textIndex: RuneLargeTextIndex, query: String, matchCase: Bool) -> ResourceLogSearchResult {
        make(textIndex: textIndex, query: query, matchCase: matchCase, cancellationCheck: {})
    }

    static func make(
        textIndex: RuneLargeTextIndex,
        query: String,
        matchCase: Bool,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult {
        try make(
            originalText: textIndex.text,
            sourceIndex: textIndex,
            options: ResourceLogSearchOptions(query: query, matchCase: matchCase),
            cancellationCheck: cancellationCheck
        )
    }

    static func makeForInspector(
        text: String,
        textIndex: RuneLargeTextIndex? = nil,
        query: String,
        matchCase: Bool = false
    ) -> ResourceLogSearchResult {
        makeForInspector(
            text: text,
            textIndex: textIndex,
            options: ResourceLogSearchOptions(query: query, matchCase: matchCase),
            cancellationCheck: {}
        )
    }

    static func makeForInspector(
        text: String,
        textIndex: RuneLargeTextIndex? = nil,
        query: String,
        matchCase: Bool = false,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult {
        try makeForInspector(
            text: text,
            textIndex: textIndex,
            options: ResourceLogSearchOptions(query: query, matchCase: matchCase),
            cancellationCheck: cancellationCheck
        )
    }

    static func makeForInspector(
        text: String,
        textIndex: RuneLargeTextIndex? = nil,
        previous: ResourceLogSearchResult? = nil,
        options: ResourceLogSearchOptions
    ) -> ResourceLogSearchResult {
        makeForInspector(text: text, textIndex: textIndex, previous: previous, options: options, cancellationCheck: {})
    }

    /// The result for `text` under `options`. `textIndex`, the index of an
    /// earlier result for the same text, is reused. `previous`, an earlier
    /// result under the same options for a log that has since got more
    /// lines, is carried over and only the new lines are read.
    static func makeForInspector(
        text: String,
        textIndex: RuneLargeTextIndex? = nil,
        previous: ResourceLogSearchResult? = nil,
        options: ResourceLogSearchOptions,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult {
        try cancellationCheck()
        if let textIndex, RuneTextGrowth.isSame(textIndex.text, text) {
            return try make(originalText: text, sourceIndex: textIndex, options: options, cancellationCheck: cancellationCheck)
        }
        if let previous,
           let extended = try previous.extended(to: text, options: options, cancellationCheck: cancellationCheck) {
            return extended
        }
        let displayedText = ResourceLogANSIFormatter.plainText(from: text)
        if let textIndex, RuneTextGrowth.isSame(textIndex.text, displayedText) {
            return try make(originalText: text, sourceIndex: textIndex, options: options, cancellationCheck: cancellationCheck)
        }
        let sourceIndex = try RuneLargeTextIndex(text: displayedText, cancellationCheck: cancellationCheck)
        return try make(originalText: text, sourceIndex: sourceIndex, options: options, cancellationCheck: cancellationCheck)
    }

    /// The result for a log, or with `earlier` for the lines a log got
    /// after those of `earlier`: an indented line at their start takes the
    /// level the earlier lines left, and a pattern that was no use on those
    /// is not tried on these.
    private static func make(
        originalText: String,
        sourceIndex: RuneLargeTextIndex,
        options: ResourceLogSearchOptions,
        after earlier: ResourceLogSearchResult? = nil,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult {
        try cancellationCheck()
        let options = options.normalized
        let query = options.query

        // Matches over the whole log.
        var sourceRanges: [NSRange] = []
        var patternProblem: RuneLogRegexSafety.Problem?
        if !query.isEmpty {
            if let problem = earlier?.patternProblem {
                patternProblem = problem
            } else if options.usesRegex {
                switch RuneLogRegexSafety.compile(query, matchCase: options.matchCase) {
                case let .success(expression):
                    let deadline = ContinuousClock.now + RuneLogRegexSafety.searchTimeBudget(forUTF16Length: sourceIndex.utf16Length)
                    if let ranges = try sourceIndex.regularExpressionRanges(expression, until: deadline, cancellationCheck: cancellationCheck) {
                        sourceRanges = ranges
                    } else {
                        // Allowed, and still too slow for this log.
                        patternProblem = .unsafe
                    }
                case let .failure(problem):
                    patternProblem = problem
                }
            } else {
                let compareOptions: NSString.CompareOptions = options.matchCase ? [] : [.caseInsensitive, .diacriticInsensitive]
                sourceRanges = try sourceIndex.searchRanges(query: query, options: compareOptions, cancellationCheck: cancellationCheck)
            }
        }
        try cancellationCheck()

        let filtersByQuery = options.lineFilter != .highlight && !query.isEmpty && patternProblem == nil
        // Only a line filter needs the matched lines; plain highlighting skips the work.
        let matchedLines = filtersByQuery ? matchedLineNumbers(sourceRanges, in: sourceIndex) : []
        let filtersByLevel = options.shownLevels != .all

        guard filtersByQuery || filtersByLevel else {
            return ResourceLogSearchResult(
                originalText: originalText,
                displayedText: sourceIndex.text,
                query: query,
                matchCase: options.matchCase,
                usesRegex: options.usesRegex,
                lineFilter: options.lineFilter,
                shownLevels: options.shownLevels,
                totalLineCount: sourceIndex.lineCount,
                matchingLineCount: query.isEmpty ? sourceIndex.lineCount : sourceRanges.count,
                matchRanges: sourceRanges,
                textIndex: sourceIndex,
                sourceIndex: sourceIndex,
                patternProblem: patternProblem,
                matchedSourceLineCount: matchedLines.count,
                sourceMatchRanges: sourceRanges
            )
        }

        var levels: [RuneLogLineLevel?] = []
        var levelCarry: RuneLogLineLevel?
        if filtersByLevel {
            (levels, levelCarry) = try lineLevels(in: sourceIndex, after: earlier?.levelCarry, cancellationCheck: cancellationCheck)
        }
        var matchedPosition = 0
        let selection = try sourceIndex.selectingLines(cancellationCheck: cancellationCheck) { lineNumber in
            if filtersByQuery {
                while matchedPosition < matchedLines.count, matchedLines[matchedPosition] < lineNumber {
                    matchedPosition += 1
                }
                let isMatched = matchedPosition < matchedLines.count && matchedLines[matchedPosition] == lineNumber
                guard isMatched == (options.lineFilter == .showMatching) else { return false }
            }
            if filtersByLevel {
                return options.shownLevels.contains(level: levels[lineNumber - 1])
            }
            return true
        }
        try cancellationCheck()
        let keptEveryLine = selection.sourceLineNumbers.count == sourceIndex.lineCount
        let shownRanges = selection.mapping(sourceRanges, from: sourceIndex)
        // Lines after earlier ones are not a document of their own.
        let documentText = keptEveryLine || earlier != nil ? nil : try keptOriginalLines(
            originalText,
            sourceIndex: sourceIndex,
            selection: selection,
            cancellationCheck: cancellationCheck
        )

        return ResourceLogSearchResult(
            originalText: originalText,
            displayedText: selection.index.text,
            query: query,
            matchCase: options.matchCase,
            usesRegex: options.usesRegex,
            lineFilter: options.lineFilter,
            shownLevels: options.shownLevels,
            totalLineCount: sourceIndex.lineCount,
            matchingLineCount: query.isEmpty ? selection.index.lineCount : shownRanges.count,
            matchRanges: shownRanges,
            textIndex: selection.index,
            sourceIndex: sourceIndex,
            sourceLineNumbers: keptEveryLine ? nil : selection.sourceLineNumbers,
            documentText: documentText,
            patternProblem: patternProblem,
            matchedSourceLineCount: matchedLines.count,
            sourceMatchRanges: sourceRanges,
            levelCarry: levelCarry
        )
    }

    // MARK: Adding lines

    /// This result with the lines `text` has after `originalText`, without
    /// reading the old lines again; nil when the result has to be made
    /// anew. A followed log gets lines at its end ten times a second: only
    /// those are searched, given a level and filtered, and what was found
    /// in the lines before is carried over. The result is the same as one
    /// made for all of `text`.
    func extended(
        to text: String,
        options: ResourceLogSearchOptions,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult? {
        guard let oldSource = sourceIndex, oldSource.lineCount > 0,
              self.options == options.normalized,
              // A match stays on its line unless the query holds a line break.
              !query.contains(where: \.isNewline),
              let added = Self.linesAdded(after: originalText, in: text),
              oldSource.text.utf8.last != 0x0D
        else { return nil }

        let addedPlainText = ResourceLogANSIFormatter.plainText(from: added)
        let addedSource = try RuneLargeTextIndex(text: addedPlainText, cancellationCheck: cancellationCheck)
        guard addedSource.lineCount > 0 else { return nil }
        let tail = try Self.make(
            originalText: added,
            sourceIndex: addedSource,
            options: options,
            after: self,
            cancellationCheck: cancellationCheck
        )

        // Every line showed so far and one of the new ones is hidden: the
        // shown text turns into a selection, made anew that once.
        if sourceLineNumbers == nil, tail.sourceLineNumbers != nil { return nil }

        // A log with no colour codes is its own plain text.
        let plainText = RuneTextGrowth.isSame(oldSource.text, originalText) && RuneTextGrowth.isSame(addedPlainText, added)
            ? text
            : oldSource.text + "\n" + addedPlainText
        let source = oldSource.appending(addedSource, as: plainText)
        let sourceRanges = sourceMatchRanges + Self.moved(tail.sourceMatchRanges, by: oldSource.utf16Length + 1)

        guard let shownLines = sourceLineNumbers else {
            Self.prepareUTF16Offsets(of: plainText)
            return ResourceLogSearchResult(
                originalText: text,
                displayedText: plainText,
                query: query,
                matchCase: matchCase,
                usesRegex: usesRegex,
                lineFilter: lineFilter,
                shownLevels: shownLevels,
                totalLineCount: source.lineCount,
                matchingLineCount: query.isEmpty ? source.lineCount : sourceRanges.count,
                matchRanges: sourceRanges,
                textIndex: source,
                sourceIndex: source,
                patternProblem: patternProblem,
                matchedSourceLineCount: matchedSourceLineCount + tail.matchedSourceLineCount,
                sourceMatchRanges: sourceRanges,
                levelCarry: tail.levelCarry
            )
        }

        // The shown lines are joined by line feeds. New lines that all show
        // are joined as they came, which is the same only if line feeds are
        // all that breaks them.
        if tail.sourceLineNumbers == nil, !Self.breaksLinesOnlyAtLineFeeds(addedPlainText) { return nil }
        let shown = RuneLargeTextLineSelection(index: textIndex, sourceLineNumbers: shownLines).appending(
            RuneLargeTextLineSelection(
                index: tail.textIndex,
                sourceLineNumbers: tail.sourceLineNumbers ?? Array(1...addedSource.lineCount)
            ),
            lineOffset: oldSource.lineCount
        )
        let shownRanges = matchRanges + Self.moved(tail.matchRanges, by: shownLines.isEmpty ? 0 : textIndex.utf16Length + 1)
        let documentText = try Self.keptOriginalLines(text, sourceIndex: source, selection: shown, cancellationCheck: cancellationCheck)
        try cancellationCheck()
        Self.prepareUTF16Offsets(of: shown.index.text)
        return ResourceLogSearchResult(
            originalText: text,
            displayedText: shown.index.text,
            query: query,
            matchCase: matchCase,
            usesRegex: usesRegex,
            lineFilter: lineFilter,
            shownLevels: shownLevels,
            totalLineCount: source.lineCount,
            matchingLineCount: query.isEmpty ? shown.index.lineCount : shownRanges.count,
            matchRanges: shownRanges,
            textIndex: shown.index,
            sourceIndex: source,
            sourceLineNumbers: shown.sourceLineNumbers,
            documentText: documentText,
            patternProblem: patternProblem,
            matchedSourceLineCount: matchedSourceLineCount + tail.matchedSourceLineCount,
            sourceMatchRanges: sourceRanges,
            levelCarry: tail.levelCarry
        )
    }

    /// What `text` holds after `shown` and a line feed: whole lines after
    /// the lines of `shown`, which that leaves as they were. Nil when `text`
    /// is not `shown` with lines after it.
    private static func linesAdded(after shown: String, in text: String) -> String? {
        let shownCount = shown.utf8.count
        guard shownCount > 0, text.utf8.count > shownCount + 1, RuneTextGrowth.starts(text, with: shown) else {
            return nil
        }
        let utf8 = text.utf8
        let lineFeed = utf8.index(utf8.startIndex, offsetBy: shownCount)
        // After a carriage return the line feed ends the same line break.
        guard utf8[lineFeed] == 0x0A, shown.utf8.last != 0x0D else { return nil }
        return String(text[utf8.index(after: lineFeed)...])
    }

    private static func moved(_ ranges: [NSRange], by offset: Int) -> [NSRange] {
        ranges.map { NSRange(location: $0.location + offset, length: $0.length) }
    }

    private static func breaksLinesOnlyAtLineFeeds(_ text: String) -> Bool {
        !text.unicodeScalars.contains { $0 == "\r" || $0 == "\u{85}" || $0 == "\u{2028}" || $0 == "\u{2029}" }
    }

    /// A view takes lines out of the shown text by UTF-16 offsets, and the
    /// first such read of a new string that is not plain ASCII walks all of
    /// it. That walk is done here, where the result is made, not on the
    /// main thread when the lines are first shown.
    private static func prepareUTF16Offsets(of text: String) {
        let utf16Text = text as NSString
        if utf16Text.length > 0 { _ = utf16Text.character(at: utf16Text.length - 1) }
    }

    /// The distinct lines the sorted `ranges` start on.
    private static func matchedLineNumbers(_ ranges: [NSRange], in index: RuneLargeTextIndex) -> [Int] {
        var lines: [Int] = []
        lines.reserveCapacity(min(ranges.count, index.lineCount))
        for range in ranges {
            let line = index.lineNumber(containingUTF16Location: range.location)
            if lines.last != line { lines.append(line) }
        }
        return lines
    }

    /// The level of every line. An indented line with no level of its own
    /// (a stack frame, a wrapped message) takes the level of the line above
    /// that had one, so "errors only" keeps the whole trace.
    static func lineLevels(
        in index: RuneLargeTextIndex,
        cancellationCheck: () throws -> Void
    ) rethrows -> [RuneLogLineLevel?] {
        try lineLevels(in: index, after: nil, cancellationCheck: cancellationCheck).levels
    }

    /// The same for lines that follow others: `earlier` is the level those
    /// left for an indented line, and `carry` what these leave in turn.
    static func lineLevels(
        in index: RuneLargeTextIndex,
        after earlier: RuneLogLineLevel?,
        cancellationCheck: () throws -> Void
    ) rethrows -> (levels: [RuneLogLineLevel?], carry: RuneLogLineLevel?) {
        let text = index.text as NSString
        var levels: [RuneLogLineLevel?] = []
        levels.reserveCapacity(index.lineCount)
        var previous = earlier
        for lineNumber in 1...max(1, index.lineCount) where lineNumber <= index.lineCount {
            if lineNumber.isMultiple(of: 4_096) { try cancellationCheck() }
            let range = index.contentRange(ofLine: lineNumber)
            if let level = RuneLogLevelClassifier.level(in: text, range: range) {
                previous = level
                levels.append(level)
            } else if range.length > 0, [0x20, 0x09].contains(text.character(at: range.location)) {
                levels.append(previous)
            } else {
                levels.append(nil)
            }
        }
        return (levels, previous)
    }

    /// The kept lines of the log with their ANSI codes, for the text view
    /// that colours them. Logs the large surface shows (plain text) skip it.
    private static func keptOriginalLines(
        _ originalText: String,
        sourceIndex: RuneLargeTextIndex,
        selection: RuneLargeTextLineSelection,
        cancellationCheck: () throws -> Void
    ) rethrows -> String? {
        guard !RuneTextGrowth.isSame(originalText, sourceIndex.text),
              !ResourceLogsDeferredRenderingPolicy.shouldDeferOutputMount(for: originalText) else {
            return nil
        }
        let originalIndex = try RuneLargeTextIndex(text: originalText, cancellationCheck: cancellationCheck)
        // ANSI codes never hold line breaks, so the lines pair up.
        guard originalIndex.lineCount == sourceIndex.lineCount else { return nil }
        var keptPosition = 0
        let kept = selection.sourceLineNumbers
        return try originalIndex.selectingLines(cancellationCheck: cancellationCheck) { lineNumber in
            guard keptPosition < kept.count, kept[keptPosition] == lineNumber else { return false }
            keptPosition += 1
            return true
        }.index.text
    }
}
