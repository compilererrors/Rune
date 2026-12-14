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
        originalText == text && self.options == options.normalized
    }

    func isRenderableSnapshot(for text: String) -> Bool {
        originalText == text
            || (!originalText.isEmpty && text.hasPrefix(originalText))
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
        options: ResourceLogSearchOptions
    ) -> ResourceLogSearchResult {
        makeForInspector(text: text, textIndex: textIndex, options: options, cancellationCheck: {})
    }

    /// The result for `text` under `options`. `textIndex`, the index of an
    /// earlier result for the same text, is reused.
    static func makeForInspector(
        text: String,
        textIndex: RuneLargeTextIndex? = nil,
        options: ResourceLogSearchOptions,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult {
        try cancellationCheck()
        if let textIndex, textIndex.text == text {
            return try make(originalText: text, sourceIndex: textIndex, options: options, cancellationCheck: cancellationCheck)
        }
        let displayedText = ResourceLogANSIFormatter.plainText(from: text)
        if let textIndex, textIndex.text == displayedText {
            return try make(originalText: text, sourceIndex: textIndex, options: options, cancellationCheck: cancellationCheck)
        }
        let sourceIndex = try RuneLargeTextIndex(text: displayedText, cancellationCheck: cancellationCheck)
        return try make(originalText: text, sourceIndex: sourceIndex, options: options, cancellationCheck: cancellationCheck)
    }

    private static func make(
        originalText: String,
        sourceIndex: RuneLargeTextIndex,
        options: ResourceLogSearchOptions,
        cancellationCheck: () throws -> Void
    ) rethrows -> ResourceLogSearchResult {
        try cancellationCheck()
        let options = options.normalized
        let query = options.query

        // Matches over the whole log.
        var sourceRanges: [NSRange] = []
        var patternProblem: RuneLogRegexSafety.Problem?
        if !query.isEmpty {
            if options.usesRegex {
                switch RuneLogRegexSafety.compile(query, matchCase: options.matchCase) {
                case let .success(expression):
                    sourceRanges = try sourceIndex.regularExpressionRanges(expression, cancellationCheck: cancellationCheck)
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
                matchedSourceLineCount: matchedLines.count
            )
        }

        let levels = filtersByLevel
            ? try lineLevels(in: sourceIndex, cancellationCheck: cancellationCheck)
            : []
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
        let documentText = keptEveryLine ? nil : try keptOriginalLines(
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
            matchedSourceLineCount: matchedLines.count
        )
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
        let text = index.text as NSString
        var levels: [RuneLogLineLevel?] = []
        levels.reserveCapacity(index.lineCount)
        var previous: RuneLogLineLevel?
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
        return levels
    }

    /// The kept lines of the log with their ANSI codes, for the text view
    /// that colours them. Logs the large surface shows (plain text) skip it.
    private static func keptOriginalLines(
        _ originalText: String,
        sourceIndex: RuneLargeTextIndex,
        selection: RuneLargeTextLineSelection,
        cancellationCheck: () throws -> Void
    ) rethrows -> String? {
        guard originalText != sourceIndex.text,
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
