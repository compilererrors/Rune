import AppKit
import SwiftUI
import XCTest
import RuneSharedCore
@testable import RuneUI

final class ResourceLogLineToolsTests: XCTestCase {
    // MARK: Levels

    func testLevelsComeFromCommonLogFormats() {
        let cases: [(String, RuneLogLineLevel?)] = [
            ("2026-12-14T10:00:00Z ERROR payment failed", .error),
            ("2026-12-14T10:00:00Z level=warn msg=\"slow upstream\"", .warning),
            (#"{"ts":"2026-12-14","level":"info","msg":"ready"}"#, .info),
            ("[D] cache warmed", .debug),
            ("E/ActivityManager: process died", .error),
            ("W1214 10:00:00.000000       1 reflector.go:424] watch ended", .warning),
            ("I1214 10:00:00.000000       1 leaderelection.go:248] acquired lease", .info),
            ("F1214 10:00:00.000000       1 server.go:1] cannot start", .error),
            ("\u{1B}[31mFATAL\u{1B}[0m out of memory", .error),
            ("\u{1B}[33mWARN\u{1B}[0m disk at 91%", .warning),
            ("TRACE entering handler", .debug),
            ("panic: runtime error: index out of range", .error),
            ("GET /healthz 200 3ms", nil),
            ("", nil),
            ("I am fine", nil),
            ("Information about the release", .info),
        ]
        for (line, level) in cases {
            XCTAssertEqual(RuneLogLevelClassifier.level(of: line), level, line)
        }
    }

    func testALevelKeyWinsOverWordsInTheMessage() {
        XCTAssertEqual(RuneLogLevelClassifier.level(of: #"level=info msg="retrying after error""#), .info)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: #"{"msg":"error budget ok","severity":"DEBUG"}"#), .debug)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "warn: connection failed"), .warning)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "2026-01-01T10:00:00Z WARN retry after error"), .warning)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "[WARN] request failed"), .warning)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "ERROR [WARN] retry"), .error)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "WARN level=error msg=retry"), .error)
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "request warning then error"), .error)
    }

    func testOnlyTheFirst512CharactersAreRead() {
        let padding = String(repeating: "x", count: 600)
        XCTAssertNil(RuneLogLevelClassifier.level(of: padding + " ERROR late"))
        XCTAssertEqual(RuneLogLevelClassifier.level(of: "ERROR " + padding), .error)
        let emoji = String(repeating: "a", count: 511) + "🙂 ERROR"
        XCTAssertNil(RuneLogLevelClassifier.level(of: emoji), "a surrogate pair at the limit is not split")
    }

    func testLevelsInsideALongLogUseTheLineRange() {
        let text = "INFO one\nERROR two\nplain\n" as NSString
        XCTAssertEqual(RuneLogLevelClassifier.level(in: text, range: NSRange(location: 9, length: 9)), .error)
        XCTAssertNil(RuneLogLevelClassifier.level(in: text, range: NSRange(location: 19, length: 5)))
    }

    func testTintRangesCoverErrorAndWarningLinesOnly() {
        let text = "INFO a\nERROR b\nWARN c\nDEBUG d\nplain" as NSString
        let tinted = ResourceLogLevelTintRanges.lines(in: text, from: 0)
        XCTAssertEqual(tinted.map(\.level), [.error, .warning])
        XCTAssertEqual(tinted.map { text.substring(with: $0.range) }, ["ERROR b", "WARN c"])
        XCTAssertEqual(ResourceLogLevelTintRanges.lines(in: text, from: 15).map(\.level), [.warning], "appended lines only")
    }

    // MARK: Regex safety

    func testSafeRegexSubsetAllowsEverydayPatterns() {
        for pattern in [
            "error.*timeout",
            "level=(error|warn)",
            #"\d{3}ms"#,
            "^GET /api/v[12]/",
            #"request-id=[a-f0-9]{8}"#,
            "(?:warn|error) .+ failed$",
        ] {
            XCTAssertTrue(RuneLogRegexSafety.usesSafeSubset(pattern), pattern)
            guard case .success = RuneLogRegexSafety.compile(pattern, matchCase: false) else {
                return XCTFail("\(pattern) should compile")
            }
        }
    }

    func testSafeRegexSubsetRejectsPatternsThatCanBacktrackForever() {
        for pattern in [
            "(a+)+$",
            "(a|aa)*b",
            "(.*)*x",
            #"(\w+)\1"#,
            "(?=error)",
            "(?<!x)y",
            "a{200}",
            "a*+",
            #"\d*\d*\d*\d*\d*x"#,
        ] {
            XCTAssertFalse(RuneLogRegexSafety.usesSafeSubset(pattern), pattern)
        }
        XCTAssertEqual(failure(RuneLogRegexSafety.compile("(a+)+$", matchCase: false)), .unsafe)
        XCTAssertEqual(failure(RuneLogRegexSafety.compile("(unclosed", matchCase: false)), .invalid)
        XCTAssertEqual(failure(RuneLogRegexSafety.compile(String(repeating: "a", count: 2_000), matchCase: false)), .tooLong)
    }

    /// A search that runs out of its time gives no ranges, not some of them.
    func testRegexSearchGivesUpAtItsDeadline() throws {
        let index = RuneLargeTextIndex(text: "error one\nerror two\nerror three")
        let expression = try NSRegularExpression(pattern: "error")
        XCTAssertNil(index.regularExpressionRanges(expression, until: ContinuousClock.now - .seconds(1), cancellationCheck: {}))
        XCTAssertEqual(index.regularExpressionRanges(expression, until: ContinuousClock.now + .seconds(60), cancellationCheck: {})?.count, 3)
        XCTAssertEqual(index.regularExpressionRanges(expression, cancellationCheck: {}).count, 3)
        XCTAssertEqual(RuneLogRegexSafety.searchTimeBudget(forUTF16Length: 0), .seconds(3))
        XCTAssertEqual(RuneLogRegexSafety.searchTimeBudget(forUTF16Length: 50_000_000), .seconds(8))
    }

    /// Texts that grow at the end are compared by their bytes: the same
    /// answers as `==` and `hasPrefix`, without walking a long log by character.
    func testGrowingTextsAreComparedByTheirBytes() {
        let shown = "────────\nheader ö\nline 1"
        let grown = shown + "\nline 2"
        XCTAssertTrue(RuneTextGrowth.starts(grown, with: shown))
        XCTAssertTrue(RuneTextGrowth.starts(shown, with: shown))
        XCTAssertTrue(RuneTextGrowth.starts(shown, with: ""))
        XCTAssertFalse(RuneTextGrowth.starts(shown, with: grown))
        XCTAssertFalse(RuneTextGrowth.starts(grown, with: "────────\nheader o"))
        XCTAssertTrue(RuneTextGrowth.isSame(shown, String(shown.unicodeScalars)))
        XCTAssertFalse(RuneTextGrowth.isSame(shown, grown))
        XCTAssertTrue(RuneTextGrowth.isSame("", ""))
        // Text bridged from Cocoa has no contiguous UTF-8 to compare in place.
        let bridged = NSMutableString(string: shown) as String
        XCTAssertTrue(RuneTextGrowth.starts(grown, with: bridged))
        XCTAssertTrue(RuneTextGrowth.isSame(bridged, shown))

        let result = ResourceLogSearchResult.makeForInspector(text: shown, query: "line")
        XCTAssertTrue(result.isRenderableSnapshot(for: shown))
        XCTAssertTrue(result.isRenderableSnapshot(for: grown))
        XCTAssertFalse(result.isRenderableSnapshot(for: "another log"))
        XCTAssertFalse(result.isRenderableSnapshot(for: ""))
        let empty = ResourceLogSearchResult.makeForInspector(text: "", query: "")
        XCTAssertTrue(empty.isRenderableSnapshot(for: ""))
        XCTAssertFalse(empty.isRenderableSnapshot(for: grown))
    }

    private func failure(_ result: Result<NSRegularExpression, RuneLogRegexSafety.Problem>) -> RuneLogRegexSafety.Problem? {
        if case let .failure(problem) = result { return problem }
        return nil
    }

    // MARK: Line filters

    private static func log(lines: Int) -> String {
        (0..<lines).map { index in
            switch index % 10 {
            case 0: "2026-12-14T10:00:00Z ERROR request=\(index) upstream timeout after 30s"
            case 3: "2026-12-14T10:00:00Z WARN request=\(index) slow response"
            case 7: "2026-12-14T10:00:00Z DEBUG request=\(index) cache miss"
            default: "2026-12-14T10:00:00Z INFO request=\(index) ok"
            }
        }.joined(separator: "\n")
    }

    func testShowOnlyMatchingLinesKeepsMatchesNavigableAndMapsTheirSourceLines() throws {
        let text = Self.log(lines: 2_000)
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "timeout", lineFilter: .showMatching)
        )

        XCTAssertTrue(result.hidesLines)
        XCTAssertEqual(result.totalLineCount, 2_000)
        XCTAssertEqual(result.shownLineCount, 200)
        XCTAssertEqual(result.hiddenLineCount, 1_800)
        XCTAssertEqual(result.matchRanges.count, 200)
        XCTAssertEqual(result.matchedSourceLineCount, 200)
        XCTAssertEqual(result.sourceLineNumbers?.prefix(3), [1, 11, 21])
        let shown = result.displayedText as NSString
        for range in result.matchRanges {
            XCTAssertEqual(shown.substring(with: range), "timeout")
        }
        XCTAssertEqual(result.matchLineNumber(selectedIndex: 5), 6)
        XCTAssertEqual(result.sourceLineNumber(ofMatch: 5), 51)
        XCTAssertEqual(result.textIndex.line(number: 6)?.text, "2026-12-14T10:00:00Z ERROR request=50 upstream timeout after 30s")
        XCTAssertFalse(result.displayedText.hasSuffix("\n"))
        XCTAssertEqual(result.shownDocumentText, result.displayedText, "plain logs show the kept lines as they are")
    }

    func testHideMatchingLinesDropsThemAndCountsWhatWasHidden() {
        let text = Self.log(lines: 2_000)
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "info", lineFilter: .hideMatching)
        )

        XCTAssertEqual(result.matchedSourceLineCount, 1_400)
        XCTAssertEqual(result.shownLineCount, 600)
        XCTAssertTrue(result.matchRanges.isEmpty, "hidden lines leave nothing to step through")
        XCTAssertFalse(result.displayedText.contains("INFO"))
    }

    func testHighlightModeHidesNothing() {
        let text = Self.log(lines: 200)
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "timeout")
        )
        XCTAssertFalse(result.hidesLines)
        XCTAssertNil(result.sourceLineNumbers)
        XCTAssertEqual(result.shownDocumentText, text)
        XCTAssertEqual(result.matchRanges.count, 20)
    }

    func testFilterModeWithAnEmptyQueryShowsEveryLine() {
        let text = Self.log(lines: 50)
        for mode in ResourceLogLineFilterMode.allCases {
            let result = ResourceLogSearchResult.makeForInspector(
                text: text,
                options: ResourceLogSearchOptions(query: "  ", lineFilter: mode)
            )
            XCTAssertFalse(result.hidesLines, "\(mode)")
            XCTAssertEqual(result.shownLineCount, 50)
        }
    }

    func testLevelFilterKeepsIndentedContinuationLinesWithTheirEntry() {
        let text = """
        INFO starting
        ERROR request failed
            at handler (server.js:10)
            at next (router.js:4)
        INFO recovered
            details for the info entry
        plain line
        """
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(shownLevels: [.error])
        )
        XCTAssertEqual(result.displayedText, """
        ERROR request failed
            at handler (server.js:10)
            at next (router.js:4)
        """)
        XCTAssertEqual(result.sourceLineNumbers, [2, 3, 4])

        let withoutLevel = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(shownLevels: RuneLogLevelSet.all.subtracting(.unleveled))
        )
        XCTAssertFalse(withoutLevel.displayedText.contains("plain line"))
        XCTAssertEqual(withoutLevel.shownLineCount, 6)
    }

    func testLevelAndSearchFiltersCombine() {
        let text = Self.log(lines: 2_000)
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "request=1", lineFilter: .showMatching, shownLevels: [.warning])
        )
        XCTAssertTrue(result.displayedText.split(separator: "\n").allSatisfy { $0.contains("WARN") && $0.contains("request=1") })
        XCTAssertEqual(result.shownLineCount, 111, "request=1, 1x and 1xx and 1xxx lines ending in 3")
        XCTAssertEqual(result.matchRanges.count, result.shownLineCount)
    }

    func testRegexSearchMatchesPerLineAndFilters() {
        let text = Self.log(lines: 2_000)
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "(ERROR|WARN) request=1[0-9]{2}\\b", usesRegex: true, lineFilter: .showMatching)
        )
        XCTAssertNil(result.patternProblem)
        XCTAssertEqual(result.shownLineCount, 20, "100…199 ending in 0 or 3")
        XCTAssertTrue(result.usesRegex)

        let anchored = ResourceLogSearchResult.makeForInspector(
            text: "ERROR one\nnot ERROR two\nERROR three",
            options: ResourceLogSearchOptions(query: "^error", usesRegex: true)
        )
        XCTAssertEqual(anchored.matchLineNumbers, [1, 3], "^ marks each line's start")

        let caseSensitive = ResourceLogSearchResult.makeForInspector(
            text: "ERROR one\nerror two",
            options: ResourceLogSearchOptions(query: "error", matchCase: true, usesRegex: true)
        )
        XCTAssertEqual(caseSensitive.matchLineNumbers, [2])
    }

    func testAnUnusablePatternMarksNothingAndHidesNothing() {
        let text = Self.log(lines: 100)
        for (query, problem) in [("(unclosed", RuneLogRegexSafety.Problem.invalid), ("(a+)+$", .unsafe)] {
            let result = ResourceLogSearchResult.makeForInspector(
                text: text,
                options: ResourceLogSearchOptions(query: query, usesRegex: true, lineFilter: .showMatching)
            )
            XCTAssertEqual(result.patternProblem, problem, query)
            XCTAssertFalse(result.hidesLines, query)
            XCTAssertTrue(result.matchRanges.isEmpty, query)
        }
        let literal = ResourceLogSearchResult.makeForInspector(
            text: "a (unclosed paren",
            options: ResourceLogSearchOptions(query: "(unclosed")
        )
        XCTAssertNil(literal.patternProblem, "without regex the query is plain text")
        XCTAssertEqual(literal.matchRanges.count, 1)
    }

    func testKeptLinesKeepTheirANSIColoursForTheTextView() {
        let text = "\u{1B}[32mINFO\u{1B}[0m ok\n\u{1B}[31mERROR\u{1B}[0m boom\nINFO fine"
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "boom", lineFilter: .showMatching)
        )
        XCTAssertEqual(result.displayedText, "ERROR boom")
        XCTAssertEqual(result.shownDocumentText, "\u{1B}[31mERROR\u{1B}[0m boom")
        XCTAssertEqual(ResourceLogANSIFormatter.plainText(from: result.shownDocumentText), result.displayedText)
        XCTAssertEqual(result.matchRanges, [NSRange(location: 6, length: 4)])
    }

    func testNonASCIILinesJoinIntact() {
        let text = "INFO café ☕️ ok\nERROR naïve façade 🙂 failed\nINFO 日本語 fine\nERROR ünïcödé failed"
        let result = ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "failed", lineFilter: .showMatching)
        )
        XCTAssertEqual(result.displayedText, "ERROR naïve façade 🙂 failed\nERROR ünïcödé failed")
        let shown = result.displayedText as NSString
        XCTAssertEqual(result.matchRanges.map { shown.substring(with: $0) }, ["failed", "failed"])
    }

    func testSelectedMatchIsFoundAgainAfterTheFilterChanges() {
        let text = Self.log(lines: 2_000)
        let highlighted = ResourceLogSearchResult.makeForInspector(text: text, options: ResourceLogSearchOptions(query: "timeout"))
        let sourceLine = try! XCTUnwrap(highlighted.sourceLineNumber(ofMatch: 42))
        let filtered = ResourceLogSearchResult.makeForInspector(
            text: text,
            textIndex: highlighted.fullTextIndex,
            options: ResourceLogSearchOptions(query: "timeout", lineFilter: .showMatching)
        )
        XCTAssertEqual(filtered.fullTextIndex, highlighted.fullTextIndex, "the source index is reused")
        XCTAssertEqual(filtered.matchIndex(nearSourceLine: sourceLine), 42)
        XCTAssertEqual(filtered.sourceLineNumber(ofMatch: 42), sourceLine)
        XCTAssertEqual(highlighted.matchIndex(nearSourceLine: sourceLine), 42)
        XCTAssertEqual(filtered.matchIndex(nearSourceLine: sourceLine + 1), 43, "a line between matches selects the next one")
        XCTAssertEqual(filtered.matchIndex(nearSourceLine: 5_000), 199)
    }

    func testOptionsDecideWhetherAResultIsCurrent() {
        let options = ResourceLogSearchOptions(query: " timeout ", lineFilter: .showMatching)
        let result = ResourceLogSearchResult.makeForInspector(text: "timeout", options: options)
        XCTAssertTrue(result.isCurrent(text: "timeout", options: options))
        XCTAssertTrue(result.isSearchNavigableSnapshot(for: "timeout\nmore", options: options))
        var other = options
        other.lineFilter = .hideMatching
        XCTAssertFalse(result.isCurrent(text: "timeout", options: other))
        other = options
        other.usesRegex = true
        XCTAssertFalse(result.isSearchNavigableSnapshot(for: "timeout", options: other))
        other = options
        other.shownLevels = [.error]
        XCTAssertFalse(result.isSearchNavigableSnapshot(for: "timeout", options: other))
    }

    func testFilteringStopsWhenCancelled() {
        let text = Self.log(lines: 20_000)
        var checks = 0
        XCTAssertThrowsError(try ResourceLogSearchResult.makeForInspector(
            text: text,
            options: ResourceLogSearchOptions(query: "request=1", usesRegex: true, lineFilter: .showMatching, shownLevels: [.error]),
            cancellationCheck: {
                checks += 1
                if checks > 40 { throw CancellationError() }
            }
        ))
    }

    func testSelectionMapsRangesAndFindsKeptLines() {
        let index = RuneLargeTextIndex(text: "a1\nb2\na3\nb4")
        let selection = index.selectingLines(cancellationCheck: {}) { $0.isMultiple(of: 2) }
        XCTAssertEqual(selection.index.text, "b2\nb4")
        XCTAssertEqual(selection.sourceLineNumbers, [2, 4])
        XCTAssertEqual(selection.index.lineCount, 2)
        XCTAssertEqual(selection.index, RuneLargeTextIndex(text: "b2\nb4"), "the kept index matches one built from its text")
        XCTAssertEqual(selection.mapping([NSRange(location: 1, length: 1), NSRange(location: 4, length: 1), NSRange(location: 10, length: 1)], from: index),
                       [NSRange(location: 1, length: 1), NSRange(location: 4, length: 1)])
        XCTAssertEqual(selection.lineNumber(forSourceLine: 3), 2)
        XCTAssertEqual(selection.lineNumber(forSourceLine: 9), 2)
        let everything = index.selectingLines(cancellationCheck: {}) { _ in true }
        XCTAssertEqual(everything.index, index)
        let nothing = index.selectingLines(cancellationCheck: {}) { _ in false }
        XCTAssertEqual(nothing.index.lineCount, 0)
        XCTAssertEqual(nothing.index.text, "")
    }

    // MARK: 50 MB

    func testFiftyMegabyteLogFiltersByQueryRegexAndLevelBenchmarkKPI() throws {
        var lines: [String] = []
        var bytes = 0
        var index = 0
        while bytes < 50_000_000 {
            let line = index.isMultiple(of: 40)
                ? "2026-12-14T10:00:00Z level=error component=api request=\(index) message=\"synthetic failure while calling upstream\" duration=\(index % 900)ms"
                : "2026-12-14T10:00:00Z level=info component=worker request=\(index) message=\"synthetic ok response from the backend\" duration=\(index % 900)ms"
            lines.append(line)
            bytes += line.utf8.count + 1
            index += 1
        }
        let text = lines.joined(separator: "\n")
        lines = []
        let base = ResourceLogSearchResult.makeForInspector(text: text, query: "")
        let errorLines = (base.totalLineCount + 39) / 40

        func timed(_ options: ResourceLogSearchOptions) -> (ResourceLogSearchResult, Double) {
            let started = ContinuousClock.now
            let result = ResourceLogSearchResult.makeForInspector(text: text, textIndex: base.fullTextIndex, options: options)
            let elapsed = started.duration(to: .now)
            return (result, Double(elapsed.components.seconds) + Double(elapsed.components.attoseconds) / 1e18)
        }

        let (shown, shownSeconds) = timed(ResourceLogSearchOptions(query: "level=error", lineFilter: .showMatching))
        XCTAssertEqual(shown.shownLineCount, errorLines)
        let (hidden, hiddenSeconds) = timed(ResourceLogSearchOptions(query: "level=info", lineFilter: .hideMatching))
        XCTAssertEqual(hidden.shownLineCount, errorLines)
        let (regex, regexSeconds) = timed(ResourceLogSearchOptions(query: "level=(error|warn) .*upstream", usesRegex: true, lineFilter: .showMatching))
        XCTAssertEqual(regex.shownLineCount, errorLines)
        let (levels, levelSeconds) = timed(ResourceLogSearchOptions(shownLevels: [.error]))
        XCTAssertEqual(levels.shownLineCount, errorLines)

        #if DEBUG
        let budget = 6.0
        #else
        let budget = 1.5
        #endif
        for (name, seconds) in [("show", shownSeconds), ("hide", hiddenSeconds), ("regex", regexSeconds), ("levels", levelSeconds)] {
            RuneBenchmarkRecord.emit("log_filter_50mb_\(name)", samplesSeconds: [seconds])
            XCTAssertLessThan(seconds, budget, "KPI: filtering a 50 MB log (\(name)) should stay off-main-thread fast")
        }
    }
}

@MainActor
final class ResourceLogLineToolsControlsTests: XCTestCase {
    /// Match case, regex, the line filter and levels are named items in
    /// the field's options menu; the field's trailing end holds no glyphs
    /// for them.
    func testSearchOptionsLiveInTheFieldMenu() throws {
        let source = try String(contentsOfFile: "Sources/RuneUI/Views/ResourceLogsInspectorView.swift", encoding: .utf8)
        let menu = try XCTUnwrap(source.range(of: "private var optionsMenu: some View {")).upperBound
        let body = String(source[menu...].prefix(1_600))
        for key in [".matchCase", ".logsRegularExpression", ".logsHighlightMatches", ".logsShowMatchingLines",
                    ".logsHideMatchingLines", "ResourceLogLevelsMenuItems"] {
            XCTAssertTrue(body.contains(key), "\(key) is in the search options menu")
        }
        XCTAssertEqual(Set([ResourceLogSearchAccessories.Action.clear, .previous, .next, .jump]),
                       Set(ResourceLogSearchAccessories.Controls().buttons.keys).union([.jump]))
    }

    /// All levels is the default and checks nothing but "All Levels"; a
    /// choice narrows, more choices add, and clearing the last shows all.
    func testLevelsNarrowFromAllAndReturnToAll() {
        typealias Items = ResourceLogLevelsMenuItems
        XCTAssertFalse(Items.isNarrowed(to: .error, in: .all), "no level is checked while all show")
        var shown = Items.toggling(.error, in: .all)
        XCTAssertEqual(shown, .error)
        shown = Items.toggling(.warning, in: shown)
        XCTAssertEqual(shown, [.error, .warning])
        XCTAssertTrue(Items.isNarrowed(to: .warning, in: shown))
        XCTAssertFalse(Items.isNarrowed(to: .info, in: shown))
        shown = Items.toggling(.error, in: shown)
        shown = Items.toggling(.warning, in: shown)
        XCTAssertEqual(shown, .all, "clearing the last level shows all again")
        XCTAssertEqual(Items.summary(.all, language: .english), "All")
        XCTAssertEqual(Items.summary([.error, .warning], language: .english), "Errors and Warnings")
        XCTAssertEqual(RuneLanguage.english.text(.logsMenuValueTitle, ["title": "Levels", "value": "All"]), "Levels: All")
    }

    func testStatusExplainsAnUnusablePattern() throws {
        let view = ResourceLogSearchAccessories.Controls()
        let help = RuneLanguage.current.text(.logsPatternUnsafe)
        view.update(from: ResourceLogSearchAccessories(
            hasQuery: true, hasMatches: false,
            status: RuneLanguage.current.text(.logsPatternInvalidShort), statusLabel: help, statusColor: .red,
            statusHelp: help, action: { _ in }
        ))
        XCTAssertEqual(view.statusButton.toolTip, help)
        view.update(from: ResourceLogSearchAccessories(
            hasQuery: true, hasMatches: true, status: "1 of 2", statusLabel: "1 of 2", statusColor: .secondary, action: { _ in }
        ))
        XCTAssertEqual(view.statusButton.toolTip, RuneLanguage.current.text(.logsGoToMatchNumber))
    }

    func testHiddenCountShowsTheShortStatus() {
        let hidden = ResourceLogSearchAccessories(
            hasQuery: true, hasMatches: false,
            status: "1,400 hidden", statusLabel: "1,400 hidden", statusColor: .secondary,
            statusHelp: "1,400 hidden", compactStatus: "1,400", action: { _ in }
        )
        let view = ResourceLogSearchAccessories.Controls()
        view.update(from: hidden)
        XCTAssertEqual(view.statusButton.title, "1,400")
        XCTAssertEqual(view.statusButton.toolTip, "1,400 hidden")
    }

    func testLogPaneWithLevelControlsMounts() {
        let text = (0..<2_000).map { $0.isMultiple(of: 5) ? "ERROR \($0) failed" : "INFO \($0) ok" }.joined(separator: "\n")
        let controller = NSHostingController(rootView: PodLogsInspectorPane(
            selectedLogPreset: .constant(.recentLines),
            includePreviousLogs: .constant(false),
            selectedContainer: .constant(""),
            isTailModeEnabled: .constant(false),
            isStreamPaused: .constant(false),
            isLoadingLogs: false,
            isLoadingResources: false,
            errorMessage: nil,
            statusText: "Last updated 12:00:00",
            containerOptions: [],
            logText: text,
            readOnlyResetID: "line-tools",
            onReload: {},
            onSave: {},
            onSaveVisibleZip: { _ in },
            onSaveFullZip: {},
            onSaveAllPodsZip: {},
            onCopySelection: {},
            onCopyAll: {},
            onToggleStreamPause: {}
        ))
        controller.view.frame = NSRect(x: 0, y: 0, width: 1_100, height: 640)
        controller.view.layoutSubtreeIfNeeded()
        XCTAssertNotNil(controller.view.window ?? controller.view, "the pane mounts with the level controls")
    }

    func testHiddenLinesNoteNamesTheCount() {
        XCTAssertEqual(RuneLanguage.english.text(.logsHiddenLinesNote, count: 1), "1 line hidden")
        XCTAssertEqual(RuneLanguage.english.text(.logsHiddenLinesNote, count: 1_800), "1,800 lines hidden")
        XCTAssertEqual(RuneLanguage.swedish.text(.logsHiddenLinesNote, count: 2), "2 rader dolda")
        XCTAssertEqual(RuneLanguage.russian.text(.logsHiddenLinesNote, count: 5), "Скрыто 5 строк")
        XCTAssertEqual(RuneLanguage.english.text(.logsHiddenMatchCount, count: 3), "3 hidden")
    }
}
