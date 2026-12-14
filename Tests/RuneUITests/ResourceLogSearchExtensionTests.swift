import Foundation
import RuneSharedCore
@testable import RuneUI
import XCTest

/// A followed log gets lines at its end, and the result on screen is
/// carried over with only the new lines read. Whatever the options and
/// however the lines come, that gives the result a new one made for the
/// whole log would be.
final class ResourceLogSearchExtensionTests: XCTestCase {
    private let header = "────────────────────────────\n2026-12-14T10:00:00Z  Pod  default/sample-pod\n────────────────────────────"

    private func lines(_ range: Range<Int>, colours: Bool = false) -> String {
        range.map { index in
            let level = index.isMultiple(of: 9) ? "ERROR" : index.isMultiple(of: 4) ? "warn" : index.isMultiple(of: 3) ? "INFO" : "note"
            let shownLevel = colours ? "\u{1B}[31m\(level)\u{1B}[0m" : level
            switch index % 11 {
            case 5: return "    at Sample.frame(\(index)) grüße ✓"
            case 7: return ""
            case 8: return "plain line \(index) without a level, request=\(index)"
            default: return "\(shownLevel) request=\(index) handled status=\(200 + index % 3) took \(index % 97) ms"
            }
        }.joined(separator: "\n")
    }

    private var optionSets: [ResourceLogSearchOptions] {
        [
            ResourceLogSearchOptions(),
            ResourceLogSearchOptions(query: "request=1"),
            ResourceLogSearchOptions(query: "ERROR", matchCase: true),
            ResourceLogSearchOptions(query: "grusse"),
            ResourceLogSearchOptions(query: "status=20[01] took \\d+", usesRegex: true),
            ResourceLogSearchOptions(query: "^plain", usesRegex: true, lineFilter: .showMatching),
            ResourceLogSearchOptions(query: "status=200", lineFilter: .showMatching),
            ResourceLogSearchOptions(query: "status=200", lineFilter: .hideMatching),
            ResourceLogSearchOptions(query: "no line has this", lineFilter: .hideMatching),
            ResourceLogSearchOptions(query: "no line has this", lineFilter: .showMatching),
            ResourceLogSearchOptions(shownLevels: [.error, .warning]),
            ResourceLogSearchOptions(shownLevels: [.info, .unleveled]),
            ResourceLogSearchOptions(query: "request", lineFilter: .hideMatching, shownLevels: [.error]),
            ResourceLogSearchOptions(query: "(a+)+$", usesRegex: true, lineFilter: .showMatching),
            ResourceLogSearchOptions(query: "took", shownLevels: [.error, .warning, .info, .debug])
        ]
    }

    /// Asserts that carrying `shown` over to `text` gives what a new result
    /// for `text` is, and returns it; nil when it had to be made anew.
    private func extend(
        _ shown: ResourceLogSearchResult,
        to text: String,
        _ options: ResourceLogSearchOptions,
        file: StaticString = #filePath,
        line: UInt = #line
    ) -> ResourceLogSearchResult? {
        let whole = ResourceLogSearchResult.makeForInspector(text: text, options: options)
        guard let extended = shown.extended(to: text, options: options, cancellationCheck: {}) else { return nil }
        let what = "\(options)"
        XCTAssertEqual(extended.displayedText, whole.displayedText, what, file: file, line: line)
        XCTAssertEqual(extended.matchRanges, whole.matchRanges, what, file: file, line: line)
        XCTAssertEqual(extended.sourceLineNumbers, whole.sourceLineNumbers, what, file: file, line: line)
        XCTAssertEqual(extended.documentText, whole.documentText, what, file: file, line: line)
        XCTAssertEqual(extended.fullTextIndex, whole.fullTextIndex, what, file: file, line: line)
        XCTAssertEqual(extended.textIndex, whole.textIndex, what, file: file, line: line)
        XCTAssertEqual(extended.matchedSourceLineCount, whole.matchedSourceLineCount, what, file: file, line: line)
        XCTAssertEqual(extended.levelCarry, whole.levelCarry, what, file: file, line: line)
        XCTAssertEqual(extended, whole, what, file: file, line: line)
        return extended
    }

    func testLinesAddedStepByStepGiveTheResultOfTheWholeLog() {
        for colours in [false, true] {
            for options in optionSets {
                var text = header + "\n" + lines(0..<41, colours: colours)
                var shown = ResourceLogSearchResult.makeForInspector(text: text, options: options)
                var carriedOver = 0
                var next = 41
                for step in [1, 3, 25, 2, 60, 1, 1, 7] {
                    text += "\n" + lines(next..<(next + step), colours: colours)
                    next += step
                    if let extended = extend(shown, to: text, options) {
                        carriedOver += 1
                        shown = extended
                    } else {
                        shown = ResourceLogSearchResult.makeForInspector(text: text, options: options)
                    }
                }
                // Made anew at most once: when the first line is hidden.
                XCTAssertGreaterThanOrEqual(carriedOver, 7, "\(options) colours=\(colours)")
                XCTAssertEqual(shown, ResourceLogSearchResult.makeForInspector(text: text, options: options))
                XCTAssertEqual(shown.totalLineCount, 3 + next)
            }
        }
    }

    /// The same through the door the log pane uses.
    func testThePaneGetsTheSameResultWithAndWithoutTheOneOnScreen() {
        let options = ResourceLogSearchOptions(query: "status=200", lineFilter: .showMatching, shownLevels: [.error, .warning])
        let first = header + "\n" + lines(0..<200)
        let grown = first + "\n" + lines(200..<260)
        let shown = ResourceLogSearchResult.makeForInspector(text: first, options: options)
        XCTAssertEqual(
            ResourceLogSearchResult.makeForInspector(text: grown, previous: shown, options: options),
            ResourceLogSearchResult.makeForInspector(text: grown, options: options)
        )
        // Other options, another log or a shorter one: made anew, and right.
        let other = ResourceLogSearchOptions(query: "status=201")
        XCTAssertEqual(
            ResourceLogSearchResult.makeForInspector(text: grown, previous: shown, options: other),
            ResourceLogSearchResult.makeForInspector(text: grown, options: other)
        )
        XCTAssertEqual(
            ResourceLogSearchResult.makeForInspector(text: "another log\nERROR status=200", previous: shown, options: options),
            ResourceLogSearchResult.makeForInspector(text: "another log\nERROR status=200", options: options)
        )
        XCTAssertNil(shown.extended(to: grown, options: other, cancellationCheck: {}))
        XCTAssertNil(shown.extended(to: String(first.dropLast(10)), options: options, cancellationCheck: {}))
        XCTAssertNil(shown.extended(to: first, options: options, cancellationCheck: {}))
    }

    /// An indented line takes the level of the line above that had one,
    /// also when that line came with an earlier batch.
    func testAStackTraceSplitBetweenBatchesKeepsItsLevel() throws {
        let options = ResourceLogSearchOptions(shownLevels: [.error])
        var text = "INFO ready\nERROR request failed"
        var shown = ResourceLogSearchResult.makeForInspector(text: text, options: options)
        for added in ["    at Sample.first()", "    at Sample.second()\nnote between", "    at Sample.third()", "INFO done\n    indented after info"] {
            text += "\n" + added
            shown = try XCTUnwrap(extend(shown, to: text, options), added)
        }
        XCTAssertEqual(
            shown.displayedText,
            "ERROR request failed\n    at Sample.first()\n    at Sample.second()\n    at Sample.third()"
        )
        XCTAssertEqual(shown.levelCarry, .info)
    }

    func testEmptyLinesAndLineEndsAreCarriedOverRight() throws {
        for options in [ResourceLogSearchOptions(), ResourceLogSearchOptions(query: "b"), ResourceLogSearchOptions(shownLevels: [.unleveled, .error])] {
            // A log that ends with an empty line, then more lines.
            var text = "a\nERROR b\n"
            var shown = ResourceLogSearchResult.makeForInspector(text: text, options: options)
            var madeAnew: [String] = []
            for added in ["b", "", "INFO c\n", "\n\nb"] {
                text += "\n" + added
                if let extended = extend(shown, to: text, options) {
                    shown = extended
                } else {
                    madeAnew.append(added)
                    shown = ResourceLogSearchResult.makeForInspector(text: text, options: options)
                }
            }
            XCTAssertEqual(shown, ResourceLogSearchResult.makeForInspector(text: text, options: options))
            // A line feed and nothing after it is made anew, and so is the
            // batch with the first hidden line.
            XCTAssertEqual(madeAnew, options.shownLevels == .all ? [""] : ["", "INFO c\n"], "\(options)")
        }
    }

    /// Where carrying over could differ from a new result, it is not done.
    func testTextsThatCannotBeCarriedOverAreMadeAnew() {
        let options = ResourceLogSearchOptions(query: "b")
        func shown(_ text: String, _ options: ResourceLogSearchOptions) -> ResourceLogSearchResult {
            ResourceLogSearchResult.makeForInspector(text: text, options: options)
        }
        // More of the last line, not new lines.
        XCTAssertNil(shown("a\nb", options).extended(to: "a\nbc", options: options, cancellationCheck: {}))
        // A carriage return and the line feed after it are one line break.
        XCTAssertNil(shown("a\nb\r", options).extended(to: "a\nb\r\nc", options: options, cancellationCheck: {}))
        // An empty log has no lines to carry over.
        XCTAssertNil(shown("", options).extended(to: "\na", options: options, cancellationCheck: {}))
        // A query with a line break can match across the old end.
        let twoLines = ResourceLogSearchOptions(query: "b\nc")
        XCTAssertNil(shown("a\nb", twoLines).extended(to: "a\nb\nc", options: twoLines, cancellationCheck: {}))
        XCTAssertEqual(
            ResourceLogSearchResult.makeForInspector(text: "a\nb\nc", previous: shown("a\nb", twoLines), options: twoLines).matchRanges,
            [NSRange(location: 2, length: 3)]
        )

        // Shown lines are joined by line feeds; new lines broken another
        // way are carried over only while nothing is hidden.
        let hiding = ResourceLogSearchOptions(shownLevels: [.error])
        XCTAssertNil(shown("INFO a\nERROR b", hiding).extended(to: "INFO a\nERROR b\nERROR c\rERROR d", options: hiding, cancellationCheck: {}))
        XCTAssertNotNil(extend(shown("a\nb", options), to: "a\nb\nb c\rb d\u{2028}e", options))
    }

    /// A pattern given up as too slow is not tried again on every batch.
    func testAPatternThatWasNoUseStaysSo() throws {
        let options = ResourceLogSearchOptions(query: "(a+)+$", usesRegex: true)
        let shown = ResourceLogSearchResult.makeForInspector(text: "aaa\naab", options: options)
        XCTAssertEqual(shown.patternProblem, .unsafe)
        let extended = try XCTUnwrap(extend(shown, to: "aaa\naab\naaaa", options))
        XCTAssertEqual(extended.patternProblem, .unsafe)
        XCTAssertTrue(extended.matchRanges.isEmpty)
        XCTAssertEqual(extended.totalLineCount, 3)
    }

    func testIndexesAndSelectionsAreJoinedAsTheWholeWouldBe() {
        let first = RuneLargeTextIndex(text: "a1\nb2\n")
        let tail = RuneLargeTextIndex(text: "ö3\nb4")
        XCTAssertEqual(first.appending(tail, as: "a1\nb2\n\nö3\nb4"), RuneLargeTextIndex(text: "a1\nb2\n\nö3\nb4"))

        let whole = RuneLargeTextIndex(text: "a1\nb2\na3\nb4\nb5")
        let old = RuneLargeTextIndex(text: "a1\nb2\na3").selectingLines(cancellationCheck: {}) { $0 == 2 }
        let added = RuneLargeTextIndex(text: "b4\nb5").selectingLines(cancellationCheck: {}) { _ in true }
        let joined = old.appending(added, lineOffset: 3)
        let expected = whole.selectingLines(cancellationCheck: {}) { [2, 4, 5].contains($0) }
        XCTAssertEqual(joined, expected)
        XCTAssertEqual(joined.index.text, "b2\nb4\nb5")

        let nothing = RuneLargeTextIndex(text: "a1").selectingLines(cancellationCheck: {}) { _ in false }
        XCTAssertEqual(nothing.appending(added, lineOffset: 1).sourceLineNumbers, [2, 3])
        XCTAssertEqual(nothing.appending(added, lineOffset: 1).index.text, "b4\nb5")
        XCTAssertEqual(old.appending(nothing, lineOffset: 3), old)
    }
}
