import XCTest
import struct RuneSharedCore.RuneLargeTextIndex
import struct RuneSharedCore.RuneLargeTextViewportLayout
@testable import RuneUI

final class RuneLargeTextIndexTests: XCTestCase {
    func testLineIndexCountsMixedLineEndingsAndTrailingBlankLine() {
        let index = RuneLargeTextIndex(text: "alpha\r\nbeta\rgamma\n")

        XCTAssertEqual(index.lineCount, 4)
        XCTAssertEqual(index.line(number: 1)?.text, "alpha")
        XCTAssertEqual(index.line(number: 2)?.text, "beta")
        XCTAssertEqual(index.line(number: 3)?.text, "gamma")
        XCTAssertEqual(index.line(number: 4)?.text, "")
    }

    func testChunkBoundariesPreserveFoundationLineRangesAndUTF16Widths() {
        let prefix = String(repeating: "x", count: 16_383)
        let samples = [
            "", "\r", "\n\r\n", "a\r\nb\nc\rd", "a\u{85}b\u{2028}c\u{2029}",
            "\u{0b}b\u{0c}a\u{0}\n", "A😀\r\nä\u{0301}\n",
            prefix + "\r\nend", prefix + "😀\n\n", prefix + "\r\r\n", prefix + "\n"
        ]
        for text in samples {
            let string = text as NSString
            var starts: [Int] = []
            var ends: [Int] = []
            var location = 0
            while location < string.length {
                let range = string.lineRange(for: NSRange(location: location, length: 0))
                starts.append(location)
                location = NSMaxRange(range)
                var end = location
                if string.character(at: end - 1) == 10 { end -= 1 }
                if end > range.location, string.character(at: end - 1) == 13 { end -= 1 }
                ends.append(end)
                if location == string.length, end < location {
                    starts.append(location)
                    ends.append(location)
                }
            }
            let index = RuneLargeTextIndex(text: text)
            XCTAssertEqual(index.lineStartUTF16Offsets, starts)
            XCTAssertEqual(index.lineContentEndUTF16Offsets, ends)
            XCTAssertEqual(index.longestLineUTF16Length, zip(ends, starts).map { $0 - $1 }.max() ?? 0)
        }
    }

    func testIndexCanCancelInsideASingleLongLine() {
        var checks = 0
        XCTAssertThrowsError(try RuneLargeTextIndex(text: String(repeating: "x", count: 200_000)) {
            checks += 1
            if checks == 6 { throw CancellationError() }
        })
    }

    func testANSIFormattingAndMixedLineEndingsKeepSearchRangesOnVisibleLines() {
        let raw = "\u{1B}[31merror one\u{1B}[0m\r\nok\rother error\n"
        let result = ResourceLogSearchResult.makeForInspector(text: raw, query: "error")

        XCTAssertEqual(result.displayedText, "error one\r\nok\rother error\n")
        XCTAssertEqual(result.textIndex.lineCount, 4)
        XCTAssertEqual(result.matchLineNumbers, [1, 3])
        XCTAssertEqual(result.textIndex.viewport(startLine: 1, lineLimit: 4).lines.map(\.text), [
            "error one",
            "ok",
            "other error",
            "",
        ])
    }

    func testMockKeyValueConfigDumpIndexesEveryLogicalLine() {
        let lineCount = 500
        let text = (0..<lineCount)
            .map { "mock.framework.mockSetting.\($0) = mockValue" }
            .joined(separator: "\n")
        let index = RuneLargeTextIndex(text: text)

        XCTAssertEqual(index.lineCount, lineCount)
        XCTAssertEqual(index.line(number: 1)?.text, "mock.framework.mockSetting.0 = mockValue")
        XCTAssertEqual(index.line(number: lineCount)?.text, "mock.framework.mockSetting.\(lineCount - 1) = mockValue")
    }

    func testViewportReadsOnlyRequestedWindowDeepInLargeText() {
        let text = (0..<80_000)
            .map { "line-\(String(format: "%05d", $0)) value=synthetic" }
            .joined(separator: "\n")
        let index = RuneLargeTextIndex(text: text)
        let viewport = index.viewport(startLine: 70_001, lineLimit: 5)

        XCTAssertEqual(index.lineCount, 80_000)
        XCTAssertEqual(viewport.startLine, 70_001)
        XCTAssertEqual(viewport.lines.map(\.number), [70_001, 70_002, 70_003, 70_004, 70_005])
        XCTAssertEqual(viewport.lines.first?.text, "line-70000 value=synthetic")
        XCTAssertEqual(viewport.lines.last?.text, "line-70004 value=synthetic")
    }

    func testLargeTextViewportClampsStaleOffsetSoLinesRemainRenderable() {
        let layout = RuneLargeTextViewportLayout(
            lineCount: 4_356,
            rowHeight: 18,
            verticalPadding: 8,
            viewportHeight: 620
        )
        let staleOffsetPastContent = layout.contentHeight * 3

        XCTAssertGreaterThan(staleOffsetPastContent, layout.maxVerticalOffset)
        XCTAssertEqual(layout.clampedVerticalOffset(staleOffsetPastContent), layout.maxVerticalOffset)

        let startLine = layout.viewportStartLine(
            verticalOffset: staleOffsetPastContent,
            overscan: 24
        )
        let viewport = RuneLargeTextIndex(text: (0..<4_356).map { "line-\($0)" }.joined(separator: "\n"))
            .viewport(startLine: startLine, lineLimit: 60)

        XCTAssertFalse(viewport.lines.isEmpty, "Existing log lines must still render when a reused large text surface has a stale scroll offset.")
        XCTAssertGreaterThanOrEqual(viewport.lines.count, 30)
        XCTAssertEqual(layout.scrollTargetLineForClampedOffset(staleOffsetPastContent), 4_356)
    }

    func testLargeTextRenderWindowOffsetAdvancesInCoarseLineStrides() {
        let layout = RuneLargeTextViewportLayout(
            lineCount: 10_000,
            rowHeight: 18,
            verticalPadding: 8,
            viewportHeight: 620
        )

        XCTAssertEqual(layout.renderWindowOffset(verticalOffset: 0, strideInLines: 8), 0)
        XCTAssertEqual(layout.renderWindowOffset(verticalOffset: 143, strideInLines: 8), 0)
        XCTAssertEqual(layout.renderWindowOffset(verticalOffset: 144, strideInLines: 8), 144)
        XCTAssertEqual(layout.renderWindowOffset(verticalOffset: 287, strideInLines: 8), 144)
        XCTAssertLessThanOrEqual(
            layout.renderWindowOffset(verticalOffset: layout.contentHeight * 2, strideInLines: 8),
            layout.maxVerticalOffset
        )
    }

    func testSearchFindsEveryMatchWithoutFilteringOrCapping() {
        let text = (0..<60_000)
            .map { index in
                index.isMultiple(of: 5)
                    ? "line-\(index) status=error"
                    : "line-\(index) status=ok"
            }
            .joined(separator: "\n")
        let index = RuneLargeTextIndex(text: text)
        let result = index.search(query: "status=error")

        XCTAssertEqual(result.matches.count, 12_000)
        XCTAssertEqual(result.matches.first?.lineNumber, 1)
        XCTAssertEqual(result.matches.last?.lineNumber, 59_996)
    }

    func testSearchRangesReturnsSortedUTF16RangesAndMatchesFullSearch() {
        let text = "😀 error\nok\nERROR two\nerror three"
        let index = RuneLargeTextIndex(text: text)

        let ranges = index.searchRanges(query: " error ")
        let result = index.search(query: " error ")

        XCTAssertEqual(ranges, [
            NSRange(location: 3, length: 5),
            NSRange(location: 12, length: 5),
            NSRange(location: 22, length: 5),
        ])
        XCTAssertEqual(result.matches.map(\.range), ranges)
        XCTAssertEqual(result.matches.map(\.lineNumber), [1, 3, 4])
    }

    func testLargeTextRangeSearchCancelsCooperatively() {
        enum SyntheticCancellation: Error {
            case requested
        }

        let text = (0..<40_000)
            .map { "line-\($0) status=error" }
            .joined(separator: "\n")
        let index = RuneLargeTextIndex(text: text)
        var cancellationChecks = 0

        XCTAssertThrowsError(
            try index.searchRanges(
                query: "status=error",
                cancellationCheck: {
                    cancellationChecks += 1
                    if cancellationChecks == 12 {
                        throw SyntheticCancellation.requested
                    }
                }
            )
        ) { error in
            XCTAssertTrue(error is SyntheticCancellation)
        }
        XCTAssertEqual(cancellationChecks, 12)
    }

    func testLargeTextIndexBuildCancelsCooperatively() {
        enum SyntheticCancellation: Error {
            case requested
        }

        let text = (0..<20_000)
            .map { "line-\($0) value=synthetic" }
            .joined(separator: "\n")
        var cancellationChecks = 0

        XCTAssertThrowsError(
            try RuneLargeTextIndex(
                text: text,
                cancellationCheck: {
                    cancellationChecks += 1
                    if cancellationChecks == 4 {
                        throw SyntheticCancellation.requested
                    }
                }
            )
        ) { error in
            XCTAssertTrue(error is SyntheticCancellation)
        }
        XCTAssertEqual(cancellationChecks, 4)
    }

    func testLargeTextSearchCancelsCooperativelyBeforePublishingPartialMatches() {
        enum SyntheticCancellation: Error {
            case requested
        }

        let text = (0..<40_000)
            .map { "line-\($0) status=error" }
            .joined(separator: "\n")
        let index = RuneLargeTextIndex(text: text)
        var cancellationChecks = 0

        XCTAssertThrowsError(
            try index.search(
                query: "status=error",
                cancellationCheck: {
                    cancellationChecks += 1
                    if cancellationChecks == 12 {
                        throw SyntheticCancellation.requested
                    }
                }
            )
        ) { error in
            XCTAssertTrue(error is SyntheticCancellation)
        }
        XCTAssertEqual(cancellationChecks, 12)
    }

    func testTerminalTranscriptSearchFindsAllMatchesPastOldHighlightLimit() {
        let transcript = (0..<60_000)
            .map { index in
                index.isMultiple(of: 5)
                    ? "line=\(index) status=error"
                    : "line=\(index) status=ok"
            }
            .joined(separator: "\n")
        let index = TerminalTranscriptSearchIndex(
            text: transcript,
            query: "status=error",
            matchCase: false
        )

        XCTAssertEqual(index.ranges.count, 12_000)
        XCTAssertEqual(index.statusText(selectedIndex: 11_999), "12000 of 12000")
        XCTAssertEqual(index.matchLineNumber(selectedIndex: 11_999), 59_996)
    }

    func testTerminalTranscriptRenderModelTargetsBottomWhenSearchIsBlank() {
        let transcript = (0..<120)
            .map { "line=\($0) status=ok" }
            .joined(separator: "\n")
        let model = TerminalTranscriptRenderModel(
            text: transcript,
            query: "",
            matchCase: false,
            usesLargeTextSurface: true
        )

        XCTAssertEqual(model.textIndex?.lineCount, 120)
        XCTAssertEqual(model.scrollTargetLine(selectedIndex: 0), 120)
    }

    func testTerminalTranscriptRenderModelPreservesManualScrollWhenSearchIsBlank() {
        let transcript = (0..<120)
            .map { "line=\($0) status=ok" }
            .joined(separator: "\n")
        let model = TerminalTranscriptRenderModel(
            text: transcript,
            query: "",
            matchCase: false,
            usesLargeTextSurface: true
        )

        XCTAssertNil(model.scrollTargetLine(selectedIndex: 0, isPinnedToBottom: false))
    }

    func testTerminalTranscriptRenderModelTargetsSearchMatchWhenQueryIsPresent() {
        let transcript = """
        line=0 status=ok
        line=1 status=error
        line=2 status=ok
        line=3 status=error
        """
        let model = TerminalTranscriptRenderModel(
            text: transcript,
            query: "status=error",
            matchCase: false,
            usesLargeTextSurface: true
        )

        XCTAssertEqual(model.searchIndex.ranges.count, 2)
        XCTAssertEqual(model.scrollTargetLine(selectedIndex: 1, isPinnedToBottom: false), 4)
    }
}
