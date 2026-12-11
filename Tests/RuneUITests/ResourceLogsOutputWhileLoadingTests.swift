import AppKit
@testable import RuneUI
import SwiftUI
import XCTest

/// Following a log reloads it every few seconds. The lines on screen must
/// stay while the next ones are fetched, and when a read fails.
@MainActor
final class ResourceLogsOutputWhileLoadingTests: XCTestCase {
    func testLoadedLinesStayOnScreenWhileMoreAreLoading() throws {
        for (isLoadingLogs, isLoadingResources) in [(true, false), (false, true), (true, true)] {
            let host = mount(isLoadingLogs: isLoadingLogs, isLoadingResources: isLoadingResources, logText: "synthetic log line")

            XCTAssertTrue(
                showsLogDocument(in: host, containing: "synthetic log line"),
                "logs loading \(isLoadingLogs), resources loading \(isLoadingResources)"
            )
        }
    }

    func testTheFirstLoadShowsNoDocument() throws {
        let host = mount(isLoadingLogs: true, isLoadingResources: false, logText: "")

        XCTAssertFalse(showsLogDocument(in: host, containing: ""))
    }

    func testAnErrorTakesTheSurfaceOnlyWhenThereAreNoLines() throws {
        let host = mount(
            isLoadingLogs: false,
            isLoadingResources: false,
            logText: "  \n",
            errorMessage: "HTTP 403: pods \"sample\" is forbidden"
        )

        XCTAssertFalse(showsLogDocument(in: host, containing: ""))
        XCTAssertEqual(
            ResourceLogsOutputPresentation.resolve(hasLines: false, isLoading: false, errorMessage: "HTTP 403"),
            .error("HTTP 403")
        )
    }

    func testAFailedReadLeavesTheLinesOnScreenWithTheErrorAboveThem() throws {
        for isLoading in [false, true] {
            let host = mount(
                isLoadingLogs: isLoading,
                isLoadingResources: false,
                logText: "synthetic log line",
                errorMessage: "HTTP 403: pods \"sample\" is forbidden"
            )

            XCTAssertTrue(showsLogDocument(in: host, containing: "synthetic log line"), "loading \(isLoading)")
            XCTAssertEqual(
                ResourceLogsOutputPresentation.resolve(hasLines: true, isLoading: isLoading, errorMessage: "HTTP 403"),
                .document(error: "HTTP 403")
            )
        }
    }

    func testWhatTheSurfaceShowsWithoutLinesOrErrors() {
        XCTAssertEqual(ResourceLogsOutputPresentation.resolve(hasLines: false, isLoading: true, errorMessage: nil), .loading)
        XCTAssertEqual(ResourceLogsOutputPresentation.resolve(hasLines: false, isLoading: true, errorMessage: "HTTP 500"), .loading)
        XCTAssertEqual(ResourceLogsOutputPresentation.resolve(hasLines: false, isLoading: false, errorMessage: nil), .empty)
        XCTAssertEqual(ResourceLogsOutputPresentation.resolve(hasLines: true, isLoading: false, errorMessage: nil), .document(error: nil))
    }

    private func mount(
        isLoadingLogs: Bool,
        isLoadingResources: Bool,
        logText: String,
        errorMessage: String? = nil
    ) -> NSView {
        let host = NSHostingView(
            rootView: ResourceLogsOutputSurface(
                isLoadingLogs: isLoadingLogs,
                isLoadingResources: isLoadingResources,
                errorMessage: errorMessage,
                logText: logText,
                renderSearchResult: nil,
                navigationSearchResult: nil,
                selectedSearchMatchIndex: 0,
                searchNavigationSequence: 0,
                emptyTitle: "No log output",
                emptyMessage: "Nothing yet.",
                noMatchesMessage: "No matches.",
                readOnlyResetID: "loading-test",
                onReload: {},
                presentationStyle: .regular
            )
            .frame(width: 520, height: 360)
            .runeAppearanceTheme(RuneAppearanceTheme.native.resolvedTheme)
        )
        host.frame = NSRect(x: 0, y: 0, width: 520, height: 360)
        host.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.1))
        host.layoutSubtreeIfNeeded()
        return host
    }

    private func showsLogDocument(in view: NSView, containing text: String) -> Bool {
        if let textView = view as? NSTextView, text.isEmpty || textView.string.contains(text) {
            return true
        }
        return view.subviews.contains { showsLogDocument(in: $0, containing: text) }
    }
}
