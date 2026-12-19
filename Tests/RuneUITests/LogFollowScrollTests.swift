import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// Follow once added lines below the edge of the view and left it where it
/// was. A followed log stays at its newest line until someone scrolls away.
/// A long log is drawn by another view than an ordinary one, and both do it.
@MainActor
final class LogFollowScrollTests: XCTestCase {
    private static let ordinary = 300
    private static let long = 5_000

    func testFollowGoesToTheNewestLineAndStaysThere() async throws {
        for count in [Self.ordinary, Self.long] {
            let log = try await Log(lines: count)
            defer { log.close() }
            XCTAssertLessThan(log.offset, 1, "a log that is not followed opens at its top")

            log.model.follows = true
            try await log.waitUntil("\(count): Follow shows the newest line") { log.distanceFromEnd < 2 }
            for _ in 0..<4 {
                let before = log.offset
                log.append(5)
                try await log.waitUntil("\(count): the view moved with the new lines") {
                    log.offset > before + 40 && log.distanceFromEnd < 2
                }
            }
        }
    }

    func testScrollingAwayStopsAndScrollingBackGoesOn() async throws {
        for count in [Self.ordinary, Self.long] {
            let log = try await Log(lines: count, follows: true)
            defer { log.close() }
            try await log.waitUntil("\(count): opens at the newest line") { log.distanceFromEnd < 2 }

            log.scroll(to: log.offset - 900)
            try await log.settle()
            let reading = log.offset
            for _ in 0..<3 {
                log.append(5)
                try await log.settle()
                XCTAssertEqual(log.offset, reading, accuracy: 1, "\(count): the lines being read stay")
            }

            log.scroll(to: log.offset + log.distanceFromEnd)
            try await log.settle()
            log.append(5)
            try await log.waitUntil("\(count): followed again") { log.offset > reading + 900 && log.distanceFromEnd < 2 }

            log.model.follows = false
            try await log.settle()
            let stopped = log.offset
            log.append(5)
            try await log.settle()
            XCTAssertEqual(log.offset, stopped, accuracy: 1, "\(count): nothing moves once Follow is off")
        }
    }

    /// The case of a pod that just started.
    func testALogThatOutgrowsTheViewKeepsItsEndInView() async throws {
        let log = try await Log(lines: 3, follows: true)
        defer { log.close() }
        for _ in 0..<12 { log.append(6); try await log.settle(0.05) }
        try await log.waitUntil("the newest line is in view") { log.offset > 100 && log.distanceFromEnd < 2 }
    }

    /// A deployment's log is read again whole: the oldest lines fall out.
    func testAReplacedWindowKeepsTheEndOrTheReadersPlace() async throws {
        let log = try await Log(lines: Self.ordinary, follows: true)
        defer { log.close() }
        try await log.waitUntil("opens at the newest line") { log.distanceFromEnd < 2 }
        log.dropOldest(20, adding: 20)
        try await log.settle()
        XCTAssertLessThan(log.distanceFromEnd, 2)

        for follows in [false, true] {
            log.model.follows = follows
            try await log.settle()
            log.scroll(to: 800)
            try await log.settle()
            log.dropOldest(20, adding: 20)
            try await log.settle()
            // A new layout may move it by a few lines, followed or not.
            XCTAssertEqual(log.offset, 800, accuracy: 100)
        }
    }

    func testAFollowedLogStaysAtItsEndWhenItBecomesLongAndWhenThePaneResizes() async throws {
        let log = try await Log(lines: 2_900, follows: true)
        defer { log.close() }
        XCTAssertLessThan(log.model.text.utf8.count, ResourceLogsDeferredRenderingPolicy.deferredOutputThreshold)
        try await log.waitUntil("opens at the newest line") { log.distanceFromEnd < 2 }
        log.window.setContentSize(NSSize(width: 900, height: 360))
        try await log.waitUntil("a lower pane shows the newest line") { log.distanceFromEnd < 2 && log.height < 380 }

        log.append(500)
        XCTAssertGreaterThan(log.model.text.utf8.count, ResourceLogsDeferredRenderingPolicy.deferredOutputThreshold)
        try await log.waitUntil("the view for long logs opens at the newest line") { log.offset > 1_000 && log.distanceFromEnd < 2 }
        log.window.setContentSize(NSSize(width: 900, height: 300))
        try await log.waitUntil("and stays there in a lower pane") { log.distanceFromEnd < 2 && log.height < 320 }
    }

    func testAJumpToASearchMatchIsNotUndoneByNewLines() async throws {
        for count in [Self.ordinary, Self.long] {
            let log = try await Log(lines: count, follows: true)
            defer { log.close() }
            try await log.waitUntil("\(count): opens at the newest line") { log.distanceFromEnd < 2 }
            log.model.query = "request 40 "
            log.model.navigation += 1
            log.append(2)
            try await log.waitUntil("\(count): the match is in view") { log.offset < 900 }
            for _ in 0..<3 { log.append(2); try await log.settle(0.1) }
            XCTAssertLessThan(log.offset, 900, "\(count): new lines leave the match in view")
        }
    }
}

@MainActor
private final class Model: ObservableObject {
    @Published var text = ""
    @Published var follows = false
    @Published var query = ""
    @Published var navigation = 0
}

private struct Host: View {
    @ObservedObject var model: Model
    var body: some View {
        let result = ResourceLogSearchResult.makeForInspector(text: model.text, query: model.query)
        ResourceLogsOutputSurface(
            isLoadingLogs: false, isLoadingResources: false, errorMessage: nil, logText: model.text,
            renderSearchResult: result, navigationSearchResult: result, selectedSearchMatchIndex: 0,
            searchNavigationSequence: model.navigation, emptyTitle: "", emptyMessage: "", noMatchesMessage: "",
            readOnlyResetID: "follow", onReload: {}, presentationStyle: .regular, followsEnd: model.follows
        )
    }
}

@MainActor
private final class Log {
    let model = Model()
    let window: NSWindow
    private var next = 0
    private var lines: [String] = []

    init(lines count: Int, follows: Bool = false) async throws {
        window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 900, height: 500), styleMask: [.titled, .resizable], backing: .buffered, defer: false)
        window.isReleasedWhenClosed = false
        append(count)
        model.follows = follows
        let host = NSHostingController(rootView: Host(model: model))
        host.sizingOptions = []
        window.contentViewController = host
        window.setContentSize(NSSize(width: 900, height: 500))
        window.makeKeyAndOrderFront(nil)
        try await waitUntil("the log is on screen") { self.scrollView.map { ($0.documentView?.frame.height ?? 0) > 10 } ?? false }
        try await settle()
    }

    func close() { RuneTestWindow.close(window) }

    private func make(_ count: Int) -> [String] {
        defer { next += count }
        return (next..<(next + count)).map { "2026-01-01T10:00:00Z INFO request \($0) was handled by the synthetic service" }
    }

    func append(_ count: Int) {
        lines += make(count)
        model.text = lines.joined(separator: "\n")
    }

    func dropOldest(_ dropped: Int, adding added: Int) {
        lines = Array(lines.dropFirst(dropped)) + make(added)
        model.text = lines.joined(separator: "\n")
    }

    private var scrollView: NSScrollView? {
        func find(_ view: NSView?) -> NSScrollView? {
            guard let view else { return nil }
            if let found = view as? NSScrollView { return found }
            return view.subviews.lazy.compactMap { find($0) }.first
        }
        return find(window.contentView)
    }

    var offset: CGFloat { scrollView?.contentView.bounds.minY ?? -1 }
    var height: CGFloat { scrollView?.contentView.bounds.height ?? -1 }
    var distanceFromEnd: CGFloat {
        guard let scrollView, let document = scrollView.documentView else { return .infinity }
        return document.frame.maxY - scrollView.contentView.bounds.maxY
    }

    func scroll(to offset: CGFloat) {
        guard let scrollView else { return }
        scrollView.contentView.scroll(to: NSPoint(x: 0, y: offset))
        scrollView.reflectScrolledClipView(scrollView.contentView)
    }

    func settle(_ seconds: Double = 0.25) async throws {
        try await Task.sleep(nanoseconds: UInt64(seconds * 1e9))
        window.contentView?.layoutSubtreeIfNeeded()
    }

    func waitUntil(_ what: String, _ condition: () -> Bool) async throws {
        let deadline = Date().addingTimeInterval(5)
        while !condition() {
            guard Date() < deadline else {
                return XCTFail("\(what): offset \(offset), \(distanceFromEnd) from the end, height \(height)")
            }
            try await settle(0.02)
        }
    }
}
