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
    override func setUp() async throws {
        try await super.setUp()
        // Reserve the scroller gutter before measuring the first frame,
        // matching the setting Rune applies before opening its windows.
        let defaults = VolatileTestDefaults(self)
        RuneScrollBars.showAlways()
        try await defaults.applyScrollerStyle(.legacy)
    }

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
        let log = try await Log(lines: 2_700, follows: true)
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

    /// Every frame that reaches the screen while a log is followed: no row is
    /// empty or shows another line's text, and the view never steps back.
    func testNoFrameOfAFollowedLogFlickersOrJumps() async throws {
        // The middle one becomes long, and changes view, on the way.
        for count in [Self.ordinary, 3_300, Self.long] {
            for batch in [1, 5, 40, 200] {
                let log = try await Log(lines: count, follows: true)
                defer { log.close() }
                try await log.waitUntil("opens at the newest line") { log.distanceFromEnd < 2 }
                try await log.settle()
                let frames = FrameWatch(log)
                for _ in 0..<12 {
                    log.append(batch)
                    try await log.settle(0.06)
                }
                try await log.settle()
                let report = frames.stop()
                XCTAssertGreaterThan(report.frames, 12)
                XCTAssertEqual(report.problems, [], "\(count) lines, \(batch) at a time")
            }
        }
    }

    /// Follow is turned on at the top of a log: the next frame that moves
    /// shows the end.
    func testNoFrameIsEmptyWhenFollowIsTurnedOnAndOff() async throws {
        for count in [Self.ordinary, Self.long] {
            let log = try await Log(lines: count)
            defer { log.close() }
            let frames = FrameWatch(log)
            for follows in [true, false, true] {
                log.model.follows = follows
                log.append(5)
                try await log.settle()
            }
            try await log.waitUntil("\(count): at the newest line") { log.distanceFromEnd < 2 }
            XCTAssertEqual(frames.stop().problems, [], "\(count) lines")
        }
    }

    /// The same while the log is scrolled: by steps of a wheel, and by leaps
    /// as with the scroll bar.
    func testNoFrameOfAScrolledLogFlickers() async throws {
        for count in [Self.ordinary, Self.long] {
            for step in [40.0, 160, 420, 3_000] as [CGFloat] {
                let log = try await Log(lines: count)
                defer { log.close() }
                let frames = FrameWatch(log, goesBack: true)
                for index in 1...30 {
                    log.scroll(to: min(step * CGFloat(index), log.offset + log.distanceFromEnd))
                    try await log.settle(0.016)
                }
                try await log.settle()
                XCTAssertEqual(frames.stop().problems, [], "\(count) lines, \(Int(step)) points at a time")
            }
        }
    }

    /// A long log gives rows that leave the view to the lines that come.
    /// Text marked in a row must not turn up on another line.
    func testMarkedTextInALongLogDoesNotMoveToAnotherLine() async throws {
        for follows in [true, false] {
            let log = try await Log(lines: Self.long, follows: follows)
            defer { log.close() }
            if follows { try await log.waitUntil("opens at the newest line") { log.distanceFromEnd < 2 } }
            let marked = try XCTUnwrap(log.markAWord(), "a word is marked")
            for step in 1...8 {
                if follows { log.append(20) } else { log.scroll(to: log.offset + 300) }
                try await log.settle()
                if let now = log.markedLine() {
                    XCTAssertEqual(now, marked, "follows \(follows), step \(step)")
                }
                XCTAssertEqual(log.staleRows(), [], "follows \(follows), step \(step): every row shows its own line")
            }
            XCTAssertNil(log.markedLine(), "the marked line is out of view")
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
        // Lines of different length: the text must not move with the longest.
        return (next..<(next + count)).map {
            "2026-01-01T10:00:00Z INFO request \($0) was handled by the synthetic service" + String(repeating: "!", count: $0 / 40 % 25)
        }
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
    /// Where the text starts, from the pane's leading edge.
    var leading: CGFloat { (scrollView?.documentView?.frame.minX ?? 0) - (scrollView?.contentView.bounds.minX ?? 0) }
    var height: CGFloat { scrollView?.contentView.bounds.height ?? -1 }
    var distanceFromEnd: CGFloat {
        guard let scrollView, let document = scrollView.documentView else { return .infinity }
        return document.frame.maxY - scrollView.contentView.bounds.maxY
    }

    private func fields(_ view: NSView?) -> [NSTextField] {
        guard let view else { return [] }
        return ((view as? NSTextField).map { [$0] } ?? []) + view.subviews.flatMap(fields)
    }

    private func line(_ text: String) -> Int? {
        text.range(of: "request ").flatMap { Int(text[$0.upperBound...].prefix { $0.isNumber }) }
    }

    /// Double-clicks in a line in the middle of the view; the line's number.
    func markAWord() -> Int? {
        guard let scrollView, let field = fields(scrollView.documentView).filter({ !$0.visibleRect.isEmpty && line($0.stringValue) != nil })
            .sorted(by: { $0.convert($0.bounds, to: nil).midY < $1.convert($1.bounds, to: nil).midY }).filter({ field in
                let point = field.convert(NSPoint(x: 190, y: field.bounds.midY), to: nil)
                return window.contentView?.superview?.hitTest(point)?.isDescendant(of: field) == true
            }).dropFirst(8).first else { return nil }
        let point = field.convert(NSPoint(x: 190, y: field.bounds.midY), to: nil)
        for clicks in 1...2 {
            func event(_ type: NSEvent.EventType) -> NSEvent {
                NSEvent.mouseEvent(
                    with: type, location: point, modifierFlags: [], timestamp: ProcessInfo.processInfo.systemUptime,
                    windowNumber: window.windowNumber, context: nil, eventNumber: 0, clickCount: clicks, pressure: 1
                )!
            }
            NSApp.postEvent(event(.leftMouseUp), atStart: false)
            window.sendEvent(event(.leftMouseDown))
        }
        return markedLine()
    }

    /// The line of the text that is marked now, if any is.
    func markedLine() -> Int? {
        guard let editor = window.firstResponder as? NSTextView, editor.selectedRange().length > 0 else { return nil }
        return line(editor.string)
    }

    /// What is wrong with the rows in view, if anything. The ordinary log is
    /// one text view, which draws whatever is in view itself.
    func problemOnScreen() -> String? {
        guard let scrollView, let document = scrollView.documentView, !(document is NSTextView) else { return nil }
        let view = scrollView.contentView.bounds
        let places = Set(fields(document).compactMap { field -> Int? in
            let middle = field.convert(field.bounds, to: document).midY
            guard middle > view.minY - 18, middle < view.maxY + 18, line(field.stringValue) != nil else { return nil }
            return Int((middle - 8) / 18)
        })
        let first = max(0, Int(ceil((view.minY - 8) / 18)))
        let last = min(lines.count, Int((view.maxY - 8) / 18)) - 1
        guard first <= last else { return nil }
        let empty = (first...last).filter { !places.contains($0) }
        if !empty.isEmpty { return "\(empty.count) of \(last - first + 1) rows are empty" }
        return staleRows().first
    }

    /// Rows whose text is not the line of their place.
    func staleRows() -> [String] {
        guard let document = scrollView?.documentView else { return [] }
        return fields(document).filter { !$0.visibleRect.isEmpty }.compactMap { field in
            let shown = (field.currentEditor()?.string).flatMap(line) ?? line(field.stringValue)
            let place = Int(((document.frame.height - 16) - 0 > 0 ? field.convert(field.bounds, to: document).midY - 8 : 0) / 18)
            guard let shown, shown != place else { return nil }
            return "line \(shown) at the place of \(place)"
        }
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

/// Looks at the log each time the main run loop is about to rest, after Core
/// Animation has sent the frame off.
@MainActor
private final class FrameWatch {
    private let log: Log
    private let goesBack: Bool
    private var observer: CFRunLoopObserver?
    private var frames = 0
    private var problems: [String] = []
    private var offset: CGFloat = -1
    private let leading: CGFloat

    init(_ log: Log, goesBack: Bool = false) {
        self.log = log
        self.goesBack = goesBack
        leading = log.leading
        let activities = CFRunLoopActivity.beforeWaiting.rawValue
        observer = CFRunLoopObserverCreateWithHandler(nil, activities, true, CFIndex.max) { [weak self] _, _ in
            MainActor.assumeIsolated { self?.look() }
        }
        CFRunLoopAddObserver(CFRunLoopGetMain(), observer, .commonModes)
    }

    func stop() -> (frames: Int, problems: [String]) {
        if let observer { CFRunLoopRemoveObserver(CFRunLoopGetMain(), observer, .commonModes) }
        return (frames, Array(problems.prefix(8)))
    }

    private func look() {
        frames += 1
        let now = log.offset
        if !goesBack, now < offset - 1 { problems.append("frame \(frames): stepped back from \(offset) to \(now)") }
        offset = now
        if abs(log.leading - leading) > 0.5 { problems.append("frame \(frames): moved sideways from \(leading) to \(log.leading)") }
        if let problem = log.problemOnScreen() { problems.append("frame \(frames) at \(Int(now)): \(problem)") }
    }
}
