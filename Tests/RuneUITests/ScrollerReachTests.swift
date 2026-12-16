import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// Overlay scrollers fade out after scrolling. In the log view the pointer
/// over the faded scroller then became the text cursor and a drag selected
/// text instead of moving the knob. The scroller strip must stay the
/// scroller's in every scroll view Rune builds itself.
@MainActor
final class ScrollerReachTests: XCTestCase {
    func testFadedOverlayScrollersStillTakeTheClickInLogsAndLists() async throws {
        try await Self.withAppStateSavingOff { try await checkFadedOverlayScrollers() }
    }

    private func checkFadedOverlayScrollers() async throws {
        let window = Self.makeLogWindow()
        defer { RuneTestWindow.close(window) }

        for _ in 0..<100 where Self.views(NSTextView.self, in: window.contentView).allSatisfy({ $0.string.count < 1_000 }) {
            Self.settle(window)
        }

        let logView = try XCTUnwrap(Self.views(NSTextView.self, in: window.contentView).first { $0.string.contains("request 1999") })
        let logScrollView = try XCTUnwrap(logView.enclosingScrollView as? RuneScrollView, "the log view scrolls in a RuneScrollView")
        let listScrollView = try XCTUnwrap(Self.views(RuneAppKitResourceListScrollView.self, in: window.contentView).first)

        for scrollView in [logScrollView, listScrollView] as [NSScrollView] {
            scrollView.scrollerStyle = .overlay
        }
        Self.settle(window)

        for scrollView in [logScrollView, listScrollView] as [RuneScrollView] {
            let name = String(describing: type(of: scrollView))
            let scroller = try XCTUnwrap(scrollView.verticalScroller, name)
            XCTAssertTrue(scrollView.reachableScrollers.contains(scroller), "\(name): a scrollable document has a reachable scroller")
            for fraction in [0.1, 0.5, 0.9] {
                let point = scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.height * fraction), to: nil)
                let hit = window.contentView?.superview?.hitTest(point)
                XCTAssertTrue(
                    hit === scroller || hit?.isDescendant(of: scroller) == true,
                    "\(name): a click on the faded scroller at \(fraction) reached \(hit.map { String(describing: type(of: $0)) } ?? "nothing")"
                )
            }
            let strips = scrollView.reachableScrollerStrips(in: scrollView)
            XCTAssertEqual(strips.first, scroller.frame, "\(name): the strip is the scroller's own frame")
        }

        // Dragging the faded log scroller scrolls the log and selects nothing.
        do {
            let scroller = try XCTUnwrap(logScrollView.verticalScroller)
            let before = logScrollView.contentView.bounds.origin.y
            let selectionBefore = logView.selectedRange()
            let start = scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.height * 0.05), to: nil)
            let end = scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.height * 0.6), to: nil)
            func mouse(_ type: NSEvent.EventType, _ p: NSPoint) -> NSEvent {
                NSEvent.mouseEvent(with: type, location: p, modifierFlags: [], timestamp: ProcessInfo.processInfo.systemUptime, windowNumber: window.windowNumber, context: nil, eventNumber: 0, clickCount: 1, pressure: type == .leftMouseUp ? 0 : 1)!
            }
            NSApp.postEvent(mouse(.leftMouseDragged, end), atStart: false)
            NSApp.postEvent(mouse(.leftMouseUp, end), atStart: false)
            window.sendEvent(mouse(.leftMouseDown, start))
            Self.settle(window)
            XCTAssertGreaterThan(logScrollView.contentView.bounds.origin.y, before + 1_000, "the drag moved the log")
            XCTAssertEqual(logView.selectedRange(), selectionBefore, "the drag selected no text")
        }

        // Text away from the scroller is still the text view's.
        let center = logScrollView.convert(NSPoint(x: logScrollView.bounds.midX, y: logScrollView.bounds.midY), to: nil)
        XCTAssertTrue(window.contentView?.superview?.hitTest(center) === logView)
    }

    func testNothingToScrollLeavesTheStripToTheContent() {
        let scrollView = RuneScrollView(frame: NSRect(x: 0, y: 0, width: 300, height: 200))
        scrollView.hasVerticalScroller = true
        scrollView.autohidesScrollers = true
        scrollView.scrollerStyle = .overlay
        scrollView.documentView = NSView(frame: NSRect(x: 0, y: 0, width: 300, height: 100))
        scrollView.tile()
        XCTAssertTrue(scrollView.reachableScrollers.isEmpty, "a document that fits needs no scroller strip")
    }

    /// Scrolling a long log stays one cheap step at a time with the scroller
    /// strips tracked: the tracking areas are never rebuilt while the content
    /// scrolls, and deciding whether a click belongs to the scroller is
    /// instant.
    func testScrollingALogKeepsScrollerTrackingStillKPI() async throws {
        try await Self.withAppStateSavingOff {
            let window = Self.makeLogWindow()
            defer { RuneTestWindow.close(window) }
            for _ in 0..<100 where Self.views(NSTextView.self, in: window.contentView).allSatisfy({ $0.string.count < 1_000 }) {
                Self.settle(window)
            }
            let logView = try XCTUnwrap(Self.views(NSTextView.self, in: window.contentView).first { $0.string.contains("request 1999") })
            let scrollView = try XCTUnwrap(logView.enclosingScrollView as? RuneScrollView)
            scrollView.scrollerStyle = .overlay
            Self.settle(window)
            let rebuildsBefore = scrollView.scrollerStripRebuildCountForTesting

            let steps = 240
            var samples: [Double] = []
            samples.reserveCapacity(steps)
            let clip = scrollView.contentView
            let maxY = max(0, (scrollView.documentView?.frame.height ?? 0) - clip.bounds.height)
            for step in 0..<steps {
                let started = ContinuousClock.now
                let y = min(maxY, CGFloat(step) * 42)
                clip.scroll(to: NSPoint(x: 0, y: y))
                scrollView.reflectScrolledClipView(clip)
                window.displayIfNeeded()
                samples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
            }
            RuneBenchmarkRecord.emit("scroller_reach_log_scroll_step", samplesSeconds: samples)
            XCTAssertEqual(scrollView.scrollerStripRebuildCountForTesting, rebuildsBefore, "scrolling never rebuilds the scroller tracking")

            let sorted = samples.sorted()
            let p95 = sorted[Int(Double(sorted.count - 1) * 0.95)]
            XCTAssertLessThan(p95 * 1000, 16.7, "KPI: a scroll step of a long log fits in a frame (p95 \(p95 * 1000) ms)")

            let scroller = try XCTUnwrap(scrollView.verticalScroller)
            let overScroller = scrollView.superview!.convert(scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.midY), to: scrollView), from: scrollView)
            let overText = scrollView.superview!.convert(NSPoint(x: scrollView.bounds.midX, y: scrollView.bounds.midY), from: scrollView)
            var hitSamples: [Double] = []
            for _ in 0..<20 {
                let started = ContinuousClock.now
                for index in 0..<1_000 {
                    _ = scrollView.hitTest(index.isMultiple(of: 2) ? overScroller : overText)
                }
                hitSamples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
            }
            RuneBenchmarkRecord.emit("scroller_reach_hit_test", samplesSeconds: hitSamples, iterations: 1_000)
            let hitMedian = hitSamples.sorted()[hitSamples.count / 2]
            XCTAssertLessThan(hitMedian * 1000, 10, "KPI: 1,000 clicks are routed to the scroller or the text in under 10 ms (median \(hitMedian * 1000) ms)")
        }
    }

    /// The real root view with a pod's long log in the inspector.
    private static func makeLogWindow() -> NSWindow {
        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .workloads
        let pods = (0..<50).map {
            PodSummary(name: "sample-api-\($0)-7c9db", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        }
        state.setPods(pods)
        state.selectedPod = pods[0]
        state.setPodLogs((0..<2_000).map { "2026-01-01T10:00:00Z level=info message=\"request \($0)\"" }.joined(separator: "\n"))
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        viewModel.isSidebarVisible = true
        viewModel.isDetailPaneVisible = true

        let host = NSHostingController(rootView: RuneRootView(
            viewModel: viewModel,
            onLayoutSnapshotChange: nil,
            debugDisableBootstrap: true,
            debugDisableLayoutPersistence: true,
            initialPodInspectorTab: .logs
        ))
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1500, height: 900),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.isReleasedWhenClosed = false
        host.sizingOptions = []
        window.contentViewController = host
        window.setContentSize(NSSize(width: 1500, height: 900))
        window.makeKeyAndOrderFront(nil)
        return window
    }

    private static func withAppStateSavingOff<T>(_ body: () async throws -> T) async rethrows -> T {
        let defaults = UserDefaults.standard
        let savedAppState = defaults.object(forKey: RuneSettingsKeys.saveLastAppState)
        defaults.set(false, forKey: RuneSettingsKeys.saveLastAppState)
        defer {
            if let savedAppState {
                defaults.set(savedAppState, forKey: RuneSettingsKeys.saveLastAppState)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.saveLastAppState)
            }
        }
        return try await body()
    }

    private static func settle(_ window: NSWindow) {
        RunLoop.main.run(until: Date().addingTimeInterval(0.05))
        window.layoutIfNeeded()
        window.displayIfNeeded()
    }

    private static func views<T: NSView>(_ type: T.Type, in view: NSView?) -> [T] {
        guard let view else { return [] }
        return ((view as? T).map { [$0] } ?? []) + view.subviews.flatMap { views(type, in: $0) }
    }
}
