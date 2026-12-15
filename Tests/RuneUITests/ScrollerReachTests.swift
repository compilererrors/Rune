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
