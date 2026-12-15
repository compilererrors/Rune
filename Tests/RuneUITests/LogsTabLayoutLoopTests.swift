import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A pod's Logs tab with a long log used to end the process while the window
/// laid out: AppKit raised "more Update Constraints in Window passes than
/// there are views" when the log text view resized itself inside `layout()`.
@MainActor
final class LogsTabLayoutLoopTests: XCTestCase {
    func testLogsTabWithALongLogLaysOutWithoutLooping() async throws {
        let defaults = UserDefaults.standard
        // A wide inspector, so the log's lines fit; the width otherwise comes
        // from whatever an earlier test left in the shared defaults.
        let pinned: [String: Any] = [
            RuneSettingsKeys.saveLastAppState: false,
            RuneSettingsKeys.layoutDetailWidth: 640.0
        ]
        let saved = pinned.keys.map { ($0, defaults.object(forKey: $0)) }
        for (key, value) in pinned {
            defaults.set(value, forKey: key)
        }
        defer {
            for (key, value) in saved {
                if let value {
                    defaults.set(value, forKey: key)
                } else {
                    defaults.removeObject(forKey: key)
                }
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

        for _ in 0..<20 {
            Self.spin(0.05)
            window.layoutIfNeeded()
            window.displayIfNeeded()
        }

        let logView = try XCTUnwrap(Self.textViews(in: window.contentView).first { $0.string.contains("request 1999") })
        let scrollView = try XCTUnwrap(logView.enclosingScrollView)
        XCTAssertGreaterThan(logView.frame.height, scrollView.contentSize.height, "the whole log is laid out below the visible part")
        XCTAssertLessThanOrEqual(logView.frame.width, scrollView.contentSize.width + 1, "lines that fit need no sideways scrolling")
    }

    private static func spin(_ seconds: TimeInterval) {
        RunLoop.main.run(until: Date().addingTimeInterval(seconds))
    }

    private static func textViews(in view: NSView?) -> [NSTextView] {
        guard let view else { return [] }
        return (view as? NSTextView).map { [$0] } ?? view.subviews.flatMap { textViews(in: $0) }
    }
}
