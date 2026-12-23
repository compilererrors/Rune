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

    func testRestoredPodInspectorsReceiveLateContentDuringSplitResize() async throws {
        let defaults = VolatileTestDefaults(self)
        defaults.set(false, forKey: RuneSettingsKeys.saveLastAppState)
        try await defaults.setScrollBars("Always")
        for tab in [PodInspectorTab.yaml, .describe, .logs] {
            try await restoreInspector(tab)
        }
    }

    private func restoreInspector(_ tab: PodInspectorTab) async throws {
        let state = RuneAppState()
        let model = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        model.applyInitialLastAppState(.init(
            sectionID: RuneSection.workloads.rawValue, workloadKindID: KubeResourceKind.pod.rawValue,
            inspectorState: .init(podTabID: tab.rawValue)
        ))
        // No context or bootstrap. Deliver the response after the saved tab mounts.
        let pod = PodSummary(name: "sample-pod", namespace: "default", status: "Running")
        state.setNamespaces(["default"])
        state.selectedNamespace = "default"
        state.setPods([pod])
        state.selectedPod = pod
        model.isSidebarVisible = true
        model.isDetailPaneVisible = true
        let host = NSHostingController(rootView: RuneRootView(
            viewModel: model, onLayoutSnapshotChange: nil, debugDisableBootstrap: true,
            shellVariant: .appKitSplitView, initialDetailWidthOverride: 520
        ))
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1440, height: 820),
            styleMask: [.titled, .resizable], backing: .buffered, defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: 1440, height: 820))
        window.orderFront(nil)
        defer { RuneTestWindow.close(window) }
        func splitView(in root: NSView) -> NSSplitView? {
            if let split = root as? NSSplitView, split.isVertical, split.arrangedSubviews.count == 3 { return split }
            for child in root.subviews {
                if let split = splitView(in: child) { return split }
            }
            return nil
        }
        window.layoutIfNeeded()
        // Let the split controller finish its initial width restoration
        // (150 ms after the last hosted view update) before the first drag.
        try await Task.sleep(for: .milliseconds(500))
        let split = try XCTUnwrap(splitView(in: host.view))
        XCTAssertEqual(model.currentSavedWorkspaceInspectorState?.podTabID, tab.rawValue)
        // The split controller only treats divider changes as a user drag
        // while the primary button is down. Otherwise it restores the width.
        let originalButtonState = AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { true }
        defer { AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = originalButtonState }
        let long = (0..<240).map { "field\($0): " + String(repeating: "x", count: 132) }.joined(separator: "\n")
        var widths = Set<CGFloat>()
        for (index, width) in [600, 421, 420, 421, 600, 520].enumerated() {
            split.setPosition(split.bounds.width - split.dividerThickness - CGFloat(width), ofDividerAt: 1)
            let value = index.isMultiple(of: 2) ? long : "field: short"
            switch tab {
            case .yaml: state.setResourceYAML(value)
            case .describe: state.setResourceDescribe(value)
            case .logs: state.setPodLogs(value)
            default: return XCTFail("Unexpected inspector")
            }
            func document() -> NSTextView? {
                Self.textViews(in: split.arrangedSubviews.last).first {
                    $0.enclosingScrollView is ManifestTextScrollView && $0.string == value
                }
            }
            let deadline = ContinuousClock.now + .seconds(2)
            while document() == nil && .now < deadline {
                try await Task.sleep(for: .milliseconds(10))
            }
            let view = try XCTUnwrap(document(), "Restored \(tab) did not render response \(index)")
            let scroll = try XCTUnwrap(view.enclosingScrollView)
            window.layoutIfNeeded()
            window.displayIfNeeded()
            let frame = scroll.contentView.frame
            widths.insert(frame.width)
            XCTAssertGreaterThan(frame.height, 120)
            XCTAssertEqual(scroll.scrollerStyle, .legacy)
            if value == long {
                XCTAssertGreaterThan(view.frame.height, frame.height)
                try captureInspector(scroll, name: "restored-\(tab)-\(index)")
            }
            try await Task.sleep(for: .milliseconds(30))
            window.layoutIfNeeded()
            XCTAssertTrue(scroll.window === window)
            XCTAssertEqual(scroll.contentView.frame, frame, "Late layout after drawing \(tab)")
        }
        XCTAssertGreaterThan(widths.count, 1, "The divider must resize the \(tab) inspector")
    }

    /// A restored inspector can initially be empty. When the document arrives,
    /// AppKit must not change the clip size to make room for a scroll bar
    /// inside SwiftUI's constraint pass (the TestFlight crash).
    func testRestoredManifestViewportIsStableAcrossScrollerThresholds() async throws {
        for style in [AppKitManifestTextView.ContentStyle.yaml, .describe, .ansiLogs, .plainText] {
            try await checkViewport(style)
        }
    }

    private func checkViewport(_ style: AppKitManifestTextView.ContentStyle) async throws {
        func surface(_ text: String) -> AppKitManifestTextView {
            AppKitManifestTextView(
                text: .constant(text), isEditable: style == .yaml,
                contentStyle: style, showsLineNumbers: style == .yaml, followsEnd: style == .ansiLogs
            )
        }
        let host = NSHostingController(rootView: surface(""))
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 400, height: 260),
            styleMask: [.titled, .resizable], backing: .buffered, defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.orderFront(nil)
        defer { RuneTestWindow.close(window) }
        window.layoutIfNeeded()
        let view = try XCTUnwrap(Self.textViews(in: window.contentView).first)
        let scroll = try XCTUnwrap(view.enclosingScrollView as? ManifestTextScrollView)
        scroll.scrollerStyle = .legacy
        for width in [400, 321, 520] {
            window.setContentSize(NSSize(width: width, height: 260))
            window.layoutIfNeeded()
            try await Task.sleep(for: .milliseconds(20))
            let viewport = scroll.contentView.frame
            XCTAssertGreaterThan(viewport.width, 200)
            // Catch transient retiling even if the final frame looks stable.
            let clip = scroll.contentView
            let wasPosting = clip.postsFrameChangedNotifications
            clip.postsFrameChangedNotifications = true
            let observer = NotificationCenter.default.addObserver(
                forName: NSView.frameDidChangeNotification, object: clip, queue: nil
            ) { _ in
                MainActor.assumeIsolated {
                    XCTAssertEqual(clip.frame, viewport, "Clip changed while the outer pane was fixed")
                }
            }
            defer {
                NotificationCenter.default.removeObserver(observer)
                clip.postsFrameChangedNotifications = wasPosting
            }
            let wide = "field: " + String(repeating: "x", count: 160)
            let tall = String(repeating: "field: value\n", count: 80)
            let nearFit = try documentsNearScrollThreshold(in: view, viewport: viewport.size)
            for value in [tall, wide, tall + wide, "field: short", ""] + nearFit {
                host.rootView = surface(value)
                window.layoutIfNeeded()
                try await Task.sleep(for: .milliseconds(20))
                window.layoutIfNeeded()
                window.displayIfNeeded()
                XCTAssertTrue(scroll.window === window)
                XCTAssertEqual(view.string, value)
                XCTAssertEqual(scroll.contentView.frame, viewport, "\(style) changed the viewport for a fixed pane")
                if value.contains(wide) { XCTAssertGreaterThan(view.frame.width, viewport.width) }
                if value.contains(tall) { XCTAssertGreaterThan(view.frame.height, viewport.height) }
                if value == tall + wide {
                    try captureInspector(scroll, name: "\(style)-\(width)")
                    XCTAssertEqual(scroll.contentView.frame, viewport, "Drawing must not resize the clip")
                    if style == .ansiLogs {
                        XCTAssertEqual(scroll.contentView.bounds.maxY, view.frame.maxY, accuracy: 1)
                    }
                }
                if value.isEmpty {
                    XCTAssertLessThanOrEqual(view.frame.width, viewport.width + 1)
                    XCTAssertLessThanOrEqual(view.frame.height, viewport.height + 1)
                }
            }
        }
    }

    // At the last visible column or row, adding a single character can
    // trigger one legacy scroll bar and leave too little room for the other.
    private func documentsNearScrollThreshold(in view: NSTextView, viewport: NSSize) throws -> [String] {
        let font = view.font ?? NSFont.monospacedSystemFont(ofSize: 13, weight: .regular)
        let advance = ("M" as NSString).size(withAttributes: [.font: font]).width
        let lineHeight = try XCTUnwrap(view.layoutManager).defaultLineHeight(for: font)
        let columns = max(2, Int((viewport.width - view.textContainerInset.width * 2) / advance))
        let rows = max(2, Int((viewport.height - view.textContainerInset.height * 2) / lineHeight))
        let offsets = [(-1, -1), (0, 0), (1, 0), (0, 1), (1, 1), (0, 0), (-1, 1), (1, -1), (-1, -1)]
        return offsets.map { dx, dy in
            let line = String(repeating: "M", count: columns + dx)
            return Array(repeating: line, count: rows + dy).joined(separator: "\n")
        }
    }

    // Capture only the synthetic view. This works without screen recording
    // permission and cannot include a window from another process.
    private func captureInspector(_ scroll: NSScrollView, name: String) throws {
        let bounds = scroll.bounds
        let bitmap = try XCTUnwrap(scroll.bitmapImageRepForCachingDisplay(in: bounds))
        scroll.cacheDisplay(in: bounds, to: bitmap)
        XCTAssertGreaterThanOrEqual(bitmap.pixelsWide, Int(bounds.width))
        XCTAssertGreaterThanOrEqual(bitmap.pixelsHigh, Int(bounds.height))
        // Sample inside the visible text, away from the gutter, caret and
        // scroll bars. An allocated but blank bitmap must fail this test.
        let view = try XCTUnwrap(scroll.documentView as? NSTextView)
        let region = NSRect(
            x: view.visibleRect.minX + view.textContainerInset.width + 8,
            y: view.visibleRect.midY - 16, width: 72, height: 32
        )
        let rect = scroll.convert(region, from: view)
        guard bounds.contains(rect) else { return XCTFail("Text sample outside \(name): \(rect) in \(bounds)") }
        let scale = CGFloat(bitmap.pixelsWide) / bounds.width
        let top = scroll.isFlipped ? rect.minY : bounds.maxY - rect.maxY
        var lightest: CGFloat = 0
        var darkest: CGFloat = 1
        for y in 0..<32 {
            for x in 0..<72 {
                let color = try XCTUnwrap(bitmap.colorAt(
                    x: Int((rect.minX + CGFloat(x)) * scale), y: Int((top + CGFloat(y)) * scale)
                )?.usingColorSpace(.sRGB))
                let level = (color.redComponent + color.greenComponent + color.blueComponent) / 3
                lightest = max(lightest, level)
                darkest = min(darkest, level)
            }
        }
        XCTAssertGreaterThan(lightest - darkest, 0.1, "No visible text in \(name)")
        guard let directory = ProcessInfo.processInfo.environment["RUNE_UI_SCREENSHOT_DIR"],
              !directory.isEmpty else { return }
        let output = URL(fileURLWithPath: directory, isDirectory: true)
        try FileManager.default.createDirectory(at: output, withIntermediateDirectories: true)
        let data = try XCTUnwrap(bitmap.representation(using: .png, properties: [:]))
        try data.write(to: output.appendingPathComponent("manifest-\(name).png"), options: .atomic)
    }

    private static func spin(_ seconds: TimeInterval) {
        RunLoop.main.run(until: Date().addingTimeInterval(seconds))
    }

    private static func textViews(in view: NSView?) -> [NSTextView] {
        guard let view else { return [] }
        return (view as? NSTextView).map { [$0] } ?? view.subviews.flatMap { textViews(in: $0) }
    }
}
