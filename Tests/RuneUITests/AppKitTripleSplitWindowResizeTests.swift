import AppKit
@testable import RuneUI
import SwiftUI
import XCTest

/// The saved sidebar and inspector widths are what the user dragged them
/// to. Resizing the window, or hiding a pane, must not rewrite them.
@MainActor
final class AppKitTripleSplitWindowResizeTests: XCTestCase {
    private final class Model: ObservableObject {
        @Published var sidebarWidth: CGFloat
        @Published var detailWidth: CGFloat
        @Published var sidebarVisible: Bool
        var reportedSidebarWidths: [CGFloat] = []
        var reportedDetailWidths: [CGFloat] = []

        init(sidebarWidth: CGFloat, detailWidth: CGFloat, sidebarVisible: Bool = true) {
            self.sidebarWidth = sidebarWidth
            self.detailWidth = detailWidth
            self.sidebarVisible = sidebarVisible
        }
    }

    /// Feeds reported widths back as the requested ones, as the root view
    /// does through its saved settings.
    private struct Host: View {
        @ObservedObject var model: Model

        var body: some View {
            AppKitTripleSplitView(
                sidebar: AnyView(Color.clear),
                content: AnyView(Color.clear),
                detail: AnyView(Color.clear),
                sidebarVisible: model.sidebarVisible,
                detailVisible: true,
                sidebarWidth: model.sidebarWidth,
                detailWidth: model.detailWidth,
                onSidebarWidthChange: { width in
                    model.reportedSidebarWidths.append(width)
                    model.sidebarWidth = width
                },
                onDetailWidthChange: { width in
                    model.reportedDetailWidths.append(width)
                    model.detailWidth = width
                }
            )
        }
    }

    private var originalMouseState: (() -> Bool)!

    override func setUp() async throws {
        originalMouseState = AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { false }
    }

    override func tearDown() async throws {
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = originalMouseState
    }

    func testBothDividerHandlesMatchTheNativeDragAreas() async throws {
        let model = Model(sidebarWidth: 280, detailWidth: 520)
        let (window, split) = try await mount(model, width: 1500)
        defer { RuneTestWindow.close(window) }
        let areas = split.trackingAreas.filter { $0.owner is RunePanelGrip }
        XCTAssertEqual(areas.count, 2)
        for area in areas {
            let grip = try XCTUnwrap(area.owner as? RunePanelGrip)
            XCTAssertTrue(grip.responds(to: #selector(NSResponder.mouseEntered(with:))))
            XCTAssertTrue(grip.responds(to: #selector(NSResponder.mouseExited(with:))))
        }
        for pane in split.arrangedSubviews.dropLast() {
            let center = pane.frame.maxX + split.dividerThickness / 2
            XCTAssertTrue(areas.contains {
                $0.rect.midX == center && $0.rect.width == RuneResizeGripMetrics.hitHeight && $0.rect.height == split.bounds.height
            })
        }
    }

    func testResizingTheWindowKeepsTheSavedWidths() async throws {
        let model = Model(sidebarWidth: 280, detailWidth: 520)
        let (window, split) = try await mount(model, width: 1500)
        defer { RuneTestWindow.close(window) }
        XCTAssertEqual(split.arrangedSubviews[0].frame.width, 280, accuracy: 1.5)
        XCTAssertEqual(split.arrangedSubviews[2].frame.width, 520, accuracy: 1.5)

        for width in [1200, 1350, 1100, 1500] as [CGFloat] {
            window.setContentSize(NSSize(width: width, height: 800))
            try await settle(window)
        }

        XCTAssertEqual(model.reportedSidebarWidths, [], "A window resize is not a divider drag.")
        XCTAssertEqual(model.reportedDetailWidths, [])
        XCTAssertEqual(model.sidebarWidth, 280)
        XCTAssertEqual(model.detailWidth, 520)
        XCTAssertEqual(split.arrangedSubviews[0].frame.width, 280, accuracy: 1.5)
        XCTAssertEqual(split.arrangedSubviews[2].frame.width, 520, accuracy: 1.5)
    }

    func testEveryWindowResizeStepKeepsSidePanesSteadyWhenThereIsRoom() async throws {
        let model = Model(sidebarWidth: 280, detailWidth: 520)
        let (window, split) = try await mount(model, width: 1500)
        defer { RuneTestWindow.close(window) }
        let panes = split.arrangedSubviews
        for step in 1...40 {
            let distance = CGFloat(min(step, 40 - step))
            window.setContentSize(NSSize(width: 1500 - distance * 10, height: 800 - distance * 4))
            window.contentView?.layoutSubtreeIfNeeded()
            XCTAssertEqual(panes[0].frame.width, 280, accuracy: 1.5)
            XCTAssertEqual(panes[2].frame.width, 520, accuracy: 1.5)
            XCTAssertEqual(panes[1].frame.width, split.bounds.width - 800 - 2 * split.dividerThickness, accuracy: 2)
            XCTAssertEqual(panes[1].frame.height, split.bounds.height, accuracy: 1)
        }
        try await settle(window)
        XCTAssertTrue(model.reportedSidebarWidths.isEmpty)
        XCTAssertTrue(model.reportedDetailWidths.isEmpty)
    }

    func testSidebarDragInASmallWindowDoesNotSaveTheClampedInspectorWidth() async throws {
        let model = Model(sidebarWidth: 280, detailWidth: 520)
        let (window, split) = try await mount(model, width: RuneWindowLayoutDefaults.minimumWidth)
        defer { RuneTestWindow.close(window) }
        XCTAssertLessThan(split.arrangedSubviews[2].frame.width, 520)
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { true }
        split.setPosition(250, ofDividerAt: 0)
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { false }
        try await settle(window)
        window.setContentSize(NSSize(width: 1500, height: 800))
        try await settle(window)
        XCTAssertEqual(model.sidebarWidth, 250, accuracy: 1.5)
        XCTAssertEqual(model.detailWidth, 520, accuracy: 1.5)
        XCTAssertEqual(split.arrangedSubviews[2].frame.width, 520, accuracy: 1.5)
    }

    func testDraggingADividerStillSavesItsWidth() async throws {
        let model = Model(sidebarWidth: 280, detailWidth: 520)
        let (window, split) = try await mount(model, width: 1500)
        defer { RuneTestWindow.close(window) }

        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { true }
        split.setPosition(340, ofDividerAt: 0)
        try await settle(window)
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { false }
        try await settle(window)

        XCTAssertEqual(model.sidebarWidth, 340, accuracy: 1.5)
        XCTAssertEqual(model.detailWidth, 520, accuracy: 1.5)
    }

    func testDraggingTheInspectorWhileTheSidebarIsHiddenKeepsTheSidebarWidth() async throws {
        let model = Model(sidebarWidth: 380, detailWidth: 520, sidebarVisible: false)
        let (window, split) = try await mount(model, width: 1500)
        defer { RuneTestWindow.close(window) }

        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { true }
        split.setPosition(split.bounds.width - split.dividerThickness - 600, ofDividerAt: 1)
        try await settle(window)
        AppKitTripleSplitView.Controller.isPrimaryMouseButtonDown = { false }
        try await settle(window)

        XCTAssertEqual(model.detailWidth, 600, accuracy: 1.5)
        XCTAssertEqual(model.sidebarWidth, 380, "A hidden pane has no width to save.")
    }

    func testTheInspectorMayUseTheSpaceAHiddenSidebarFrees() async throws {
        let model = Model(sidebarWidth: 380, detailWidth: 600, sidebarVisible: false)
        let (window, split) = try await mount(model, width: 1100)
        defer { RuneTestWindow.close(window) }

        XCTAssertEqual(split.arrangedSubviews[2].frame.width, 600, accuracy: 1.5)
    }

    private func mount(_ model: Model, width: CGFloat) async throws -> (NSWindow, NSSplitView) {
        let host = NSHostingController(rootView: Host(model: model))
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: width, height: 800),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: width, height: 800))
        window.makeKeyAndOrderFront(nil)
        try await settle(window)
        let split = try XCTUnwrap(firstSplitView(in: host.view))
        return (window, split)
    }

    private func settle(_ window: NSWindow) async throws {
        for _ in 0..<6 {
            window.contentView?.layoutSubtreeIfNeeded()
            try await Task.sleep(nanoseconds: 60_000_000)
        }
        window.contentView?.layoutSubtreeIfNeeded()
    }

    private func firstSplitView(in view: NSView) -> NSSplitView? {
        if let split = view as? NSSplitView, split.arrangedSubviews.count == 3 { return split }
        for subview in view.subviews {
            if let split = firstSplitView(in: subview) { return split }
        }
        return nil
    }
}
