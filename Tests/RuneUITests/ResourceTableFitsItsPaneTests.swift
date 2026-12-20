import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A list fills its pane and scrolls sideways only when the columns' minimum
/// widths don't fit. Widths saved in a wider window give way instead of
/// pushing the metrics out of view, and stay saved for a wider pane.
@MainActor
final class ResourceTableFitsItsPaneTests: XCTestCase {
    private static let widthKeyPrefix = "rune.settings.layout.resourceColumnWidths.pods."
    private static let hiddenKey = "rune.settings.layout.hiddenColumns.pods"
    private static let columnIDs = ["name", "status", "restarts", "age", "cpu", "memory"]
    private var keys: [String] { Self.columnIDs.map { Self.widthKeyPrefix + $0 } + [Self.hiddenKey] }
    private var saved: [String: Any] = [:]

    override func setUp() async throws {
        for key in keys {
            saved[key] = UserDefaults.standard.persistedTestValue(forKey: key)
            UserDefaults.standard.removeObject(forKey: key)
        }
        discardResourceColumnWidthStateForTesting(storageKeys: keys)
    }

    override func tearDown() async throws {
        discardResourceColumnWidthStateForTesting(storageKeys: keys)
        for key in keys {
            if let value = saved[key] {
                UserDefaults.standard.set(value, forKey: key)
            } else {
                UserDefaults.standard.removeObject(forKey: key)
            }
        }
    }

    func testAListThatFitsHasNoSidewaysScroll() throws {
        for width in [960.0, 1_400.0] {
            let (host, tableView, scrollView) = try mount(width: width, nameColumnWidth: 220)
            _ = host
            XCTAssertEqual(tableView.frame.width, scrollView.contentView.bounds.width, accuracy: 0.5, "table width at \(width)pt")
            XCTAssertFalse(scrollView.horizontalOverflowStateForTesting.hasOverflow, "sideways scroll at \(width)pt")
        }
    }

    func testWidthsSavedInAWiderWindowGiveWayInsteadOfScrolling() throws {
        UserDefaults.standard.set(160.0, forKey: Self.widthKeyPrefix + "cpu")
        discardResourceColumnWidthStateForTesting(storageKeys: keys)

        for width in [960.0, 760.0, 720.0] {
            let (host, tableView, scrollView) = try mount(width: width, nameColumnWidth: 600)
            _ = host
            let visible = scrollView.contentView.bounds.width
            XCTAssertLessThanOrEqual(tableView.frame.width, visible + 0.5, "the list scrolls sideways at \(width)pt")
            XCTAssertFalse(scrollView.horizontalOverflowStateForTesting.hasOverflow, "sideways scroll at \(width)pt")
            for index in tableView.tableColumns.indices where !tableView.tableColumns[index].isHidden {
                XCTAssertLessThanOrEqual(
                    tableView.rect(ofColumn: index).maxX, visible + 0.5,
                    "\(tableView.tableColumns[index].identifier.rawValue) is out of view at \(width)pt"
                )
            }
        }
        XCTAssertEqual(UserDefaults.standard.persistedTestValue(forKey: Self.widthKeyPrefix + "cpu") as? Double, 160)

        let (host, tableView, _) = try mount(width: 1_600, nameColumnWidth: 600)
        _ = host
        let name = try XCTUnwrap(tableView.tableColumns.first { $0.identifier.rawValue == "name" })
        let cpu = try XCTUnwrap(tableView.tableColumns.first { $0.identifier.rawValue == "cpu" })
        XCTAssertGreaterThanOrEqual(name.width, 599.5, "a wide pane shows the saved name width again")
        XCTAssertEqual(cpu.width, 160, accuracy: 0.5, "a wide pane shows the saved CPU width again")
    }

    func testAnUpdateKeepsTheFittedWidths() throws {
        UserDefaults.standard.set(160.0, forKey: Self.widthKeyPrefix + "cpu")
        discardResourceColumnWidthStateForTesting(storageKeys: keys)
        let (host, tableView, _) = try mount(width: 760, nameColumnWidth: 600)
        let coordinator = try XCTUnwrap(tableView.delegate as? AppKitPodTableView.Coordinator)
        let before = tableView.tableColumns.map(\.width)
        var resizes = 0
        let observer = NotificationCenter.default.addObserver(
            forName: NSTableView.columnDidResizeNotification, object: tableView, queue: nil
        ) { _ in resizes += 1 }
        defer { NotificationCenter.default.removeObserver(observer) }

        coordinator.apply(parent: coordinator.parent)
        pump(host)

        XCTAssertEqual(tableView.tableColumns.map(\.width), before)
        XCTAssertEqual(resizes, 0, "an update that changes nothing set a column width")
    }

    private func mount(width: CGFloat, nameColumnWidth: CGFloat) throws -> (NSView, NSTableView, RuneAppKitResourceListScrollView) {
        let pods = (0..<8).map { index in
            PodSummary(
                name: "sample-workload-7c9db8f6d5-\(index)x2qz", namespace: "default", status: "Running",
                ageDescription: "7d", cpuUsage: "\(index * 40)m", memoryUsage: "\(200 + index * 60)Mi"
            )
        }
        let host = NSHostingView(
            rootView: AppKitPodTableView(
                pods: pods,
                selectedPodID: nil,
                selectedPodIDs: [],
                sortColumn: .name,
                sortAscending: true,
                nameColumnWidth: nameColumnWidth,
                canApplyClusterMutations: false,
                isFavorite: { _ in false },
                onSelectPod: { _ in },
                onToggleBulkSelection: { _ in },
                onToggleSort: { _ in },
                onNameColumnWidthChanged: { _ in },
                onToggleFavorite: { _ in },
                onOpenLogs: { _ in },
                onOpenExec: { _ in },
                onOpenDescribe: { _ in },
                onOpenYAML: { _ in },
                onDelete: { _ in }
            )
            .frame(width: width, height: 400)
        )
        host.frame = NSRect(x: 0, y: 0, width: width, height: 400)
        pump(host)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        let scrollView = try XCTUnwrap(tableView.enclosingScrollView as? RuneAppKitResourceListScrollView)
        return (host, tableView, scrollView)
    }

    private func pump(_ view: NSView) {
        for _ in 0..<3 {
            view.layoutSubtreeIfNeeded()
            RunLoop.main.run(until: Date().addingTimeInterval(0.1))
        }
    }

    private func firstTableView(in view: NSView) -> NSTableView? {
        if let table = view as? NSTableView { return table }
        for subview in view.subviews {
            if let table = firstTableView(in: subview) { return table }
        }
        return nil
    }
}
