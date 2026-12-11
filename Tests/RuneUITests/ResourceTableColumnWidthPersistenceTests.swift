import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A stored column width means the user chose it, and that column then
/// stops adapting to the window. Only a drag in the header may store one:
/// AppKit also resizes columns itself, for example when it aligns
/// fractional widths as the table moves to a Retina display.
@MainActor
final class ResourceTableColumnWidthPersistenceTests: XCTestCase {
    private let statusKey = "rune.settings.layout.resourceColumnWidths.pods.status"
    private var savedStatusWidth: Any?

    override func setUp() async throws {
        savedStatusWidth = UserDefaults.standard.persistedTestValue(forKey: statusKey)
        UserDefaults.standard.removeObject(forKey: statusKey)
        discardResourceColumnWidthStateForTesting(storageKeys: [statusKey])
    }

    override func tearDown() async throws {
        discardResourceColumnWidthStateForTesting(storageKeys: [statusKey])
        if let savedStatusWidth {
            UserDefaults.standard.set(savedStatusWidth, forKey: statusKey)
        } else {
            UserDefaults.standard.removeObject(forKey: statusKey)
        }
    }

    func testAppKitsOwnColumnResizeIsNotSavedAsTheUsersWidth() throws {
        let host = mount()
        let tableView = try XCTUnwrap(firstTableView(in: host))
        let column = try XCTUnwrap(statusColumn(in: tableView))

        // What AppKit sends its delegate after resizing a column itself.
        tableView.delegate?.tableViewColumnDidResize?(Notification(
            name: NSTableView.columnDidResizeNotification,
            object: tableView,
            userInfo: ["NSTableColumn": column, "NSOldWidth": column.width - 0.5]
        ))
        pump(host)

        XCTAssertNil(UserDefaults.standard.persistedTestValue(forKey: statusKey))
    }

    func testAHeaderDragStillSavesTheWidth() throws {
        let host = mount()
        let tableView = try XCTUnwrap(firstTableView(in: host))
        let column = try XCTUnwrap(statusColumn(in: tableView))
        let header = try XCTUnwrap(tableView.headerView as? RuneAppKitResourceTableHeaderView)
        let chosen = (column.minWidth + 24).rounded()

        column.width = chosen
        header.onColumnResizeCommitted?(column)
        pump(host)

        XCTAssertEqual(UserDefaults.standard.persistedTestValue(forKey: statusKey) as? Double, Double(chosen))
    }

    private func statusColumn(in tableView: NSTableView) -> NSTableColumn? {
        tableView.tableColumns.first { $0.identifier.rawValue == "status" }
    }

    private func mount() -> NSView {
        let pods = (0..<8).map { PodSummary(name: "sample-pod-\($0)", namespace: "default", status: "Running") }
        let host = NSHostingView(
            rootView: AppKitPodTableView(
                pods: pods,
                selectedPodID: nil,
                selectedPodIDs: [],
                sortColumn: .name,
                sortAscending: true,
                nameColumnWidth: 220,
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
            .frame(width: 960, height: 400)
        )
        host.frame = NSRect(x: 0, y: 0, width: 960, height: 400)
        pump(host)
        return host
    }

    private func pump(_ view: NSView) {
        view.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.25))
        view.layoutSubtreeIfNeeded()
    }

    private func firstTableView(in view: NSView) -> NSTableView? {
        if let table = view as? NSTableView { return table }
        for subview in view.subviews {
            if let table = firstTableView(in: subview) { return table }
        }
        return nil
    }
}
