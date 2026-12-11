import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A selection that comes from outside the table (arrow keys in the content
/// pane, the command palette, history) must be shown. A refresh that keeps
/// the same selection must leave the list where the user scrolled it.
@MainActor
final class ResourceTableSelectionScrollTests: XCTestCase {
    private final class Input: ObservableObject {
        @Published var pods: [PodSummary]
        @Published var selectedPodID: String?

        init(pods: [PodSummary], selectedPodID: String?) {
            self.pods = pods
            self.selectedPodID = selectedPodID
        }
    }

    private struct Host: View {
        @ObservedObject var input: Input

        var body: some View {
            AppKitPodTableView(
                pods: input.pods,
                selectedPodID: input.selectedPodID,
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
        }
    }

    func testASelectionMadeOutsideTheTableIsScrolledIntoView() throws {
        let input = Input(pods: pods(count: 200), selectedPodID: "default/sample-pod-000")
        let host = mount(input)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        XCTAssertFalse(isVisible(row: 120, in: tableView), "The fixture must start with row 120 out of view.")

        input.selectedPodID = "default/sample-pod-120"
        pump(host)

        XCTAssertEqual(tableView.selectedRow, 120)
        XCTAssertTrue(isVisible(row: 120, in: tableView))
    }

    func testARefreshThatKeepsTheSelectionLeavesTheScrollPositionAlone() throws {
        let input = Input(pods: pods(count: 200), selectedPodID: "default/sample-pod-000")
        let host = mount(input)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        tableView.scrollRowToVisible(150)
        pump(host)
        XCTAssertFalse(isVisible(row: 0, in: tableView))
        let scrolledOrigin = tableView.visibleRect.origin

        // The same pods again with one status changed, as a live update brings them.
        var refreshed = pods(count: 200)
        refreshed[10] = PodSummary(name: refreshed[10].name, namespace: "default", status: "Pending")
        input.pods = refreshed
        pump(host)

        XCTAssertEqual(tableView.selectedRow, 0)
        XCTAssertEqual(tableView.visibleRect.origin.y, scrolledOrigin.y, accuracy: 0.5)
    }

    private func pods(count: Int) -> [PodSummary] {
        (0..<count).map {
            PodSummary(name: String(format: "sample-pod-%03d", $0), namespace: "default", status: "Running")
        }
    }

    private func isVisible(row: Int, in tableView: NSTableView) -> Bool {
        tableView.rows(in: tableView.visibleRect).contains(row)
    }

    private func mount(_ input: Input) -> NSView {
        let host = NSHostingView(rootView: Host(input: input).frame(width: 900, height: 400))
        host.frame = NSRect(x: 0, y: 0, width: 900, height: 400)
        pump(host)
        return host
    }

    private func pump(_ view: NSView) {
        view.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.1))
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
