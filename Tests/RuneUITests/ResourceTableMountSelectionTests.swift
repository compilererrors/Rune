import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A list that appears, or redraws for a new theme, has not been clicked.
/// It must show the selection it was given and report none of its own.
@MainActor
final class ResourceTableMountSelectionTests: XCTestCase {
    private final class Recorder {
        var selected: [String] = []
    }

    private struct PodTableHost: View {
        let pods: [PodSummary]
        let selectedPodID: String?
        let recorder: Recorder

        var body: some View {
            AppKitPodTableView(
                pods: pods,
                selectedPodID: selectedPodID,
                selectedPodIDs: [],
                sortColumn: .name,
                sortAscending: true,
                nameColumnWidth: 220,
                canApplyClusterMutations: false,
                isFavorite: { _ in false },
                onSelectPod: { recorder.selected.append($0.id) },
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

    private let pods = (0..<12).map { PodSummary(name: "sample-pod-\($0)", namespace: "default", status: "Running") }

    func testMountingATableWithASelectionReportsNoSelection() throws {
        let recorder = Recorder()
        let host = mount(selectedPodID: "default/sample-pod-3", recorder: recorder)
        let tableView = try XCTUnwrap(firstTableView(in: host))

        XCTAssertEqual(tableView.selectedRow, 3)
        XCTAssertEqual(recorder.selected, [], "Showing a list is not a click on its first row.")
    }

    func testMountingATableWithoutASelectionSelectsNothing() throws {
        let recorder = Recorder()
        let host = mount(selectedPodID: nil, recorder: recorder)
        let tableView = try XCTUnwrap(firstTableView(in: host))

        XCTAssertEqual(tableView.selectedRow, -1)
        XCTAssertEqual(recorder.selected, [])
    }

    func testReloadingTheTableKeepsTheSelectionWithoutReportingOne() throws {
        let recorder = Recorder()
        let host = mount(selectedPodID: "default/sample-pod-3", recorder: recorder)
        let tableView = try XCTUnwrap(firstTableView(in: host))

        // What a theme change does to a mounted table.
        tableView.reloadData()
        pump(host)

        XCTAssertEqual(recorder.selected, [], "A redraw is not a click.")
    }

    func testAnEmptySelectionProposedByTheUserKeepsTheCurrentRow() throws {
        let recorder = Recorder()
        let host = mount(selectedPodID: "default/sample-pod-3", recorder: recorder)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        let delegate = try XCTUnwrap(tableView.delegate)

        let kept = delegate.tableView?(tableView, selectionIndexesForProposedSelection: IndexSet())

        XCTAssertEqual(kept, IndexSet(integer: 3), "Command-click on the selected row must not clear it.")
    }

    private func mount(selectedPodID: String?, recorder: Recorder) -> NSHostingView<some View> {
        let host = NSHostingView(
            rootView: PodTableHost(pods: pods, selectedPodID: selectedPodID, recorder: recorder)
                .frame(width: 900, height: 400)
        )
        host.frame = NSRect(x: 0, y: 0, width: 900, height: 400)
        pump(host)
        return host
    }

    private func pump(_ view: NSView) {
        view.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.05))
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
