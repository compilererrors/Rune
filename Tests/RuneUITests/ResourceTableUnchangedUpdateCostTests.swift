import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// The pod table is handed its rows again on every update of the root
/// view, whatever changed. An update that changes nothing in the list must
/// cost next to nothing, also in a namespace with thousands of pods.
@MainActor
final class ResourceTableUnchangedUpdateCostTests: XCTestCase {
    func testAnUpdateThatChangesNothingStaysCheapWithFiveThousandPods() throws {
        let pods = (0..<5_000).map { index in
            PodSummary(
                name: String(format: "sample-workload-7c9db-%05d", index),
                namespace: "default",
                status: index % 17 == 0 ? "Pending" : "Running",
                totalRestarts: index % 5,
                ageDescription: "\(index % 48)h",
                cpuUsage: "\(index % 900)m",
                memoryUsage: "\(64 + index % 512)Mi",
                podIP: "10.0.\(index / 250).\(index % 250)",
                nodeName: "node-\(index % 12)",
                containersReady: "1/1",
                containerNamesLine: "app, sidecar",
                labels: ["app": "sample-workload", "pod-template-hash": "7c9db"],
                containerImagesLine: "registry.example.test/sample-workload:1.0.\(index % 9)"
            )
        }
        let host = NSHostingView(
            rootView: AppKitPodTableView(
                pods: pods,
                selectedPodID: pods[40].id,
                selectedPodIDs: [],
                sortColumn: .name,
                sortAscending: true,
                nameColumnWidth: 220,
                canApplyClusterMutations: false,
                isFavorite: { _ in false },
                rowStateToken: Set<String>(),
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
            .frame(width: 960, height: 600)
        )
        host.frame = NSRect(x: 0, y: 0, width: 960, height: 600)
        drain(host)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        let coordinator = try XCTUnwrap(tableView.delegate as? AppKitPodTableView.Coordinator)
        XCTAssertEqual(tableView.numberOfRows, 5_000)

        let clock = ContinuousClock()
        var samples: [Double] = []
        for _ in 0..<40 {
            let start = clock.now
            coordinator.apply(parent: coordinator.parent)
            RunLoop.main.run(until: Date())
            samples.append(RuneBenchmarkRecord.seconds(clock.now - start))
        }
        samples.sort()
        let median = samples[samples.count / 2]
        RuneBenchmarkRecord.emit("pod-table-unchanged-update-5000", samplesSeconds: samples)

        XCTAssertEqual(tableView.numberOfRows, 5_000)
        #if DEBUG
        let maximumSeconds = 0.004
        #else
        let maximumSeconds = 0.001
        #endif
        XCTAssertLessThan(
            median,
            maximumSeconds,
            "KPI: an update that changes nothing in a 5,000-pod list should stay under \(maximumSeconds * 1_000) ms (median of 40)."
        )
    }

    private func drain(_ view: NSView) {
        view.layoutSubtreeIfNeeded()
        RunLoop.main.run(until: Date().addingTimeInterval(0.2))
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

/// The shortcut for unchanged updates must never hide a change: the same
/// array with another favourite or another bulk selection is a new state.
@MainActor
final class ResourceTableRowStateTokenTests: XCTestCase {
    private final class Input: ObservableObject {
        let pods: [PodSummary]
        @Published var favourites: Set<String> = []
        @Published var bulkSelection: Set<String> = []
        @Published var unrelated = 0

        init(pods: [PodSummary]) {
            self.pods = pods
        }
    }

    private struct Host: View {
        @ObservedObject var input: Input

        var body: some View {
            AppKitPodTableView(
                pods: input.pods,
                selectedPodID: input.pods.first?.id,
                selectedPodIDs: input.bulkSelection,
                sortColumn: .name,
                sortAscending: true,
                nameColumnWidth: 220,
                canApplyClusterMutations: false,
                isFavorite: { [favourites = input.favourites] in favourites.contains($0.id) },
                rowStateToken: input.favourites,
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
            .accessibilityValue("\(input.unrelated)")
        }
    }

    func testAFavouriteChangeReachesTheRowsThoughTheArrayIsTheSame() throws {
        let input = Input(pods: pods())
        let host = mount(input)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        XCTAssertEqual(favouriteToolTip(row: 2, in: tableView), "Favorite resource")

        input.unrelated += 1
        pump(host)
        XCTAssertEqual(favouriteToolTip(row: 2, in: tableView), "Favorite resource")

        input.favourites = [input.pods[2].id]
        pump(host)

        XCTAssertEqual(favouriteToolTip(row: 2, in: tableView), "Remove favorite")
        XCTAssertEqual(favouriteToolTip(row: 1, in: tableView), "Favorite resource")
    }

    func testABulkSelectionChangeReachesTheRowsThoughTheArrayIsTheSame() throws {
        let input = Input(pods: pods())
        let host = mount(input)
        let tableView = try XCTUnwrap(firstTableView(in: host))
        XCTAssertEqual(checkboxState(row: 3, in: tableView), .off)

        input.bulkSelection = [input.pods[3].id]
        pump(host)

        XCTAssertEqual(checkboxState(row: 3, in: tableView), .on)
        XCTAssertEqual(checkboxState(row: 2, in: tableView), .off)
    }

    private func pods() -> [PodSummary] {
        (0..<12).map { PodSummary(name: "sample-pod-\($0)", namespace: "default", status: "Running") }
    }

    private func favouriteToolTip(row: Int, in tableView: NSTableView) -> String? {
        button(inColumn: "favorite", row: row, of: tableView)?.toolTip
    }

    private func checkboxState(row: Int, in tableView: NSTableView) -> NSControl.StateValue? {
        button(inColumn: "selection", row: row, of: tableView)?.state
    }

    private func button(inColumn identifier: String, row: Int, of tableView: NSTableView) -> NSButton? {
        let column = tableView.column(withIdentifier: NSUserInterfaceItemIdentifier(identifier))
        guard column >= 0, let cell = tableView.view(atColumn: column, row: row, makeIfNecessary: true) else { return nil }
        return firstButton(in: cell)
    }

    private func firstButton(in view: NSView) -> NSButton? {
        if let button = view as? NSButton { return button }
        for subview in view.subviews {
            if let button = firstButton(in: subview) { return button }
        }
        return nil
    }

    private func mount(_ input: Input) -> NSView {
        let host = NSHostingView(rootView: Host(input: input).frame(width: 960, height: 500))
        host.frame = NSRect(x: 0, y: 0, width: 960, height: 500)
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
