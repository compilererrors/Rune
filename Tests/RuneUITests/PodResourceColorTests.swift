import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// The pod table says how much of its limit a pod uses and colours the pods
/// the setting asks for.
@MainActor
final class PodResourceColorTests: XCTestCase {
    private static func pod(_ name: String, memory: Int64, of limit: Int64?, cpu: Int64 = 10, status: String = "Running") -> PodSummary {
        PodSummary(
            name: name, namespace: "team-alpha", status: status, ageDescription: "2h", cpuUsage: "\(cpu)m", memoryUsage: "\(memory)Mi",
            containerNamesLine: "app",
            containerResources: [ContainerResourceUse(
                name: "app", cpu: .init(limit: 100, used: cpu), memory: .init(limit: limit.map { $0 << 20 }, used: memory << 20)
            )]
        )
    }

    private let pods = [
        pod("calm", memory: 40, of: 128),
        pod("close", memory: 96, of: 128),
        pod("critical", memory: 124, of: 128),
        pod("free", memory: 300, of: nil),
        pod("busy", memory: 10, of: 128, cpu: 95),
        pod("failing", memory: 5, of: 128, status: "CrashLoopBackOff")
    ]

    func testTheCellSaysHowMuchOfTheLimit() {
        let text = { (pod: PodSummary) in PodResourceText.cell(amount: pod.memoryUsage, share: pod.memoryShare).replacingOccurrences(of: "\u{00A0}", with: " ") }
        XCTAssertEqual(text(pods[1]), "96Mi   75%")
        XCTAssertEqual(text(pods[3]), "300Mi", "no limit: the amount alone")
        // A right-aligned label drops trailing spaces, so the cell keeps that room.
        XCTAssertEqual(PodResourceText.trailingRoom(amount: "96Mi", share: pods[1].memoryShare, showsShare: true), 1)
        XCTAssertEqual(PodResourceText.trailingRoom(amount: "300Mi", share: nil, showsShare: true), 7)
        XCTAssertEqual(PodResourceText.trailingRoom(amount: "300Mi", share: nil, showsShare: false), 0)
        XCTAssertEqual(PodResourceText.cell(amount: "96Mi", share: pods[1].memoryShare, showsShare: false), "96Mi")
        XCTAssertEqual(PodResourceText.cell(amount: nil, share: nil), "—")
        let requested = PodResourceShare(container: "app", used: 96 << 20, allowed: 64 << 20, isOfLimit: false)
        XCTAssertTrue(PodResourceText.cell(amount: "96Mi", share: requested).hasSuffix("150%*"))
        XCTAssertEqual(
            PodResourceText.explanation(of: pods[1].memoryShare, amount: ResourceAmountText.memory, language: .english),
            "75% of the limit: 96Mi of 128Mi (app)"
        )
    }

    func testEachSettingColorsWhatItSays() async throws {
        let red = ["critical"], orange = ["close"]
        try await check(basis: "memory", scope: "value", memory: (orange, red), cpu: ([], []), rows: ([], []))
        try await check(basis: "cpu", scope: "value", memory: ([], []), cpu: ([], ["busy"]), rows: ([], []))
        try await check(basis: "health", scope: "value", memory: (orange, red), cpu: ([], ["busy"]), rows: ([], []))
        try await check(basis: "memory", scope: "row", memory: ([], []), cpu: ([], []), rows: (orange, red))
        try await check(basis: "health", scope: "row", memory: ([], []), cpu: ([], []), rows: (orange, ["critical", "busy", "failing"]))
        try await check(basis: "health", scope: "row", enabled: false, memory: ([], []), cpu: ([], []), rows: ([], []))
    }

    /// Colours are off until someone turns them on, and an older saved "off"
    /// then means memory.
    func testColorsAreOffUntilTurnedOn() async throws {
        let defaults = VolatileTestDefaults(self)
        let (window, table) = try await makeTable(defaults, basis: "memory", scope: "value", enabled: false)
        defer { RuneTestWindow.close(window) }
        XCTAssertEqual(colored(table, "memory"), [])
        XCTAssertEqual(PodColorRule(isEnabled: false, storedBasis: "cpu").basis, .off)
        XCTAssertEqual(PodColorRule(isEnabled: true, storedBasis: "off").basis, .memory)
        XCTAssertEqual(PodColorRule(isEnabled: true, storedBasis: "cpu").basis, .cpu)
    }

    /// Changing the setting recolours the table that is on screen.
    func testAChangedSettingShowsAtOnce() async throws {
        let defaults = VolatileTestDefaults(self)
        let (window, table) = try await makeTable(defaults, basis: "memory", scope: "row")
        defer { RuneTestWindow.close(window) }
        XCTAssertEqual(tinted(table, .systemRed), ["critical"])
        defaults.set(50, forKey: RuneSettingsKeys.podColorCriticalPercent)
        try await Task.sleep(nanoseconds: 500_000_000)
        XCTAssertEqual(tinted(table, .systemRed), ["close", "critical"])
    }

    func testPodsSortByShareWithTheClosestFirst() {
        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        viewModel.togglePodSort(.memoryPercent)
        XCTAssertEqual(viewModel.sortedPods(pods).map(\.name), ["critical", "close", "calm", "busy", "failing", "free"])
        viewModel.togglePodSort(.cpuPercent)
        XCTAssertEqual(viewModel.sortedPods(pods).first?.name, "busy")
    }

    private typealias Levels = (orange: [String], red: [String])

    private func check(
        basis: String, scope: String, enabled: Bool = true, memory: Levels, cpu: Levels, rows: Levels
    ) async throws {
        let (window, table) = try await makeTable(VolatileTestDefaults(self), basis: basis, scope: scope, enabled: enabled)
        defer { RuneTestWindow.close(window) }
        let name = "\(basis), \(scope)"
        XCTAssertEqual(bold(table, "memory"), memory.red, "\(name): memory in red")
        XCTAssertEqual(bold(table, "cpu"), cpu.red, "\(name): CPU in red")
        XCTAssertEqual(colored(table, "memory"), (memory.orange + memory.red).sorted(), "\(name): memory in colour")
        XCTAssertEqual(colored(table, "cpu"), (cpu.orange + cpu.red).sorted(), "\(name): CPU in colour")
        XCTAssertEqual(tinted(table, .systemOrange), rows.orange, "\(name): orange rows")
        XCTAssertEqual(tinted(table, .systemRed).sorted(), rows.red.sorted(), "\(name): red rows")
    }

    private func makeTable(
        _ defaults: VolatileTestDefaults, basis: String, scope: String, enabled: Bool = true
    ) async throws -> (NSWindow, NSTableView) {
        defaults.set(enabled, forKey: RuneSettingsKeys.podColorEnabled)
        defaults.set(basis, forKey: RuneSettingsKeys.podColorBasis)
        defaults.set(scope, forKey: RuneSettingsKeys.podColorScope)
        let state = RuneAppState()
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .workloads
        state.setPods(pods)
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        let host = NSHostingController(rootView: RuneRootView(
            viewModel: viewModel, onLayoutSnapshotChange: nil, debugDisableBootstrap: true, debugDisableLayoutPersistence: true
        ))
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1_700, height: 700), styleMask: [.titled, .resizable], backing: .buffered, defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: 1_700, height: 700))
        window.makeKeyAndOrderFront(nil)
        try await Task.sleep(nanoseconds: 900_000_000)
        func tables(_ view: NSView) -> [NSTableView] { ((view as? NSTableView).map { [$0] } ?? []) + view.subviews.flatMap(tables) }
        return (window, try XCTUnwrap(window.contentView.map(tables)?.first { $0.numberOfRows == pods.count }))
    }

    private func label(_ table: NSTableView, _ row: Int, _ column: String) -> NSTextField? {
        let index = table.column(withIdentifier: NSUserInterfaceItemIdentifier(column))
        return table.view(atColumn: index, row: row, makeIfNecessary: true)?.subviews.lazy.compactMap { $0 as? NSTextField }.first
    }

    private func names(_ table: NSTableView, where matches: (Int) -> Bool) -> [String] {
        (0..<table.numberOfRows).filter(matches).compactMap { label(table, $0, "name")?.stringValue }.sorted()
    }

    private func bold(_ table: NSTableView, _ column: String) -> [String] {
        names(table) { self.label(table, $0, column)?.font.map { NSFontManager.shared.traits(of: $0).contains(.boldFontMask) } == true }
    }

    private func colored(_ table: NSTableView, _ column: String) -> [String] {
        let plain = (0..<table.numberOfRows).first { label(table, $0, "name")?.stringValue == "calm" }
            .flatMap { label(table, $0, column)?.textColor }
        return names(table) { self.label(table, $0, column)?.textColor != plain }
    }

    private func tinted(_ table: NSTableView, _ color: NSColor) -> [String] {
        names(table) { (table.rowView(atRow: $0, makeIfNecessary: true) as? RuneAppKitResourceTableRowView)?.tint == color }
    }
}
