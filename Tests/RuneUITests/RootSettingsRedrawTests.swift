import AppKit
import Combine
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A view holding `@AppStorage` with a dotted key runs its body on every
/// `UserDefaults` write, whichever key changed, and every Rune key has a dot.
/// The root view reads its settings through `RuneRootPreferences`, which
/// publishes only when one of them changes, so a write to any other key
/// (a divider drag, a table column, the shell height, the command history)
/// leaves the whole window alone.
@MainActor
final class RootSettingsRedrawTests: XCTestCase {
    func testUnrelatedSettingsWritesDoNotRunTheRootBody() async throws {
        let harness = try await makeHarness(section: .overview)
        defer { RuneTestWindow.close(harness.window) }

        let defaults = UserDefaults.standard
        let unrelatedKey = RuneSettingsKeys.terminalShellHeight
        let previous = defaults.persistedTestValue(forKey: unrelatedKey)
        addTeardownBlock {
            if let previous { defaults.set(previous, forKey: unrelatedKey) } else { defaults.removeObject(forKey: unrelatedKey) }
        }

        var viewModelPublishes = 0
        let observation = harness.viewModel.objectWillChange.sink { viewModelPublishes += 1 }
        defer { observation.cancel() }

        let before = harness.store.displayMetadataReads
        let writes = 10
        for step in 0..<writes {
            defaults.set(200.0 + Double(step), forKey: unrelatedKey)
            try await settle(seconds: 0.05)
            harness.window.displayIfNeeded()
        }
        let reads = harness.store.displayMetadataReads - before
        print("Root bodies for \(writes) unrelated writes: \(reads / max(harness.readsPerBody, 1)) (\(reads) sidebar row reads, \(viewModelPublishes) view model publishes)")
        XCTAssertEqual(viewModelPublishes, 0, "an unrelated write published the view model")
        XCTAssertEqual(reads, 0, "\(writes) writes to an unrelated key ran the root body (\(reads) sidebar row reads)")
    }

    /// Settings writes the same keys from its own window: the root must see
    /// each change at once.
    func testAChangeMadeInSettingsReachesTheRoot() async throws {
        let harness = try await makeHarness(section: .overview)
        defer { RuneTestWindow.close(harness.window) }

        let defaults = UserDefaults.standard
        let keys = [RuneSettingsKeys.simpleMode, RuneSettingsKeys.showHoverTooltips, RuneSettingsKeys.appearanceTheme]
        let previous = keys.map { defaults.persistedTestValue(forKey: $0) }
        addTeardownBlock {
            for (key, value) in zip(keys, previous) {
                if let value { defaults.set(value, forKey: key) } else { defaults.removeObject(forKey: key) }
            }
        }

        func assertRootRuns(_ change: String, _ write: () -> Void) async throws {
            let before = harness.store.displayMetadataReads
            write()
            try await settle(seconds: 0.1)
            harness.window.displayIfNeeded()
            XCTAssertGreaterThan(harness.store.displayMetadataReads, before, "\(change) did not reach the root")
        }

        let simpleMode = defaults.bool(forKey: RuneSettingsKeys.simpleMode)
        try await assertRootRuns("simple mode") { defaults.set(!simpleMode, forKey: RuneSettingsKeys.simpleMode) }
        let tooltips = defaults.object(forKey: RuneSettingsKeys.showHoverTooltips) as? Bool ?? true
        try await assertRootRuns("hover tooltips") { defaults.set(!tooltips, forKey: RuneSettingsKeys.showHoverTooltips) }
        let theme = defaults.string(forKey: RuneSettingsKeys.appearanceTheme) ?? RuneSettingsKeys.appearanceThemeDefault
        let otherTheme = try XCTUnwrap(RuneAppearanceTheme.allCases.first { $0.rawValue != theme })
        try await assertRootRuns("theme") { defaults.set(otherTheme.rawValue, forKey: RuneSettingsKeys.appearanceTheme) }

        // Writing the same value again is not a change.
        let before = harness.store.displayMetadataReads
        defaults.set(!simpleMode, forKey: RuneSettingsKeys.simpleMode)
        try await settle(seconds: 0.1)
        harness.window.displayIfNeeded()
        XCTAssertEqual(harness.store.displayMetadataReads, before, "an unchanged value ran the root body")
    }

    /// Main-thread CPU of one write to an unrelated key, with the pod list,
    /// its inspector and the sidebar on screen.
    func testUnrelatedSettingsWriteKPI() async throws {
        let harness = try await makeHarness(section: .workloads, podCount: 500)
        defer { RuneTestWindow.close(harness.window) }

        let defaults = UserDefaults.standard
        let unrelatedKey = RuneSettingsKeys.terminalShellHeight
        let previous = defaults.persistedTestValue(forKey: unrelatedKey)
        addTeardownBlock {
            if let previous { defaults.set(previous, forKey: unrelatedKey) } else { defaults.removeObject(forKey: unrelatedKey) }
        }

        let before = harness.store.displayMetadataReads
        var samples: [Double] = []
        let writes = 20
        for step in 0..<writes {
            let cpuStart = Self.mainThreadCPUSeconds()
            defaults.set(200.0 + Double(step), forKey: unrelatedKey)
            // Let SwiftUI run the update the write scheduled.
            Self.spinRunLoop(seconds: 0.02)
            harness.window.displayIfNeeded()
            samples.append(Self.mainThreadCPUSeconds() - cpuStart)
            try await settle(seconds: 0.03)
        }
        let rootBodies = (harness.store.displayMetadataReads - before) / max(harness.readsPerBody, 1)
        RuneBenchmarkRecord.emit("settings_unrelated_write_window_up", samplesSeconds: samples)
        let median = samples.sorted()[samples.count / 2] * 1000
        print("KPI unrelated settings write with the window up: median", String(format: "%.2f", median), "ms main-thread CPU,", rootBodies, "root bodies for", writes, "writes")
        XCTAssertEqual(rootBodies, 0, "\(rootBodies) root bodies for \(writes) unrelated writes")
        #if DEBUG
        let limit = 10.0
        #else
        let limit = 5.0
        #endif
        XCTAssertLessThan(median, limit, "an unrelated settings write costs \(median) ms of main-thread CPU")
    }

    /// The other views read settings through `@RuneSetting`: a write to
    /// another key leaves them alone, their own key reaches them, and writes
    /// through the binding are saved.
    func testRuneSettingUpdatesOnlyForItsOwnKey() async throws {
        let defaults = UserDefaults.standard
        let key = "rune.settings.test.runeSettingProbe"
        let unrelatedKey = "rune.settings.layout.resourceColumnWidths.test.unrelated"
        defer {
            defaults.removeObject(forKey: key)
            defaults.removeObject(forKey: unrelatedKey)
        }
        defaults.removeObject(forKey: key)
        let counter = BodyCounter()
        let host = NSHostingView(rootView: RuneSettingProbeView(counter: counter))
        host.frame = NSRect(x: 0, y: 0, width: 200, height: 60)
        host.layoutSubtreeIfNeeded()
        try await settle(seconds: 0.1)
        let before = counter.bodies
        XCTAssertEqual(counter.lastValue, 7, "the default before anything is saved")

        for step in 0..<10 {
            defaults.set(Double(step), forKey: unrelatedKey)
            try await settle(seconds: 0.02)
            host.layoutSubtreeIfNeeded()
        }
        XCTAssertEqual(counter.bodies, before, "writes to another key ran the view")

        defaults.set(11, forKey: key)
        try await settle(seconds: 0.05)
        host.layoutSubtreeIfNeeded()
        XCTAssertEqual(counter.lastValue, 11, "its own key reached the view")

        counter.binding?.wrappedValue = 13
        try await settle(seconds: 0.05)
        host.layoutSubtreeIfNeeded()
        XCTAssertEqual(defaults.integer(forKey: key), 13, "the binding saved the value")
        XCTAssertEqual(counter.lastValue, 13)
    }

    // MARK: Harness

    private struct Harness {
        let window: NSWindow
        let viewModel: RuneAppViewModel
        let store: CountingContextPreferencesStore
        /// The sidebar's context row reads the display metadata three times
        /// each time the root body runs.
        let readsPerBody: Int
    }

    private func makeHarness(section: RuneSection, podCount: Int = 4) async throws -> Harness {
        let defaults = UserDefaults.standard
        let previousSave = defaults.persistedTestValue(forKey: RuneSettingsKeys.saveLastAppState)
        defaults.set(false, forKey: RuneSettingsKeys.saveLastAppState)
        addTeardownBlock {
            if let previousSave { defaults.set(previousSave, forKey: RuneSettingsKeys.saveLastAppState) } else { defaults.removeObject(forKey: RuneSettingsKeys.saveLastAppState) }
        }

        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = section
        let pods = (0..<podCount).map {
            PodSummary(name: "sample-api-\($0)-7c9db", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        }
        state.setPods(pods)
        state.selectedPod = pods.first
        let store = CountingContextPreferencesStore()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory(), contextPreferences: store)
        viewModel.isSidebarVisible = true
        viewModel.isDetailPaneVisible = true

        let host = NSHostingController(rootView: RuneRootView(
            viewModel: viewModel,
            onLayoutSnapshotChange: nil,
            debugDisableBootstrap: true,
            debugDisableLayoutPersistence: true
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
        NSApp.activate(ignoringOtherApps: true)
        addTeardownBlock { @MainActor in
            window.contentViewController = nil
            window.close()
        }
        try await settle(seconds: podCount > 100 ? 2 : 1.2)
        XCTAssertGreaterThan(store.displayMetadataReads, 0, "the sidebar shows the context row")
        return Harness(window: window, viewModel: viewModel, store: store, readsPerBody: 3)
    }

    private func settle(seconds: Double) async throws {
        try await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
    }

    private static func spinRunLoop(seconds: Double) {
        RunLoop.main.run(until: Date().addingTimeInterval(seconds))
    }

    private static func mainThreadCPUSeconds() -> Double {
        Double(clock_gettime_nsec_np(CLOCK_THREAD_CPUTIME_ID)) / 1_000_000_000
    }
}

private final class CountingContextPreferencesStore: ContextPreferencesStoring, @unchecked Sendable {
    private(set) var displayMetadataReads = 0

    func loadFavoriteContextNames() -> Set<String> { [] }
    func saveFavoriteContextNames(_ names: Set<String>) {}
    func loadContextDisplayMetadata(for contextName: String) -> ContextDisplayMetadata? {
        displayMetadataReads += 1
        return nil
    }
}

@MainActor
private final class BodyCounter {
    var bodies = 0
    var lastValue: Int?
    var binding: Binding<Int>?
}

private struct RuneSettingProbeView: View {
    let counter: BodyCounter
    @RuneSetting("rune.settings.test.runeSettingProbe") private var value = 7

    var body: some View {
        counter.bodies += 1
        counter.lastValue = value
        counter.binding = $value
        return Text("\(value)")
    }
}
