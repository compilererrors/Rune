import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// Choosing a language must change what the window shows, not only which
/// table is loaded.
@MainActor
final class InterfaceLanguageRenderingTests: XCTestCase {
    func testEveryLanguageReachesTheWindow() async throws {
        let defaults = UserDefaults.standard
        let savedLanguage = defaults.persistedTestValue(forKey: RuneSettingsKeys.interfaceLanguage)
        let savedAppState = defaults.persistedTestValue(forKey: RuneSettingsKeys.saveLastAppState)
        defaults.set(false, forKey: RuneSettingsKeys.saveLastAppState)
        defer {
            if let savedLanguage {
                defaults.set(savedLanguage, forKey: RuneSettingsKeys.interfaceLanguage)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.interfaceLanguage)
            }
            if let savedAppState {
                defaults.set(savedAppState, forKey: RuneSettingsKeys.saveLastAppState)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.saveLastAppState)
            }
        }

        let strings = RuneLocalizedStrings.shared
        for language in RuneLanguage.allCases {
            defaults.set(language.rawValue, forKey: RuneSettingsKeys.interfaceLanguage)
            let window = makeWindow()
            for _ in 0..<10 {
                Self.spin(0.05)
                window.layoutIfNeeded()
                window.displayIfNeeded()
            }
            let shown = Self.visibleTexts(in: window.contentView)
            RuneTestWindow.close(window)

            // Inspector tabs, then text that used to be written in English in
            // the views: AppKit table headers and a row's accessibility label
            // with its name filled in. Toolbar menus draw their labels in
            // SwiftUI now, which this AppKit walk cannot read.
            let keys: [RuneLocalizedStringKey] = [
                .overview, .logs, .describe, .portForward,
                .columnName, .columnRestarts, .columnAge, .resourceTypePicker
            ]
            for key in keys {
                let expected = strings.string(key, language: language)
                XCTAssertTrue(
                    shown.contains { $0.contains(expected) },
                    "\(language.rawValue): \(key.rawValue) shows as \"\(expected)\""
                )
            }
            let rowLabel = strings.string(.bulkSelectionSelectResource, language: language, arguments: ["name": "sample-api-0"])
            XCTAssertTrue(shown.contains(rowLabel), "\(language.rawValue): the row checkbox reads \"\(rowLabel)\"")
            if language != .english {
                for key in [RuneLocalizedStringKey.overview, .columnName, .columnRestarts, .columnAge] {
                    let english = strings.string(key, language: .english)
                    if english != strings.string(key, language: language) {
                        XCTAssertFalse(shown.contains(english), "\(language.rawValue) still shows the English \(english)")
                    }
                }
            }
        }
    }

    private func makeWindow() -> NSWindow {
        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .workloads
        let pods = (0..<3).map {
            PodSummary(name: "sample-api-\($0)", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        }
        state.setPods(pods)
        state.selectedPod = pods[0]
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        viewModel.isSidebarVisible = true
        viewModel.isDetailPaneVisible = true

        let host = NSHostingController(rootView: RuneRootView(
            viewModel: viewModel,
            onLayoutSnapshotChange: nil,
            debugDisableBootstrap: true,
            debugDisableLayoutPersistence: true,
            initialPodInspectorTab: .overview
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
        return window
    }

    private static func spin(_ seconds: TimeInterval) {
        RunLoop.main.run(until: Date().addingTimeInterval(seconds))
    }

    /// Text in AppKit controls plus the accessibility labels SwiftUI gives
    /// its own text, which is what a reader of the window sees.
    private static func visibleTexts(in root: NSView?) -> [String] {
        guard let root else { return [] }
        var texts: [String] = []
        var visited: Set<ObjectIdentifier> = []

        func visit(_ candidate: Any) {
            guard let object = candidate as AnyObject?, visited.insert(ObjectIdentifier(object)).inserted else { return }
            if let view = candidate as? NSView {
                if view.isHiddenOrHasHiddenAncestor { return }
                if let field = view as? NSTextField { texts.append(field.stringValue) }
                if let button = view as? NSButton { texts.append(button.title) }
                if let popup = view as? NSPopUpButton { texts.append(contentsOf: popup.itemTitles) }
                if let segments = view as? NSSegmentedControl {
                    texts.append(contentsOf: (0..<segments.segmentCount).compactMap { segments.label(forSegment: $0) })
                }
                if let table = view as? NSTableView { texts.append(contentsOf: table.tableColumns.map(\.headerCell.stringValue)) }
                if let tabs = view as? NSTabView { texts.append(contentsOf: tabs.tabViewItems.map(\.label)) }
                if let label = view.accessibilityLabel() { texts.append(label) }
                if let title = view.accessibilityTitle() { texts.append(title) }
                if let value = view.accessibilityValue() as? String { texts.append(value) }
                view.accessibilityChildren()?.forEach(visit)
                view.subviews.forEach(visit)
            } else if let element = candidate as? NSAccessibilityElement {
                if let label = element.accessibilityLabel() { texts.append(label) }
                if let title = element.accessibilityTitle() { texts.append(title) }
                if let value = element.accessibilityValue() as? String { texts.append(value) }
                element.accessibilityChildren()?.forEach(visit)
            }
        }

        visit(root)
        return texts.filter { !$0.isEmpty }
    }
}
