import Foundation
import RuneCore
import SwiftUI

/// The settings the root view reads. SwiftUI runs the body of a view holding
/// `@AppStorage` with a dotted key on every `UserDefaults` write, whichever
/// key changed, and every Rune key has a dot. This object reads its values
/// again on each write and publishes only when one of them differs, so a
/// write to any other key leaves the root alone while a change made in
/// Settings still reaches it at once.
@MainActor
final class RuneRootPreferences: ObservableObject {
    struct Values: Equatable {
        var sidebarWidth = 280.0
        var detailWidth = 440.0
        var podNameColumnWidth = Double(PodTableLayout.nameColumnDefaultWidth)
        var saveLastAppState = true
        var showHoverTooltips = true
        var showSplitResizeHandles = false
        var simpleMode = false
        var skipClusterOnTabNavigationFromSections = false
        var appearanceThemeRaw = RuneSettingsKeys.appearanceThemeDefault
        var interfaceLanguageRaw = RuneSettingsKeys.interfaceLanguageDefault
        var terminalFontSize = RuneSettingsKeys.terminalFontSizeDefault

        init() {}

        init(defaults: UserDefaults) {
            func double(_ key: String, _ fallback: Double) -> Double {
                (defaults.object(forKey: key) as? NSNumber)?.doubleValue ?? fallback
            }
            func bool(_ key: String, _ fallback: Bool) -> Bool {
                (defaults.object(forKey: key) as? NSNumber)?.boolValue ?? fallback
            }
            func string(_ key: String, _ fallback: String) -> String {
                defaults.string(forKey: key) ?? fallback
            }
            let fallback = Values()
            sidebarWidth = double(RuneSettingsKeys.layoutSidebarWidth, fallback.sidebarWidth)
            detailWidth = double(RuneSettingsKeys.layoutDetailWidth, fallback.detailWidth)
            podNameColumnWidth = double(RuneSettingsKeys.layoutPodNameColumnWidth, fallback.podNameColumnWidth)
            saveLastAppState = bool(RuneSettingsKeys.saveLastAppState, fallback.saveLastAppState)
            showHoverTooltips = bool(RuneSettingsKeys.showHoverTooltips, fallback.showHoverTooltips)
            showSplitResizeHandles = bool(RuneSettingsKeys.showSplitResizeHandles, fallback.showSplitResizeHandles)
            simpleMode = bool(RuneSettingsKeys.simpleMode, fallback.simpleMode)
            skipClusterOnTabNavigationFromSections = bool(
                RuneSettingsKeys.skipClusterOnTabNavigationFromSections,
                fallback.skipClusterOnTabNavigationFromSections
            )
            appearanceThemeRaw = string(RuneSettingsKeys.appearanceTheme, fallback.appearanceThemeRaw)
            interfaceLanguageRaw = string(RuneSettingsKeys.interfaceLanguage, fallback.interfaceLanguageRaw)
            terminalFontSize = double(RuneSettingsKeys.terminalFontSize, fallback.terminalFontSize)
        }
    }

    @Published private(set) var values: Values
    private let defaults: UserDefaults
    nonisolated(unsafe) private var observer: NSObjectProtocol?

    init(defaults: UserDefaults = .standard) {
        self.defaults = defaults
        values = Values(defaults: defaults)
        observer = NotificationCenter.default.addObserver(
            forName: UserDefaults.didChangeNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            if Thread.isMainThread {
                MainActor.assumeIsolated { self?.reload() }
            } else {
                Task { @MainActor [weak self] in self?.reload() }
            }
        }
    }

    deinit {
        if let observer {
            NotificationCenter.default.removeObserver(observer)
        }
    }

    func reload() {
        let current = Values(defaults: defaults)
        if current != values {
            values = current
        }
    }

    func setSidebarWidth(_ width: Double) {
        defaults.set(width, forKey: RuneSettingsKeys.layoutSidebarWidth)
        reload()
    }

    func setDetailWidth(_ width: Double) {
        defaults.set(width, forKey: RuneSettingsKeys.layoutDetailWidth)
        reload()
    }

    func setPodNameColumnWidth(_ width: Double) {
        defaults.set(width, forKey: RuneSettingsKeys.layoutPodNameColumnWidth)
        reload()
    }
}
