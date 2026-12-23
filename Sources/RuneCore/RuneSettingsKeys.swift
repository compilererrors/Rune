import Foundation

/// UserDefaults keys for in-app preferences (Settings, gear menu).
public enum RuneSettingsKeys {
    public static let pendingLaunchAction = "rune.pendingLaunchAction"
    public static let pendingLaunchQuery = "rune.pendingLaunchQuery"
    /// When true, Rune restores the last namespace list from disk on launch and saves it again after a successful namespace refresh.
    public static let persistNamespaceListCache = "rune.settings.persistNamespaceListCache"
    /// When false, `DiagnosticsRecorder` does not emit unified logging lines.
    public static let diagnosticsLogging = "rune.settings.diagnosticsLogging"
    /// When true, `DiagnosticsRecorder.trace` appends detailed lines to `Rune/Logs/debug-trace.log` under Application Support.
    public static let verboseDebugTrace = "rune.settings.verboseDebugTrace"
    /// When true, after the active context snapshot finishes, Rune may warm overview cache for a few other contexts in the background (bounded).
    public static let backgroundPrefetchOtherContexts = "rune.settings.backgroundPrefetchOtherContexts"
    /// When true, Rune exposes a small in-memory demo cluster context and menu action for screenshots and first-run evaluation.
    public static let enableDemoCluster = "rune.settings.enableDemoCluster"
    public static let logsCustomPresetOneMode = "rune.settings.logs.customPresetOne.mode"
    public static let logsCustomPresetOneLines = "rune.settings.logs.customPresetOne.lines"
    public static let logsCustomPresetOneTimeValue = "rune.settings.logs.customPresetOne.timeValue"
    public static let logsCustomPresetOneTimeUnit = "rune.settings.logs.customPresetOne.timeUnit"
    public static let logsCustomPresetTwoMode = "rune.settings.logs.customPresetTwo.mode"
    public static let logsCustomPresetTwoLines = "rune.settings.logs.customPresetTwo.lines"
    public static let logsCustomPresetTwoTimeValue = "rune.settings.logs.customPresetTwo.timeValue"
    public static let logsCustomPresetTwoTimeUnit = "rune.settings.logs.customPresetTwo.timeUnit"
    public static let logsShowTimestamps = "rune.settings.logs.showTimestamps"
    public static let logsShowInsights = "rune.settings.logs.showInsights"
    public static let logsTintLevels = "rune.settings.logs.tintLevels"
    public static let podShowsLimitShare = "rune.settings.pods.showsLimitShare"
    public static let podShowsCPUShare = "rune.settings.pods.showsCPUShare"
    public static let podShowsMemoryShare = "rune.settings.pods.showsMemoryShare"
    public static let podColorEnabled = "rune.settings.pods.colorEnabled"
    public static let podColorBasis = "rune.settings.pods.colorBasis"
    public static let podColorScope = "rune.settings.pods.colorScope"
    public static let podColorWarningPercent = "rune.settings.pods.colorWarningPercent"
    public static let podColorCriticalPercent = "rune.settings.pods.colorCriticalPercent"
    public static let exportFolderBookmark = "rune.settings.export.folderBookmark"
    public static let exportFolderDisplayName = "rune.settings.export.folderDisplayName"
    public static let exportTextOpenerBundleIdentifier = "rune.settings.export.textOpenerBundleIdentifier"
    public static let exportArchiveOpenerBundleIdentifier = "rune.settings.export.archiveOpenerBundleIdentifier"
    public static let exportUsesPrivacySafeFilenames = "rune.settings.export.privacySafeFilenames"
    public static let keyBindingCommandPalette = "rune.settings.keybindings.commandPalette"
    public static let keyBindingFilterResources = "rune.settings.keybindings.filterResources"
    public static let keyBindingDescribe = "rune.settings.keybindings.describe"
    public static let keyBindingHistoryBack = "rune.settings.keybindings.historyBack"
    public static let keyBindingHistoryForward = "rune.settings.keybindings.historyForward"
    public static let keyBindingFocusPreviousPane = "rune.settings.keybindings.focusPreviousPane"
    public static let keyBindingFocusNextPane = "rune.settings.keybindings.focusNextPane"
    /// When true, pane tab navigation skips the cluster/context list between Sections and content.
    public static let skipClusterOnTabNavigationFromSections = "rune.settings.keybindings.skipClusterOnTabNavigationFromSections"
    public static let keyBindingLogs = "rune.settings.keybindings.logs"
    public static let keyBindingSaveLogs = "rune.settings.keybindings.saveLogs"
    public static let keyBindingSaveToExportFolder = "rune.settings.keybindings.saveToExportFolder"
    public static let keyBindingSaveAndOpen = "rune.settings.keybindings.saveAndOpen"
    public static let keyBindingShell = "rune.settings.keybindings.shell"
    public static let keyBindingEdit = "rune.settings.keybindings.edit"
    public static let keyBindingYAML = "rune.settings.keybindings.yaml"
    public static let keyBindingDelete = "rune.settings.keybindings.delete"
    public static let keyBindingPortForward = "rune.settings.keybindings.portForward"
    public static let keyBindingRollout = "rune.settings.keybindings.rollout"
    /// Persisted sidebar width in the 3-column shell.
    public static let layoutSidebarWidth = "rune.settings.layout.sidebarWidth"
    /// Persisted detail/inspector width in the 3-column shell.
    public static let layoutDetailWidth = "rune.settings.layout.detailWidth"
    /// Persisted sidebar visibility in the 3-column shell.
    public static let layoutSidebarVisible = "rune.settings.layout.sidebarVisible"
    /// Persisted detail/inspector visibility in the 3-column shell.
    public static let layoutDetailPaneVisible = "rune.settings.layout.detailPaneVisible"
    /// Persisted pod table name column width in the resource list.
    public static let layoutPodNameColumnWidth = "rune.settings.layout.podNameColumnWidth"
    /// Height of the Terminal section's shell, set with its resize grip; 0 sizes it automatically.
    public static let terminalShellHeight = "rune.settings.layout.terminalShellHeight"
    /// Symbol for pinned log tabs: "pin" (default) or "star".
    public static let tabPinSymbol = "rune.settings.tabs.pinSymbol"
    /// Base font size used by Rune's interface and monospaced terminal/editor surfaces.
    public static let terminalFontSize = "rune.settings.terminal.fontSize"
    public static let terminalFontSizeDefault = 12.0
    public static let terminalFontSizeMinimum = 10.0
    public static let terminalFontSizeMaximum = 20.0
    /// When true, describe and YAML inspector surfaces hide Kubernetes managedFields by default.
    public static let yamlShowsHiddenCharacters = "rune.settings.appearance.yamlShowsHiddenCharacters"
    public static let describeShowsHiddenCharacters = "rune.settings.appearance.describeShowsHiddenCharacters"
    public static let hideManagedFieldsByDefault = "rune.settings.appearance.hideManagedFieldsByDefault"
    /// When true, Rune favors a lighter, less dense interface and skips advanced optional panels.
    public static let simpleMode = "rune.settings.appearance.simpleMode"
    /// When true, an error from Kubernetes shows its whole message instead of its first line.
    public static let errorDetailsAlwaysExpanded = "rune.settings.errors.alwaysExpanded"
    /// How often an error message was opened by hand, until Rune has asked once about always expanding.
    public static let errorDetailsExpandCount = "rune.settings.errors.expandCount"
    /// Set once Rune has asked whether error messages should always be expanded.
    public static let errorDetailsAlwaysExpandAsked = "rune.settings.errors.alwaysExpandAsked"
    /// When true, Rune shows native hover help for explanatory labels and controls.
    public static let showHoverTooltips = "rune.settings.appearance.showHoverTooltips"
    /// When true, horizontally scrollable resource tables show a subtle glow at edges with hidden columns.
    public static let showResourceTableScrollEdgeGlow = "rune.settings.appearance.showResourceTableScrollEdgeGlow"
    /// When true, split column edges show a small grab handle next to the divider.
    public static let showSplitResizeHandles = "rune.settings.appearance.showSplitResizeHandles"
    /// BCP-47-ish language code for UI strings that have been migrated to Rune's local string catalog.
    public static let interfaceLanguage = "rune.settings.appearance.interfaceLanguage"
    public static let interfaceLanguageDefault = "en"
    public static let appearanceTheme = "rune.settings.appearance.theme"
    public static let appearanceThemeDefault = "native"
    public static let appearanceRecentThemes = "rune.settings.appearance.recentThemes"
    public static let appearanceRecentThemeLimit = 12
    /// When false, Rune records no shell commands, clears the kept ones and saves nothing to disk.
    public static let terminalCommandHistoryEnabled = "rune.settings.terminal.commandHistoryEnabled"
    /// How many shell commands the Commands tab keeps; 0 keeps none.
    public static let terminalCommandHistoryLimit = "rune.settings.terminal.commandHistoryLimit"
    public static let terminalCommandHistoryLimitDefault = 50
    public static let terminalCommandHistoryLimitMaximum = 1_000
    public static let terminalCommandHistory = "rune.terminal.commandHistory"
    public static let terminalCommonCommandsExpanded = "rune.terminal.commands.commonExpanded"
    public static let terminalCommandHistoryExpanded = "rune.terminal.commands.historyExpanded"
    public static let terminalScrollbackLineLimit = "rune.settings.terminal.scrollbackLineLimit"
    public static let terminalScrollbackLineLimitDefault = 60_000
    public static let terminalScrollbackLineLimitMinimum = 1_000
    public static let terminalScrollbackLineLimitMaximum = 200_000
    /// When true, Rune restores the latest safe workspace state on launch.
    ///
    /// The legacy storage key is intentionally retained so users who previously enabled
    /// terminal workspace restoration keep that choice when the setting is generalized.
    public static let saveLastAppState = "rune.settings.terminal.persistWorkspaceState"
    public static let persistTerminalWorkspaceState = saveLastAppState
    public static let rememberScopeViews = "rune.settings.session.rememberScopeViews"
    public static let rememberNavigationHistory = "rune.settings.session.rememberNavigationHistory"
    public static let sessionLogCacheEntryLimit = "rune.settings.performance.sessionLogCacheEntryLimit"
    public static let sessionLogCacheEntryLimitDefault = 128
    public static let sessionLogCacheEntryLimitMinimum = 16
    public static let resourceYAMLUndoSnapshotLimit = "rune.settings.performance.resourceYAMLUndoSnapshotLimit"
    public static let resourceYAMLUndoSnapshotLimitDefault = 64
    public static let resourceYAMLUndoSnapshotLimitMinimum = 8
    public static let writeSafetyRequireApplyDryRun = "rune.settings.writeSafety.requireApplyDryRun"
    public static let writeSafetyRequireRolloutDryRun = "rune.settings.writeSafety.requireRolloutDryRun"
    public static let writeSafetyRequireHelmDryRun = "rune.settings.writeSafety.requireHelmDryRun"
    public static let writeSafetyShowRollbackPlan = "rune.settings.writeSafety.showRollbackPlan"
    public static let writeSafetyRequireCopyableCommand = "rune.settings.writeSafety.requireCopyableCommand"
    public static let writeSafetyRequirePostActionVerification = "rune.settings.writeSafety.requirePostActionVerification"
    public static let writeSafetyRequireProductionSecondConfirmation = "rune.settings.writeSafety.requireProductionSecondConfirmation"
    public static let writeSafetyShowDestructiveCommandsInCommandPalette = "rune.settings.writeSafety.showDestructiveCommandsInCommandPalette"

    public static func clampedTerminalCommandHistoryLimit(_ value: Int) -> Int {
        min(terminalCommandHistoryLimitMaximum, max(0, value))
    }

    public static func clampedTerminalFontSize(_ value: Double) -> Double {
        min(terminalFontSizeMaximum, max(terminalFontSizeMinimum, value))
    }

    public static func clampedTerminalScrollbackLineLimit(_ value: Int) -> Int {
        min(terminalScrollbackLineLimitMaximum, max(terminalScrollbackLineLimitMinimum, value))
    }

    public static func clampedSessionLogCacheEntryLimit(_ value: Int) -> Int {
        max(sessionLogCacheEntryLimitMinimum, value)
    }

    public static func clampedResourceYAMLUndoSnapshotLimit(_ value: Int) -> Int {
        max(resourceYAMLUndoSnapshotLimitMinimum, value)
    }

    public static func normalizedAppearanceRecentThemes(_ rawValues: [String], limit: Int = appearanceRecentThemeLimit) -> [String] {
        guard limit > 0 else { return [] }

        var seen = Set<String>()
        var values: [String] = []
        for rawValue in rawValues {
            let value = rawValue.trimmingCharacters(in: .whitespacesAndNewlines)
            guard !value.isEmpty, seen.insert(value).inserted else { continue }
            values.append(value)
            if values.count == limit { break }
        }
        return values
    }

    public static func registerDefaults() {
        let customOne = RuneCustomLogPresetConfig.defaultValue(for: .one)
        let customTwo = RuneCustomLogPresetConfig.defaultValue(for: .two)
        UserDefaults.standard.register(defaults: [
            persistNamespaceListCache: true,
            pendingLaunchAction: "",
            diagnosticsLogging: true,
            verboseDebugTrace: false,
            backgroundPrefetchOtherContexts: false,
            enableDemoCluster: true,
            logsCustomPresetOneMode: customOne.mode.rawValue,
            logsCustomPresetOneLines: String(customOne.lines),
            logsCustomPresetOneTimeValue: String(customOne.timeValue),
            logsCustomPresetOneTimeUnit: customOne.timeUnit.rawValue,
            logsCustomPresetTwoMode: customTwo.mode.rawValue,
            logsCustomPresetTwoLines: String(customTwo.lines),
            logsCustomPresetTwoTimeValue: String(customTwo.timeValue),
            logsCustomPresetTwoTimeUnit: customTwo.timeUnit.rawValue,
            logsShowTimestamps: false,
            logsShowInsights: true,
            logsTintLevels: true,
            exportFolderDisplayName: "",
            exportTextOpenerBundleIdentifier: "",
            exportArchiveOpenerBundleIdentifier: "",
            exportUsesPrivacySafeFilenames: false,
            keyBindingCommandPalette: RuneKeyBindingAction.commandPalette.defaultShortcut.storageValue,
            keyBindingFilterResources: RuneKeyBindingAction.filterResources.defaultShortcut.storageValue,
            keyBindingDescribe: RuneKeyBindingAction.describe.defaultShortcut.storageValue,
            keyBindingHistoryBack: RuneKeyBindingAction.historyBack.defaultShortcut.storageValue,
            keyBindingHistoryForward: RuneKeyBindingAction.historyForward.defaultShortcut.storageValue,
            keyBindingFocusPreviousPane: RuneKeyBindingAction.focusPreviousPane.defaultShortcut.storageValue,
            keyBindingFocusNextPane: RuneKeyBindingAction.focusNextPane.defaultShortcut.storageValue,
            skipClusterOnTabNavigationFromSections: false,
            keyBindingLogs: RuneKeyBindingAction.logs.defaultShortcut.storageValue,
            keyBindingSaveLogs: RuneKeyBindingAction.saveLogs.defaultShortcut.storageValue,
            keyBindingSaveToExportFolder: RuneKeyBindingAction.saveToExportFolder.defaultShortcut.storageValue,
            keyBindingSaveAndOpen: RuneKeyBindingAction.saveAndOpen.defaultShortcut.storageValue,
            keyBindingShell: RuneKeyBindingAction.shell.defaultShortcut.storageValue,
            keyBindingEdit: RuneKeyBindingAction.edit.defaultShortcut.storageValue,
            keyBindingYAML: RuneKeyBindingAction.yaml.defaultShortcut.storageValue,
            keyBindingDelete: RuneKeyBindingAction.delete.defaultShortcut.storageValue,
            keyBindingPortForward: RuneKeyBindingAction.portForward.defaultShortcut.storageValue,
            keyBindingRollout: RuneKeyBindingAction.rollout.defaultShortcut.storageValue,
            layoutSidebarWidth: 280.0,
            layoutDetailWidth: 440.0,
            layoutSidebarVisible: true,
            layoutDetailPaneVisible: true,
            layoutPodNameColumnWidth: 280.0,
            terminalFontSize: terminalFontSizeDefault,
            terminalCommandHistoryEnabled: true,
            terminalCommandHistoryLimit: terminalCommandHistoryLimitDefault,
            terminalCommonCommandsExpanded: true,
            terminalCommandHistoryExpanded: true,
            yamlShowsHiddenCharacters: false,
            describeShowsHiddenCharacters: false,
            hideManagedFieldsByDefault: true,
            simpleMode: false,
            errorDetailsAlwaysExpanded: false,
            showHoverTooltips: true,
            showResourceTableScrollEdgeGlow: false,
            showSplitResizeHandles: true,
            interfaceLanguage: interfaceLanguageDefault,
            appearanceTheme: appearanceThemeDefault,
            appearanceRecentThemes: [appearanceThemeDefault],
            terminalScrollbackLineLimit: terminalScrollbackLineLimitDefault,
            saveLastAppState: true,
            rememberScopeViews: true,
            rememberNavigationHistory: false,
            sessionLogCacheEntryLimit: sessionLogCacheEntryLimitDefault,
            resourceYAMLUndoSnapshotLimit: resourceYAMLUndoSnapshotLimitDefault,
            writeSafetyRequireApplyDryRun: true,
            writeSafetyRequireRolloutDryRun: true,
            writeSafetyRequireHelmDryRun: true,
            writeSafetyShowRollbackPlan: true,
            writeSafetyRequireCopyableCommand: true,
            writeSafetyRequirePostActionVerification: true,
            writeSafetyRequireProductionSecondConfirmation: true,
            writeSafetyShowDestructiveCommandsInCommandPalette: false
        ])
    }
}

public enum RuneLaunchAction: String, Codable, Sendable {
    case authDoctor
    case commandPalette
    case recentContexts
    case savedWorkspaces
}

public struct RunePendingLaunchRequest: Equatable, Sendable {
    public let action: RuneLaunchAction
    public let query: String?

    public init(action: RuneLaunchAction, query: String? = nil) {
        self.action = action
        self.query = query?.trimmingCharacters(in: .whitespacesAndNewlines).nilIfEmpty
    }
}

public extension UserDefaults {
    var runePendingLaunchAction: RuneLaunchAction? {
        get {
            guard let raw = string(forKey: RuneSettingsKeys.pendingLaunchAction),
                  !raw.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            else { return nil }
            return RuneLaunchAction(rawValue: raw)
        }
        set {
            set(newValue?.rawValue ?? "", forKey: RuneSettingsKeys.pendingLaunchAction)
        }
    }

    var runePendingLaunchQuery: String? {
        get {
            string(forKey: RuneSettingsKeys.pendingLaunchQuery)?
                .trimmingCharacters(in: .whitespacesAndNewlines)
                .nilIfEmpty
        }
        set {
            let sanitized = Self.sanitizedPendingLaunchQuery(newValue)
            set(sanitized ?? "", forKey: RuneSettingsKeys.pendingLaunchQuery)
        }
    }

    func setRunePendingLaunchRequest(_ request: RunePendingLaunchRequest?) {
        runePendingLaunchAction = request?.action
        runePendingLaunchQuery = request?.query
    }

    func consumeRunePendingLaunchAction() -> RuneLaunchAction? {
        consumeRunePendingLaunchRequest()?.action
    }

    func consumeRunePendingLaunchRequest() -> RunePendingLaunchRequest? {
        guard let action = runePendingLaunchAction else {
            runePendingLaunchQuery = nil
            return nil
        }
        let request = RunePendingLaunchRequest(action: action, query: runePendingLaunchQuery)
        runePendingLaunchAction = nil
        runePendingLaunchQuery = nil
        return request
    }

    private static func sanitizedPendingLaunchQuery(_ query: String?) -> String? {
        let sanitized = query?
            .replacingOccurrences(of: "\n", with: " ")
            .replacingOccurrences(of: "\r", with: " ")
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .nilIfEmpty
        guard let sanitized else { return nil }
        return String(sanitized.prefix(160))
    }

    var runePersistNamespaceListCache: Bool {
        get { (object(forKey: RuneSettingsKeys.persistNamespaceListCache) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.persistNamespaceListCache) }
    }

    var runeDiagnosticsLogging: Bool {
        get { (object(forKey: RuneSettingsKeys.diagnosticsLogging) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.diagnosticsLogging) }
    }

    var runeVerboseDebugTrace: Bool {
        get { (object(forKey: RuneSettingsKeys.verboseDebugTrace) as? Bool) ?? false }
        set { set(newValue, forKey: RuneSettingsKeys.verboseDebugTrace) }
    }

    var runeBackgroundPrefetchOtherContexts: Bool {
        get { (object(forKey: RuneSettingsKeys.backgroundPrefetchOtherContexts) as? Bool) ?? false }
        set { set(newValue, forKey: RuneSettingsKeys.backgroundPrefetchOtherContexts) }
    }

    var runeEnableDemoCluster: Bool {
        get {
            guard object(forKey: RuneSettingsKeys.enableDemoCluster) != nil else { return true }
            return bool(forKey: RuneSettingsKeys.enableDemoCluster)
        }
        set { set(newValue, forKey: RuneSettingsKeys.enableDemoCluster) }
    }

    var runeLayoutSidebarVisible: Bool {
        get { (object(forKey: RuneSettingsKeys.layoutSidebarVisible) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.layoutSidebarVisible) }
    }

    var runeLayoutDetailPaneVisible: Bool {
        get { (object(forKey: RuneSettingsKeys.layoutDetailPaneVisible) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.layoutDetailPaneVisible) }
    }

    var runeTerminalFontSize: Double {
        get {
            let raw = (object(forKey: RuneSettingsKeys.terminalFontSize) as? Double)
                ?? RuneSettingsKeys.terminalFontSizeDefault
            return RuneSettingsKeys.clampedTerminalFontSize(raw)
        }
        set {
            set(RuneSettingsKeys.clampedTerminalFontSize(newValue), forKey: RuneSettingsKeys.terminalFontSize)
        }
    }

    var runeTerminalScrollbackLineLimit: Int {
        get {
            let raw = (object(forKey: RuneSettingsKeys.terminalScrollbackLineLimit) as? Int)
                ?? RuneSettingsKeys.terminalScrollbackLineLimitDefault
            return RuneSettingsKeys.clampedTerminalScrollbackLineLimit(raw)
        }
        set {
            set(
                RuneSettingsKeys.clampedTerminalScrollbackLineLimit(newValue),
                forKey: RuneSettingsKeys.terminalScrollbackLineLimit
            )
        }
    }

    /// Show the time the kubelet read each log line in front of it.
    var runeLogsShowTimestamps: Bool {
        get { bool(forKey: RuneSettingsKeys.logsShowTimestamps) }
        set { set(newValue, forKey: RuneSettingsKeys.logsShowTimestamps) }
    }

    var runeSaveLastAppState: Bool {
        get { (object(forKey: RuneSettingsKeys.saveLastAppState) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.saveLastAppState) }
    }

    var runeRememberNavigationHistory: Bool {
        runeSaveLastAppState && bool(forKey: RuneSettingsKeys.rememberNavigationHistory)
    }

    var runeRememberScopeViews: Bool {
        runeSaveLastAppState && (object(forKey: RuneSettingsKeys.rememberScopeViews) as? Bool ?? true)
    }

    var runePersistTerminalWorkspaceState: Bool {
        get { runeSaveLastAppState }
        set { runeSaveLastAppState = newValue }
    }

    var runeSessionLogCacheEntryLimit: Int {
        get {
            let raw = (object(forKey: RuneSettingsKeys.sessionLogCacheEntryLimit) as? Int)
                ?? RuneSettingsKeys.sessionLogCacheEntryLimitDefault
            return RuneSettingsKeys.clampedSessionLogCacheEntryLimit(raw)
        }
        set {
            set(
                RuneSettingsKeys.clampedSessionLogCacheEntryLimit(newValue),
                forKey: RuneSettingsKeys.sessionLogCacheEntryLimit
            )
        }
    }

    var runeResourceYAMLUndoSnapshotLimit: Int {
        get {
            let raw = (object(forKey: RuneSettingsKeys.resourceYAMLUndoSnapshotLimit) as? Int)
                ?? RuneSettingsKeys.resourceYAMLUndoSnapshotLimitDefault
            return RuneSettingsKeys.clampedResourceYAMLUndoSnapshotLimit(raw)
        }
        set {
            set(
                RuneSettingsKeys.clampedResourceYAMLUndoSnapshotLimit(newValue),
                forKey: RuneSettingsKeys.resourceYAMLUndoSnapshotLimit
            )
        }
    }

    var runeHideManagedFieldsByDefault: Bool {
        get { (object(forKey: RuneSettingsKeys.hideManagedFieldsByDefault) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.hideManagedFieldsByDefault) }
    }

    var runeSimpleMode: Bool {
        get { (object(forKey: RuneSettingsKeys.simpleMode) as? Bool) ?? false }
        set { set(newValue, forKey: RuneSettingsKeys.simpleMode) }
    }

    var runeShowHoverTooltips: Bool {
        get { (object(forKey: RuneSettingsKeys.showHoverTooltips) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.showHoverTooltips) }
    }

    var runeShowResourceTableScrollEdgeGlow: Bool {
        get { (object(forKey: RuneSettingsKeys.showResourceTableScrollEdgeGlow) as? Bool) ?? false }
        set { set(newValue, forKey: RuneSettingsKeys.showResourceTableScrollEdgeGlow) }
    }

    var runeShowSplitResizeHandles: Bool {
        get { (object(forKey: RuneSettingsKeys.showSplitResizeHandles) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.showSplitResizeHandles) }
    }

    var runeInterfaceLanguage: String {
        get {
            (object(forKey: RuneSettingsKeys.interfaceLanguage) as? String)
                ?? RuneSettingsKeys.interfaceLanguageDefault
        }
        set { set(newValue, forKey: RuneSettingsKeys.interfaceLanguage) }
    }

    var runeExportFolderBookmarkData: Data? {
        get { data(forKey: RuneSettingsKeys.exportFolderBookmark) }
        set {
            if let newValue {
                set(newValue, forKey: RuneSettingsKeys.exportFolderBookmark)
            } else {
                removeObject(forKey: RuneSettingsKeys.exportFolderBookmark)
            }
        }
    }

    var runeExportFolderDisplayName: String {
        get { (object(forKey: RuneSettingsKeys.exportFolderDisplayName) as? String) ?? "" }
        set { set(newValue.trimmingCharacters(in: .whitespacesAndNewlines), forKey: RuneSettingsKeys.exportFolderDisplayName) }
    }

    var runeExportTextOpenerBundleIdentifier: String? {
        get { Self.normalizedOptionalString(object(forKey: RuneSettingsKeys.exportTextOpenerBundleIdentifier) as? String) }
        set { set(newValue?.trimmingCharacters(in: .whitespacesAndNewlines) ?? "", forKey: RuneSettingsKeys.exportTextOpenerBundleIdentifier) }
    }

    var runeExportArchiveOpenerBundleIdentifier: String? {
        get { Self.normalizedOptionalString(object(forKey: RuneSettingsKeys.exportArchiveOpenerBundleIdentifier) as? String) }
        set { set(newValue?.trimmingCharacters(in: .whitespacesAndNewlines) ?? "", forKey: RuneSettingsKeys.exportArchiveOpenerBundleIdentifier) }
    }

    var runeExportUsesPrivacySafeFilenames: Bool {
        get { (object(forKey: RuneSettingsKeys.exportUsesPrivacySafeFilenames) as? Bool) ?? false }
        set { set(newValue, forKey: RuneSettingsKeys.exportUsesPrivacySafeFilenames) }
    }

    var runeTerminalCommandHistoryEnabled: Bool {
        get { (object(forKey: RuneSettingsKeys.terminalCommandHistoryEnabled) as? Bool) ?? true }
        set {
            set(newValue, forKey: RuneSettingsKeys.terminalCommandHistoryEnabled)
            if !newValue { removeObject(forKey: RuneSettingsKeys.terminalCommandHistory) }
        }
    }

    /// The command history limit in effect: 0 while history is turned off.
    var runeEffectiveTerminalCommandHistoryLimit: Int {
        guard runeTerminalCommandHistoryEnabled else { return 0 }
        let stored = object(forKey: RuneSettingsKeys.terminalCommandHistoryLimit) as? Int
        return RuneSettingsKeys.clampedTerminalCommandHistoryLimit(stored ?? RuneSettingsKeys.terminalCommandHistoryLimitDefault)
    }

    var runeAppearanceRecentThemes: [String] {
        get {
            RuneSettingsKeys.normalizedAppearanceRecentThemes(
                stringArray(forKey: RuneSettingsKeys.appearanceRecentThemes) ?? [RuneSettingsKeys.appearanceThemeDefault]
            )
        }
        set {
            set(
                RuneSettingsKeys.normalizedAppearanceRecentThemes(newValue),
                forKey: RuneSettingsKeys.appearanceRecentThemes
            )
        }
    }

    private static func normalizedOptionalString(_ value: String?) -> String? {
        guard let trimmed = value?.trimmingCharacters(in: .whitespacesAndNewlines), !trimmed.isEmpty else {
            return nil
        }
        return trimmed
    }

    func recordRuneAppearanceTheme(_ themeID: String, limit: Int = RuneSettingsKeys.appearanceRecentThemeLimit) {
        let value = themeID.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !value.isEmpty else { return }

        let normalized = RuneSettingsKeys.normalizedAppearanceRecentThemes(
            [value] + runeAppearanceRecentThemes.filter { $0 != value },
            limit: limit
        )
        set(normalized, forKey: RuneSettingsKeys.appearanceRecentThemes)
    }

    var runeWriteSafetyRequireApplyDryRun: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyRequireApplyDryRun) }
    }

    var runeWriteSafetyRequireRolloutDryRun: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyRequireRolloutDryRun) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyRequireRolloutDryRun) }
    }

    var runeWriteSafetyRequireHelmDryRun: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyRequireHelmDryRun) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyRequireHelmDryRun) }
    }

    var runeWriteSafetyShowRollbackPlan: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyShowRollbackPlan) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyShowRollbackPlan) }
    }

    var runeWriteSafetyRequireCopyableCommand: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyRequireCopyableCommand) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyRequireCopyableCommand) }
    }

    var runeWriteSafetyRequirePostActionVerification: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyRequirePostActionVerification) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyRequirePostActionVerification) }
    }

    var runeWriteSafetyRequireProductionSecondConfirmation: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyRequireProductionSecondConfirmation) as? Bool) ?? true }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyRequireProductionSecondConfirmation) }
    }

    var runeWriteSafetyShowDestructiveCommandsInCommandPalette: Bool {
        get { (object(forKey: RuneSettingsKeys.writeSafetyShowDestructiveCommandsInCommandPalette) as? Bool) ?? false }
        set { set(newValue, forKey: RuneSettingsKeys.writeSafetyShowDestructiveCommandsInCommandPalette) }
    }

    func runeCustomLogPresetConfig(slot: RuneCustomLogPresetSlot) -> RuneCustomLogPresetConfig {
        let keys = runeCustomLogPresetKeys(for: slot)
        let defaults = RuneCustomLogPresetConfig.defaultValue(for: slot)

        let modeRaw = object(forKey: keys.mode) as? String
        let mode = modeRaw.flatMap(RuneCustomLogPresetMode.init(rawValue:)) ?? defaults.mode

        let lines = runeCustomLogPresetInteger(
            forKey: keys.lines,
            missingValue: defaults.lines
        )

        let timeValue = runeCustomLogPresetInteger(
            forKey: keys.timeValue,
            missingValue: defaults.timeValue
        )

        let unitRaw = object(forKey: keys.timeUnit) as? String
        let unit = unitRaw.flatMap(RuneCustomLogPresetTimeUnit.init(rawValue:)) ?? defaults.timeUnit

        return RuneCustomLogPresetConfig(
            mode: mode,
            lines: lines,
            timeValue: timeValue,
            timeUnit: unit
        )
    }

    private func runeCustomLogPresetInteger(forKey key: String, missingValue: Int) -> Int {
        guard let storedValue = object(forKey: key) else {
            return missingValue
        }
        let rawValue: String
        if let string = storedValue as? String {
            rawValue = string
        } else if let number = storedValue as? NSNumber {
            rawValue = number.stringValue
        } else {
            return 1
        }
        return RuneCustomLogPresetConfig.normalizedPositiveInteger(rawValue)
    }

    private func runeCustomLogPresetKeys(for slot: RuneCustomLogPresetSlot) -> (mode: String, lines: String, timeValue: String, timeUnit: String) {
        switch slot {
        case .one:
            return (
                mode: RuneSettingsKeys.logsCustomPresetOneMode,
                lines: RuneSettingsKeys.logsCustomPresetOneLines,
                timeValue: RuneSettingsKeys.logsCustomPresetOneTimeValue,
                timeUnit: RuneSettingsKeys.logsCustomPresetOneTimeUnit
            )
        case .two:
            return (
                mode: RuneSettingsKeys.logsCustomPresetTwoMode,
                lines: RuneSettingsKeys.logsCustomPresetTwoLines,
                timeValue: RuneSettingsKeys.logsCustomPresetTwoTimeValue,
                timeUnit: RuneSettingsKeys.logsCustomPresetTwoTimeUnit
            )
        }
    }
}

private extension String {
    var nilIfEmpty: String? {
        isEmpty ? nil : self
    }
}
