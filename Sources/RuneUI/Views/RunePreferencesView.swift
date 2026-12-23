import AppKit
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneStore
import SwiftUI
import UniformTypeIdentifiers

private final class RuneSettingsWindowConfigurationView: NSView {
    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        window?.collectionBehavior.formUnion([.fullScreenAuxiliary, .moveToActiveSpace])
    }
}

private struct RuneSettingsWindowConfigurator: NSViewRepresentable {
    func makeNSView(context: Context) -> NSView {
        RuneSettingsWindowConfigurationView()
    }

    func updateNSView(_ nsView: NSView, context: Context) {}
}

private struct SettingsHelpButton: View {
    let text: String
    @State private var isPopoverPresented = false
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneIconButton(
            language.text(.settingsMoreInfo),
            systemImage: "questionmark.circle",
            help: text
        ) {
            isPopoverPresented.toggle()
        }
        .popover(isPresented: $isPopoverPresented, arrowEdge: .top) {
            Text(text)
                .runeText(.micro)
                .foregroundStyle(.runePrimary)
                .frame(width: 280, alignment: .leading)
                .padding(RuneSpacing.inset)
                .runePointerCursor()
        }
        .accessibilityHint(text)
    }
}

enum RuneSettingsMetrics {
    static let pageMaxWidth: CGFloat = 760
    static let pageHorizontalPadding: CGFloat = 20
    static let pageVerticalPadding: CGFloat = 16
    static let pageSpacing: CGFloat = 14
    static let sectionSpacing: CGFloat = 12
    static let sectionCardPadding: CGFloat = 14
    static let rowMinHeight: CGFloat = 38
    static let rowControlSpacing: CGFloat = 12
    static let rowControlColumnWidth: CGFloat = 260
    static let rowLabelMinWidth: CGFloat = 240
    static let stackedRowSpacing: CGFloat = 8
    static let compactControlHeight: CGFloat = RuneUILayoutMetrics.inspectorToolbarControlMinHeight
    static let compactMenuControlWidth: CGFloat = 190
}

private struct RuneSettingsRowLayout: Layout {
    let forceStacked: Bool

    private var minimumHorizontalWidth: CGFloat {
        RuneSettingsMetrics.rowLabelMinWidth
            + RuneSettingsMetrics.rowControlSpacing
            + RuneSettingsMetrics.rowControlColumnWidth
    }

    func sizeThatFits(
        proposal: ProposedViewSize,
        subviews: Subviews,
        cache _: inout ()
    ) -> CGSize {
        guard subviews.count == 2 else { return .zero }
        let width = max(0, proposal.width ?? minimumHorizontalWidth)

        if usesStackedLayout(availableWidth: width) {
            let labelSize = subviews[0].sizeThatFits(
                ProposedViewSize(width: width, height: nil)
            )
            let controlWidth = min(width, RuneSettingsMetrics.rowControlColumnWidth)
            let controlSize = subviews[1].sizeThatFits(
                ProposedViewSize(width: controlWidth, height: nil)
            )
            return CGSize(
                width: width,
                height: max(
                    RuneSettingsMetrics.rowMinHeight,
                    labelSize.height + RuneSettingsMetrics.stackedRowSpacing + controlSize.height
                )
            )
        }

        let labelWidth = max(
            RuneSettingsMetrics.rowLabelMinWidth,
            width - RuneSettingsMetrics.rowControlSpacing - RuneSettingsMetrics.rowControlColumnWidth
        )
        let labelSize = subviews[0].sizeThatFits(
            ProposedViewSize(width: labelWidth, height: nil)
        )
        let controlSize = subviews[1].sizeThatFits(
            ProposedViewSize(width: RuneSettingsMetrics.rowControlColumnWidth, height: nil)
        )
        return CGSize(
            width: width,
            height: max(RuneSettingsMetrics.rowMinHeight, labelSize.height, controlSize.height)
        )
    }

    func placeSubviews(
        in bounds: CGRect,
        proposal _: ProposedViewSize,
        subviews: Subviews,
        cache _: inout ()
    ) {
        guard subviews.count == 2 else { return }

        if usesStackedLayout(availableWidth: bounds.width) {
            let labelSize = subviews[0].sizeThatFits(
                ProposedViewSize(width: bounds.width, height: nil)
            )
            subviews[0].place(
                at: bounds.origin,
                anchor: .topLeading,
                proposal: ProposedViewSize(width: bounds.width, height: labelSize.height)
            )

            let controlWidth = min(bounds.width, RuneSettingsMetrics.rowControlColumnWidth)
            subviews[1].place(
                at: CGPoint(
                    x: bounds.minX,
                    y: bounds.minY + labelSize.height + RuneSettingsMetrics.stackedRowSpacing
                ),
                anchor: .topLeading,
                proposal: ProposedViewSize(width: controlWidth, height: nil)
            )
            return
        }

        let labelWidth = max(
            RuneSettingsMetrics.rowLabelMinWidth,
            bounds.width - RuneSettingsMetrics.rowControlSpacing - RuneSettingsMetrics.rowControlColumnWidth
        )
        subviews[0].place(
            at: bounds.origin,
            anchor: .topLeading,
            proposal: ProposedViewSize(width: labelWidth, height: nil)
        )
        subviews[1].place(
            at: CGPoint(x: bounds.maxX, y: bounds.minY),
            anchor: .topTrailing,
            proposal: ProposedViewSize(width: RuneSettingsMetrics.rowControlColumnWidth, height: nil)
        )
    }

    private func usesStackedLayout(availableWidth: CGFloat) -> Bool {
        forceStacked || availableWidth < minimumHorizontalWidth
    }
}

struct RuneSettingsAdaptiveRow<LabelContent: View, Control: View>: View {
    @ViewBuilder let labelContent: LabelContent
    @ViewBuilder let control: Control
    @Environment(\.dynamicTypeSize) private var dynamicTypeSize

    init(
        @ViewBuilder label: () -> LabelContent,
        @ViewBuilder control: () -> Control
    ) {
        self.labelContent = label()
        self.control = control()
    }

    var body: some View {
        RuneSettingsRowLayout(forceStacked: dynamicTypeSize.isAccessibilitySize) {
            labelContent
                .frame(
                    minWidth: RuneSettingsMetrics.rowLabelMinWidth,
                    maxWidth: .infinity,
                    alignment: .leading
                )

            control
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .frame(minHeight: RuneSettingsMetrics.rowMinHeight)
    }
}

private struct ExportOpenerRecommendation {
    let appName: String
    let kind: ConfiguredExportFileKind
}

private struct DetectedExportOpener {
    let appName: String
    let bundleIdentifier: String
}

struct RuneSettingsMenuLabel: View {
    let title: String
    let systemImage: String
    var subtitle: String? = nil

    var body: some View {
        HStack(spacing: RuneSpacing.xs) {
            Image(systemName: systemImage)
                .runeInterfaceFont(weight: .semibold)
                .foregroundStyle(.runeSecondary)
                .frame(width: 18)

            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                Text(title)
                    .runeInterfaceFont(weight: .medium)
                    .foregroundStyle(.runePrimary)
                    .lineLimit(1)
                    .truncationMode(.middle)

                if let subtitle {
                    Text(subtitle)
                        .runeInterfaceFont(relativeSize: -2)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(1)
                }
            }

            Spacer(minLength: 8)
        }
        .frame(minHeight: RuneSettingsMetrics.compactControlHeight)
        .frame(maxWidth: .infinity, alignment: .leading)
        .help(resolvedHelpText)
    }

    var resolvedHelpText: String {
        subtitle.map { "\(title) — \($0)" } ?? title
    }
}

struct RuneThemeSelectorCard: View {
    let theme: RuneResolvedTheme
    let isSelected: Bool
    let action: () -> Void
    @Environment(\.runeLanguage) private var language

    private var presentation: RuneThemePresentation { RuneThemePresentation(theme: theme, language: language) }
    private var palette: RuneThemePalette { presentation.palette }
    private var cardBackground: Color {
        RuneThemeContrast.RGB(NSColor(palette.accentFill))
            .over(RuneThemeContrast.RGB(NSColor(palette.inset)), opacity: isSelected ? 0.18 : 0).color
    }
    private var iconBackground: Color {
        RuneThemeContrast.RGB(NSColor(palette.accentFill))
            .over(RuneThemeContrast.RGB(NSColor(cardBackground)), opacity: 0.13).color
    }
    private func accentInk(over background: Color) -> Color {
        Color(nsColor: RuneThemeContrast.readable(NSColor(palette.accentFill), over: [NSColor(background)]))
    }

    var body: some View {
        Button(action: action) {
            VStack(alignment: .leading, spacing: RuneSpacing.sm) {
                HStack(alignment: .top, spacing: RuneSpacing.inset) {
                    Image(systemName: presentation.appearanceSymbol)
                        .runeText(.sectionTitle)
                        .foregroundStyle(accentInk(over: iconBackground))
                        .frame(width: 26, height: 26)
                        .background(iconBackground, in: Circle())
                        .help(presentation.appearanceTitle)

                    VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                        Text(presentation.title)
                            .runeText(.microEmphasis)
                            .foregroundStyle(palette.foreground)
                            .lineLimit(2)
                            .fixedSize(horizontal: false, vertical: true)
                        Text(presentation.sourceSummary)
                            .runeText(.micro)
                            .foregroundStyle(palette.secondaryText)
                            .lineLimit(1)
                    }

                    Spacer(minLength: 8)

                    if isSelected {
                        Image(systemName: "checkmark.circle.fill")
                            .font(.system(size: RuneGlyphSize.tile, weight: .semibold))
                            .foregroundStyle(accentInk(over: cardBackground))
                    }
                }

                swatches
            }
            .padding(RuneSpacing.sm)
            .frame(maxWidth: .infinity, minHeight: 96, alignment: .leading)
            .background(
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius, style: .continuous)
                    .fill(cardBackground)
            )
            .overlay(
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius, style: .continuous)
                    .strokeBorder(
                        isSelected ? palette.focusRing : palette.stroke.opacity(0.44),
                        lineWidth: isSelected ? 1.5 : 1
                    )
            )
            .contentShape(
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius, style: .continuous)
            )
        }
        .buttonStyle(.plain)
        .help("\(presentation.title) — \(presentation.sourceSummary)")
        .accessibilityLabel(presentation.title)
        .accessibilityValue(isSelected ? language.text(.settingsThemeSelected) : presentation.appearanceTitle)
    }

    private var swatches: some View {
        HStack(spacing: RuneSpacing.tight) {
            swatch(palette.window)
            swatch(palette.panel)
            swatch(palette.accentFill)
            swatch(palette.success)
            swatch(palette.warning)
            swatch(palette.danger)
        }
        .accessibilityLabel(language.text(.settingsThemeColors))
    }

    private func swatch(_ color: Color) -> some View {
        RoundedRectangle(cornerRadius: RuneRadius.indicator, style: .continuous)
            .fill(color)
            .frame(width: 22, height: 14)
            .overlay(
                RoundedRectangle(cornerRadius: RuneRadius.indicator, style: .continuous)
                    .strokeBorder(Color.primary.opacity(0.10), lineWidth: 1)
            )
    }
}

struct RuneSettingsIntegerLimitEditor: View {
    let title: String
    let value: Binding<Int>
    let valueSuffix: String
    /// The amount with its unit ("60,000 lines"), for help text.
    var valueCount: RuneLocalizedPluralKey? = nil
    let step: Int
    let placeholder: String
    let defaultValue: Int
    let detail: String
    let normalize: (Int) -> Int
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneSettingsAdaptiveRow {
            VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                Text(title)
                    .runeText(.body)
                    .foregroundStyle(.runePrimary)
                Text(detail)
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
        } control: {
            HStack(spacing: RuneSpacing.xs) {
                // In a form a text field's title becomes a label beside it, so the
                // title is hidden and the placeholder is the prompt.
                TextField(title, value: normalizedBinding, format: .number, prompt: Text(placeholder))
                    .labelsHidden()
                    .textFieldStyle(RuneControlTextFieldStyle())
                    .runeInterfaceFont(design: .monospaced)
                    .multilineTextAlignment(.trailing)
                    .frame(width: 76)
                    .accessibilityLabel(language.text(.settingsLimitValueAccessibility, ["title": title]))

                Stepper(language.text(.settingsLimitAdjust, ["title": title]), value: normalizedBinding, step: step)
                    .labelsHidden()
                    .help(language.text(.settingsLimitAdjustHelp, [
                        "title": title, "step": "\(step)", "value": valueText(normalizedValue)
                    ]))

                Text(valueSuffix)
                    .runeInterfaceFont(relativeSize: -1)
                    .foregroundStyle(.runeSecondary)
                    .lineLimit(1)

                Spacer(minLength: 0)

                Button(language.text(.settingsReset)) {
                    value.wrappedValue = defaultValue
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .help(language.text(.settingsLimitRestoreHelp, ["title": title, "value": valueText(defaultValue)]))
            }
        }
    }

    private var normalizedValue: Int {
        normalize(value.wrappedValue)
    }

    private func valueText(_ amount: Int) -> String {
        guard let valueCount else { return "\(amount) \(valueSuffix)" }
        return language.text(valueCount, count: amount)
    }

    private var normalizedBinding: Binding<Int> {
        Binding(
            get: { normalizedValue },
            set: { value.wrappedValue = normalize($0) }
        )
    }
}

/// Settings window content.
public struct RunePreferencesView: View {
    @ViewBuilder
    private func settingsPaneContent(_ pane: PreferencesPane) -> some View {
        switch pane {
        case .general: generalSettingsForm
        case .themes: themesSettingsForm
        case .keyBindings: keyBindingsSettingsForm
        case .logs: logsSettingsForm
        case .safety: safetySettingsForm
        case .diagnostics: diagnosticsSettingsForm
        case .performance: performanceSettingsForm
        }
    }

    private enum PreferencesPane: String, CaseIterable, Identifiable {
        case general
        case themes
        case keyBindings
        case logs
        case safety
        case diagnostics
        case performance

        var id: String { rawValue }

        func title(_ t: (RuneLocalizedStringKey) -> String) -> String {
            switch self {
            case .general: return t(.settingsGeneral)
            case .themes: return t(.settingsThemes)
            case .keyBindings: return t(.settingsKeyBindings)
            case .logs: return t(.settingsLogs)
            case .safety: return t(.settingsSafety)
            case .diagnostics: return t(.settingsDiagnostics)
            case .performance: return t(.settingsPerformance)
            }
        }

        var symbol: String {
            switch self {
            case .general: return "gearshape"
            case .themes: return "paintpalette"
            case .keyBindings: return "keyboard"
            case .logs: return "text.alignleft"
            case .safety: return "lock.shield"
            case .diagnostics: return "stethoscope"
            case .performance: return "speedometer"
            }
        }
    }

    @Environment(\.dynamicTypeSize) private var dynamicTypeSize
    @State private var selectedPane: PreferencesPane = .general
    @AppStorage(RuneSettingsKeys.persistNamespaceListCache) private var persistNamespaceListCache = true
    @AppStorage(RuneSettingsKeys.diagnosticsLogging) private var diagnosticsLogging = true
    @AppStorage(RuneSettingsKeys.errorDetailsAlwaysExpanded) private var errorDetailsAlwaysExpanded = false
    @AppStorage(RuneSettingsKeys.verboseDebugTrace) private var verboseDebugTrace = false
    @AppStorage(RuneSettingsKeys.backgroundPrefetchOtherContexts) private var backgroundPrefetchOtherContexts = false
    @AppStorage(RuneSettingsKeys.enableDemoCluster) private var enableDemoCluster = true
    @AppStorage(RuneSettingsKeys.skipClusterOnTabNavigationFromSections) private var skipClusterOnTabNavigationFromSections = false
    @AppStorage(RuneSettingsKeys.logsShowTimestamps) private var logsShowTimestamps = false
    @AppStorage(RuneSettingsKeys.logsCustomPresetOneMode) private var customOneModeRaw =
        RuneCustomLogPresetConfig.defaultValue(for: .one).mode.rawValue
    @AppStorage(RuneSettingsKeys.logsCustomPresetOneLines) private var customOneLinesRaw =
        String(RuneCustomLogPresetConfig.defaultValue(for: .one).lines)
    @AppStorage(RuneSettingsKeys.logsCustomPresetOneTimeValue) private var customOneTimeValueRaw =
        String(RuneCustomLogPresetConfig.defaultValue(for: .one).timeValue)
    @AppStorage(RuneSettingsKeys.logsCustomPresetOneTimeUnit) private var customOneTimeUnitRaw =
        RuneCustomLogPresetConfig.defaultValue(for: .one).timeUnit.rawValue
    @AppStorage(RuneSettingsKeys.logsCustomPresetTwoMode) private var customTwoModeRaw =
        RuneCustomLogPresetConfig.defaultValue(for: .two).mode.rawValue
    @AppStorage(RuneSettingsKeys.logsCustomPresetTwoLines) private var customTwoLinesRaw =
        String(RuneCustomLogPresetConfig.defaultValue(for: .two).lines)
    @AppStorage(RuneSettingsKeys.logsCustomPresetTwoTimeValue) private var customTwoTimeValueRaw =
        String(RuneCustomLogPresetConfig.defaultValue(for: .two).timeValue)
    @AppStorage(RuneSettingsKeys.logsCustomPresetTwoTimeUnit) private var customTwoTimeUnitRaw =
        RuneCustomLogPresetConfig.defaultValue(for: .two).timeUnit.rawValue
    @AppStorage(RuneSettingsKeys.exportFolderDisplayName) private var exportFolderDisplayName = ""
    @AppStorage(RuneSettingsKeys.exportTextOpenerBundleIdentifier) private var exportTextOpenerBundleIdentifier = ""
    @AppStorage(RuneSettingsKeys.exportArchiveOpenerBundleIdentifier) private var exportArchiveOpenerBundleIdentifier = ""
    @AppStorage(RuneSettingsKeys.exportUsesPrivacySafeFilenames) private var exportUsesPrivacySafeFilenames = false
    @AppStorage(RuneSettingsKeys.terminalFontSize) private var terminalFontSize = RuneSettingsKeys.terminalFontSizeDefault
    @AppStorage(RuneSettingsKeys.tabPinSymbol) private var tabPinSymbolRaw = RuneTabPinSymbol.pin.rawValue
    @AppStorage(RuneSettingsKeys.hideManagedFieldsByDefault) private var hideManagedFieldsByDefault = true
    @AppStorage(RuneSettingsKeys.simpleMode) private var simpleMode = false
    @AppStorage(RuneSettingsKeys.showHoverTooltips) private var showHoverTooltips = true
    @AppStorage(RuneSettingsKeys.podColorEnabled) private var podColorEnabled = false
    @AppStorage(RuneSettingsKeys.podColorBasis) private var podColorBasisRaw = PodColorRule.Basis.memory.rawValue
    @AppStorage(RuneSettingsKeys.podColorScope) private var podColorScopeRaw = PodColorRule.Scope.value.rawValue
    @AppStorage(RuneSettingsKeys.podColorWarningPercent) private var podColorWarningPercent = PodColorRule.defaultWarningPercent
    @AppStorage(RuneSettingsKeys.podColorCriticalPercent) private var podColorCriticalPercent = PodColorRule.defaultCriticalPercent
    @AppStorage(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showResourceTableScrollEdgeGlow = false
    @AppStorage(RuneSettingsKeys.showSplitResizeHandles) private var showSplitResizeHandles = true
    @AppStorage(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @AppStorage(RuneSettingsKeys.appearanceTheme) private var appearanceThemeRaw = RuneSettingsKeys.appearanceThemeDefault
    @AppStorage(RuneSettingsKeys.terminalScrollbackLineLimit) private var terminalScrollbackLineLimit =
        RuneSettingsKeys.terminalScrollbackLineLimitDefault
    @AppStorage(RuneSettingsKeys.terminalCommandHistoryEnabled) private var terminalCommandHistoryEnabled = true
    @AppStorage(RuneSettingsKeys.terminalCommandHistoryLimit) private var terminalCommandHistoryLimit =
        RuneSettingsKeys.terminalCommandHistoryLimitDefault
    @AppStorage(RuneSettingsKeys.saveLastAppState) private var saveLastAppState = true
    @AppStorage(RuneSettingsKeys.rememberScopeViews) private var rememberScopeViews = true
    @AppStorage(RuneSettingsKeys.rememberNavigationHistory) private var rememberNavigationHistory = false
    private let inklineRecommendation = ExportOpenerRecommendation(appName: "Inkline", kind: .plainText)
    private let quikZipRecommendation = ExportOpenerRecommendation(appName: "QuikZip", kind: .archive)
    @AppStorage(RuneSettingsKeys.sessionLogCacheEntryLimit) private var sessionLogCacheEntryLimit =
        RuneSettingsKeys.sessionLogCacheEntryLimitDefault
    @AppStorage(RuneSettingsKeys.resourceYAMLUndoSnapshotLimit) private var resourceYAMLUndoSnapshotLimit =
        RuneSettingsKeys.resourceYAMLUndoSnapshotLimitDefault
    @AppStorage(RuneSettingsKeys.writeSafetyRequireApplyDryRun) private var requireApplyDryRun = true
    @AppStorage(RuneSettingsKeys.writeSafetyRequireRolloutDryRun) private var requireRolloutDryRun = true
    @AppStorage(RuneSettingsKeys.writeSafetyRequireHelmDryRun) private var requireHelmDryRun = true
    @AppStorage(RuneSettingsKeys.writeSafetyShowRollbackPlan) private var showRollbackPlan = true
    @AppStorage(RuneSettingsKeys.writeSafetyRequireCopyableCommand) private var requireCopyableCommand = true
    @AppStorage(RuneSettingsKeys.writeSafetyRequirePostActionVerification) private var requirePostActionVerification = true
    @AppStorage(RuneSettingsKeys.writeSafetyRequireProductionSecondConfirmation) private var requireProductionSecondConfirmation = true
    @AppStorage(RuneSettingsKeys.writeSafetyShowDestructiveCommandsInCommandPalette) private var showDestructivePaletteCommands = false
    @State private var cacheClearStatus: String?
    @State private var themeReloadNonce = 0
    @State private var recentAppearanceThemeIDs = UserDefaults.standard.runeAppearanceRecentThemes
    @State private var keyBindingShortcuts = Self.loadKeyBindingShortcuts()
    @State private var detectedTextExportOpener: DetectedExportOpener?
    @State private var detectedArchiveExportOpener: DetectedExportOpener?

    public init() {}

    public var body: some View {
        // A standard macOS settings window: the panes are toolbar tabs with an
        // icon, the window is titled after the pane and keeps its window
        // buttons, and each pane is a grouped form as in System Settings.
        TabView(selection: $selectedPane) {
            ForEach(PreferencesPane.allCases) { pane in
                settingsPaneContent(pane)
                    .tabItem { Label(pane.title(settingsString), systemImage: pane.symbol) }
                    .tag(pane)
            }
        }
        .id(interfaceLanguageRaw)
        .environment(\.runeLanguage, interfaceLanguage)
        .frame(minWidth: 820, idealWidth: 860, minHeight: 560)
        .background(RuneSettingsWindowConfigurator())
        .runeInterfaceTypography(
            configuredFontSize: terminalFontSize,
            systemDynamicTypeSize: dynamicTypeSize
        )
        .runeAppearanceTheme(selectedAppearanceTheme)
        .onAppear {
            refreshRecentAppearanceThemes(recordSelectedTheme: true)
        }
        .onChange(of: appearanceThemeRaw) { _, _ in
            refreshRecentAppearanceThemes(recordSelectedTheme: true)
        }
        .onChange(of: selectedPane) { _, pane in
            if pane == .logs {
                refreshDetectedExportOpeners()
            }
        }
    }

    private var generalSettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsGeneral),
            subtitle: settingsString(.settingsGeneralSubtitle)
        ) {
            settingsSection(settingsString(.settingsSession)) {
                settingsToggleRow(
                    settingsString(.settingsSaveLastAppState),
                    help: settingsString(.settingsSaveLastAppStateHelp),
                    isOn: $saveLastAppState
                )
                settingsToggleRow(
                    settingsString(.settingsRememberScopeViews),
                    help: settingsString(.settingsRememberScopeViewsHelp),
                    isOn: $rememberScopeViews
                )
                .disabled(!saveLastAppState)
                settingsToggleRow(
                    settingsString(.settingsRememberNavigationHistory),
                    help: settingsString(.settingsRememberNavigationHistoryHelp),
                    isOn: $rememberNavigationHistory
                )
                .disabled(!saveLastAppState)
            }

            settingsSection(settingsString(.settingsCache)) {
                settingsToggleRow(
                    settingsString(.settingsPersistNamespaceListCache),
                    help: settingsString(.settingsPersistNamespaceListCacheHelp),
                    isOn: $persistNamespaceListCache
                )


                RuneSettingsButtonFit(title: settingsString(.settingsClearCachedClusterData)) { fits in
                    let clearButton = Button(settingsString(.settingsClearCachedClusterData), role: .destructive) {
                        clearDiskCaches()
                    }
                    .buttonStyle(RuneToolbarButtonStyle())
                    if fits {
                        settingsControlRow(
                            title: settingsString(.settingsMaintenance),
                            detail: cacheClearStatus ?? settingsString(.settingsMaintenanceDetail)
                        ) {
                            clearButton
                        }
                    } else {
                        // Wider than the control column in some languages:
                        // the button sits under the row's text instead.
                        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                            settingRowLabel(
                                title: settingsString(.settingsMaintenance),
                                detail: cacheClearStatus ?? settingsString(.settingsMaintenanceDetail)
                            )
                            clearButton
                        }
                    }
                }
            }

            settingsSection(settingsString(.settingsAppearance)) {
                settingsControlRow(
                    title: settingsString(.settingsFontSize),
                    detail: settingsString(.settingsFontSizeDetail)
                ) {
                    HStack(spacing: RuneSpacing.xs) {
                        Slider(
                            value: Binding(
                                get: { clampedTerminalFontSize },
                                set: { terminalFontSize = RuneSettingsKeys.clampedTerminalFontSize($0) }
                            ),
                            in: RuneSettingsKeys.terminalFontSizeMinimum...RuneSettingsKeys.terminalFontSizeMaximum,
                            step: 1
                        )
                        .accessibilityLabel(settingsString(.settingsFontSize))

                        Text(settingsString(.settingsFontSizePoints, ["size": "\(Int(clampedTerminalFontSize.rounded()))"]))
                            .runeText(.micro).monospacedDigit()
                            .foregroundStyle(.runeSecondary)
                            .frame(width: 38, alignment: .trailing)

                        Button(settingsString(.settingsReset)) {
                            terminalFontSize = RuneSettingsKeys.terminalFontSizeDefault
                        }
                        .buttonStyle(RuneToolbarButtonStyle())
                    }
                }


                settingsToggleRow(
                    settingsString(.settingsSimpleMode),
                    help: settingsString(.settingsSimpleModeHelp),
                    isOn: $simpleMode
                )


                if simpleMode {
                    HStack(alignment: .top, spacing: RuneSpacing.inset) {
                        Image(systemName: "bolt")
                            .runeText(.microEmphasis)
                            .foregroundStyle(.runeSecondary)
                            .frame(width: 18, height: 18)
                        Text(settingsString(.settingsSimpleModeManagedFieldsNote))
                            .runeText(.micro)
                            .foregroundStyle(.runeSecondary)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                    .frame(maxWidth: .infinity, alignment: .leading)
                } else {
                    settingsToggleRow(
                        settingsString(.settingsHideManagedFieldsByDefault),
                        help: settingsString(.settingsHideManagedFieldsByDefaultHelp),
                        isOn: $hideManagedFieldsByDefault
                    )
                }


                settingsToggleRow(
                    settingsString(.settingsShowHoverTooltips),
                    help: settingsString(.settingsShowHoverTooltipsHelp),
                    isOn: $showHoverTooltips
                )


                settingsToggleRow(
                    settingsString(.settingsShowResourceTableScrollEdgeGlow),
                    help: settingsString(.settingsShowResourceTableScrollEdgeGlowHelp),
                    isOn: $showResourceTableScrollEdgeGlow
                )


                settingsToggleRow(
                    settingsString(.settingsShowSplitResizeHandles),
                    help: settingsString(.settingsShowSplitResizeHandlesHelp),
                    isOn: $showSplitResizeHandles
                )


                settingsControlRow(
                    title: settingsString(.language),
                    detail: settingsString(.settingsLanguageDetail)
                ) {
                    RuneToolbarPicker(title: settingsString(.language), selection: $interfaceLanguageRaw,
                                      options: RuneLanguage.allCases.map { ($0.rawValue, $0.displayName) })
                    .frame(
                        width: RuneSettingsMetrics.compactMenuControlWidth,
                        alignment: .trailing
                    )
                }


                settingsControlRow(
                    title: settingsString(.settingsPinnedTabSymbol),
                    detail: settingsString(.settingsPinnedTabSymbolDetail)
                ) {
                    RuneToolbarPicker(title: settingsString(.settingsPinnedTabSymbol), selection: $tabPinSymbolRaw,
                                      options: RuneTabPinSymbol.allCases.map { ($0.rawValue, $0.settingsTitle(interfaceLanguage)) })
                    .frame(
                        width: RuneSettingsMetrics.compactMenuControlWidth,
                        alignment: .trailing
                    )
                }
            }

            podColorSettings

            settingsSection(settingsString(.settingsDemoCluster)) {
                settingsToggleRow(
                    settingsString(.settingsShowDemoClusterContext),
                    help: settingsString(.settingsShowDemoClusterContextHelp),
                    isOn: $enableDemoCluster
                )
            }
        }
    }

    private var podColorSettings: some View {
        settingsSection(settingsString(.settingsPodColors)) {
            settingsToggleRow(
                settingsString(.settingsPodColorEnabled),
                help: settingsString(.settingsPodColorEnabledHelp),
                isOn: $podColorEnabled
            )

            Group {
                settingsControlRow(
                    title: settingsString(.settingsPodColorBasis),
                    detail: settingsString(.settingsPodColorBasisHelp)
                ) {
                    RuneToolbarPicker(title: settingsString(.settingsPodColorBasis), selection: podColorBasisSelection, options: [
                        (PodColorRule.Basis.memory.rawValue, settingsString(.memory)),
                        (PodColorRule.Basis.cpu.rawValue, settingsString(.cpu)),
                        (PodColorRule.Basis.health.rawValue, settingsString(.podColorHealth))
                    ])
                    .frame(width: RuneSettingsMetrics.compactMenuControlWidth, alignment: .trailing)
                }

                settingsControlRow(
                    title: settingsString(.settingsPodColorScope),
                    detail: settingsString(.settingsPodColorScopeHelp)
                ) {
                    RuneToolbarPicker(title: settingsString(.settingsPodColorScope), selection: $podColorScopeRaw, options: [
                        (PodColorRule.Scope.value.rawValue, settingsString(.podColorValue)),
                        (PodColorRule.Scope.row.rawValue, settingsString(.podColorRow))
                    ])
                    .frame(width: RuneSettingsMetrics.compactMenuControlWidth, alignment: .trailing)
                }

                podColorPercentRow(.settingsPodColorWarning, $podColorWarningPercent, PodColorRule.defaultWarningPercent)
                podColorPercentRow(.settingsPodColorCritical, $podColorCriticalPercent, PodColorRule.defaultCriticalPercent)
            }
            .disabled(!podColorEnabled)
        }
    }

    /// The switch turns colours on and off; an older saved "off" shows as memory.
    private var podColorBasisSelection: Binding<String> {
        Binding(
            get: { PodColorRule(isEnabled: true, storedBasis: podColorBasisRaw).basis.rawValue },
            set: { podColorBasisRaw = $0 }
        )
    }

    private func podColorPercentRow(_ title: RuneLocalizedStringKey, _ value: Binding<Int>, _ defaultValue: Int) -> some View {
        RuneSettingsIntegerLimitEditor(
            title: settingsString(title), value: value, valueSuffix: "%", step: 5, placeholder: "\(defaultValue)",
            defaultValue: defaultValue, detail: settingsString(.settingsPodColorPercentHelp), normalize: { min(100, max(1, $0)) }
        )
    }

    private var themesSettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsThemes),
            subtitle: settingsString(.settingsThemesSubtitle)
        ) {
            settingsSection(settingsString(.settingsChooseTheme)) {
                VStack(alignment: .leading, spacing: RuneSpacing.md) {
                    settingsGridRow {
                        VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                            Text(settingsString(.settingsRecentThemes))
                                .runeText(.body)
                                .foregroundStyle(.runePrimary)
                            Text(settingsString(.settingsCurrentValue, ["value": selectedAppearanceTheme.localizedTitle(interfaceLanguage)]))
                                .runeText(.micro)
                                .foregroundStyle(
                                    selectedAppearanceTheme.palette?.secondaryText ?? Color.secondary
                                )
                        }
                    } control: {
                        themeOverflowMenu
                    }

                    LazyVGrid(
                        columns: themeGridColumns,
                        alignment: .leading,
                        spacing: RuneSpacing.sm
                    ) {
                        ForEach(recentAppearanceThemes) { theme in
                            RuneThemeSelectorCard(
                                theme: theme,
                                isSelected: theme.id == selectedAppearanceTheme.id
                            ) {
                                selectAppearanceTheme(theme.id)
                            }
                        }
                    }
                }
            }

            settingsSection(settingsString(.settingsCustomThemes)) {
                settingsGridRow {
                    VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                        Text(settingsString(.settingsThemeJSONFiles))
                            .runeText(.body)
                            .foregroundStyle(.runePrimary)
                        Text(settingsString(.settingsThemeJSONFilesDetail))
                            .runeText(.micro)
                            .foregroundStyle(.runeSecondary)
                            .fixedSize(horizontal: false, vertical: true)
                        Text(displayThemesDirectoryPath)
                            .runeInterfaceFont(relativeSize: -2, design: .monospaced)
                            .foregroundStyle(.runeTertiary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                            .textSelection(.enabled)
                            .help(displayThemesDirectoryPath)
                    }
                } control: {
                    customThemeActions
                }
            }
        }
    }

    private var clampedTerminalFontSize: Double {
        RuneSettingsKeys.clampedTerminalFontSize(terminalFontSize)
    }

    private var selectedAppearanceTheme: RuneResolvedTheme {
        RuneAppearanceTheme.resolved(appearanceThemeRaw)
    }

    private var availableAppearanceThemes: [RuneResolvedTheme] {
        _ = themeReloadNonce
        return RuneThemeCatalog.availableThemes()
    }

    private var recentAppearanceThemes: [RuneResolvedTheme] {
        Self.recentThemesForDisplay(
            selectedThemeID: selectedAppearanceTheme.id,
            recentThemeIDs: recentAppearanceThemeIDs,
            availableThemes: availableAppearanceThemes,
            limit: 4
        )
    }

    private var olderAppearanceThemes: [RuneResolvedTheme] {
        let recentIDs = Set(recentAppearanceThemes.map(\.id))
        return availableAppearanceThemes.filter { !recentIDs.contains($0.id) }
    }

    private var themeGridColumns: [GridItem] {
        if dynamicTypeSize.isAccessibilitySize {
            return [GridItem(.flexible(minimum: 220), spacing: RuneSpacing.sm)]
        }
        return [
            GridItem(.flexible(minimum: 220), spacing: RuneSpacing.sm),
            GridItem(.flexible(minimum: 220), spacing: RuneSpacing.sm)
        ]
    }

    private var themeOverflowMenu: some View {
        RuneToolbarMenu(fillsWidth: true) {
            if olderAppearanceThemes.isEmpty {
                Text(settingsString(.settingsNoMoreThemes))
            } else {
                ForEach(olderAppearanceThemes) { theme in
                    Button {
                        selectAppearanceTheme(theme.id)
                    } label: {
                        Label(theme.localizedTitle(interfaceLanguage), systemImage: RuneThemePresentation(theme: theme).menuSymbol)
                    }
                }
            }
        } label: {
            RuneSettingsMenuLabel(
                title: settingsString(.settingsMoreThemes),
                systemImage: "paintpalette"
            )
            .frame(width: RuneSettingsMetrics.compactMenuControlWidth)
        }
        .accessibilityLabel(settingsString(.settingsMoreThemes))
    }

    @ViewBuilder
    private var customThemeActions: some View {
        if dynamicTypeSize.isAccessibilitySize {
            HStack(spacing: RuneSpacing.xs) {
                createThemeTemplateButton
                customThemeMoreMenu
                SettingsHelpButton(text: customThemesHelpText)
            }
            .frame(maxWidth: .infinity, alignment: .trailing)
        } else {
            VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                HStack(spacing: RuneSpacing.xs) {
                    createThemeTemplateButton
                        .frame(maxWidth: .infinity)
                    openThemesFolderButton
                        .frame(maxWidth: .infinity)
                }

                HStack(spacing: RuneSpacing.xs) {
                    Spacer(minLength: 8)
                    reloadThemesButton
                    SettingsHelpButton(text: customThemesHelpText)
                }
            }
            .frame(maxWidth: .infinity)
        }
    }

    private var createThemeTemplateButton: some View {
        Button {
            revealThemeTemplate()
        } label: {
            Label(settingsString(.settingsNewTheme), systemImage: "doc.badge.plus")
                .frame(maxWidth: .infinity)
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .accessibilityLabel(settingsString(.settingsCreateThemeTemplate))
        .help(settingsString(.settingsNewThemeHelp))
    }

    private var openThemesFolderButton: some View {
        Button {
            openThemesFolder()
        } label: {
            Label(settingsString(.settingsOpenFolder), systemImage: "folder")
                .frame(maxWidth: .infinity)
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .help(settingsString(.settingsOpenThemesFolderHelp))
    }

    private var reloadThemesButton: some View {
        Button {
            reloadAppearanceThemes()
        } label: {
            Label(settingsString(.reload), systemImage: "arrow.clockwise")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .help(settingsString(.settingsReloadThemesHelp))
    }

    private var customThemeMoreMenu: some View {
        RuneToolbarMenu {
            Button {
                openThemesFolder()
            } label: {
                Label(settingsString(.settingsOpenThemeFolder), systemImage: "folder")
            }

            Button {
                reloadAppearanceThemes()
            } label: {
                Label(settingsString(.settingsReloadThemes), systemImage: "arrow.clockwise")
            }
        } label: {
            Label(settingsString(.more), systemImage: "ellipsis.circle")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .accessibilityLabel(settingsString(.settingsMoreCustomThemeActions))
    }

    private var customThemesHelpText: String {
        settingsString(.settingsCustomThemesHelp)
    }

    private var displayThemesDirectoryPath: String {
        Self.homeRelativePath(RuneThemeCatalog.userThemesDirectoryURL.path)
    }

    private var displayDebugTraceFilePath: String {
        Self.homeRelativePath(DebugTraceWriter.logFileURL.path)
    }

    private static func homeRelativePath(_ path: String) -> String {
        let homePath = FileManager.default.homeDirectoryForCurrentUser.path
        guard path.hasPrefix(homePath) else { return path }
        return "~" + String(path.dropFirst(homePath.count))
    }

    private func openThemesFolder() {
        RuneThemeCatalog.ensureUserThemesDirectory()
        NSWorkspace.shared.open(RuneThemeCatalog.userThemesDirectoryURL)
    }

    private func selectAppearanceTheme(_ themeID: String) {
        appearanceThemeRaw = themeID
        UserDefaults.standard.recordRuneAppearanceTheme(themeID)
        recentAppearanceThemeIDs = UserDefaults.standard.runeAppearanceRecentThemes
    }

    private func reloadAppearanceThemes() {
        RuneThemeCatalog.reloadUserThemes()
        themeReloadNonce += 1

        let availableIDs = Set(availableAppearanceThemes.map(\.id))
        if !availableIDs.contains(appearanceThemeRaw) {
            selectAppearanceTheme(RuneSettingsKeys.appearanceThemeDefault)
        } else {
            refreshRecentAppearanceThemes(recordSelectedTheme: true)
        }
    }

    private func revealThemeTemplate() {
        let templateURL = RuneThemeCatalog.writeUserThemeTemplate()
        NSWorkspace.shared.activateFileViewerSelecting([templateURL])
    }

    private func refreshRecentAppearanceThemes(recordSelectedTheme: Bool) {
        if recordSelectedTheme {
            UserDefaults.standard.recordRuneAppearanceTheme(selectedAppearanceTheme.id)
        }
        recentAppearanceThemeIDs = UserDefaults.standard.runeAppearanceRecentThemes
    }

    private var interfaceLanguage: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func settingsString(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: interfaceLanguage)
    }

    private func settingsString(_ key: RuneLocalizedStringKey, _ arguments: [String: String]) -> String {
        interfaceLanguage.text(key, arguments)
    }

    private func settingsString(_ key: RuneLocalizedPluralKey, count: Int) -> String {
        interfaceLanguage.text(key, count: count)
    }

    private static func recentThemesForDisplay(
        selectedThemeID: String,
        recentThemeIDs: [String],
        availableThemes: [RuneResolvedTheme],
        limit: Int
    ) -> [RuneResolvedTheme] {
        guard limit > 0 else { return [] }

        var availableByID: [String: RuneResolvedTheme] = [:]
        for theme in availableThemes where availableByID[theme.id] == nil {
            availableByID[theme.id] = theme
        }
        var orderedIDs = RuneSettingsKeys.normalizedAppearanceRecentThemes([selectedThemeID] + recentThemeIDs, limit: limit)
        for theme in availableThemes where orderedIDs.count < limit && !orderedIDs.contains(theme.id) {
            orderedIDs.append(theme.id)
        }

        return orderedIDs.compactMap { availableByID[$0] }
    }

    private var keyBindingsSettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsKeyBindings),
            subtitle: settingsString(.settingsKeyBindingsSubtitle)
        ) {
            settingsSection(settingsString(.settingsDefaults)) {
                settingsControlRow(
                    title: settingsString(.settingsDefaultShortcuts),
                    detail: settingsString(.settingsDefaultShortcutsDetail)
                ) {
                    Button(settingsString(.settingsResetToDefault)) {
                        resetKeyBindingShortcuts()
                    }
                    .buttonStyle(RuneToolbarButtonStyle())
                }
            }

            settingsSection(settingsString(.settingsNavigation)) {
                settingsToggleRow(
                    settingsString(.settingsSkipClusterOnTab),
                    help: settingsString(.settingsSkipClusterOnTabHelp),
                    isOn: $skipClusterOnTabNavigationFromSections
                )
            }

            settingsSection(settingsString(.settingsActions)) {
                ForEach(RuneKeyBindingAction.allCases) { action in
                    settingsGridRow {
                        VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                            Text(action.localizedTitle(interfaceLanguage))
                                .runeText(.body)
                                .foregroundStyle(.runePrimary)
                            Text(action.localizedDetail(interfaceLanguage))
                                .runeText(.micro)
                                .foregroundStyle(.runeSecondary)
                                .fixedSize(horizontal: false, vertical: true)

                            HStack(spacing: RuneSpacing.xs) {
                                Text(settingsString(.settingsCurrentValue, ["value": shortcut(for: action).displayValue]))
                                    .runeText(.micro)
                                    .foregroundStyle(.runeSecondary)

                                if let conflict = conflictingAction(for: action) {
                                    Text(settingsString(.settingsShortcutConflict, ["action": conflict.localizedTitle(interfaceLanguage)]))
                                        .runeText(.micro)
                                        .foregroundStyle(.runeDanger)
                                }
                            }
                        }
                    } control: {
                        HStack(spacing: RuneSpacing.tight) {
                            Toggle("⌘", isOn: shortcutCommandBinding(for: action))
                                .toggleStyle(RuneToolbarToggleStyle(isIconOnly: true))
                                .help(settingsString(.settingsRequireCommandHelp))

                            Toggle("⌥", isOn: shortcutOptionBinding(for: action))
                                .toggleStyle(RuneToolbarToggleStyle(isIconOnly: true))
                                .help(settingsString(.settingsRequireOptionHelp))

                            Toggle("⌃", isOn: shortcutControlBinding(for: action))
                                .toggleStyle(RuneToolbarToggleStyle(isIconOnly: true))
                                .help(settingsString(.settingsRequireControlHelp))

                            Toggle("⇧", isOn: shortcutShiftBinding(for: action))
                                .toggleStyle(RuneToolbarToggleStyle(isIconOnly: true))
                                .help(settingsString(.settingsRequireShiftHelp))

                            RuneToolbarPicker(title: settingsString(.settingsShortcutKey), selection: shortcutKeyBinding(for: action),
                                              options: Self.availableShortcutKeys.map { ($0, displayShortcutKey($0)) })
                            .frame(width: 96)
                        }
                    }

                }
            }
        }
    }

    private var logsSettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsLogs),
            subtitle: settingsString(.settingsLogsSubtitle)
        ) {
            settingsSection(settingsString(.settingsTimestamps)) {
                settingsToggleRow(
                    settingsString(.settingsShowTimestamps),
                    help: settingsString(.settingsShowTimestampsHelp),
                    isOn: $logsShowTimestamps
                )
            }

            settingsSection(settingsString(.settingsCustomLogWindows)) {
                customLogPresetRow(
                    slot: .one,
                    modeRaw: $customOneModeRaw,
                    linesRaw: $customOneLinesRaw,
                    timeValueRaw: $customOneTimeValueRaw,
                    timeUnitRaw: $customOneTimeUnitRaw
                )


                customLogPresetRow(
                    slot: .two,
                    modeRaw: $customTwoModeRaw,
                    linesRaw: $customTwoLinesRaw,
                    timeValueRaw: $customTwoTimeValueRaw,
                    timeUnitRaw: $customTwoTimeUnitRaw
                )
            }

            settingsSection(settingsString(.settingsExportDestination)) {
                settingsControlRow(
                    title: settingsString(.settingsDefaultExportFolder),
                    detail: settingsString(.settingsDefaultExportFolderDetail)
                ) {
                    exportFolderMenu
                }


                settingsControlRow(
                    title: settingsString(.settingsTextExports),
                    detail: settingsString(.settingsTextExportsDetail)
                ) {
                    exportOpenerMenu(inklineRecommendation)
                }


                settingsControlRow(
                    title: settingsString(.settingsArchiveExports),
                    detail: settingsString(.settingsArchiveExportsDetail)
                ) {
                    exportOpenerMenu(quikZipRecommendation)
                }


                settingsToggleRow(
                    settingsString(.settingsPrivacySafeExportFilenames),
                    help: settingsString(.settingsPrivacySafeExportFilenamesHelp),
                    isOn: $exportUsesPrivacySafeFilenames
                )
            }
        }
    }

    private var safetySettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsSafety),
            subtitle: settingsString(.settingsSafetySubtitle)
        ) {
            settingsSection(settingsString(.settingsWriteSafety)) {
                settingsToggleRow(
                    settingsString(.settingsRequireApplyDryRun),
                    help: settingsString(.settingsRequireApplyDryRunHelp),
                    isOn: $requireApplyDryRun
                )

                settingsToggleRow(
                    settingsString(.settingsRequireCopyableCommand),
                    help: settingsString(.settingsRequireCopyableCommandHelp),
                    isOn: $requireCopyableCommand
                )

                settingsToggleRow(
                    settingsString(.settingsRequireProductionSecondConfirmation),
                    help: settingsString(.settingsRequireProductionSecondConfirmationHelp),
                    isOn: $requireProductionSecondConfirmation
                )

                settingsToggleRow(
                    settingsString(.settingsPaletteDestructiveCommands),
                    help: settingsString(.settingsPaletteDestructiveCommandsHelp),
                    isOn: $showDestructivePaletteCommands
                )
            }

            settingsSection(settingsString(.settingsRollbackSafety)) {
                settingsToggleRow(
                    settingsString(.settingsRequireRolloutDryRun),
                    help: settingsString(.settingsRequireRolloutDryRunHelp),
                    isOn: $requireRolloutDryRun
                )

                settingsToggleRow(
                    settingsString(.settingsRequireHelmDryRun),
                    help: settingsString(.settingsRequireHelmDryRunHelp),
                    isOn: $requireHelmDryRun
                )

                settingsToggleRow(
                    settingsString(.settingsShowRollbackPlan),
                    help: settingsString(.settingsShowRollbackPlanHelp),
                    isOn: $showRollbackPlan
                )

                settingsToggleRow(
                    settingsString(.settingsRequirePostActionVerification),
                    help: settingsString(.settingsRequirePostActionVerificationHelp),
                    isOn: $requirePostActionVerification
                )
            }
        }
    }

    private var diagnosticsSettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsDiagnostics),
            subtitle: settingsString(.settingsDiagnosticsSubtitle)
        ) {
            settingsSection(settingsString(.settingsErrorMessages)) {
                settingsToggleRow(
                    settingsString(.settingsAlwaysExpandErrors),
                    help: settingsString(.settingsAlwaysExpandErrorsHelp),
                    isOn: $errorDetailsAlwaysExpanded
                )
            }

            settingsSection(settingsString(.settingsDiagnosticsLogging)) {
                settingsToggleRow(
                    settingsString(.settingsDiagnosticsLogging),
                    help: settingsString(.settingsDiagnosticsLoggingHelp),
                    isOn: $diagnosticsLogging
                )
            }

            settingsSection(settingsString(.settingsVerboseTrace)) {
                settingsToggleRow(
                    settingsString(.settingsVerboseDebugTrace),
                    help: settingsString(.settingsVerboseDebugTraceHelp, ["path": "Application Support/Rune/Logs/debug-trace.log"]),
                    isOn: $verboseDebugTrace
                )


                settingsGridRow {
                    VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                        Text(settingsString(.settingsLogFile))
                            .runeText(.body)
                            .foregroundStyle(.runePrimary)
                        Text(displayDebugTraceFilePath)
                            .runeText(.micro, design: .monospaced)
                            .foregroundStyle(.runeSecondary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                            .textSelection(.enabled)
                            .help(DebugTraceWriter.logFileURL.path)
                    }
                } control: {
                    debugTraceManagementMenu
                }
            }
        }
    }

    private var performanceSettingsForm: some View {
        settingsPane(
            title: settingsString(.settingsPerformance),
            subtitle: settingsString(.settingsPerformanceSubtitle)
        ) {
            settingsSection(settingsString(.settingsBackgroundPrefetch)) {
                settingsToggleRow(
                    settingsString(.settingsBackgroundPrefetchOtherContexts),
                    help: settingsString(.settingsBackgroundPrefetchOtherContextsHelp),
                    isOn: $backgroundPrefetchOtherContexts
                )
            }

            settingsSection(settingsString(.terminal)) {
                RuneSettingsIntegerLimitEditor(
                    title: settingsString(.settingsScrollback),
                    value: $terminalScrollbackLineLimit,
                    valueSuffix: settingsString(.settingsUnitLines),
                    valueCount: .settingsLinesCount,
                    step: 5_000,
                    placeholder: "60000",
                    defaultValue: RuneSettingsKeys.terminalScrollbackLineLimitDefault,
                    detail: settingsString(.settingsScrollbackDetail),
                    normalize: RuneSettingsKeys.clampedTerminalScrollbackLineLimit
                )


                settingsToggleRow(
                    settingsString(.settingsRecordCommandHistory),
                    help: settingsString(.settingsRecordCommandHistoryHelp),
                    isOn: Binding(
                        get: { terminalCommandHistoryEnabled },
                        set: { UserDefaults.standard.runeTerminalCommandHistoryEnabled = $0 }
                    )
                )


                RuneSettingsIntegerLimitEditor(
                    title: settingsString(.settingsCommandHistory),
                    value: $terminalCommandHistoryLimit,
                    valueSuffix: settingsString(.settingsUnitCommands),
                    valueCount: .settingsCommandsCount,
                    step: 25,
                    placeholder: "50",
                    defaultValue: RuneSettingsKeys.terminalCommandHistoryLimitDefault,
                    detail: settingsString(.settingsCommandHistoryDetail),
                    normalize: RuneSettingsKeys.clampedTerminalCommandHistoryLimit
                )
                .disabled(!terminalCommandHistoryEnabled)
            }

            settingsSection(settingsString(.settingsMemory)) {
                RuneSettingsIntegerLimitEditor(
                    title: settingsString(.settingsLogCache),
                    value: $sessionLogCacheEntryLimit,
                    valueSuffix: settingsString(.settingsUnitResources),
                    valueCount: .settingsResourcesCount,
                    step: 16,
                    placeholder: "128",
                    defaultValue: RuneSettingsKeys.sessionLogCacheEntryLimitDefault,
                    detail: settingsString(.settingsLogCacheDetail),
                    normalize: RuneSettingsKeys.clampedSessionLogCacheEntryLimit
                )


                RuneSettingsIntegerLimitEditor(
                    title: settingsString(.settingsYAMLUndo),
                    value: $resourceYAMLUndoSnapshotLimit,
                    valueSuffix: settingsString(.settingsUnitSnapshots),
                    valueCount: .settingsSnapshotsCount,
                    step: 8,
                    placeholder: "64",
                    defaultValue: RuneSettingsKeys.resourceYAMLUndoSnapshotLimitDefault,
                    detail: settingsString(.settingsYAMLUndoDetail),
                    normalize: RuneSettingsKeys.clampedResourceYAMLUndoSnapshotLimit
                )
            }
        }
    }

    @ViewBuilder
    private func customLogPresetRow(
        slot: RuneCustomLogPresetSlot,
        modeRaw: Binding<String>,
        linesRaw: Binding<String>,
        timeValueRaw: Binding<String>,
        timeUnitRaw: Binding<String>
    ) -> some View {
        let defaults = RuneCustomLogPresetConfig.defaultValue(for: slot)
        let mode = enumBinding(modeRaw, default: defaults.mode)
        let unit = enumBinding(timeUnitRaw, default: defaults.timeUnit)
        let lines = digitsOnlyBinding(linesRaw)
        let timeValue = digitsOnlyBinding(timeValueRaw)
        let summary = customLogPresetSummary(
            mode: mode.wrappedValue,
            lines: RuneCustomLogPresetConfig.normalizedPositiveInteger(lines.wrappedValue),
            timeValue: RuneCustomLogPresetConfig.normalizedPositiveInteger(timeValue.wrappedValue),
            timeUnit: unit.wrappedValue
        )

        settingsGridRow {
            settingRowLabel(
                title: settingsString(.settingsCustomLogPresetTitle, ["number": "\(slot.ordinal)"]),
                detail: settingsString(.settingsCustomLogPresetDetail, ["summary": summary])
            )
        } control: {
            HStack(spacing: RuneSpacing.xs) {
                RuneToolbarPicker(title: settingsString(.settingsCustomLogPresetType), selection: mode,
                                  options: RuneCustomLogPresetMode.allCases.map {
                                      ($0, settingsString($0 == .lines ? .settingsLogPresetLines : .settingsLogPresetTime))
                                  })
                .frame(width: 80)

                if mode.wrappedValue == .lines {
                    TextField(settingsString(.settingsLogPresetLines), text: lines, prompt: Text("5000"))
                        .labelsHidden()
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .runeText(.body).monospacedDigit()
                        .multilineTextAlignment(.trailing)
                        .frame(width: 72)
                        .help(settingsString(.settingsLogPresetLinesHelp))

                    // As wide as the unit menu in the time row, so both rows line up
                    // within the 260 pt control column.
                    Text(settingsString(.settingsUnitLines))
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .frame(width: 92, alignment: .leading)
                } else {
                    TextField(settingsString(.settingsLogPresetTime), text: timeValue, prompt: Text("15"))
                        .labelsHidden()
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .runeText(.body).monospacedDigit()
                        .multilineTextAlignment(.trailing)
                        .frame(width: 72)

                    RuneToolbarPicker(title: settingsString(.settingsLogPresetUnit), selection: unit,
                                      options: RuneCustomLogPresetTimeUnit.allCases.map { ($0, $0.settingsTitle(interfaceLanguage)) })
                    .frame(width: 92)
                }
            }
            .frame(maxWidth: .infinity, alignment: .trailing)
        }
    }

    private func customLogPresetSummary(
        mode: RuneCustomLogPresetMode,
        lines: Int,
        timeValue: Int,
        timeUnit: RuneCustomLogPresetTimeUnit
    ) -> String {
        switch mode {
        case .lines:
            let normalizedLines = max(1, lines)
            return settingsString(.settingsLinesCount, count: normalizedLines)
        case .time:
            return settingsString(.logPresetLastDuration, [
                "duration": timeUnit.logRangeShortTitle(amount: timeValue, interfaceLanguage)
            ])
        }
    }

    private func chooseExportFolder() {
        let panel = NSOpenPanel()
        panel.canChooseDirectories = true
        panel.canChooseFiles = false
        panel.canCreateDirectories = true
        panel.allowsMultipleSelection = false
        panel.prompt = settingsString(.settingsChoose)

        guard panel.runModal() == .OK, let url = panel.url else { return }
        do {
            let bookmark = try url.bookmarkData(
                options: [.withSecurityScope],
                includingResourceValuesForKeys: nil,
                relativeTo: nil
            )
            UserDefaults.standard.runeExportFolderBookmarkData = bookmark
            exportFolderDisplayName = url.lastPathComponent.isEmpty ? url.path : url.lastPathComponent
        } catch {
            UserDefaults.standard.runeExportFolderBookmarkData = nil
            exportFolderDisplayName = ""
        }
    }

    private func clearExportFolder() {
        UserDefaults.standard.runeExportFolderBookmarkData = nil
        exportFolderDisplayName = ""
    }

    private var exportFolderMenu: some View {
        RuneToolbarMenu(fillsWidth: true) {
            Button {
                chooseExportFolder()
            } label: {
                Label(settingsString(.settingsChooseFolder), systemImage: "folder.badge.plus")
            }

            if !exportFolderDisplayName.isEmpty {
                Divider()
                Button(settingsString(.settingsClearFolder), role: .destructive) {
                    clearExportFolder()
                }
            }
        } label: {
            RuneSettingsMenuLabel(
                title: exportFolderDisplayName.isEmpty ? settingsString(.settingsNotConfigured) : exportFolderDisplayName,
                systemImage: "folder"
            )
        }
        .frame(maxWidth: .infinity)
        .accessibilityLabel(settingsString(.settingsDefaultExportFolder))
        .accessibilityValue(exportFolderDisplayName.isEmpty ? settingsString(.settingsNotConfigured) : exportFolderDisplayName)
    }

    private func chooseExportOpener(for kind: ConfiguredExportFileKind) {
        let panel = NSOpenPanel()
        panel.canChooseDirectories = false
        panel.canChooseFiles = true
        panel.allowsMultipleSelection = false
        panel.allowedContentTypes = [.application]
        panel.prompt = settingsString(.settingsChoose)

        guard panel.runModal() == .OK,
              let url = panel.url,
              let bundleIdentifier = Bundle(url: url)?.bundleIdentifier else {
            return
        }

        switch kind {
        case .plainText:
            exportTextOpenerBundleIdentifier = bundleIdentifier
        case .archive:
            exportArchiveOpenerBundleIdentifier = bundleIdentifier
        }
    }

    @ViewBuilder
    private func exportOpenerMenu(_ recommendation: ExportOpenerRecommendation) -> some View {
        let selectedBundleIdentifier = exportOpenerBundleIdentifier(for: recommendation.kind)
        let detected = detectedExportOpener(for: recommendation.kind)

        RuneToolbarMenu(fillsWidth: true) {
            Button {
                setExportOpenerBundleIdentifier("", for: recommendation.kind)
            } label: {
                Label(
                    settingsString(.settingsSystemDefault),
                    systemImage: selectedBundleIdentifier.isEmpty ? "checkmark.circle.fill" : "macwindow"
                )
            }

            if let detected {
                Button {
                    setExportOpenerBundleIdentifier(detected.bundleIdentifier, for: recommendation.kind)
                } label: {
                    Label(
                        detected.appName,
                        systemImage: selectedBundleIdentifier == detected.bundleIdentifier
                            ? "checkmark.circle.fill"
                            : "app"
                    )
                }
            }

            Divider()

            Button {
                chooseExportOpener(for: recommendation.kind)
            } label: {
                Label(settingsString(.settingsChooseApplication), systemImage: "plus.app")
            }
        } label: {
            RuneSettingsMenuLabel(
                title: exportOpenerDisplayName(for: recommendation),
                systemImage: recommendation.kind == .plainText ? "doc.text" : "archivebox"
            )
        }
        .frame(maxWidth: .infinity)
        .accessibilityLabel(settingsString(
            recommendation.kind == .plainText ? .settingsTextExportOpener : .settingsArchiveExportOpener
        ))
        .accessibilityValue(exportOpenerDisplayName(for: recommendation))
    }

    private func refreshDetectedExportOpeners() {
        detectedTextExportOpener = discoverRecommendedExportOpener(inklineRecommendation)
        detectedArchiveExportOpener = discoverRecommendedExportOpener(quikZipRecommendation)
    }

    private func discoverRecommendedExportOpener(
        _ recommendation: ExportOpenerRecommendation
    ) -> DetectedExportOpener? {
        if let appURL = applicationURL(named: recommendation.appName),
           let detectedBundleIdentifier = Bundle(url: appURL)?.bundleIdentifier,
           !detectedBundleIdentifier.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return DetectedExportOpener(
                appName: recommendation.appName,
                bundleIdentifier: detectedBundleIdentifier
            )
        }
        return nil
    }

    private func detectedExportOpener(for kind: ConfiguredExportFileKind) -> DetectedExportOpener? {
        switch kind {
        case .plainText:
            return detectedTextExportOpener
        case .archive:
            return detectedArchiveExportOpener
        }
    }

    private func exportOpenerBundleIdentifier(for kind: ConfiguredExportFileKind) -> String {
        switch kind {
        case .plainText:
            return exportTextOpenerBundleIdentifier.trimmingCharacters(in: .whitespacesAndNewlines)
        case .archive:
            return exportArchiveOpenerBundleIdentifier.trimmingCharacters(in: .whitespacesAndNewlines)
        }
    }

    private func exportOpenerDisplayName(for recommendation: ExportOpenerRecommendation) -> String {
        let bundleIdentifier = exportOpenerBundleIdentifier(for: recommendation.kind)
        guard !bundleIdentifier.isEmpty else { return settingsString(.settingsSystemDefault) }

        if let detected = detectedExportOpener(for: recommendation.kind),
           detected.bundleIdentifier == bundleIdentifier {
            return detected.appName
        }

        if let appURL = NSWorkspace.shared.urlForApplication(withBundleIdentifier: bundleIdentifier) {
            return appURL.deletingPathExtension().lastPathComponent
        }

        return settingsString(.settingsSelectedApplication)
    }

    private func applicationURL(named appName: String) -> URL? {
        let filename = "\(appName).app"
        let directories = FileManager.default.urls(
            for: .applicationDirectory,
            in: [.userDomainMask, .localDomainMask, .systemDomainMask]
        )
        let applicationCandidates = directories.map { $0.appendingPathComponent(filename, isDirectory: true) }
        let workspaceCandidates = workspaceApplicationURLs(named: appName, filename: filename)
        return (applicationCandidates + workspaceCandidates)
            .first { FileManager.default.fileExists(atPath: $0.path) }
    }

    private func workspaceApplicationURLs(named appName: String, filename: String) -> [URL] {
        let workspaceURL = FileManager.default.homeDirectoryForCurrentUser
            .appendingPathComponent("Workspace", isDirectory: true)
        let projectURL = workspaceURL.appendingPathComponent(appName, isDirectory: true)
        return [
            projectURL.appendingPathComponent(filename, isDirectory: true),
            projectURL
                .appendingPathComponent(".local", isDirectory: true)
                .appendingPathComponent("build", isDirectory: true)
                .appendingPathComponent(filename, isDirectory: true),
            projectURL
                .appendingPathComponent(".local", isDirectory: true)
                .appendingPathComponent("test-app", isDirectory: true)
                .appendingPathComponent(filename, isDirectory: true),
            projectURL
                .appendingPathComponent(".build", isDirectory: true)
                .appendingPathComponent("debug", isDirectory: true)
                .appendingPathComponent(filename, isDirectory: true),
            projectURL
                .appendingPathComponent(".build", isDirectory: true)
                .appendingPathComponent("arm64-apple-macosx", isDirectory: true)
                .appendingPathComponent("debug", isDirectory: true)
                .appendingPathComponent(filename, isDirectory: true)
        ]
    }

    private func setExportOpenerBundleIdentifier(_ bundleIdentifier: String, for kind: ConfiguredExportFileKind) {
        switch kind {
        case .plainText:
            exportTextOpenerBundleIdentifier = bundleIdentifier
        case .archive:
            exportArchiveOpenerBundleIdentifier = bundleIdentifier
        }
    }

    @ViewBuilder
    private func settingsPane<Content: View>(
        title: String,
        subtitle: String,
        @ViewBuilder content: () -> Content
    ) -> some View {
        // The toolbar and window title name the pane, so the form starts with
        // its groups. The window's theme colour shows behind them.
        Form {
            content()
        }
        .formStyle(.grouped)
        .scrollContentBackground(.hidden)
    }

    @ViewBuilder
    private func settingsSection<Content: View>(
        _ title: String,
        @ViewBuilder content: () -> Content
    ) -> some View {
        Section {
            content()
        } header: {
            Text(title)
                .runeText(.headline)
                .foregroundStyle(.runePrimary)
        }
    }

    @ViewBuilder
    private func settingsToggleRow(_ title: String, help: String, isOn: Binding<Bool>) -> some View {
        Toggle(isOn: isOn) {
            settingRowLabel(title: title, detail: help)
        }
        .toggleStyle(.switch)
        .controlSize(.small)
        .accessibilityLabel(title)
    }

    @ViewBuilder
    private func settingsControlRow<Control: View>(
        title: String,
        detail: String? = nil,
        @ViewBuilder control: () -> Control
    ) -> some View {
        settingsGridRow {
            settingRowLabel(title: title, detail: detail)
        } control: {
            control()
        }
    }

    @ViewBuilder
    private func settingsGridRow<LabelContent: View, Control: View>(
        @ViewBuilder label: () -> LabelContent,
        @ViewBuilder control: () -> Control
    ) -> some View {
        LabeledContent {
            // As in System Settings, a row's controls sit at its trailing edge and
            // a menu is as wide as a menu, not as wide as the row.
            control()
                .controlSize(.regular)
                .buttonStyle(RuneToolbarButtonStyle())
                .frame(maxWidth: RuneSettingsMetrics.rowControlColumnWidth, alignment: .trailing)
        } label: {
            label()
        }
    }

    @ViewBuilder
    private func settingRowLabel(title: String, detail: String?) -> some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
            Text(title)
                .runeText(.body)
                .foregroundStyle(.runePrimary)

            if let detail {
                Text(detail)
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
    }

    private func enumBinding<T: RawRepresentable>(
        _ rawBinding: Binding<String>,
        default defaultValue: T
    ) -> Binding<T> where T.RawValue == String {
        Binding<T>(
            get: {
                T(rawValue: rawBinding.wrappedValue) ?? defaultValue
            },
            set: { newValue in
                rawBinding.wrappedValue = newValue.rawValue
            }
        )
    }

    private func digitsOnlyBinding(_ rawBinding: Binding<String>) -> Binding<String> {
        Binding<String>(
            get: { rawBinding.wrappedValue },
            set: { newValue in
                // ASCII digits only: the value is read with `Int`, which takes no others.
                rawBinding.wrappedValue = newValue.filter { $0.isASCII && $0.isNumber }
            }
        )
    }

    private var debugTraceManagementMenu: some View {
        RuneToolbarMenu(fillsWidth: true) {
            Button {
                revealDebugTraceLogInFinder()
            } label: {
                Label(settingsString(.settingsRevealInFinder), systemImage: "folder")
            }

            Divider()

            Button(settingsString(.settingsClearDebugTrace), role: .destructive) {
                DebugTraceWriter.clear()
            }
        } label: {
            RuneSettingsMenuLabel(
                title: settingsString(.settingsManageLog),
                systemImage: "doc.text.magnifyingglass"
            )
        }
        .frame(maxWidth: .infinity)
        .accessibilityLabel(settingsString(.settingsManageDebugTraceLog))
    }

    private func revealDebugTraceLogInFinder() {
        let url = DebugTraceWriter.logFileURL
        let parent = url.deletingLastPathComponent()
        if FileManager.default.fileExists(atPath: url.path) {
            NSWorkspace.shared.activateFileViewerSelecting([url])
        } else if FileManager.default.fileExists(atPath: parent.path) {
            NSWorkspace.shared.open(parent)
        } else {
            try? FileManager.default.createDirectory(at: parent, withIntermediateDirectories: true)
            NSWorkspace.shared.open(parent)
        }
    }

    private func clearDiskCaches() {
        let result = RuneCacheMaintenance.clearDiskCaches()
        NotificationCenter.default.post(name: .runeCachesDidClear, object: nil)
        if result.failedCount == 0 {
            cacheClearStatus = settingsString(.settingsCacheClearedPaths, count: result.removedCount)
        } else {
            cacheClearStatus = settingsString(.settingsCacheClearedWithFailures, [
                "removed": "\(result.removedCount)", "failed": "\(result.failedCount)"
            ])
        }
    }

    private func shortcut(for action: RuneKeyBindingAction) -> RuneKeyboardShortcut {
        keyBindingShortcuts[action] ?? action.defaultShortcut
    }

    private func shortcutKeyBinding(for action: RuneKeyBindingAction) -> Binding<String> {
        Binding(
            get: { shortcut(for: action).key },
            set: { newValue in
                updateShortcut(for: action) { current in
                    RuneKeyboardShortcut(
                        key: newValue,
                        requiresShift: current.requiresShift,
                        requiresCommand: current.requiresCommand,
                        requiresOption: current.requiresOption,
                        requiresControl: current.requiresControl
                    ) ?? current
                }
            }
        )
    }

    private func shortcutCommandBinding(for action: RuneKeyBindingAction) -> Binding<Bool> {
        Binding(
            get: { shortcut(for: action).requiresCommand },
            set: { newValue in
                updateShortcut(for: action) { current in
                    RuneKeyboardShortcut(
                        key: current.key,
                        requiresShift: current.requiresShift,
                        requiresCommand: newValue,
                        requiresOption: current.requiresOption,
                        requiresControl: current.requiresControl
                    ) ?? current
                }
            }
        )
    }

    private func shortcutOptionBinding(for action: RuneKeyBindingAction) -> Binding<Bool> {
        Binding(
            get: { shortcut(for: action).requiresOption },
            set: { newValue in
                updateShortcut(for: action) { current in
                    RuneKeyboardShortcut(
                        key: current.key,
                        requiresShift: current.requiresShift,
                        requiresCommand: current.requiresCommand,
                        requiresOption: newValue,
                        requiresControl: current.requiresControl
                    ) ?? current
                }
            }
        )
    }

    private func shortcutControlBinding(for action: RuneKeyBindingAction) -> Binding<Bool> {
        Binding(
            get: { shortcut(for: action).requiresControl },
            set: { newValue in
                updateShortcut(for: action) { current in
                    RuneKeyboardShortcut(
                        key: current.key,
                        requiresShift: current.requiresShift,
                        requiresCommand: current.requiresCommand,
                        requiresOption: current.requiresOption,
                        requiresControl: newValue
                    ) ?? current
                }
            }
        )
    }

    private func shortcutShiftBinding(for action: RuneKeyBindingAction) -> Binding<Bool> {
        Binding(
            get: { shortcut(for: action).requiresShift },
            set: { newValue in
                updateShortcut(for: action) { current in
                    RuneKeyboardShortcut(
                        key: current.key,
                        requiresShift: newValue,
                        requiresCommand: current.requiresCommand,
                        requiresOption: current.requiresOption,
                        requiresControl: current.requiresControl
                    ) ?? current
                }
            }
        )
    }

    private func updateShortcut(
        for action: RuneKeyBindingAction,
        transform: (RuneKeyboardShortcut) -> RuneKeyboardShortcut
    ) {
        let updated = transform(shortcut(for: action))
        keyBindingShortcuts[action] = updated
        UserDefaults.standard.setRuneKeyBindingShortcut(updated, for: action)
    }

    private func conflictingAction(for action: RuneKeyBindingAction) -> RuneKeyBindingAction? {
        let currentShortcuts = Set([shortcut(for: action)] + action.alternateShortcuts)
        return RuneKeyBindingAction.allCases.first {
            guard $0 != action else { return false }
            let candidateShortcuts = Set([shortcut(for: $0)] + $0.alternateShortcuts)
            return !currentShortcuts.isDisjoint(with: candidateShortcuts)
        }
    }

    private func resetKeyBindingShortcuts() {
        UserDefaults.standard.resetRuneKeyBindingShortcuts()
        keyBindingShortcuts = Self.loadKeyBindingShortcuts()
    }

    private static var availableShortcutKeys: [String] {
        Array("abcdefghijklmnopqrstuvwxyz0123456789").map(String.init) + ["[", "]", "/", ".", ":", "?", "left", "right"]
    }

    private func displayShortcutKey(_ key: String) -> String {
        switch key {
        case "left": return settingsString(.settingsShortcutKeyLeft)
        case "right": return settingsString(.settingsShortcutKeyRight)
        default: return key.rangeOfCharacter(from: .alphanumerics) != nil ? key.uppercased() : key
        }
    }

    private static func loadKeyBindingShortcuts() -> [RuneKeyBindingAction: RuneKeyboardShortcut] {
        Dictionary(uniqueKeysWithValues: RuneKeyBindingAction.allCases.map {
            ($0, UserDefaults.standard.runeKeyBindingShortcut(for: $0))
        })
    }
}

/// Whether a settings button's title fits the row's control column, at the
/// interface font size; rows put a button that doesn't under their text.
private struct RuneSettingsButtonFit<Content: View>: View {
    let title: String
    @ViewBuilder let content: (_ fits: Bool) -> Content
    @Environment(\.runeInterfaceFontSize) private var fontSize

    var body: some View {
        content(fits)
    }

    private var fits: Bool {
        let font = NSFont.systemFont(ofSize: fontSize - 1, weight: .medium)
        let width = (title as NSString).size(withAttributes: [.font: font]).width
        return width + RuneSpacing.md <= RuneSettingsMetrics.rowControlColumnWidth
    }
}
