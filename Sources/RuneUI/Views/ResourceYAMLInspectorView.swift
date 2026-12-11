import SwiftUI
import RuneCore

struct ResourceYAMLEditorSurface: View {
    @Binding var text: String
    let displayText: String
    let readOnlyResetID: String
    let inlineEditing: Bool
    let implementation: ManifestInlineEditorImplementation
    let validationIssues: [YAMLValidationIssue]
    let navigationRequest: YAMLTextNavigationRequest?
    let searchQuery: String
    let searchMatchCase: Bool
    let selectedSearchMatchIndex: Int
    var searchIndex: InspectorFindIndex?
    var searchNavigationRevision = 0
    var editorRestorationRequest: ResourceYAMLEditorRestorationRequest?
    var onEditorEdit: ((String, ResourceYAMLEditorPresentation?) -> Void)?
    var onUndoCommand: (() -> Void)?

    var body: some View {
        let activeImplementation = inlineEditing ? implementation : .readOnlyScroll

        InspectorTextSurface(minHeight: 280) {
            Group {
                switch activeImplementation {
                case .readOnlyScroll:
                    InspectorReadOnlyTextView(
                        text: displayText,
                        resetID: readOnlyResetID,
                        contentStyle: .yaml,
                        externalValidationIssues: validationIssues,
                        navigationRequest: navigationRequest,
                        largeTextShowsLineNumbers: true,
                        showsLineNumbers: true,
                        searchQuery: searchQuery,
                        searchMatchCase: searchMatchCase,
                        selectedSearchMatchIndex: selectedSearchMatchIndex,
                        searchIndex: searchIndex,
                        searchMatchRanges: searchIndex?.ranges ?? [],
                        searchNavigationRevision: searchNavigationRevision
                    )
                case .swiftUITextEditor:
                    TextEditor(text: $text)
                        .runeText(.code)
                        .scrollContentBackground(.hidden)
                        .padding(RuneSpacing.tight)
                case .appKitTextView:
                    AppKitManifestTextView(
                        text: $text,
                        isEditable: true,
                        contentStyle: .yaml,
                        externalValidationIssues: validationIssues,
                        navigationRequest: navigationRequest,
                        showsLineNumbers: true,
                        searchQuery: searchQuery,
                        searchMatchCase: searchMatchCase,
                        selectedSearchMatchIndex: selectedSearchMatchIndex,
                        searchMatchRanges: searchIndex?.ranges ?? [],
                        searchNavigationRevision: searchNavigationRevision,
                        editorRestorationRequest: editorRestorationRequest,
                        onEditorEdit: onEditorEdit,
                        onUndoCommand: onUndoCommand
                    )
                }
            }
        }
    }
}

struct ResourceYAMLInspectorPane: View {
    let resourceReference: String
    let documentIdentity: ResourceDetailScope?
    @Binding var yamlText: String
    let yamlDisplayText: String
    let yamlFooterText: String
    let baseline: String
    let hasUnsavedEdits: Bool
    let canApplyMutations: Bool
    let validationIssues: [YAMLValidationIssue]
    let isValidating: Bool
    let statusText: String
    let canUndoEdit: Bool
    let canReapplySnapshot: Bool
    @Binding var isInlineEditing: Bool
    let inlineEditorImplementation: ManifestInlineEditorImplementation
    let onApply: () -> Void
    let onReapplySnapshot: () -> Void
    let onOpenEditor: () -> Void
    let onUndoEdit: () -> Void
    let onRevert: () -> Void
    let onImport: () -> Void
    let onExport: () -> Void
    let onExportToExportFolder: () -> Void
    let onExportAndOpen: () -> Void
    let readOnlyResetID: String
    var documentState: ManifestDocumentState? = nil
    var editorRestorationRequest: ResourceYAMLEditorRestorationRequest?
    var onEditorEdit: ((String, ResourceYAMLEditorPresentation?) -> Void)?
    @RuneSetting(RuneSettingsKeys.hideManagedFieldsByDefault) private var hidesManagedFields = true
    @RuneSetting(RuneSettingsKeys.simpleMode) private var simpleMode = false
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @State private var issueNavigationRequest: YAMLTextNavigationRequest?
    @State private var issueNavigationSequence = 0
    @State private var isFindPresented = false
    @State private var findQuery = ""
    @State private var findMatchCase = false
    @State private var selectedFindMatchIndex = 0

    var body: some View {
        let documentText = yamlText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            ? ""
            : yamlDisplayText
        let resolvedDocumentState = documentState ?? (
            documentText.isEmpty
                ? .empty(title: "No YAML available", message: yamlFooterText)
                : .ready
        )
        let filteredYAML = KubernetesManagedFieldsDisplayFilter.removingManagedFields(from: documentText)
        let canHideManagedFields = filteredYAML.removedBlockCount > 0 && !isInlineEditing
        let effectiveHidesManagedFields = simpleMode || hidesManagedFields
        let displayedYAML = effectiveHidesManagedFields && canHideManagedFields ? filteredYAML.text : documentText
        let presentedIssues = YAMLIssuePresentation.presentedIssues(
            text: yamlText,
            externalIssues: validationIssues
        )
        // With managed fields hidden, markers move onto the filtered lines
        // instead of disappearing.
        let surfaceIssues = effectiveHidesManagedFields && canHideManagedFields
            ? filteredYAML.mapIssues(presentedIssues, source: documentText)
            : presentedIssues
        let canApplyYAML = canApplyMutations
            && hasUnsavedEdits
            && !yamlText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            && !presentedIssues.contains(where: { $0.severity == .error })

        // Edit mode changes state in place: the hint and the unsaved-edits chip
        // live in the existing status strip, the undo button is always there
        // (dimmed outside edit mode) and Quick Edit/Done share one frame, so
        // entering or leaving edit mode never moves a control.
        ResourceManifestInspectorLayout {
            EmptyView()
        } toolbar: {
            ManifestActionToolbar(
                applyTitle: t(.applyYAML),
                canApply: canApplyYAML,
                applyHelp: hasUnsavedEdits
                    ? "Sends the manifest to the cluster. Closing the editor or this tab does not."
                    : "No local YAML changes to apply.",
                statusText: nil,
                onApply: onApply
            ) {
                if inlineEditorImplementation.supportsInlineEditing {
                    ManifestEditorUndoButton(
                        canUndo: isInlineEditing && canUndoEdit,
                        onUndo: onUndoEdit
                    )

                    Button {
                        isInlineEditing.toggle()
                    } label: {
                        RuneStableLabel(isInlineEditing ? t(.done) : t(.quickEdit), reserving: [t(.quickEdit), t(.done)])
                    }
                    .buttonStyle(RuneToolbarButtonStyle(isSelected: isInlineEditing))
                    .disabled(yamlText.isEmpty)
                    .accessibilityLabel(isInlineEditing ? t(.done) : t(.quickEdit))
                }

                // Opens the same draft in a large, resizable editor with the
                // same bar and validation; closing it keeps the edits.
                Button(action: onOpenEditor) {
                    Label("Expand", systemImage: "arrow.up.left.and.arrow.down.right")
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .keyboardShortcut(.return, modifiers: [.command, .shift])
                .disabled(yamlText.isEmpty)
                .help("Open the YAML in a large editor (⇧⌘↩)")
                .accessibilityIdentifier("resource-yaml-expand-editor")
            } secondaryActions: {
                ManifestYAMLMoreMenu(
                    draftTitle: t(.draft),
                    fileTitle: t(.file),
                    hideManagedTitle: t(.hideManaged),
                    yamlTextIsEmpty: yamlText.isEmpty,
                    hasUnsavedEdits: hasUnsavedEdits,
                    canReapplySnapshot: canReapplySnapshot,
                    hidesManagedFields: !simpleMode && filteredYAML.removedBlockCount > 0 ? $hidesManagedFields : nil,
                    managedFieldsDisabled: isInlineEditing,
                    onReapplySnapshot: onReapplySnapshot,
                    onRevert: {
                        onRevert()
                        isInlineEditing = false
                    },
                    onImport: {
                        onImport()
                        onOpenEditor()
                    },
                    onExport: onExport,
                    onExportToExportFolder: onExportToExportFolder,
                    onExportAndOpen: onExportAndOpen
                )
            }
        } status: {
            VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                YAMLValidationSummaryView(
                    issues: presentedIssues,
                    isValidating: isValidating,
                    modeNote: isInlineEditing ? t(.yamlEditsStayLocal) : nil,
                    hasUnsavedEdits: hasUnsavedEdits,
                    updatedText: statusText,
                    onSelectIssue: navigateToIssue
                )
                if let staleContentState = resolvedDocumentState.staleContentState {
                    RuneContentStateView(staleContentState, variant: .inline)
                }
            }
        } surface: {
            FindableInspectorSurface(
                text: isInlineEditing ? yamlText : displayedYAML,
                placeholder: t(.findInYAML),
                query: $findQuery,
                matchCase: $findMatchCase,
                selectedMatchIndex: $selectedFindMatchIndex,
                isFindPresented: $isFindPresented
            ) { searchIndex, searchNavigationRevision in
                ManifestDocumentSurface(state: resolvedDocumentState) {
                    ResourceYAMLEditorSurface(
                        text: $yamlText,
                        displayText: displayedYAML,
                        readOnlyResetID: readOnlyResetID,
                        inlineEditing: isInlineEditing,
                        implementation: inlineEditorImplementation,
                        validationIssues: surfaceIssues,
                        navigationRequest: issueNavigationRequest,
                        searchQuery: findQuery,
                        searchMatchCase: findMatchCase,
                        selectedSearchMatchIndex: selectedFindMatchIndex,
                        searchIndex: searchIndex,
                        searchNavigationRevision: searchNavigationRevision,
                        editorRestorationRequest: editorRestorationRequest,
                        onEditorEdit: onEditorEdit,
                        onUndoCommand: onUndoEdit
                    )
                }
            }
        } footer: {
            EmptyView()
        }
        .onChange(of: documentIdentity) { _, _ in
            isInlineEditing = false
        }
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }

    private func navigateToIssue(_ issue: YAMLValidationIssue) {
        if inlineEditorImplementation.supportsInlineEditing {
            isInlineEditing = true
        }
        issueNavigationSequence += 1
        issueNavigationRequest = YAMLTextNavigationRequest(issue: issue, sequence: issueNavigationSequence)
    }
}

struct ManifestUnsavedEditsChip: View {
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @Environment(\.runeThemePalette) private var runeThemePalette

    var body: some View {
        let warning = RuneSemanticColorRole.warning.color(in: runeThemePalette)
        RuneHeaderCapsule(
            t(.unsavedEdits),
            role: .status,
            indicatorColor: warning,
            foregroundColor: warning,
            fill: warning.opacity(0.14),
            helpText: "The YAML draft has local changes that have not been applied to the cluster.",
            accessibilityLabel: "Unsaved YAML edits"
        )
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }
}

struct ManifestUnsavedEditsSlot: View {
    let isVisible: Bool

    var body: some View {
        ManifestUnsavedEditsChip()
            .opacity(isVisible ? 1 : 0)
            .accessibilityHidden(!isVisible)
            .allowsHitTesting(isVisible)
    }
}

struct ManifestInlineNote<Accessory: View>: View {
    private let text: String
    @ViewBuilder private let accessory: Accessory

    init(_ text: String, @ViewBuilder accessory: () -> Accessory) {
        self.text = text
        self.accessory = accessory()
    }

    var body: some View {
        HStack(alignment: .center, spacing: RuneSpacing.xs) {
            Text(text)
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .truncationMode(.tail)
                .help(text)

            Spacer(minLength: 0)

            accessory
        }
        .frame(minHeight: RuneUILayoutMetrics.headerChipHeight, alignment: .center)
    }
}

struct ManifestManagedFieldsToggle: View {
    @Binding var hidesManagedFields: Bool
    let isDisabled: Bool
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault

    var body: some View {
        Toggle(isOn: $hidesManagedFields) {
            Label(t(.hideManaged), systemImage: "eye.slash")
                .lineLimit(1)
        }
        .toggleStyle(RuneToolbarToggleStyle())
        .disabled(isDisabled)
        .help(isDisabled ? "Managed fields are shown while editing so line numbers and validation ranges stay exact." : "Hide Kubernetes metadata.managedFields in this read-only view.")
        .fixedSize(horizontal: true, vertical: false)
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }
}

struct ResourceYAMLEditorSheetView: View {
    let resourceReference: String
    @Binding var yamlText: String
    let yamlFooterText: String
    let canApplyMutations: Bool
    let hasUnsavedEdits: Bool
    let validationIssues: [YAMLValidationIssue]
    let isValidating: Bool
    let canUndoEdit: Bool
    let canReapplySnapshot: Bool
    let canDryRun: Bool
    let isRunningDryRun: Bool
    let dryRunStatus: String?
    let onApply: () -> Void
    let onDryRun: () -> Void
    let onReapplySnapshot: () -> Void
    let onUndoEdit: () -> Void
    let onRevert: () -> Void
    let onImport: () -> Void
    let onExport: () -> Void
    let onExportToExportFolder: () -> Void
    let onExportAndOpen: () -> Void
    let onClose: () -> Void
    var notice: RuneUserNotice? = nil
    var onDismissNotice: () -> Void = {}
    var onOpenSavedFolder: ((URL) -> Void)? = nil
    var onOpenSavedFile: ((URL) -> Void)? = nil
    var documentState: ManifestDocumentState? = nil
    var editorRestorationRequest: ResourceYAMLEditorRestorationRequest?
    var onEditorEdit: ((String, ResourceYAMLEditorPresentation?) -> Void)?
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @State private var issueNavigationRequest: YAMLTextNavigationRequest?
    @State private var issueNavigationSequence = 0
    @State private var isFindPresented = false
    @State private var findQuery = ""
    @State private var findMatchCase = false
    @State private var selectedFindMatchIndex = 0

    var body: some View {
        let presentedIssues = YAMLIssuePresentation.presentedIssues(
            text: yamlText,
            externalIssues: validationIssues
        )
        let canApplyYAML = canApplyMutations
            && hasUnsavedEdits
            && !yamlText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            && !presentedIssues.contains(where: { $0.severity == .error })
        let resolvedDocumentState = documentState ?? (
            yamlText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                ? .empty(title: "No YAML available", message: yamlFooterText)
                : .ready
        )

        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.dialogSectionSpacing) {
            HStack(alignment: .firstTextBaseline) {
                VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                    Text(t(.yamlManifest))
                        .runeText(.title, weight: .bold)
                        .accessibilityAddTraits(.isHeader)
                    Text(resourceReference)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                }
                Spacer()
                Button(action: onClose) {
                    RuneDialogButtonLabel("Close")
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .controlSize(.regular)
                .keyboardShortcut(.cancelAction)
            }

            if let notice {
                RuneNoticeBanner(
                    notice: notice,
                    onOpenFolder: onOpenSavedFolder,
                    onOpenFile: onOpenSavedFile,
                    onDismiss: onDismissNotice
                )
                    .accessibilityIdentifier("rune.yaml-editor.notice")
            }

            // The same document frame as the inspector: actions attached on
            // top, the editor, and problems as the bottom line.
            RuneDocumentFrame {
                ManifestActionToolbar(
                    applyTitle: t(.applyYAML),
                    canApply: canApplyYAML,
                    applyHelp: hasUnsavedEdits
                        ? "Sends the manifest to the cluster. Closing this sheet does not."
                        : "No local YAML changes to apply.",
                    statusText: dryRunStatus,
                    onApply: onApply
                ) {
                    Button(action: onDryRun) {
                        Label("Dry Run", systemImage: "checkmark.shield")
                    }
                    .buttonStyle(RuneToolbarButtonStyle())
                    .disabled(!canDryRun || isRunningDryRun)
                    .help(
                        isRunningDryRun
                            ? "Kubernetes is checking this draft."
                            : "Checks this draft with Kubernetes. Nothing is applied."
                    )
                    .accessibilityIdentifier("resource-yaml-server-dry-run")

                    ManifestEditorUndoButton(
                        canUndo: canUndoEdit,
                        onUndo: onUndoEdit
                    )
                } secondaryActions: {
                    ManifestYAMLActionMenus(
                        draftTitle: t(.draft),
                        fileTitle: t(.file),
                        yamlTextIsEmpty: yamlText.isEmpty,
                        hasUnsavedEdits: hasUnsavedEdits,
                        canReapplySnapshot: canReapplySnapshot,
                        onReapplySnapshot: onReapplySnapshot,
                        onRevert: onRevert,
                        onImport: onImport,
                        onExport: onExport,
                        onExportToExportFolder: onExportToExportFolder,
                        onExportAndOpen: onExportAndOpen
                    )
                }
            } content: {
                FindableInspectorSurface(
                    text: yamlText,
                    placeholder: t(.findInYAML),
                    query: $findQuery,
                    matchCase: $findMatchCase,
                    selectedMatchIndex: $selectedFindMatchIndex,
                    isFindPresented: $isFindPresented
                ) { searchIndex, searchNavigationRevision in
                    ManifestDocumentSurface(state: resolvedDocumentState) {
                        ResourceYAMLEditorSurface(
                            text: $yamlText,
                            displayText: yamlText,
                            readOnlyResetID: "yaml-sheet:\(resourceReference)",
                            inlineEditing: true,
                            implementation: .appKitTextView,
                            validationIssues: presentedIssues,
                            navigationRequest: issueNavigationRequest,
                            searchQuery: findQuery,
                            searchMatchCase: findMatchCase,
                            selectedSearchMatchIndex: selectedFindMatchIndex,
                            searchIndex: searchIndex,
                            searchNavigationRevision: searchNavigationRevision,
                            editorRestorationRequest: editorRestorationRequest,
                            onEditorEdit: onEditorEdit,
                            onUndoCommand: onUndoEdit
                        )
                    }
                }
            } status: {
                YAMLValidationSummaryView(
                    issues: presentedIssues,
                    isValidating: isValidating,
                    expandedListMaxHeight: RuneUILayoutMetrics.yamlSheetValidationListMaxHeight,
                    onSelectIssue: navigateToIssue
                )
            }
            .layoutPriority(1)

            Text("Dry Run sends this draft to Kubernetes for validation but never applies it. Apply YAML can write only after confirmation.")
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .fixedSize(horizontal: false, vertical: true)
        }
        .padding(RuneUILayoutMetrics.dialogContentPadding)
        // A large editor that can be resized in both directions.
        .frame(
            minWidth: RuneUILayoutMetrics.wideDialogWidth,
            idealWidth: RuneUILayoutMetrics.yamlEditorIdealWidth,
            maxWidth: .infinity,
            minHeight: RuneUILayoutMetrics.wideDialogHeight,
            idealHeight: RuneUILayoutMetrics.yamlEditorIdealHeight,
            maxHeight: .infinity
        )
        .background(.regularMaterial)
        .runePointerCursor()
    }

    private func navigateToIssue(_ issue: YAMLValidationIssue) {
        issueNavigationSequence += 1
        issueNavigationRequest = YAMLTextNavigationRequest(issue: issue, sequence: issueNavigationSequence)
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }
}

/// On its own the summary is a quiet card; as a document's status line the
/// frame is the container, so it adds nothing around itself.
private struct YAMLValidationSummaryChrome: ViewModifier {
    let isEmbedded: Bool

    func body(content: Content) -> some View {
        if isEmbedded {
            content
        } else {
            content
                .padding(.horizontal, RuneUILayoutMetrics.inspectorControlContentInset)
                .padding(.vertical, RuneUILayoutMetrics.inspectorControlChromeVerticalPadding)
                .modifier(RuneCardSurface(cornerRadius: RuneRadius.card))
        }
    }
}

struct YAMLValidationSummaryView: View {
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded
    let issues: [YAMLValidationIssue]
    let isValidating: Bool
    let expandedListMaxHeight: CGFloat?
    /// A short note about the current mode (for example quick edit), shown
    /// at the trailing end of the strip so it never pushes content down.
    let modeNote: String?
    /// Whether the draft has unsaved edits; nil when this strip has no
    /// unsaved indicator. The indicator keeps a reserved slot.
    let hasUnsavedEdits: Bool?
    /// "Last updated …" when the summary is a document's status line.
    let updatedText: String?
    let onSelectIssue: (YAMLValidationIssue) -> Void
    private let maxVisibleIssues = 6
    private let inlineExpandedIssueLimit = 3
    @State private var isExpanded = false
    @State private var nextIssueIndex = 0

    init(
        issues: [YAMLValidationIssue],
        isValidating: Bool,
        expandedListMaxHeight: CGFloat? = nil,
        initiallyExpanded: Bool = false,
        modeNote: String? = nil,
        hasUnsavedEdits: Bool? = nil,
        updatedText: String? = nil,
        onSelectIssue: @escaping (YAMLValidationIssue) -> Void
    ) {
        self.updatedText = updatedText
        self.issues = issues
        self.isValidating = isValidating
        self.expandedListMaxHeight = expandedListMaxHeight
        self.modeNote = modeNote
        self.hasUnsavedEdits = hasUnsavedEdits
        self.onSelectIssue = onSelectIssue
        _isExpanded = State(initialValue: initiallyExpanded)
    }

    private var visibleIssues: [YAMLValidationIssue] {
        expandedListMaxHeight == nil ? Array(issues.prefix(maxVisibleIssues)) : issues
    }

    private var errorCount: Int {
        issues.filter { $0.severity == .error }.count
    }

    private var warningCount: Int {
        issues.filter { $0.severity == .warning }.count
    }

    private var issueSignature: String {
        issues.map(\.id).joined(separator: "|")
    }

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            if issues.isEmpty {
                validationSummaryHeader
                    .frame(
                        maxWidth: .infinity,
                        minHeight: RuneDisclosureMetrics.headerMinimumHeight,
                        alignment: .leading
                    )
                    .accessibilityElement(children: .combine)
                    .accessibilityLabel(summaryTitle)
            } else {
                RuneDisclosureRow(
                    summaryTitle,
                    isExpanded: isExpanded,
                    help: isExpanded ? "Collapse validation issues" : "Expand validation issues",
                    action: {
                        isExpanded.toggle()
                    }
                ) {
                    validationSummaryHeader
                }
            }

            if isExpanded {
                expandedIssues
            }
        }
        .modifier(YAMLValidationSummaryChrome(isEmbedded: isEmbedded))
        .onChange(of: issueSignature) { _, _ in
            nextIssueIndex = 0
            if issues.isEmpty {
                isExpanded = false
            }
        }
    }

    private var validationSummaryHeader: some View {
        HStack(spacing: RuneSpacing.xs) {
            HStack(spacing: RuneSpacing.tight) {
                statusLight(color: RuneSemanticColorRole.danger.color(in: runeThemePalette), isActive: errorCount > 0)
                statusLight(color: RuneSemanticColorRole.warning.color(in: runeThemePalette), isActive: warningCount > 0)
                statusLight(color: RuneSemanticColorRole.success.color(in: runeThemePalette), isActive: !isValidating && issues.isEmpty)
            }

            Text(summaryTitle)
                .runeText(.microEmphasis)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .fixedSize(horizontal: true, vertical: false)
                .layoutPriority(1)

            Spacer(minLength: 0)

            if let modeNote {
                Text(modeNote)
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .lineLimit(1)
                    .truncationMode(.tail)
                    .help(modeNote)
            }

            if let hasUnsavedEdits {
                ManifestUnsavedEditsSlot(isVisible: hasUnsavedEdits)
            }

            if !issues.isEmpty {
                // Jumps through the problems in order, wrapping at the end.
                RuneIconButton("Go to next problem", systemImage: "arrow.down.circle") {
                    let issue = issues[nextIssueIndex % issues.count]
                    nextIssueIndex += 1
                    onSelectIssue(issue)
                }
                .accessibilityIdentifier("yaml-next-problem")
            }

            if let updatedText, !updatedText.isEmpty {
                ManifestUpdatedNote(text: updatedText)
                    .layoutPriority(-1)
            }

            ProgressView()
                .controlSize(.small)
                .opacity(isValidating ? 1 : 0)
                .accessibilityHidden(!isValidating)
        }
    }

    @ViewBuilder
    private var expandedIssues: some View {
        if let expandedListMaxHeight, issues.count > inlineExpandedIssueLimit {
            ScrollView(.vertical, showsIndicators: true) {
                issueList
            }
            .frame(maxHeight: expandedListMaxHeight)
        } else {
            issueList
        }
    }

    private var issueList: some View {
        LazyVStack(alignment: .leading, spacing: RuneSpacing.xs) {
            ForEach(visibleIssues) { issue in
                Button {
                    onSelectIssue(issue)
                } label: {
                    HStack(alignment: .top, spacing: RuneSpacing.xs) {
                        Image(systemName: symbolName(for: issue))
                            .runeText(.micro)
                            .foregroundStyle(color(for: issue))
                            .frame(width: 14, alignment: .center)

                        VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                            Text(issue.message)
                                .runeText(.micro)
                                .foregroundStyle(.runePrimary)
                            Text(locationText(for: issue))
                                .runeText(.micro)
                                .foregroundStyle(.runeSecondary)
                        }

                        Spacer(minLength: 0)
                    }
                }
                .buttonStyle(.plain)
                .contentShape(Rectangle())
                .help("Jump to this YAML problem")
            }

            if expandedListMaxHeight == nil, issues.count > maxVisibleIssues {
                Text("\(issues.count - maxVisibleIssues) more issues not shown")
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
            }
        }
        .padding(.top, RuneSpacing.hairline)
    }

    private var summaryTitle: String {
        Self.summaryTitle(
            errorCount: errorCount,
            warningCount: warningCount,
            isValidating: isValidating
        )
    }

    static func summaryTitle(
        errorCount: Int,
        warningCount: Int,
        isValidating: Bool
    ) -> String {
        if isValidating, errorCount == 0, warningCount == 0 {
            return "Checking local YAML…"
        }

        if errorCount > 0, warningCount > 0 {
            let errors = errorCount == 1 ? "error" : "errors"
            let warnings = warningCount == 1 ? "warning" : "warnings"
            return "\(errorCount) \(errors), \(warningCount) \(warnings)"
        }
        if errorCount > 0 {
            return errorCount == 1 ? "1 YAML error" : "\(errorCount) YAML errors"
        }
        if warningCount > 0 {
            return warningCount == 1 ? "1 validation warning" : "\(warningCount) validation warnings"
        }
        return "No local YAML problems"
    }

    private func symbolName(for issue: YAMLValidationIssue) -> String {
        issue.severity == .error ? "xmark.octagon.fill" : "exclamationmark.triangle.fill"
    }

    private func color(for issue: YAMLValidationIssue) -> Color {
        (issue.severity == .error ? RuneSemanticColorRole.danger : .warning).color(in: runeThemePalette)
    }

    private func locationText(for issue: YAMLValidationIssue) -> String {
        let source = issue.source.rawValue.capitalized

        switch (issue.line, issue.column) {
        case let (line?, column?):
            return "\(source) • line \(line), column \(column)"
        case let (line?, nil):
            return "\(source) • line \(line)"
        default:
            return source
        }
    }

    private func statusLight(color: Color, isActive: Bool) -> some View {
        Circle()
            .fill(color.opacity(isActive ? 0.95 : 0.2))
            .overlay {
                Circle()
                    .strokeBorder(color.opacity(isActive ? 0.35 : 0.16), lineWidth: 1)
            }
            .frame(width: 9, height: 9)
    }
}

private enum YAMLIssuePresentation {
    /// The issues the view model validated for the current text (YAMLValidator
    /// plus any server dry-run results). The view never re-analyses on its
    /// own, so the status line, the list and the markers always agree.
    static func presentedIssues(text: String, externalIssues: [YAMLValidationIssue]) -> [YAMLValidationIssue] {
        var seen: Set<String> = []
        return externalIssues.filter { issue in
            seen.insert(issue.id).inserted
        }
    }
}

struct KubernetesManagedFieldsDisplayFilter {
    let text: String
    let removedBlockCount: Int
    /// For each line of `text`, its 1-based line number in the source, so
    /// validation issues can be shown on the filtered view.
    var keptSourceLines: [Int] = []

    /// Moves issues found in the full document onto the filtered text. Issues
    /// inside the hidden blocks are dropped from the view (the status line
    /// still counts them).
    func mapIssues(_ issues: [YAMLValidationIssue], source: String) -> [YAMLValidationIssue] {
        guard removedBlockCount > 0 else { return issues }
        let sourceIndex = YAMLValidationLineIndex(source)
        let filteredIndex = YAMLValidationLineIndex(text)
        var filteredLineForSource: [Int: Int] = [:]
        for (offset, sourceLine) in keptSourceLines.enumerated() {
            filteredLineForSource[sourceLine] = offset + 1
        }
        return issues.compactMap { issue in
            guard let line = issue.line, let filteredLine = filteredLineForSource[line] else { return nil }
            var range: YAMLValidationRange?
            if let sourceRange = issue.range {
                let withinLine = sourceRange.location - sourceIndex.utf16Offset(line: line, column: 1)
                range = YAMLValidationRange(
                    location: filteredIndex.utf16Offset(line: filteredLine, column: 1) + max(0, withinLine),
                    length: sourceRange.length
                )
            }
            return YAMLValidationIssue(
                source: issue.source,
                severity: issue.severity,
                message: issue.message,
                line: filteredLine,
                column: issue.column,
                range: range
            )
        }
    }

    static func removingManagedFields(from source: String) -> KubernetesManagedFieldsDisplayFilter {
        let lines = source.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
        var output: [String] = []
        var keptSourceLines: [Int] = []
        var removedBlocks = 0
        var skippingIndent: Int?

        for (lineOffset, line) in lines.enumerated() {
            let trimmed = line.trimmingCharacters(in: .whitespaces)
            let indent = line.prefix { $0 == " " }.count

            if let blockIndent = skippingIndent {
                if trimmed.isEmpty {
                    continue
                }
                if indent > blockIndent || (indent == blockIndent && trimmed.hasPrefix("-")) {
                    continue
                }
                skippingIndent = nil
            }

            if trimmed == "managedFields:" || trimmed.hasPrefix("managedFields: ") {
                removedBlocks += 1
                if trimmed == "managedFields:" {
                    skippingIndent = indent
                }
                continue
            }

            output.append(line)
            keptSourceLines.append(lineOffset + 1)
        }

        return KubernetesManagedFieldsDisplayFilter(
            text: output.joined(separator: "\n"),
            removedBlockCount: removedBlocks,
            keptSourceLines: keptSourceLines
        )
    }
}
