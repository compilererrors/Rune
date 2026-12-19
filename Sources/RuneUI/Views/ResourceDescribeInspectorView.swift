import SwiftUI
import RuneCore

struct ResourceDescribeInspectorPane: View {
    @State private var displayMemo = ManifestDisplayMemo<DescribeManagedFieldsDisplayFilter>()
    let describeText: String
    let resourceReference: String
    let canApplyMutations: Bool
    let yamlText: String
    let hasUnsavedEdits: Bool
    let validationIssues: [YAMLValidationIssue]
    let statusText: String
    let onApply: () -> Void
    let onOpenYAMLEditor: () -> Void
    let onExport: () -> Void
    let onExportToExportFolder: () -> Void
    let onExportAndOpen: () -> Void
    let readOnlyResetID: String
    var documentState: ManifestDocumentState = .ready
    @RuneSetting(RuneSettingsKeys.describeShowsHiddenCharacters) private var showsHiddenCharacters = false
    @RuneSetting(RuneSettingsKeys.hideManagedFieldsByDefault) private var hidesManagedFields = true
    @RuneSetting(RuneSettingsKeys.simpleMode) private var simpleMode = false
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @State private var isFindPresented = false
    @State private var findQuery = ""
    @State private var findMatchCase = false
    @State private var selectedFindMatchIndex = 0

    var body: some View {
        let canApplyYAML = canApplyMutations
            && hasUnsavedEdits
            && !yamlText.allSatisfy(\.isWhitespace)
            && !validationIssues.contains(where: { $0.severity == .error })
        let managedFieldsFilter = displayMemo.value(for: describeText, transform: DescribeManagedFieldsDisplayFilter.removingManagedFields)
        let effectiveHidesManagedFields = simpleMode || hidesManagedFields
        let presentedDescribeText = effectiveHidesManagedFields ? managedFieldsFilter.text : describeText

        ResourceManifestInspectorLayout {
            if hasUnsavedEdits {
                ManifestUnsavedEditsChip()
            }
        } toolbar: {
            ManifestActionToolbar(
                applyTitle: t(.apply),
                canApply: canApplyYAML,
                applyHelp: hasUnsavedEdits
                    ? t(.manifestApplyHelp)
                    : t(.manifestNoChangesToApply),
                statusText: nil,
                onApply: onApply
            ) {
                Button {
                    onOpenYAMLEditor()
                } label: {
                    Label(t(.editYAMLEllipsis), systemImage: "square.and.pencil")
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .accessibilityIdentifier("resource-describe-edit-yaml")
                .disabled(yamlText.allSatisfy(\.isWhitespace))
                .help(t(.editYAMLHelp))
            } secondaryActions: {
                // Export and the managed-fields option in one overflow menu.
                RuneToolbarMenu {
                    Button("\(t(.exportDescribe))...", action: onExport)
                    Button(t(.describeSaveToExportFolder), action: onExportToExportFolder)
                    Button(t(.describeSaveAndOpen), action: onExportAndOpen)
                    Divider()
                    Toggle(t(.showHiddenCharacters), isOn: $showsHiddenCharacters)
                    if !simpleMode {
                        Toggle(t(.hideManaged), isOn: $hidesManagedFields)
                            .disabled(managedFieldsFilter.removedBlockCount == 0)
                    }
                } label: {
                    Label(t(.more), systemImage: "ellipsis.circle")
                        .labelStyle(.iconOnly)
                }
                .disabled(describeText.allSatisfy(\.isWhitespace))
                .help(t(.describeMoreMenuHelp))
                .accessibilityLabel(t(.describeMoreMenuAccessibility))
            }
        } status: {
            VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                HStack(spacing: RuneSpacing.xs) {
                    Spacer(minLength: 0)
                    ManifestUpdatedNote(text: statusText)
                }
                .frame(minHeight: RuneDisclosureMetrics.headerMinimumHeight)
                if let staleContentState = documentState.staleContentState {
                    RuneContentStateView(staleContentState, variant: .inline)
                }
            }
        } surface: {
            FindableInspectorSurface(
                text: presentedDescribeText,
                placeholder: t(.findInDescribe),
                query: $findQuery,
                matchCase: $findMatchCase,
                selectedMatchIndex: $selectedFindMatchIndex,
                isFindPresented: $isFindPresented
            ) { searchIndex, searchNavigationRevision in
                ManifestDocumentSurface(state: documentState) {
                    DescribeTextSurface(
                        text: presentedDescribeText,
                        minHeight: 280,
                        resetID: readOnlyResetID,
                        searchQuery: findQuery,
                        searchMatchCase: findMatchCase,
                        selectedSearchMatchIndex: selectedFindMatchIndex,
                        searchIndex: searchIndex,
                        searchNavigationRevision: searchNavigationRevision
                    )
                }
            }
        } footer: {
            EmptyView()
        }
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }
}

struct DescribeManagedFieldsDisplayFilter {
    let text: String
    let removedBlockCount: Int

    static func removingManagedFields(from source: String) -> DescribeManagedFieldsDisplayFilter {
        guard source.range(of: "Managed Fields:", options: .caseInsensitive) != nil else {
            return .init(text: source, removedBlockCount: 0)
        }
        let lines = source.split(omittingEmptySubsequences: false, whereSeparator: \.isNewline)
        var output: [Substring] = []
        var removedBlocks = 0
        var isSkippingManagedFields = false

        for line in lines {
            if line.first == " " || line.first == "\t" {
                if !isSkippingManagedFields { output.append(line) }
                continue
            }
            let trimmed = line.trimmingCharacters(in: .whitespaces)
            if isSkippingManagedFields && trimmed.isEmpty { continue }
            isSkippingManagedFields = false
            if trimmed.caseInsensitiveCompare("Managed Fields:") == .orderedSame {
                removedBlocks += 1
                isSkippingManagedFields = true
                continue
            }

            output.append(line)
        }

        return DescribeManagedFieldsDisplayFilter(
            text: removedBlocks > 0 ? output.joined(separator: source.contains("\r\n") ? "\r\n" : "\n") : source,
            removedBlockCount: removedBlocks
        )
    }
}
