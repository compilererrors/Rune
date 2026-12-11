import SwiftUI
import RuneCore

struct ResourceDescribeInspectorPane: View {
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
            && !yamlText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            && !validationIssues.contains(where: { $0.severity == .error })
        let managedFieldsFilter = DescribeManagedFieldsDisplayFilter.removingManagedFields(from: describeText)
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
                    ? "Sends the manifest to the cluster. Closing the editor or this tab does not."
                    : "No local YAML changes to apply.",
                statusText: nil,
                onApply: onApply
            ) {
                Button {
                    onOpenYAMLEditor()
                } label: {
                    Label("Edit YAML…", systemImage: "square.and.pencil")
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .accessibilityIdentifier("resource-describe-edit-yaml")
                .disabled(yamlText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                .help("Open this resource's editable YAML. Changes stay local until you choose Apply.")
            } secondaryActions: {
                // Export and the managed-fields option in one overflow menu.
                RuneToolbarMenu {
                    Button("\(t(.exportDescribe))...", action: onExport)
                    Button("Save Describe to Export Folder", action: onExportToExportFolder)
                    Button("Save Describe and Open", action: onExportAndOpen)
                    if !simpleMode {
                        Divider()
                        Toggle(t(.hideManaged), isOn: $hidesManagedFields)
                            .disabled(managedFieldsFilter.removedBlockCount == 0)
                    }
                } label: {
                    Label("More", systemImage: "ellipsis.circle")
                        .labelStyle(.iconOnly)
                }
                .disabled(describeText.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                .help("Export and view options")
                .accessibilityLabel("More describe actions")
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
        let lines = source.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
        var output: [String] = []
        var removedBlocks = 0
        var isSkippingManagedFields = false

        for line in lines {
            let trimmed = line.trimmingCharacters(in: .whitespaces)
            let indent = line.prefix { $0 == " " || $0 == "\t" }.count

            if isSkippingManagedFields {
                if trimmed.isEmpty {
                    continue
                }
                if indent > 0 {
                    continue
                }
                isSkippingManagedFields = false
            }

            if trimmed.caseInsensitiveCompare("Managed Fields:") == .orderedSame {
                removedBlocks += 1
                isSkippingManagedFields = true
                continue
            }

            output.append(line)
        }

        return DescribeManagedFieldsDisplayFilter(
            text: output.joined(separator: "\n"),
            removedBlockCount: removedBlocks
        )
    }
}
