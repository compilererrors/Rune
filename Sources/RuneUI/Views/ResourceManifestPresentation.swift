import Foundation
import RuneCore
import SwiftUI

enum ManifestDocumentState: Equatable {
    case ready
    case stale(title: String, message: String)
    case loading(title: String, message: String? = nil)
    case failure(title: String, message: String)
    case empty(title: String, message: String)

    static func resolved(
        content: String,
        isLoading: Bool,
        error: String?,
        loadingTitle: String,
        loadingMessage: String,
        failureTitle: String,
        emptyTitle: String,
        emptyMessage: String
    ) -> ManifestDocumentState {
        let hasContent = !content.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        let normalizedError = error?.trimmingCharacters(in: .whitespacesAndNewlines)

        if hasContent {
            if let normalizedError, !normalizedError.isEmpty {
                return .stale(title: failureTitle, message: normalizedError)
            }
            return .ready
        }
        if isLoading {
            return .loading(title: loadingTitle, message: loadingMessage)
        }
        if let normalizedError, !normalizedError.isEmpty {
            return .failure(title: failureTitle, message: normalizedError)
        }
        return .empty(title: emptyTitle, message: emptyMessage)
    }

    fileprivate var contentState: RuneContentState? {
        switch self {
        case .ready, .stale:
            return nil
        case let .loading(title, message):
            return .loading(title: title, message: message)
        case let .failure(title, message):
            return .retryableError(title: title, message: message)
        case let .empty(title, message):
            return .empty(title: title, message: message)
        }
    }

    var staleContentState: RuneContentState? {
        guard case let .stale(title, message) = self else { return nil }
        return .retryableError(title: title, message: message)
    }
}

struct ManifestDocumentSurface<Content: View>: View {
    let state: ManifestDocumentState
    @ViewBuilder let content: Content

    var body: some View {
        content
            .opacity(state.contentState == nil ? 1 : 0)
            .accessibilityHidden(state.contentState != nil)
            .allowsHitTesting(state.contentState == nil)
            .overlay {
                if let contentState = state.contentState {
                    RuneContentStateView(contentState)
                        .frame(maxWidth: .infinity, maxHeight: .infinity)
                        .background(Color(nsColor: .textBackgroundColor))
                        .accessibilityIdentifier("manifestDocumentState")
                }
            }
    }
}

struct ManifestActionToolbar<PrimaryActions: View, SecondaryActions: View>: View {
    let applyTitle: String
    let canApply: Bool
    let applyHelp: String
    let statusText: String?
    let onApply: () -> Void
    @ViewBuilder let primaryActions: PrimaryActions
    @ViewBuilder let secondaryActions: SecondaryActions

    init(
        applyTitle: String,
        canApply: Bool,
        applyHelp: String,
        statusText: String? = nil,
        onApply: @escaping () -> Void,
        @ViewBuilder primaryActions: () -> PrimaryActions,
        @ViewBuilder secondaryActions: () -> SecondaryActions
    ) {
        self.applyTitle = applyTitle
        self.canApply = canApply
        self.applyHelp = applyHelp
        self.statusText = statusText
        self.onApply = onApply
        self.primaryActions = primaryActions()
        self.secondaryActions = secondaryActions()
    }

    /// Edit actions on the left, document and source actions on the right.
    var body: some View {
        RuneToolbarOverflowRow(spacing: RuneUILayoutMetrics.inspectorToolbarGroupSpacing, justifiesLastItem: true) {
            ManifestToolbarGroup(role: .action) {
                Button(applyTitle, action: onApply)
                    .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
                    .disabled(!canApply)
                    .help(applyHelp)

                primaryActions
            }

            ManifestToolbarGroup(role: .action) {
                secondaryActions

                if let statusText {
                    ManifestStatusChip(text: statusText, systemImage: "clock")
                }
            }
        }
    }
}

struct ManifestEditorUndoButton: View {
    let canUndo: Bool
    let onUndo: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        Button(action: onUndo) {
            Label(language.text(.undo), systemImage: "arrow.uturn.backward")
                .labelStyle(.iconOnly)
        }
        .buttonStyle(RuneToolbarButtonStyle(isIconOnly: true))
        .disabled(!canUndo)
        .help(language.text(canUndo ? .manifestUndoHelp : .manifestUndoUnavailableHelp))
        .keyboardShortcut("z", modifiers: [.command])
        .accessibilityIdentifier("manifest-editor-undo")
    }
}

struct ManifestYAMLActionMenus: View {
    @RuneSetting(RuneSettingsKeys.yamlShowsHiddenCharacters) private var showsHiddenCharacters = false
    let draftTitle: String
    let fileTitle: String
    let yamlTextIsEmpty: Bool
    let hasUnsavedEdits: Bool
    let canReapplySnapshot: Bool
    let onReapplySnapshot: () -> Void
    let onRevert: () -> Void
    let onImport: () -> Void
    let onExport: () -> Void
    let onExportToExportFolder: () -> Void
    let onExportAndOpen: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneToolbarMenu {
            Button(language.text(.yamlApplyLastFetched), action: onReapplySnapshot)
                .disabled(!canReapplySnapshot)
                .help(language.text(.yamlApplyLastFetchedHelp))

            Divider()

            Button(language.text(.yamlRevertDraft), action: onRevert)
                .disabled(!hasUnsavedEdits)
                .help(language.text(.yamlRevertDraftHelp))
        } label: {
            Label(draftTitle, systemImage: "clock.arrow.circlepath")
        }

        RuneToolbarMenu {
            Button(language.text(.yamlImport), action: onImport)
                .help(language.text(.yamlImportHelp))

            Button(language.text(.yamlExport), action: onExport)
                .disabled(yamlTextIsEmpty)
                .help(language.text(.yamlExportHelp))

            Button(language.text(.yamlSaveToExportFolder), action: onExportToExportFolder)
                .disabled(yamlTextIsEmpty)
                .help(language.text(.yamlSaveToExportFolderHelp))

            Button(language.text(.yamlSaveAndOpen), action: onExportAndOpen)
                .disabled(yamlTextIsEmpty)
                .help(language.text(.yamlSaveAndOpenHelp))
            Divider()
            Toggle(language.text(.showHiddenCharacters), isOn: $showsHiddenCharacters)
        } label: {
            Label(fileTitle, systemImage: "doc")
        }
    }
}

/// The YAML inspector's rare actions in one overflow menu: the draft, the
/// file and the managed-fields view option, so the bar shows only the edit
/// actions inline (progressive disclosure).
struct ManifestYAMLMoreMenu: View {
    @RuneSetting(RuneSettingsKeys.yamlShowsHiddenCharacters) private var showsHiddenCharacters = false
    let draftTitle: String
    let fileTitle: String
    let hideManagedTitle: String
    let yamlTextIsEmpty: Bool
    let hasUnsavedEdits: Bool
    let canReapplySnapshot: Bool
    let hidesManagedFields: Binding<Bool>?
    let managedFieldsDisabled: Bool
    let onReapplySnapshot: () -> Void
    let onRevert: () -> Void
    let onImport: () -> Void
    let onExport: () -> Void
    let onExportToExportFolder: () -> Void
    let onExportAndOpen: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneToolbarMenu {
            Section(draftTitle) {
                Button(language.text(.yamlApplyLastFetched), action: onReapplySnapshot)
                    .disabled(!canReapplySnapshot)
                Button(language.text(.yamlRevertDraft), action: onRevert)
                    .disabled(!hasUnsavedEdits)
            }

            Section(fileTitle) {
                Button(language.text(.yamlImport), action: onImport)
                Button(language.text(.yamlExport), action: onExport)
                    .disabled(yamlTextIsEmpty)
                Button(language.text(.yamlSaveToExportFolder), action: onExportToExportFolder)
                    .disabled(yamlTextIsEmpty)
                Button(language.text(.yamlSaveAndOpen), action: onExportAndOpen)
                    .disabled(yamlTextIsEmpty)
            }

            Divider()
            Toggle(language.text(.showHiddenCharacters), isOn: $showsHiddenCharacters)
            if let hidesManagedFields {
                Toggle(hideManagedTitle, isOn: hidesManagedFields)
                    .disabled(managedFieldsDisabled)
            }
        } label: {
            Label(language.text(.more), systemImage: "ellipsis.circle")
                .labelStyle(.iconOnly)
        }
        .help(language.text(.yamlMoreMenuHelp))
        .accessibilityLabel(language.text(.yamlMoreMenuAccessibility))
        .accessibilityIdentifier("manifest-yaml-more-menu")
    }
}

/// Action groups for the manifest inspectors. Groups stay together; labels
/// fall back to icons and then wrap to a second row instead of clipping.
struct ManifestToolbarScrollRow<Content: View>: View {
    @ViewBuilder let content: Content

    var body: some View {
        RuneToolbarOverflowRow(spacing: RuneUILayoutMetrics.inspectorToolbarGroupSpacing) {
            content
        }
    }
}

enum ManifestToolbarGroupRole {
    case action
    case source

    var height: CGFloat {
        switch self {
        case .action:
            return RuneUILayoutMetrics.inspectorToolbarActionGroupHeight
        case .source:
            return RuneUILayoutMetrics.inspectorToolbarSourceGroupHeight
        }
    }

    var verticalPadding: CGFloat {
        switch self {
        case .action:
            return RuneUILayoutMetrics.inspectorControlSurfaceVerticalPadding
        case .source:
            return RuneUILayoutMetrics.inspectorToolbarGroupVerticalPadding
        }
    }
}

/// Related controls kept on one line, on the shared quiet control card so
/// each cluster reads as one unit.
struct ManifestToolbarGroup<Content: View>: View {
    var role: ManifestToolbarGroupRole = .action
    @ViewBuilder let content: Content
    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded

    var body: some View {
        // In a document's header bar the bar is the container: no card.
        if isEmbedded {
            HStack(alignment: .center, spacing: RuneUILayoutMetrics.inspectorToolbarControlSpacing) {
                content
            }
            .fixedSize(horizontal: true, vertical: false)
        } else {
            RuneControlCard(minHeight: role.height, verticalPadding: role.verticalPadding) {
                HStack(alignment: .center, spacing: RuneUILayoutMetrics.inspectorToolbarControlSpacing) {
                    content
                }
            }
            .fixedSize(horizontal: true, vertical: false)
        }
    }
}

struct ManifestStatusChip: View {
    let text: String
    var systemImage = "clock"
    @Environment(\.runeLanguage) private var language

    /// Toolbar rows run out of width first at their trailing end, so the chip
    /// shows only the time next to its clock and keeps the full text as help.
    private var compactText: String {
        let parts = language.text(.manifestLastUpdated).components(separatedBy: "{time}")
        guard parts.count == 2, text.hasPrefix(parts[0]), text.hasSuffix(parts[1]),
              text.count > parts[0].count + parts[1].count else { return text }
        return String(text.dropFirst(parts[0].count).dropLast(parts[1].count))
    }

    var body: some View {
        RuneBadge(compactText, systemImage: systemImage, inControlRow: true)
            .monospacedDigit()
            .truncationMode(.middle)
            .help(text)
            .accessibilityElement(children: .ignore)
            .accessibilityLabel(text)
    }
}

/// "Last updated" as quiet text for a document's status line: status, not
/// an action, so it lives with the other status instead of in the bar.
struct ManifestUpdatedNote: View {
    let text: String

    var body: some View {
        // Whole or not at all: where the note does not fit, the clock alone
        // stands for it and the text is in its tooltip.
        RuneCollapsingLabel(text, systemImage: "clock")
            .runeText(.micro)
            .monospacedDigit()
            .foregroundStyle(.runeSecondary)
            .accessibilityIdentifier("manifest-updated-note")
    }
}
