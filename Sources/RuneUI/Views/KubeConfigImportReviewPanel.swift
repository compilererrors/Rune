import RuneSecurity
import SwiftUI

enum KubeConfigImportReviewLayoutRegion: Hashable, Sendable {
    case header
    case contentViewport
    case actions
}

struct KubeConfigImportReviewLayoutSnapshot: Equatable, Sendable {
    let frames: [KubeConfigImportReviewLayoutRegion: CGRect]

    subscript(_ region: KubeConfigImportReviewLayoutRegion) -> CGRect? {
        frames[region]
    }
}

struct KubeConfigImportReviewPanel: View {
    let review: KubeConfigImportReview
    @Binding var duplicateHandlingChoice: KubeConfigDuplicateHandlingChoice
    let metadataDrafts: [String: ContextDisplayMetadata]
    let onUpdateMetadata: (String, ContextDisplayMetadata) -> Void
    let reviewMode: KubeConfigImportReviewMode
    let isConfirmationPending: Bool
    let canConfirm: Bool
    let isCommitInProgress: Bool
    let onConfirm: () -> Void
    let onCancel: () -> Void
    let onClear: () -> Void
    let showsAuthDoctorAction: Bool
    let onRunAuthDoctor: () -> Void
    let onLayoutSnapshotChange: ((KubeConfigImportReviewLayoutSnapshot) -> Void)?
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    init(
        review: KubeConfigImportReview,
        duplicateHandlingChoice: Binding<KubeConfigDuplicateHandlingChoice>,
        metadataDrafts: [String: ContextDisplayMetadata],
        onUpdateMetadata: @escaping (String, ContextDisplayMetadata) -> Void,
        reviewMode: KubeConfigImportReviewMode = .report,
        isConfirmationPending: Bool = false,
        canConfirm: Bool = false,
        isCommitInProgress: Bool = false,
        onConfirm: @escaping () -> Void = {},
        onCancel: @escaping () -> Void = {},
        onClear: @escaping () -> Void,
        showsAuthDoctorAction: Bool = true,
        onRunAuthDoctor: @escaping () -> Void,
        onLayoutSnapshotChange: ((KubeConfigImportReviewLayoutSnapshot) -> Void)? = nil
    ) {
        self.review = review
        _duplicateHandlingChoice = duplicateHandlingChoice
        self.metadataDrafts = metadataDrafts
        self.onUpdateMetadata = onUpdateMetadata
        self.reviewMode = reviewMode
        self.isConfirmationPending = isConfirmationPending
        self.canConfirm = canConfirm
        self.isCommitInProgress = isCommitInProgress
        self.onConfirm = onConfirm
        self.onCancel = onCancel
        self.onClear = onClear
        self.showsAuthDoctorAction = showsAuthDoctorAction
        self.onRunAuthDoctor = onRunAuthDoctor
        self.onLayoutSnapshotChange = onLayoutSnapshotChange
    }

    private var statusColor: Color {
        canConfirm || review.isValid
            ? RuneSemanticColorRole.success.color(in: runeThemePalette)
            : RuneSemanticColorRole.warning.color(in: runeThemePalette)
    }

    private var statusText: String {
        if isCommitInProgress {
            return language.text(.kubeConfigImportSaving)
        }
        if isConfirmationPending, canConfirm {
            return language.text(.kubeConfigImportContextsReadyToConfirm, count: review.contexts.count)
        }
        if review.isValid {
            if reviewMode == .report {
                return language.text(.kubeConfigImportContextsImported, count: review.contexts.count)
            }
            return language.text(.kubeConfigImportContextsReadyToImport, count: review.contexts.count)
        }
        return review.issues.contains { $0.severity == .error } ? language.text(.kubeConfigImportNeedsAttention) : language.text(.kubeConfigImportHasWarnings)
    }

    var body: some View {
        Group {
            if isConfirmationPending {
                confirmationLayout
            } else {
                reportLayout
            }
        }
        .background(RuneSurfaceBackground(kind: .inset))
        .accessibilityElement(children: .contain)
        .accessibilityIdentifier("rune.kubeconfig-import.review")
        .kubeConfigImportReviewLayoutReporting(onLayoutSnapshotChange)
    }

    private var confirmationLayout: some View {
        VStack(alignment: .leading, spacing: 0) {
            header
                .fixedSize(horizontal: false, vertical: true)
                .padding(.horizontal, RuneSpacing.sm)
                .padding(.vertical, RuneSpacing.inset)
                .kubeConfigImportReviewLayoutProbe(.header, enabled: onLayoutSnapshotChange != nil)

            Divider()

            ScrollView(.vertical) {
                reviewContent
                    .padding(RuneSpacing.sm)
                    .frame(maxWidth: .infinity, alignment: .topLeading)
            }
            .scrollContentBackground(.hidden)
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
            .layoutPriority(1)
            .kubeConfigImportReviewLayoutProbe(.contentViewport, enabled: onLayoutSnapshotChange != nil)

            confirmationActions
                .fixedSize(horizontal: false, vertical: true)
                .padding(.horizontal, RuneSpacing.sm)
                .padding(.bottom, RuneSpacing.inset)
                .kubeConfigImportReviewLayoutProbe(.actions, enabled: onLayoutSnapshotChange != nil)
        }
    }

    private var reportLayout: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            header
                .kubeConfigImportReviewLayoutProbe(.header, enabled: onLayoutSnapshotChange != nil)
            reviewContent
                .kubeConfigImportReviewLayoutProbe(.contentViewport, enabled: onLayoutSnapshotChange != nil)
            if showsAuthDoctorAction, reviewMode == .report {
                runAuthDoctorButton
            }
        }
        .padding(RuneSpacing.inset)
    }

    private var reviewContent: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            sourceSummary
            contextSummary
            importMetadataSection
            issueSummary
            duplicateNameGuidance
            fullReviewDisclosure
        }
        .frame(maxWidth: .infinity, alignment: .topLeading)
    }

    private var header: some View {
        HStack(spacing: RuneSpacing.xs) {
            RuneDialogSymbol(name: "doc.badge.plus", tint: statusColor)
            Text(language.text(.kubeConfigImportReviewTitle))
                .runeText(.body, weight: .semibold)
                .accessibilityAddTraits(.isHeader)
            Spacer(minLength: 0)
            Text(statusText)
                .runeText(.micro, weight: .medium)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .accessibilityLabel(statusText)
                .accessibilityIdentifier("rune.kubeconfig-import.status")

            if isCommitInProgress {
                ProgressView()
                    .controlSize(.small)
                    .accessibilityLabel(language.text(.kubeConfigImportSavingAccessibility))
            } else {
                RuneDialogCloseButton(language.text(isConfirmationPending ? .kubeConfigImportCancelAccessibility : .kubeConfigImportClearReportAccessibility)) {
                    if isConfirmationPending {
                        onCancel()
                    } else {
                        onClear()
                    }
                }
            }
        }
    }

    private var confirmationActions: some View {
        RuneDialogActionBar {
            Button(language.text(.cancel), action: onCancel)
                .keyboardShortcut(.cancelAction)
                .disabled(isCommitInProgress)
            Button(action: onConfirm) {
                RuneDialogButtonLabel(language.text(isCommitInProgress ? .kubeConfigImporting : .importAction))
            }
            .accessibilityIdentifier("rune.kubeconfig-import.confirm")
            .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
            .keyboardShortcut(.defaultAction)
            .disabled(!canConfirm || isCommitInProgress)
        }
    }

    @ViewBuilder
    private var sourceSummary: some View {
        if let sourceName = review.sourceName, !sourceName.isEmpty {
            Label(sourceName, systemImage: "doc.text.magnifyingglass")
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .help(sourceName)
        }
    }

    @ViewBuilder
    private var contextSummary: some View {
        if review.contexts.isEmpty {
            Text(language.text(.kubeConfigImportNoContextsInFile))
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
        } else {
            VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                ForEach(Array(review.contexts.prefix(3).enumerated()), id: \.offset) { _, context in
                    VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                        Text(context.name)
                            .runeText(.microEmphasis)
                            .lineLimit(1)
                            .help(context.name)
                        Text(contextDetailText(context))
                            .runeText(.micro)
                            .foregroundStyle(.runeSecondary)
                            .lineLimit(2)
                            .help(contextDetailText(context))
                    }
                    .accessibilityElement(children: .combine)
                    .accessibilityIdentifier("rune.kubeconfig-import.context.\(context.name)")
                }

                if review.contexts.count > 3 {
                    Text(language.text(.kubeConfigImportMoreContexts, count: review.contexts.count - 3))
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                }
            }
        }
    }

    @ViewBuilder
    private var importMetadataSection: some View {
        if !review.contexts.isEmpty {
            RuneDisclosureSection(language.text(.kubeConfigImportMetadata)) {
                VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                    ForEach(Array(review.contexts.prefix(3).enumerated()), id: \.offset) { _, context in
                        let metadata = metadataDrafts[context.name] ?? ContextDisplayMetadata()
                        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                            Text(context.name)
                                .runeText(.micro)
                                .foregroundStyle(.runeSecondary)
                                .lineLimit(1)
                                .help(context.name)
                            HStack(spacing: RuneSpacing.tight) {
                                KubeConfigImportMetadataDraftField(
                                    language.text(.kubeConfigImportAlias),
                                    value: metadata.alias ?? "",
                                    canonicalize: KubeConfigImportMetadataDraft.canonicalText
                                ) { value in
                                    updateMetadata(for: context, metadata: metadata, alias: value)
                                }
                                    .textFieldStyle(RuneControlTextFieldStyle())
                                KubeConfigImportMetadataDraftField(
                                    language.text(.kubeConfigImportGroup),
                                    value: metadata.group ?? "",
                                    canonicalize: KubeConfigImportMetadataDraft.canonicalText
                                ) { value in
                                    updateMetadata(for: context, metadata: metadata, group: value)
                                }
                                    .textFieldStyle(RuneControlTextFieldStyle())
                            }
                            HStack(spacing: RuneSpacing.tight) {
                                KubeConfigImportMetadataDraftField(
                                    language.text(.kubeConfigImportColorKey),
                                    value: metadata.colorKey ?? "",
                                    canonicalize: KubeConfigImportMetadataDraft.canonicalText
                                ) { value in
                                    updateMetadata(for: context, metadata: metadata, colorKey: value)
                                }
                                    .textFieldStyle(RuneControlTextFieldStyle())
                                KubeConfigImportMetadataDraftField(
                                    language.text(.kubeConfigImportIcon),
                                    value: metadata.iconName ?? "",
                                    canonicalize: KubeConfigImportMetadataDraft.canonicalText
                                ) { value in
                                    updateMetadata(for: context, metadata: metadata, iconName: value)
                                }
                                    .textFieldStyle(RuneControlTextFieldStyle())
                            }
                            KubeConfigImportMetadataDraftField(
                                language.text(.kubeConfigImportTags),
                                value: metadata.tags.joined(separator: ", "),
                                canonicalize: KubeConfigImportMetadataDraft.canonicalTagsText
                            ) { value in
                                updateMetadata(
                                    for: context,
                                    metadata: metadata,
                                    tags: KubeConfigImportMetadataDraft.tags(from: value)
                                )
                            }
                                .textFieldStyle(RuneControlTextFieldStyle())
                        }
                    }

                    if review.contexts.count > 3 {
                        Text(language.text(.kubeConfigImportMoreContextsKeepMetadata, count: review.contexts.count - 3))
                            .runeText(.micro)
                            .foregroundStyle(.runeSecondary)
                    }
                }
            } label: {
                Text(language.text(.kubeConfigImportMetadata))
                    .runeText(.microEmphasis)
            }
        }
    }

    @ViewBuilder
    private var issueSummary: some View {
        if !review.issues.isEmpty {
            VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                ForEach(Array(review.issues.prefix(3).enumerated()), id: \.offset) { _, issue in
                    Label(issue.localizedMessage(language), systemImage: issueIcon(issue))
                        .runeText(.micro)
                        .foregroundStyle(issueColor(issue))
                        .lineLimit(2)
                }
            }
        }
    }

    @ViewBuilder
    private var duplicateNameGuidance: some View {
        if !review.duplicateHandlingChoices.isEmpty {
            VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                Text(language.text(.kubeConfigImportDuplicateChoiceRequired))
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .fixedSize(horizontal: false, vertical: true)

                RuneTabBar(
                    language.text(.kubeConfigImportDuplicateHandling),
                    selection: $duplicateHandlingChoice,
                    tabs: review.duplicateHandlingChoices
                ) { choice in choice.localizedTitle(language) }

                ForEach(review.duplicateHandlingChoices, id: \.rawValue) { choice in
                    Label {
                        Text(language.text(.duplicateChoiceWithDetail, ["choice": choice.localizedTitle(language), "detail": choice.localizedDetail(language)]))
                            .runeText(.micro)
                            .foregroundStyle(choice == duplicateHandlingChoice ? .primary : .secondary)
                            .fixedSize(horizontal: false, vertical: true)
                    } icon: {
                        Image(systemName: duplicateHandlingChoiceIcon(choice))
                    }
                }
            }
        }
    }

    private var fullReviewDisclosure: some View {
        RuneDisclosureSection(language.text(.kubeConfigImportFullReview)) {
            VStack(alignment: .leading, spacing: RuneSpacing.inset) {
                reviewContextsSection
                reviewIssuesSection
                reviewRedactedPreviewSection
            }
        } label: {
            Text(language.text(.kubeConfigImportFullReview))
                .runeText(.microEmphasis)
        }
    }

    private var runAuthDoctorButton: some View {
        HStack(spacing: RuneSpacing.xs) {
            Button {
                onRunAuthDoctor()
            } label: {
                Label(language.text(.menuRunAuthDoctor), systemImage: "stethoscope")
            }
            .buttonStyle(RuneToolbarButtonStyle())
            .controlSize(.small)
        }
    }

    @ViewBuilder
    private var reviewContextsSection: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            Text(language.text(.kubeConfigImportContextsHeading, count: review.contexts.count))
                .runeText(.microEmphasis)
                .foregroundStyle(.runeSecondary)

            if review.contexts.isEmpty {
                Text(language.text(.kubeConfigImportNoContextsFound))
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
            } else {
                reviewDetailViewport(maxHeight: 120) {
                    VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                        ForEach(Array(review.contexts.enumerated()), id: \.offset) { _, context in
                            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                                Text(context.name)
                                    .runeText(.microEmphasis)
                                    .lineLimit(1)
                                    .help(context.name)
                                Text(contextDetailText(context))
                                    .runeText(.micro)
                                    .foregroundStyle(.runeSecondary)
                                    .lineLimit(2)
                                    .help(contextDetailText(context))
                            }
                        }
                    }
                    .frame(maxWidth: .infinity, alignment: .leading)
                }
            }
        }
    }

    @ViewBuilder
    private var reviewIssuesSection: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            Text(language.text(.kubeConfigImportIssuesHeading, count: review.issues.count))
                .runeText(.microEmphasis)
                .foregroundStyle(.runeSecondary)

            if review.issues.isEmpty {
                Label(language.text(.kubeConfigImportNoIssues), systemImage: "checkmark.circle.fill")
                    .runeText(.micro)
                    .foregroundStyle(RuneSemanticColorRole.success.color(in: runeThemePalette))
            } else {
                reviewDetailViewport(maxHeight: 120) {
                    VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                        ForEach(Array(review.issues.enumerated()), id: \.offset) { _, issue in
                            Label(issue.localizedMessage(language), systemImage: issueIcon(issue))
                                .runeText(.micro)
                                .foregroundStyle(issueColor(issue))
                                .lineLimit(3)
                        }
                    }
                    .frame(maxWidth: .infinity, alignment: .leading)
                }
            }
        }
    }

    @ViewBuilder
    private var reviewRedactedPreviewSection: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            Text(language.text(.kubeConfigImportRedactedKubeconfig))
                .runeText(.microEmphasis)
                .foregroundStyle(.runeSecondary)

            reviewDetailViewport(maxHeight: 180) {
                Text(review.redactedPreview.isEmpty ? language.text(.kubeConfigImportNoRedactedPreview) : review.redactedPreview)
                    .font(.system(.caption2, design: .monospaced))
                    .foregroundStyle(.runeSecondary)
                    .textSelection(.enabled)
                    .frame(maxWidth: .infinity, alignment: .leading)
            }
        }
    }

    @ViewBuilder
    private func reviewDetailViewport<Content: View>(
        maxHeight: CGFloat,
        @ViewBuilder content: () -> Content
    ) -> some View {
        if isConfirmationPending {
            content()
        } else {
            ScrollView(.vertical) {
                content()
            }
            .frame(maxHeight: maxHeight)
        }
    }

    private func contextDetailText(_ context: KubeConfigImportContextPreview) -> String {
        [
            context.providerHint,
            context.authType,
            context.namespace.map { language.text(.kubeConfigImportContextNamespace, ["namespace": $0]) },
            context.serverHost
        ]
        .compactMap { $0 }
        .joined(separator: " • ")
    }

    private func duplicateHandlingChoiceIcon(_ choice: KubeConfigDuplicateHandlingChoice) -> String {
        switch choice {
        case .updateExisting: return "arrow.triangle.2.circlepath"
        case .importAsCopy: return "doc.on.doc"
        case .skipDuplicate: return "minus.circle"
        }
    }

    private func issueIcon(_ issue: KubeConfigImportIssue) -> String {
        if isConfirmationPending, canConfirm, issue.id.contains("duplicate") {
            return "checkmark.circle.fill"
        }
        return issue.severity == .error ? "xmark.octagon.fill" : "exclamationmark.triangle.fill"
    }

    private func issueColor(_ issue: KubeConfigImportIssue) -> Color {
        if isConfirmationPending, canConfirm, issue.id.contains("duplicate") {
            return RuneSemanticColorRole.success.color(in: runeThemePalette)
        }
        return issue.severity == .error
            ? RuneSemanticColorRole.danger.color(in: runeThemePalette)
            : RuneSemanticColorRole.warning.color(in: runeThemePalette)
    }

    private func updateMetadata(
        for context: KubeConfigImportContextPreview,
        metadata: ContextDisplayMetadata,
        alias: String? = nil,
        colorKey: String? = nil,
        iconName: String? = nil,
        tags: [String]? = nil,
        group: String? = nil
    ) {
        onUpdateMetadata(
            context.name,
            ContextDisplayMetadata(
                alias: alias ?? metadata.alias,
                colorKey: colorKey ?? metadata.colorKey,
                iconName: iconName ?? metadata.iconName,
                tags: tags ?? metadata.tags,
                group: group ?? metadata.group
            )
        )
    }
}

enum KubeConfigImportMetadataDraft {
    static func canonicalText(_ value: String) -> String {
        ContextDisplayMetadata(alias: value).alias ?? ""
    }

    static func tags(from value: String) -> [String] {
        value.components(separatedBy: ",")
    }

    static func canonicalTagsText(_ value: String) -> String {
        ContextDisplayMetadata(tags: tags(from: value))
            .tags
            .joined(separator: ", ")
    }
}

struct KubeConfigImportMetadataDraftField: View {
    private let title: String
    private let value: String
    private let canonicalize: (String) -> String
    private let onChange: (String) -> Void
    @State private var draftText: String
    @FocusState private var isFocused: Bool

    init(
        _ title: String,
        value: String,
        canonicalize: @escaping (String) -> String,
        onChange: @escaping (String) -> Void
    ) {
        self.title = title
        self.value = value
        self.canonicalize = canonicalize
        self.onChange = onChange
        _draftText = State(initialValue: value)
    }

    var body: some View {
        TextField(
            title,
            text: Binding(
                get: { draftText },
                set: { newValue in
                    draftText = newValue
                    onChange(newValue)
                }
            )
        )
        .runeTextInputCursor()
        .focused($isFocused)
        .onSubmit(commitDraft)
        .onChange(of: isFocused) { wasFocused, isFocused in
            guard wasFocused, !isFocused else { return }
            commitDraft()
        }
        .onChange(of: value) { _, newValue in
            guard !isFocused, draftText != newValue else { return }
            draftText = newValue
        }
    }

    private func commitDraft() {
        let canonicalValue = canonicalize(draftText)
        if draftText != canonicalValue {
            draftText = canonicalValue
        }
        if value != canonicalValue {
            onChange(canonicalValue)
        }
    }
}

private enum KubeConfigImportReviewLayoutCoordinateSpace {
    static let name = "KubeConfigImportReviewLayoutCoordinateSpace"
}

private struct KubeConfigImportReviewLayoutFramePreferenceKey: PreferenceKey {
    static let defaultValue: [KubeConfigImportReviewLayoutRegion: CGRect] = [:]

    static func reduce(
        value: inout [KubeConfigImportReviewLayoutRegion: CGRect],
        nextValue: () -> [KubeConfigImportReviewLayoutRegion: CGRect]
    ) {
        value.merge(nextValue(), uniquingKeysWith: { _, new in new })
    }
}

private extension View {
    @ViewBuilder
    func kubeConfigImportReviewLayoutProbe(
        _ region: KubeConfigImportReviewLayoutRegion,
        enabled: Bool
    ) -> some View {
        if enabled {
            overlay {
                GeometryReader { proxy in
                    Color.clear.preference(
                        key: KubeConfigImportReviewLayoutFramePreferenceKey.self,
                        value: [
                            region: proxy.frame(in: .named(KubeConfigImportReviewLayoutCoordinateSpace.name))
                        ]
                    )
                }
                .allowsHitTesting(false)
                .accessibilityHidden(true)
            }
        } else {
            self
        }
    }

    @ViewBuilder
    func kubeConfigImportReviewLayoutReporting(
        _ onChange: ((KubeConfigImportReviewLayoutSnapshot) -> Void)?
    ) -> some View {
        if let onChange {
            coordinateSpace(name: KubeConfigImportReviewLayoutCoordinateSpace.name)
                .onPreferenceChange(KubeConfigImportReviewLayoutFramePreferenceKey.self) { frames in
                    onChange(KubeConfigImportReviewLayoutSnapshot(frames: frames))
                }
        } else {
            self
        }
    }
}
