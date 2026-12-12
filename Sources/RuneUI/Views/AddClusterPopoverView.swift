import AppKit
import SwiftUI

extension AddClusterProviderIdentifier {
    var accent: Color {
        switch self {
        case .aks: return .blue
        case .eks: return .orange
        case .gke: return .indigo
        case .local: return .green
        }
    }
}

enum AddClusterPopoverStatePresentation {
    static func canImportManualToken(
        contextName: String,
        serverURL: String,
        bearerToken: String
    ) -> Bool {
        hasValue(contextName) && hasValue(serverURL) && hasValue(bearerToken)
    }

    static func discoveryStatusText(
        kubeConfigSourceCount: Int,
        contextCount: Int,
        isLoading: Bool
    ) -> String {
        let language = RuneLanguage.current
        if isLoading {
            return language.text(.addClusterReadingContexts)
        }
        if contextCount > 0 {
            return language.text(
                .addClusterContextsAvailableFromSources,
                count: contextCount,
                ["sources": language.text(.addClusterSourceCount, count: kubeConfigSourceCount)]
            )
        }
        if kubeConfigSourceCount > 0 {
            return language.text(.addClusterKubeconfigSourcesLoaded, count: kubeConfigSourceCount)
        }
        return language.text(.addClusterWatchingForSources)
    }

    private static func hasValue(_ value: String) -> Bool {
        !value.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
    }
}

/// Presentation-only Add Cluster surface. RuneRootView remains responsible for
/// navigation, sheet/popover state, and all kubeconfig side effects.
struct AddClusterPopoverView: View {
    let kubeConfigSourceCount: Int
    let contextCount: Int
    let isLoading: Bool
    let externalCommandsAllowed: Bool

    @Binding var favoriteImportedContexts: Bool
    @Binding var isManualTokenExpanded: Bool
    @Binding var manualContextName: String
    @Binding var manualServerURL: String
    @Binding var manualNamespace: String
    @Binding var manualBearerToken: String

    let onRefresh: () -> Void
    let onImportFile: () -> Void
    let onPasteKubeconfig: () -> Void
    let onImportFolder: () -> Void
    let onUseDefaultKubeconfig: () -> Void
    let onSelectProvider: (AddClusterProviderIdentifier) -> Void
    let onImportManualToken: () -> Void
    @Environment(\.dynamicTypeSize) private var dynamicTypeSize
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    var body: some View {
        ZStack {
            RuneGlassPaneSurface(role: .content)

            ScrollView {
                VStack(alignment: .leading, spacing: RuneSpacing.sm) {
                    header
                    discoveryStatus
                    providerToolsSection
                    standardSection
                    manualTokenSection
                }
                .padding(RuneUILayoutMetrics.addClusterPopoverPadding)
            }
        }
        .frame(width: RuneUILayoutMetrics.addClusterPopoverWidth)
        .frame(maxHeight: RuneUILayoutMetrics.addClusterPopoverMaxHeight)
        .animation(.snappy(duration: 0.18), value: isManualTokenExpanded)
        .clipShape(
            RoundedRectangle(
                cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius,
                style: .continuous
            )
        )
        .overlay {
            RoundedRectangle(
                cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius,
                style: .continuous
            )
            .strokeBorder(Color(nsColor: .separatorColor).opacity(0.24), lineWidth: 1)
        }
        .onAppear(perform: onRefresh)
        .runePointerCursor()
    }

    private var header: some View {
        HStack(spacing: RuneSpacing.xs) {
            Image(systemName: "plus.circle.fill")
                .runeText(.body, weight: .semibold)
                .foregroundStyle(.runeAccent)
                .frame(width: 24, height: 24)
                .background(Circle().fill(Color.accentColor.opacity(0.12)))
            Text(language.text(.addCluster))
                .runeText(.headline)
                .accessibilityAddTraits(.isHeader)
            Spacer(minLength: 0)
        }
    }

    private var standardSection: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            sectionLabel(language.text(.addClusterKubeconfigFiles))

            LazyVGrid(columns: gridColumns, spacing: RuneSpacing.xs) {
                quickAction(
                    title: language.text(.addClusterImportFileTile),
                    subtitle: language.text(.addClusterChooseKubeconfig),
                    symbolName: "doc.badge.plus",
                    action: onImportFile
                )

                quickAction(
                    title: language.text(.menuPasteKubeconfig),
                    subtitle: language.text(.addClusterFromClipboard),
                    symbolName: "doc.on.clipboard",
                    action: onPasteKubeconfig
                )

                quickAction(
                    title: language.text(.addClusterImportFolder),
                    subtitle: language.text(.addClusterDirectYAMLFiles),
                    symbolName: "folder.badge.plus",
                    action: onImportFolder
                )

                quickAction(
                    title: language.text(.addClusterUseDefault),
                    subtitle: "~/.kube/config",
                    symbolName: "folder.badge.gearshape",
                    action: onUseDefaultKubeconfig
                )
            }

            Toggle(language.text(.addClusterFavoriteImportedContexts), isOn: $favoriteImportedContexts)
                .toggleStyle(.checkbox)
                .controlSize(.small)
        }
    }

    private var providerToolsSection: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            sectionLabel(language.text(.addClusterCloudAndLocalSection))

            LazyVGrid(columns: gridColumns, spacing: RuneSpacing.xs) {
                ForEach(AddClusterProviderIdentifier.allCases) { provider in
                    providerTile(provider)
                }
            }
        }
    }

    private var manualTokenSection: some View {
        RuneDisclosureSection(
            language.text(.addClusterManualTokenServer),
            isExpanded: $isManualTokenExpanded
        ) {
            VStack(alignment: .leading, spacing: RuneSpacing.inset) {
                AddClusterProviderCredentialField(
                    title: language.text(.addClusterFieldContextName),
                    isRequired: true,
                    accessibilityIdentifier: "rune.add-cluster.manual-field.context-name"
                ) {
                    TextField(language.text(.addClusterContextNamePlaceholder), text: $manualContextName)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .runeTextInputCursor()
                }
                AddClusterProviderCredentialField(
                    title: language.text(.addClusterFieldServerURL),
                    isRequired: true,
                    accessibilityIdentifier: "rune.add-cluster.manual-field.server-url"
                ) {
                    TextField("https://cluster.example.invalid", text: $manualServerURL)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .runeTextInputCursor()
                }
                AddClusterProviderCredentialField(
                    title: language.text(.addClusterFieldNamespace),
                    isRequired: false,
                    accessibilityIdentifier: "rune.add-cluster.manual-field.namespace"
                ) {
                    TextField(language.text(.addClusterOptionalNamespacePlaceholder), text: $manualNamespace)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .runeTextInputCursor()
                }
                AddClusterProviderCredentialField(
                    title: language.text(.addClusterFieldBearerToken),
                    isRequired: true,
                    accessibilityIdentifier: "rune.add-cluster.manual-field.bearer-token"
                ) {
                    SecureField(language.text(.addClusterRequiredTokenPlaceholder), text: $manualBearerToken)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .accessibilityLabel(language.text(.addClusterFieldBearerToken))
                        .accessibilityHint(language.text(.addClusterRequiredFieldHint))
                        .accessibilityIdentifier("rune.add-cluster.manual-field.bearer-token")
                        .runeTextInputCursor()
                }

                Button(action: onImportManualToken) {
                    Label(language.text(.addClusterAddManualTokenCluster), systemImage: "key")
                }
                .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
                .controlSize(.regular)
                .disabled(!canImportManualToken)
            }
            .padding(.top, RuneSpacing.xs)
        } label: {
            Label(language.text(.addClusterManualTokenServer), systemImage: "key")
                .runeText(.microEmphasis)
                .foregroundStyle(.runeSecondary)
        }
        .padding(RuneSpacing.inset)
        .background(RuneSurfaceBackground(kind: .inset))
    }

    private var gridColumns: [GridItem] {
        if dynamicTypeSize.isAccessibilitySize {
            return [GridItem(.flexible(), spacing: RuneSpacing.xs)]
        }
        return [GridItem(.adaptive(minimum: 170), spacing: RuneSpacing.xs)]
    }

    private func sectionLabel(_ text: String) -> some View {
        Text(text)
            .runeText(.microEmphasis)
            .foregroundStyle(.runeSecondary)
    }

    private var canImportManualToken: Bool {
        AddClusterPopoverStatePresentation.canImportManualToken(
            contextName: manualContextName,
            serverURL: manualServerURL,
            bearerToken: manualBearerToken
        )
    }

    private var discoveryStatus: some View {
        HStack(spacing: RuneSpacing.xs) {
            if isLoading {
                ProgressView()
                    .controlSize(.small)
            } else {
                Image(systemName: hasDiscoveredConfiguration ? "checkmark.circle.fill" : "dot.radiowaves.left.and.right")
                    .foregroundStyle(
                        hasDiscoveredConfiguration
                            ? RuneSemanticColorRole.success.color(in: runeThemePalette)
                            : (runeThemePalette?.accent ?? Color.accentColor)
                    )
            }

            Text(discoveryStatusText)
                .runeText(.micro, weight: .medium)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .help(discoveryStatusText)

            Spacer(minLength: 0)

            RuneIconButton(
                language.text(.addClusterRefreshDetectedContexts),
                systemImage: "arrow.clockwise",
                action: onRefresh
            )
        }
        .padding(.horizontal, RuneSpacing.inset)
        .padding(.vertical, RuneSpacing.tight)
        .background(RuneSurfaceBackground(kind: .inset))
        .overlay {
            RoundedRectangle(
                cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius,
                style: .continuous
            )
            .strokeBorder(Color(nsColor: .separatorColor).opacity(0.14), lineWidth: 1)
        }
    }

    private var hasDiscoveredConfiguration: Bool {
        contextCount > 0 || kubeConfigSourceCount > 0
    }

    private var discoveryStatusText: String {
        AddClusterPopoverStatePresentation.discoveryStatusText(
            kubeConfigSourceCount: kubeConfigSourceCount,
            contextCount: contextCount,
            isLoading: isLoading
        )
    }

    private func quickAction(
        title: String,
        subtitle: String,
        symbolName: String,
        action: @escaping () -> Void
    ) -> some View {
        Button(action: action) {
            actionContent(
                title: title,
                subtitle: subtitle,
                symbolName: symbolName
            )
        }
        .buttonStyle(.plain)
        .help(language.text(.addClusterTileHelp, ["title": title, "subtitle": subtitle]))
    }

    private func actionContent(
        title: String,
        subtitle: String,
        symbolName: String
    ) -> some View {
        HStack(spacing: RuneSpacing.inset) {
            Image(systemName: symbolName)
                .runeText(.body, weight: .semibold)
                .frame(width: 24, height: 24)
                .foregroundStyle(.runeAccent)
                .background(Circle().fill(Color.accentColor.opacity(0.11)))
            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                Text(title)
                    .runeText(.microEmphasis)
                Text(subtitle)
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .lineLimit(1)
            }
            Spacer(minLength: 0)
        }
        .padding(RuneSpacing.inset)
        .frame(
            maxWidth: .infinity,
            minHeight: RuneUILayoutMetrics.addClusterActionCardMinHeight,
            alignment: .leading
        )
        .background(RuneSurfaceBackground(kind: .inset))
        .overlay {
            RoundedRectangle(
                cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius,
                style: .continuous
            )
            .strokeBorder(Color(nsColor: .separatorColor).opacity(0.14), lineWidth: 1)
        }
    }

    private func providerTile(_ provider: AddClusterProviderIdentifier) -> some View {
        let presentation = AddClusterProviderPresentation.resolve(
            provider: provider,
            mode: provider == .local
                ? AddClusterProviderExecutionMode(externalCommandsAllowed: externalCommandsAllowed)
                : .externalCLI
        )
        let accent = provider.accent

        return Button {
            onSelectProvider(provider)
        } label: {
            HStack(alignment: .center, spacing: RuneSpacing.xs) {
                Image(systemName: provider.symbolName)
                    .runeText(.body, weight: .semibold)
                    .foregroundStyle(accent)
                    .frame(width: 22, height: 22)
                    .background(Circle().fill(accent.opacity(0.12)))

                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    Text(provider.shortTitle)
                        .runeText(.microEmphasis)
                    Text(presentation.compactSubtitle)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(1)
                }

                Spacer(minLength: 0)

                Image(systemName: "chevron.right")
                    .runeText(.micro, weight: .bold)
                    .foregroundStyle(.runeTertiary)
            }
            .padding(RuneSpacing.inset)
            .frame(
                maxWidth: .infinity,
                minHeight: RuneUILayoutMetrics.addClusterActionCardMinHeight,
                alignment: .leading
            )
            .background {
                ZStack {
                    RuneSurfaceBackground(kind: .inset)
                    RoundedRectangle(
                        cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius,
                        style: .continuous
                    )
                    .fill(accent.opacity(0.045))
                }
            }
            .overlay {
                RoundedRectangle(
                    cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius,
                    style: .continuous
                )
                .strokeBorder(accent.opacity(0.20), lineWidth: 1)
            }
        }
        .buttonStyle(.plain)
        .help(language.text(.addClusterTileHelp, ["title": provider.title, "subtitle": presentation.compactSubtitle]))
    }

}
