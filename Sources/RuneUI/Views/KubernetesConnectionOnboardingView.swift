import SwiftUI

/// The single first-run connection surface. The sidebar keeps its compact Add Cluster
/// affordance, while this view owns the explanatory copy and primary import action.
struct KubernetesConnectionOnboardingView: View {
    @Binding var favoriteImportedContexts: Bool

    let onImportFile: () -> Void
    let onPaste: () -> Void
    let onImportFolder: () -> Void
    let onUseDefault: () -> Void
    let onShowMoreOptions: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            HStack(alignment: .top, spacing: RuneSpacing.sm) {
                Image(systemName: "point.3.connected.trianglepath.dotted")
                    .font(.system(size: RuneGlyphSize.onboarding, weight: .semibold))
                    .foregroundStyle(.runeAccent)
                    .frame(width: 36, height: 36)
                    .background(Circle().fill(Color.accentColor.opacity(0.13)))
                    .accessibilityHidden(true)

                VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                    Text(language.text(.onboardingConnectKubernetes))
                        .runeText(.title, weight: .bold)
                        .accessibilityAddTraits(.isHeader)
                    Text(language.text(.onboardingIntro))
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }

            Toggle(language.text(.addClusterFavoriteImportedContexts), isOn: $favoriteImportedContexts)
                .toggleStyle(.checkbox)
                .controlSize(.small)
                .runeText(.micro)

            ViewThatFits(in: .horizontal) {
                HStack(spacing: RuneSpacing.inset) {
                    importButton
                    connectionMethodsMenu
                    Spacer(minLength: 0)
                }

                VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                    importButton
                        .frame(maxWidth: .infinity, alignment: .leading)
                    connectionMethodsMenu
                }
            }
        }
        .runePanelCard(padding: 18)
        .frame(maxWidth: 680, alignment: .leading)
        .accessibilityElement(children: .contain)
        .accessibilityIdentifier("rune.onboarding.connect-kubernetes")
    }

    private var importButton: some View {
        Button(action: onImportFile) {
            Label(language.text(.onboardingImportKubeconfig), systemImage: "doc.badge.plus")
                .runeMinimumInteractiveTarget()
        }
        .accessibilityIdentifier("rune.onboarding.import-kubeconfig")
        .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
        .keyboardShortcut(.defaultAction)
        .help(language.text(.onboardingImportKubeconfigHelp))
    }

    private var connectionMethodsMenu: some View {
        RuneToolbarMenu {
            Button(action: onPaste) {
                Label(language.text(.menuPasteKubeconfig), systemImage: "doc.on.clipboard")
            }
            .accessibilityIdentifier("rune.onboarding.paste-kubeconfig")
            Button(action: onImportFolder) {
                Label(language.text(.onboardingImportFolder), systemImage: "folder.badge.plus")
            }
            Button(action: onUseDefault) {
                Label(language.text(.onboardingUseDefaultKubeconfig), systemImage: "folder.badge.gearshape")
            }
            Divider()
            Button(action: onShowMoreOptions) {
                Label(language.text(.onboardingProviderOrManualSetup), systemImage: "ellipsis.circle")
            }
        } label: {
            Label(language.text(.onboardingOtherConnectionMethods), systemImage: "ellipsis.circle")
                .runeMinimumInteractiveTarget()
        }
        .accessibilityIdentifier("rune.onboarding.connection-methods")
        .help(language.text(.onboardingOtherConnectionMethodsHelp))
    }
}
