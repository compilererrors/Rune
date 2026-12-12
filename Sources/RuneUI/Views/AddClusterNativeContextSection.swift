import SwiftUI

struct AddClusterNativeContextSection: View {
    let options: [AddClusterNativeContextOption]
    @Binding var selectedBindingID: String?
    let connectedBindingIDs: Set<String>
    let isCheckingProfiles: Bool
    let analysisMessage: String?
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    private var selectedOption: AddClusterNativeContextOption? {
        guard let selectedBindingID else { return nil }
        return options.first { $0.id == selectedBindingID }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            Text(language.text(.addClusterImportedContext))
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)

            if options.isEmpty {
                Label {
                    Text(
                        isCheckingProfiles
                            ? language.text(.addClusterCheckingImportedContexts)
                            : analysisMessage
                                ?? language.text(.addClusterImportKubeconfigToAdd)
                    )
                } icon: {
                    if isCheckingProfiles {
                        ProgressView()
                            .controlSize(.small)
                    } else {
                        Image(systemName: "doc.badge.plus")
                    }
                }
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                // Plain text inside the section's own box: no box in a box.
                .frame(maxWidth: .infinity, alignment: .leading)
            } else {
                Picker(language.text(.addClusterNativeAuthContext), selection: $selectedBindingID) {
                    if selectedBindingID == nil {
                        Text(language.text(.addClusterChooseCompatibleContext))
                            .tag(String?.none)
                    }
                    ForEach(options) { option in
                        Text(option.contextName)
                            .tag(Optional(option.id))
                    }
                }
                .pickerStyle(.menu)
                .controlSize(.regular)
                .accessibilityLabel(language.text(.addClusterNativeAuthContext))

                HStack(spacing: RuneSpacing.tight) {
                    if isCheckingProfiles {
                        ProgressView()
                            .controlSize(.small)
                        Text(language.text(.addClusterCheckingCredentialProfile))
                    } else if let selectedOption {
                        let isConnected = connectedBindingIDs.contains(selectedOption.id)
                        Image(systemName: isConnected ? "checkmark.circle.fill" : "circle.dashed")
                            .foregroundStyle(
                                isConnected
                                    ? RuneSemanticColorRole.success.color(in: runeThemePalette)
                                    : Color.secondary
                            )
                        Text(language.text(isConnected ? .addClusterCredentialsConnected : .addClusterCredentialsNotConnected))
                    } else {
                        Image(systemName: "arrow.up.and.down")
                        Text(language.text(.addClusterChooseImportedContextToConnect))
                    }
                }
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .accessibilityElement(children: .combine)
                .accessibilityLabel(profileAccessibilityLabel)
            }
        }
        .padding(RuneSpacing.inset)
        .background(RuneSurfaceBackground(kind: .inset))
        .overlay {
            RoundedRectangle(cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius, style: .continuous)
                .strokeBorder(Color(nsColor: .separatorColor).opacity(0.16), lineWidth: 1)
        }
    }

    private var profileAccessibilityLabel: String {
        guard !isCheckingProfiles else { return language.text(.addClusterCheckingNativeCredentialProfile) }
        guard let selectedOption else { return language.text(.addClusterChooseCompatibleNativeContext) }
        return language.text(
            connectedBindingIDs.contains(selectedOption.id)
                ? .addClusterNativeCredentialsConnectedFor
                : .addClusterNativeCredentialsNotConnectedFor,
            ["context": selectedOption.contextName]
        )
    }
}
