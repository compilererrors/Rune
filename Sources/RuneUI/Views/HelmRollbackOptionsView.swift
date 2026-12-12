import SwiftUI

struct HelmRollbackOptionsView: View {
    @Binding var wait: Bool
    @Binding var timeout: String
    @Binding var cleanupOnFail: Bool
    @Environment(\.runeLanguage) private var language

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            Text(language.text(.rollbackOptions))
                .runeInterfaceFont(relativeSize: -1, weight: .semibold)
                .foregroundStyle(.runeSecondary)
            RuneAdaptiveFormRow {
                Toggle(language.text(.rollbackWait), isOn: $wait)
                    .toggleStyle(.checkbox)
                Toggle(language.text(.rollbackCleanupOnFail), isOn: $cleanupOnFail)
                    .toggleStyle(.checkbox)
                HStack(spacing: RuneUILayoutMetrics.dialogControlSpacing) {
                    Text(language.text(.rollbackTimeout))
                        .foregroundStyle(.runeSecondary)
                    TextField("5m", text: $timeout)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .runeTextInputCursor()
                        .frame(width: 86)
                        .accessibilityLabel(language.text(.rollbackTimeoutAccessibility))
                        .help(language.text(.rollbackTimeoutHelp))
                }
            }
            .runeInterfaceFont(relativeSize: -1)
        }
    }
}
