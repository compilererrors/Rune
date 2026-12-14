import SwiftUI
import RuneCore

/// A search field's options as one menu at its leading edge: the magnifier
/// with a small chevron, as in Finder, Mail and Xcode's find bar. Every option
/// is a labelled menu item, so the field holds no unexplained glyphs. While
/// any option differs from its default the magnifier sits on an accent tint,
/// the same "on" look as the other compact controls.
struct RuneFieldOptionsMenu<Content: View>: View {
    let title: String
    var isActive = false
    @ViewBuilder let content: Content
    @Environment(\.runeThemePalette) private var palette
    @Environment(\.runeLanguage) private var language

    var body: some View {
        Menu {
            content
                .buttonStyle(.automatic)
                .toggleStyle(.automatic)
        } label: {
            HStack(spacing: RuneSpacing.hairline) {
                Image(systemName: "magnifyingglass")
                RuneMenuChevron()
            }
            .foregroundStyle(isActive ? (palette?.accent ?? Color.accentColor) : (palette?.secondaryText ?? Color.secondary))
            .padding(.horizontal, RuneSpacing.tight)
            .contentShape(Rectangle())
        }
        .menuStyle(.button)
        .buttonStyle(.plain)
        .menuIndicator(.hidden)
        .fixedSize()
        .frame(minWidth: RuneUILayoutMetrics.iconButtonSize, minHeight: RuneUILayoutMetrics.iconButtonSize)
        .background(
            RoundedRectangle(cornerRadius: RuneRadius.chip, style: .continuous)
                .fill((palette?.accent ?? Color.accentColor).opacity(isActive ? 0.16 : 0))
        )
        .help(title)
        .accessibilityLabel(title)
        .accessibilityValue(language.text(isActive ? .logsToggleOn : .logsToggleOff))
    }
}

/// Bigger, smaller and default text for the monospaced views (the terminal,
/// logs, YAML and Describe), as a submenu of a surface's "…" menu. ⌘+, ⌘−
/// and ⌘0 do the same from the keyboard. Every monospaced view shares the
/// size.
struct RuneTextSizeMenu: View {
    @RuneSetting(RuneSettingsKeys.terminalFontSize) private var size = RuneSettingsKeys.terminalFontSizeDefault
    @Environment(\.runeLanguage) private var language

    var body: some View {
        Menu {
            Button(language.text(.textSizeBiggerHelp)) { TerminalKeyCommand.stepSharedTextSize(.biggerText) }
                .disabled(!Self.canStep(.biggerText, from: size))
            Button(language.text(.textSizeSmallerHelp)) { TerminalKeyCommand.stepSharedTextSize(.smallerText) }
                .disabled(!Self.canStep(.smallerText, from: size))
            Button(language.text(.textSizeDefaultHelp)) { TerminalKeyCommand.stepSharedTextSize(.defaultTextSize) }
                .disabled(!Self.canStep(.defaultTextSize, from: size))
        } label: {
            Label(language.text(.textSize), systemImage: "textformat.size")
        }
        .accessibilityIdentifier("text-size-menu")
    }

    static func canStep(_ command: TerminalKeyCommand, from size: Double) -> Bool {
        TerminalKeyCommand.textSize(after: command, from: size) != RuneSettingsKeys.clampedTerminalFontSize(size)
    }
}
