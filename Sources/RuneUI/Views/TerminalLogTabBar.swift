import SwiftUI
import RuneCore

struct TerminalLogTabPresentation: Identifiable, Hashable, Sendable {
    let id: String
    let podID: String
    let title: String
    let subtitle: String?
    let isFavorite: Bool
    let accessibilityLabel: String
    let helpText: String
}

struct TerminalLogTabBar: View {
    let tabs: [TerminalLogTabPresentation]
    let activeTabID: String?
    let canAddTab: Bool
    let onSelectTab: (String) -> Void
    let onCloseTab: (String) -> Void
    let onToggleFavoriteTab: (String) -> Void
    let onAddTab: () -> Void
    var onMoveTab: ((String, String) -> Void)? = nil
    @RuneSetting(RuneSettingsKeys.tabPinSymbol) private var pinSymbolRaw = RuneTabPinSymbol.pin.rawValue
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    private var pinSymbol: RuneTabPinSymbol {
        RuneTabPinSymbol(rawValue: pinSymbolRaw) ?? .pin
    }

    var body: some View {
        TerminalTabStrip(
            canAddTab: canAddTab,
            addHelp: language.text(.terminalLogsAddTabHelp),
            addAccessibilityLabel: language.text(.terminalLogsNewLogTab),
            onAddTab: onAddTab
        ) {
            if tabs.isEmpty {
                emptyTab
            } else {
                ForEach(Array(tabs.enumerated()), id: \.element.id) { index, tab in
                    tabButton(tab, number: index + 1)
                }
            }
        }
    }

    private var emptyTab: some View {
        Button(action: onAddTab) {
            TerminalPlaceholderTabLabel(
                primaryTitle: language.text(.terminalLogsNewLogs),
                secondaryTitle: language.text(.terminalReady)
            )
        }
        .buttonStyle(.plain)
        .disabled(!canAddTab)
        .terminalTabChrome(isActive: true)
        .help(language.text(.terminalLogsOpenTabHelp))
    }

    private func tabButton(_ tab: TerminalLogTabPresentation, number: Int) -> some View {
        Button {
            onSelectTab(tab.id)
        } label: {
            TerminalTabTitle(primaryTitle: tab.title, secondaryTitle: tab.subtitle)
        }
        .buttonStyle(.plain)
        .help(tab.helpText)
        .accessibilityLabel(tab.accessibilityLabel)
        .accessibilityAddTraits(tab.id == activeTabID ? [.isSelected, .isButton] : .isButton)
        .overlay {
            HStack(spacing: 0) {
                // Close at the leading edge, pin at the trailing edge, both
                // on hover; a pinned tab keeps its mark and sits first.
                TerminalTabAccessoryButton(accessibilityLabel: language.text(.terminalLogsCloseTabFor, ["title": tab.title]), systemImage: "xmark") {
                    onCloseTab(tab.id)
                }
                .terminalTabRevealOnHover()
                Spacer(minLength: 0)
                TerminalTabAccessoryButton(
                    accessibilityLabel: language.text(tab.isFavorite ? .terminalUnpinTab : .terminalPinTab),
                    systemImage: pinSymbol.systemImage(isPinned: tab.isFavorite),
                    tint: tab.isFavorite && pinSymbol == .star ? .yellow : nil,
                    isSelected: tab.isFavorite
                ) {
                    onToggleFavoriteTab(tab.id)
                }
                .terminalTabRevealOnHover(alwaysVisible: tab.isFavorite)
            }
            .padding(.horizontal, RuneSpacing.hairline)
        }
        .terminalTabChrome(isActive: tab.id == activeTabID)
        .terminalTabReorderable(scope: "logs", id: tab.id, onMove: onMoveTab)
        .contextMenu {
            Button(language.text(tab.isFavorite ? .terminalUnpinTab : .terminalPinTab)) { onToggleFavoriteTab(tab.id) }
            Button(language.text(.terminalCloseTab)) { onCloseTab(tab.id) }
        }
        .accessibilityElement(children: .contain)
    }
}
