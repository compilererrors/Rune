import SwiftUI

/// Reusable overview metric card. RootView keeps module ordering and navigation;
/// this component owns only the card's visual, loading, focus, and accessibility states.
struct OverviewStatCard: View {
    let title: String
    let count: Int
    let symbol: String
    let tint: Color
    let isLoading: Bool
    let isKeyboardFocused: Bool
    let help: String?
    let showsHoverHelp: Bool
    let onOpen: () -> Void

    @State private var hovering = false
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @Environment(\.runeLanguage) private var language

    init(
        title: String,
        count: Int,
        symbol: String,
        tint: Color,
        isLoading: Bool = false,
        isKeyboardFocused: Bool = false,
        help: String? = nil,
        showsHoverHelp: Bool,
        onOpen: @escaping () -> Void
    ) {
        self.title = title
        self.count = count
        self.symbol = symbol
        self.tint = tint
        self.isLoading = isLoading
        self.isKeyboardFocused = isKeyboardFocused
        self.help = help
        self.showsHoverHelp = showsHoverHelp
        self.onOpen = onOpen
    }

    var body: some View {
        Button(action: onOpen) {
            VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                HStack {
                    Image(systemName: symbol)
                        .foregroundStyle(tint)
                        .frame(height: RuneGlyphSize.track, alignment: .center)
                    Spacer()
                    Image(systemName: "chevron.right")
                        .runeText(.microEmphasis)
                        .foregroundStyle(.runeSecondary)
                        .opacity(hovering || isKeyboardFocused ? 1 : 0.45)
                        .accessibilityHidden(true)
                }

                countContent

                Text(title)
                    .runeText(.micro, weight: .medium)
                    .foregroundStyle(.runeSecondary)
            }
            .padding(RuneSpacing.sm)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background(
                RuneSurfaceKind.panel.fill(theme: resolvedTheme),
                in: RoundedRectangle(
                    cornerRadius: RuneUILayoutMetrics.groupedContentCornerRadius,
                    style: .continuous
                )
            )
            .overlay {
                RoundedRectangle(
                    cornerRadius: RuneUILayoutMetrics.groupedContentCornerRadius,
                    style: .continuous
                )
                .stroke(
                    isKeyboardFocused ? Color.accentColor.opacity(0.8) : hovering ? tint.opacity(0.55) : Color.clear,
                    lineWidth: 1.5
                )
            }
        }
        .buttonStyle(.plain)
        .onHover { hovering = $0 }
        .runeHelp(help ?? openHelpText, enabled: showsHoverHelp)
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(title)
        .accessibilityValue(accessibilityValueText)
        .accessibilityHint(help ?? openHelpText)
        .accessibilityAddTraits(isKeyboardFocused ? .isSelected : [])
    }

    @ViewBuilder
    private var countContent: some View {
        if isLoading && count == 0 {
            ProgressView()
                .controlSize(.small)
                .scaleEffect(0.85)
                .padding(.vertical, RuneSpacing.xxs)
                .accessibilityHidden(true)
        } else {
            HStack(spacing: RuneSpacing.tight) {
                Text("\(count)")
                    .runeText(.title, weight: .bold)
                if isLoading {
                    ProgressView()
                        .controlSize(.small)
                        .scaleEffect(0.75)
                        .accessibilityHidden(true)
                }
            }
        }
    }

    private var openHelpText: String {
        language.text(.overviewCardOpen, ["title": title])
    }

    var accessibilityValueText: String {
        if isLoading && count == 0 {
            return language.text(.contentStateLoading)
        }
        if isLoading {
            return language.text(.overviewCardCountRefreshing, count: count)
        }
        return "\(count)"
    }
}
