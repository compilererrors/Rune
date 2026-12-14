import RuneCore
import SwiftUI

struct ResourceListFreshnessBadge: View {
    let freshness: RuneResourceListFreshness
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneHeaderCapsule(
            language.text(.resourceListFreshnessBadge, ["status": statusText]),
            role: .status,
            indicatorColor: ResourceListFreshnessPresentation.color(
                for: freshness.status,
                palette: runeThemePalette
            ),
            helpText: freshness.message,
            accessibilityLabel: language.text(.resourceListFreshnessAccessibility, ["status": statusText])
        )
    }

    private var statusText: String {
        ResourceListFreshnessPresentation.text(for: freshness.status, language: language)
    }
}

enum ResourceListFreshnessPresentation {
    /// Live and idle are quiet; only states that need attention show.
    static func isWorthShowing(_ status: RuneSnapshotFreshnessStatus) -> Bool {
        switch status {
        case .live, .idle: false
        case .refreshing, .reconnecting, .stale, .failed: true
        }
    }

    static func text(for status: RuneSnapshotFreshnessStatus, language: RuneLanguage = .current) -> String {
        switch status {
        case .idle: return language.text(.freshnessNoData)
        case .refreshing: return language.text(.freshnessRefreshing)
        case .reconnecting: return language.text(.freshnessReconnecting)
        case .live: return language.text(.freshnessLive)
        case .stale: return language.text(.freshnessStale)
        case .failed: return language.text(.freshnessFailed)
        }
    }

    static func color(for status: RuneSnapshotFreshnessStatus, palette: RuneThemePalette? = nil) -> Color {
        switch status {
        case .idle: return .secondary
        case .refreshing, .reconnecting: return RuneSemanticColorRole.info.color(in: palette)
        case .live: return RuneSemanticColorRole.success.color(in: palette)
        case .stale: return RuneSemanticColorRole.warning.color(in: palette)
        case .failed: return RuneSemanticColorRole.danger.color(in: palette)
        }
    }
}
