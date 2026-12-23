import SwiftUI
import RuneCore

enum OverviewInsightPanelID: String, Hashable {
    case unhealthy
    case gitOps
    case incidents
    case dependencies
}

struct OverviewClusterSignalsPanelView: View {
    var freshness: RuneSnapshotFreshnessStatus = .live
    let unhealthy: [OverviewSignalItem]
    let gitOpsRollups: [OverviewGitOpsRollupItem]
    let incidents: [OverviewSignalItem]
    let dependencies: [OverviewDependencyItem]
    @Binding var expandedPanels: Set<OverviewInsightPanelID>
    let onOpenSignal: (OverviewSignalItem) -> Void
    let onOpenGitOpsRollup: (OverviewGitOpsRollupItem) -> Void
    let onOpenDependency: (OverviewDependencyItem) -> Void
    @RuneSetting(RuneSettingsKeys.showHoverTooltips) private var showHoverTooltips = true
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    private var activeCount: Int {
        // GitOps resources may already appear among the individual signals.
        if !unhealthy.isEmpty { return unhealthy.count }
        return gitOpsRollups.contains { $0.controller == .unhealthy } ? 1 : 0
    }

    private var snapshotNote: String? {
        switch freshness {
        case .live: return nil
        case .idle: return language.text(.freshnessNoData)
        case .refreshing: return language.text(.freshnessRefreshing)
        case .reconnecting: return language.text(.freshnessReconnecting)
        case .stale: return language.text(.freshnessStale)
        case .failed: return language.text(.freshnessFailed)
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            RuneSectionHeader(
                language.text(.clusterSignals),
                systemImage: snapshotNote != nil ? "clock" : activeCount == 0 ? "checkmark.seal" : "exclamationmark.triangle",
                tint: activeCount == 0
                    ? Color.secondary
                    : RuneSemanticColorRole.warning.color(in: runeThemePalette)
            ) {
                RuneHeaderCapsule(
                    snapshotNote ?? (activeCount == 0
                        ? language.text(.clusterSignalsClear)
                        : language.text(.clusterSignalsItemCount, count: activeCount)),
                    role: .value
                )
            }
            .runeHelp(overviewClusterSignalsHelp, enabled: showHoverTooltips)

            VStack(spacing: 0) {
                signalSection(
                    id: .unhealthy,
                    title: language.text(.clusterSignalsUnhealthy),
                    symbol: "exclamationmark.octagon",
                    emptyText: language.text(.clusterSignalsUnhealthyEmpty),
                    items: unhealthy
                )

                panelDivider

                gitOpsSection(id: .gitOps, items: gitOpsRollups)

                panelDivider

                signalSection(
                    id: .incidents,
                    title: language.text(.clusterSignalsIncidentTimeline),
                    symbol: "clock.arrow.circlepath",
                    emptyText: language.text(.clusterSignalsIncidentTimelineEmpty),
                    items: incidents
                )

                panelDivider

                dependencySection(id: .dependencies, items: dependencies)
            }
        }
        .frame(maxWidth: .infinity, alignment: .topLeading)
        .runePanelCard(padding: 12)
    }

    private var panelDivider: some View {
        Divider()
            .overlay(Color.white.opacity(0.04))
            .padding(.leading, RuneSpacing.xl)
    }

    private func signalSection(
        id: OverviewInsightPanelID,
        title: String,
        symbol: String,
        emptyText: String,
        items: [OverviewSignalItem]
    ) -> some View {
        let isExpanded = expandedPanels.contains(id)
        let severity = items.first?.severity ?? .info
        let summary: String
        if id == .incidents, let latest = items.first {
            summary = latest.badge == language.text(.history)
                ? language.text(.history)
                : language.text(.history) + " · " + latest.badge
        } else if items.isEmpty, let snapshotNote {
            summary = snapshotNote
        } else {
            summary = items.first.map { $0.title + " - " + $0.detail } ?? emptyText
        }

        return VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            disclosureHeader(
                id: id,
                title: title,
                symbol: symbol,
                badge: items.isEmpty ? (snapshotNote ?? language.text(.clusterSignalsClean)) : "\(items.count)",
                summary: summary,
                severity: severity,
                isExpanded: isExpanded,
                help: overviewInsightHelp(for: id)
            )

            if isExpanded {
                if items.isEmpty {
                    emptyTextView(snapshotNote ?? emptyText)
                } else {
                    VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                        ForEach(items) { item in
                            signalRow(item) {
                                onOpenSignal(item)
                            }
                            .runeHelp(overviewSignalRowHelp(item), enabled: showHoverTooltips)
                        }
                    }
                    .padding(.leading, RuneSpacing.xl)
                }
            }
        }
        .padding(.vertical, RuneSpacing.xs)
    }

    private func gitOpsSection(
        id: OverviewInsightPanelID,
        items: [OverviewGitOpsRollupItem]
    ) -> some View {
        let isExpanded = expandedPanels.contains(id)
        let summary = items.first?.detail ?? language.text(.clusterSignalsGitOpsEmpty)
        let severity = items.first?.severity ?? .info

        return VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            disclosureHeader(
                id: id,
                title: language.text(.clusterSignalsGitOps),
                symbol: "arrow.triangle.2.circlepath",
                badge: items.isEmpty ? language.text(.overviewBadgeNone) : "\(items.count)",
                summary: summary,
                severity: severity,
                isExpanded: isExpanded,
                help: overviewInsightHelp(for: id)
            )

            if isExpanded {
                if items.isEmpty {
                    emptyTextView(language.text(.clusterSignalsGitOpsEmpty))
                } else {
                    VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                        ForEach(items) { item in
                            gitOpsRow(item) {
                                onOpenGitOpsRollup(item)
                            }
                            .runeHelp(overviewGitOpsRowHelp(item), enabled: showHoverTooltips)
                        }
                    }
                    .padding(.leading, RuneSpacing.xl)
                }
            }
        }
        .padding(.vertical, RuneSpacing.xs)
    }

    private func dependencySection(
        id: OverviewInsightPanelID,
        items: [OverviewDependencyItem]
    ) -> some View {
        let isExpanded = expandedPanels.contains(id)
        let summary = items.first.map {
            language.text(.clusterSignalsDependencySummary, ["source": $0.source, "target": $0.target])
        } ?? language.text(.clusterSignalsDependencyEmpty)

        return VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            disclosureHeader(
                id: id,
                title: language.text(.clusterSignalsDependencyMap),
                symbol: "point.3.connected.trianglepath.dotted",
                badge: items.isEmpty ? language.text(.overviewBadgeNone) : "\(items.count)",
                summary: summary,
                severity: .info,
                isExpanded: isExpanded,
                help: overviewInsightHelp(for: id)
            )

            if isExpanded {
                if items.isEmpty {
                    emptyTextView(language.text(.clusterSignalsDependencyEmpty))
                } else {
                    VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                        ForEach(items) { item in
                            dependencyRow(item) {
                                onOpenDependency(item)
                            }
                            .runeHelp(overviewDependencyRowHelp(item), enabled: showHoverTooltips)
                        }
                    }
                    .padding(.leading, RuneSpacing.xl)
                }
            }
        }
        .padding(.vertical, RuneSpacing.xs)
    }

    private func disclosureHeader(
        id: OverviewInsightPanelID,
        title: String,
        symbol: String,
        badge: String,
        summary: String,
        severity: OverviewSignalSeverity,
        isExpanded: Bool,
        help: String
    ) -> some View {
        RuneDisclosureRow(
            language.text(
                .clusterSignalsSectionAccessibility,
                ["title": title, "severity": severityText(severity), "badge": badge, "summary": summary]
            ),
            isExpanded: isExpanded,
            action: {
                if isExpanded {
                    expandedPanels.remove(id)
                } else {
                    expandedPanels.insert(id)
                }
            }
        ) {
            HStack(alignment: .center, spacing: RuneSpacing.xs) {
                Image(systemName: symbol)
                    .foregroundStyle(signalColor(severity))
                    .frame(width: 18)
                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    Text(title)
                        .runeText(.microEmphasis)
                        .foregroundStyle(.runePrimary)
                        .lineLimit(1)
                    Text(summary)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(1)
                }
                Spacer(minLength: 8)
                Text(badge)
                    .runeText(.micro, weight: .bold)
                    .foregroundStyle(.runeSecondary)
                    .lineLimit(1)
                    .padding(.horizontal, RuneSpacing.xs)
                    .frame(height: 22)
                    .background(Color.secondary.opacity(0.12), in: Capsule())
            }
        }
        .runeHelp(help, enabled: showHoverTooltips)
    }

    private func emptyTextView(_ text: String) -> some View {
        Text(text)
            .runeText(.micro)
            .foregroundStyle(.runeSecondary)
            .fixedSize(horizontal: false, vertical: true)
            .padding(.leading, RuneSpacing.xl)
    }

    private func signalRow(_ item: OverviewSignalItem, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            HStack(alignment: .top, spacing: RuneSpacing.xs) {
                RuneStatusDot(signalColor(item.severity))
                    .padding(.top, RuneSpacing.xxs)
                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    HStack(spacing: RuneSpacing.tight) {
                        Text(item.title)
                            .runeText(.microEmphasis)
                            .lineLimit(1)
                        Text(item.badge)
                            .runeText(.micro, weight: .bold)
                            .foregroundStyle(.runeSecondary)
                            .lineLimit(1)
                    }
                    Text(item.detail)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(2)
                }
                Spacer(minLength: 6)
                Image(systemName: "chevron.right")
                    .runeText(.microEmphasis)
                    .foregroundStyle(.runeTertiary)
                    .padding(.top, RuneSpacing.xxs)
            }
            .frame(maxWidth: .infinity, minHeight: RuneUILayoutMetrics.iconButtonSize, alignment: .leading)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }

    private func gitOpsRow(_ item: OverviewGitOpsRollupItem, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            HStack(alignment: .top, spacing: RuneSpacing.xs) {
                RuneStatusDot(signalColor(item.severity))
                    .padding(.top, RuneSpacing.xxs)
                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    HStack(spacing: RuneSpacing.tight) {
                        Text(item.title)
                            .runeText(.microEmphasis)
                            .lineLimit(1)
                        Text(item.badge)
                            .runeText(.micro, weight: .bold)
                            .foregroundStyle(.runeSecondary)
                            .lineLimit(1)
                    }
                    Text(item.detail)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(2)
                }
                Spacer(minLength: 6)
                Image(systemName: "line.3.horizontal.decrease.circle")
                    .runeText(.microEmphasis)
                    .foregroundStyle(.runeTertiary)
                    .padding(.top, RuneSpacing.xxs)
            }
            .frame(maxWidth: .infinity, minHeight: RuneUILayoutMetrics.iconButtonSize, alignment: .leading)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }

    private func dependencyRow(_ item: OverviewDependencyItem, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            HStack(alignment: .top, spacing: RuneSpacing.xs) {
                RuneStatusDot(Color.secondary.opacity(0.75))
                    .padding(.top, RuneSpacing.xxs)
                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    HStack(spacing: RuneSpacing.tight) {
                        Text(item.source)
                            .runeText(.microEmphasis)
                            .lineLimit(1)
                        Image(systemName: "chevron.right")
                            .runeText(.micro, weight: .bold)
                            .foregroundStyle(.runeTertiary)
                        Text(item.target)
                            .runeText(.microEmphasis)
                            .lineLimit(1)
                    }
                    Text(item.relation + " - " + item.detail)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(1)
                }
                Spacer(minLength: 6)
                Image(systemName: "chevron.right")
                    .runeText(.microEmphasis)
                    .foregroundStyle(.runeTertiary)
                    .padding(.top, RuneSpacing.xxs)
            }
            .frame(maxWidth: .infinity, minHeight: RuneUILayoutMetrics.iconButtonSize, alignment: .leading)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }

    private func signalColor(_ severity: OverviewSignalSeverity) -> Color {
        switch severity {
        case .critical:
            return RuneSemanticColorRole.danger.color(in: runeThemePalette)
        case .warning:
            return RuneSemanticColorRole.warning.color(in: runeThemePalette)
        case .info:
            return .secondary
        }
    }

    private func severityText(_ severity: OverviewSignalSeverity) -> String {
        switch severity {
        case .critical: return language.text(.signalSeverityCritical)
        case .warning: return language.text(.signalSeverityWarning)
        case .info: return language.text(.signalSeverityInfo)
        }
    }

    private var overviewClusterSignalsHelp: String {
        language.text(.clusterSignalsHelp)
    }

    private func overviewInsightHelp(for id: OverviewInsightPanelID) -> String {
        switch id {
        case .unhealthy:
            return language.text(.clusterSignalsUnhealthyHelp)
        case .gitOps:
            return language.text(.clusterSignalsGitOpsHelp)
        case .incidents:
            return language.text(.clusterSignalsIncidentTimelineHelp)
        case .dependencies:
            return language.text(.clusterSignalsDependencyMapHelp)
        }
    }

    private func overviewSignalRowHelp(_ item: OverviewSignalItem) -> String {
        guard let target = item.target else {
            return language.text(.clusterSignalsRowRelatedHelp)
        }
        return language.text(
            .clusterSignalsRowHelp,
            ["resource": "\(target.kind.singularTypeName) \(target.name)"]
        )
    }

    private func overviewGitOpsRowHelp(_ item: OverviewGitOpsRollupItem) -> String {
        language.text(.clusterSignalsGitOpsRowHelp, ["title": item.title])
    }

    private func overviewDependencyRowHelp(_ item: OverviewDependencyItem) -> String {
        let targetText = item.primaryTarget.map { "\($0.kind.singularTypeName) \($0.name)" } ?? item.target
        return language.text(
            .clusterSignalsDependencyRowHelp,
            ["resource": targetText, "source": item.source, "relation": item.relation, "target": item.target]
        )
    }
}
