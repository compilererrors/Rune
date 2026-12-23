import SwiftUI

enum RuneInspectorBodyScrollBehavior: Sendable, Equatable {
    /// The scaffold owns vertical scrolling for ordinary inspector content.
    case vertical
    /// The body owns its viewport, for example logs, editors, tables, or terminal panels.
    case selfManaged
}

enum RuneInspectorScaffoldMetrics {
    static let supportedMinimumWidth: CGFloat = 320
    static let sectionSpacing: CGFloat = RuneSpacing.sm
}

enum RuneInspectorScaffoldRegion: Hashable, Sendable {
    case identity
    case info
    case tabs
    case actions
    case body
}

struct RuneInspectorScaffoldLayoutSnapshot: Equatable, Sendable {
    let frames: [RuneInspectorScaffoldRegion: CGRect]

    subscript(_ region: RuneInspectorScaffoldRegion) -> CGRect? {
        frames[region]
    }
}

/// Stable inspector hierarchy: one header block (title with its utilities on
/// the title baseline, then a "Kind · namespace" subtitle with the status as a
/// pill), optional core info, tabs, optional actions, then either a vertically
/// scrolling or self-managed body.
struct RuneInspectorScaffold<Info: View, Tabs: View, Actions: View, Body: View>: View {
    let title: String
    let subtitle: String?
    let status: RuneInspectorStatus?
    let copyAccessibilityLabel: String
    let bodyScrollBehavior: RuneInspectorBodyScrollBehavior
    let showsTabs: Bool
    let showsActions: Bool
    let onCopy: () -> Void
    let onRefresh: () -> Void
    let onLayoutSnapshotChange: ((RuneInspectorScaffoldLayoutSnapshot) -> Void)?
    @ViewBuilder let info: Info
    @ViewBuilder let tabs: Tabs
    @ViewBuilder let actions: Actions
    @ViewBuilder let content: Body
    @Environment(\.runeLanguage) private var language

    init(
        title: String,
        subtitle: String? = nil,
        status: RuneInspectorStatus? = nil,
        copyAccessibilityLabel: String,
        bodyScrollBehavior: RuneInspectorBodyScrollBehavior,
        showsTabs: Bool = true,
        showsActions: Bool = true,
        onCopy: @escaping () -> Void,
        onRefresh: @escaping () -> Void,
        onLayoutSnapshotChange: ((RuneInspectorScaffoldLayoutSnapshot) -> Void)? = nil,
        @ViewBuilder info: () -> Info,
        @ViewBuilder tabs: () -> Tabs,
        @ViewBuilder actions: () -> Actions,
        @ViewBuilder content: () -> Body
    ) {
        self.title = title
        self.subtitle = subtitle
        self.status = status
        self.copyAccessibilityLabel = copyAccessibilityLabel
        self.bodyScrollBehavior = bodyScrollBehavior
        self.showsTabs = showsTabs
        self.showsActions = showsActions
        self.onCopy = onCopy
        self.onRefresh = onRefresh
        self.onLayoutSnapshotChange = onLayoutSnapshotChange
        self.info = info()
        self.tabs = tabs()
        self.actions = actions()
        self.content = content()
    }

    var body: some View {
        RuneInspectorColumn {
            identityHeader
                .accessibilityIdentifier("rune.inspector.identity")
                .runeInspectorScaffoldLayoutProbe(.identity, enabled: onLayoutSnapshotChange != nil)

            if Info.self != EmptyView.self {
                info
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .accessibilityIdentifier("rune.inspector.info")
                    .runeInspectorScaffoldLayoutProbe(.info, enabled: onLayoutSnapshotChange != nil)
            }

            if showsTabs {
                tabs
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .accessibilityIdentifier("rune.inspector.tabs")
                    .runeInspectorScaffoldLayoutProbe(.tabs, enabled: onLayoutSnapshotChange != nil)
            }

            if showsActions {
                RuneInspectorActionRow {
                    actions
                }
                .accessibilityIdentifier("rune.inspector.actions")
                .runeInspectorScaffoldLayoutProbe(.actions, enabled: onLayoutSnapshotChange != nil)
            }

            VStack(alignment: .leading, spacing: 0) { bodyContainer }
                .accessibilityIdentifier("rune.inspector.body")
                .runeInspectorScaffoldLayoutProbe(.body, enabled: onLayoutSnapshotChange != nil)
        }
        .frame(
            minWidth: 0,
            maxWidth: .infinity,
            maxHeight: .infinity,
            alignment: .topLeading
        )
        .runeInspectorScaffoldLayoutReporting(onLayoutSnapshotChange)
        .accessibilityElement(children: .contain)
    }

    private var identityHeader: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
            // Utilities sit on the title's line, centred on it.
            HStack(alignment: .center, spacing: RuneSpacing.tight) {
                Text(title)
                    .runeText(.title, weight: .bold)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .textSelection(.enabled)
                    .help(title)

                Spacer(minLength: RuneSpacing.xxs)

                HStack(spacing: RuneSpacing.hairline) {
                    RuneIconButton(
                        copyAccessibilityLabel,
                        systemImage: "doc.on.doc",
                        action: onCopy
                    )
                    RuneIconButton(
                        language.text(.refreshInspector),
                        systemImage: "arrow.clockwise",
                        action: onRefresh
                    )
                }
            }

            if subtitle != nil || status != nil {
                HStack(alignment: .center, spacing: RuneSpacing.xs) {
                    if let subtitle {
                        Text(subtitle)
                            .runeText(.caption)
                            .foregroundStyle(.runeSecondary)
                            .lineLimit(1)
                            .truncationMode(.middle)
                            .textSelection(.enabled)
                            .accessibilityIdentifier("rune.inspector.subtitle")
                    }
                    if let status {
                        RuneBadge(status.text, tone: status.tone)
                            .accessibilityLabel(
                                language.text(
                                    .headerCapsuleAccessibility,
                                    ["role": language.text(.headerCapsuleStatus), "text": status.text]
                                )
                            )
                            .accessibilityIdentifier("rune.inspector.status")
                    }
                }
            }
        }
        .contextMenu {
            Button(copyAccessibilityLabel, action: onCopy)
        }
        .accessibilityElement(children: .contain)
    }

    @ViewBuilder
    private var bodyContainer: some View {
        switch bodyScrollBehavior {
        case .vertical:
            ScrollView(.vertical) {
                content
                    .frame(maxWidth: .infinity, alignment: .topLeading)
            }
            .scrollContentBackground(.hidden)
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
        case .selfManaged:
            content
                .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
                .layoutPriority(1)
        }
    }
}

/// Only the body stretches vertically. Measure the controls at their actual
/// width, avoiding repeated minimum and maximum height probes of AppKit views.
private struct RuneInspectorColumn: Layout {
    private let gap = RuneInspectorScaffoldMetrics.sectionSpacing

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        // The pane supplies the width. During an unconstrained fitting probe
        // use its compact width instead of expanding every document and control.
        let width = proposal.width.flatMap { $0.isFinite ? $0 : nil }
            ?? RuneInspectorScaffoldMetrics.supportedMinimumWidth
        if let height = proposal.height, height.isFinite {
            return CGSize(width: width, height: height)
        }
        let row = ProposedViewSize(width: width, height: nil)
        let height = subviews.reduce(CGFloat.zero) { $0 + $1.sizeThatFits(row).height }
        return CGSize(width: width, height: height + CGFloat(max(0, subviews.count - 1)) * gap)
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        let row = ProposedViewSize(width: bounds.width, height: nil)
        var y = bounds.minY
        for child in subviews.dropLast() {
            let height = child.sizeThatFits(row).height
            child.place(at: CGPoint(x: bounds.minX, y: y), anchor: .topLeading, proposal: row)
            y += height + gap
        }
        subviews.last?.place(
            at: CGPoint(x: bounds.minX, y: y), anchor: .topLeading,
            proposal: ProposedViewSize(width: bounds.width, height: max(0, bounds.maxY - y))
        )
    }
}

private enum RuneInspectorScaffoldLayout {
    static let coordinateSpaceName = "RuneInspectorScaffoldLayoutSpace"
}

private struct RuneInspectorScaffoldFramePreferenceKey: PreferenceKey {
    static let defaultValue: [RuneInspectorScaffoldRegion: CGRect] = [:]

    static func reduce(
        value: inout [RuneInspectorScaffoldRegion: CGRect],
        nextValue: () -> [RuneInspectorScaffoldRegion: CGRect]
    ) {
        value.merge(nextValue(), uniquingKeysWith: { _, new in new })
    }
}

private extension View {
    @ViewBuilder
    func runeInspectorScaffoldLayoutProbe(
        _ region: RuneInspectorScaffoldRegion,
        enabled: Bool
    ) -> some View {
        if enabled {
            overlay {
                GeometryReader { proxy in
                    Color.clear.preference(
                        key: RuneInspectorScaffoldFramePreferenceKey.self,
                        value: [
                            region: proxy.frame(
                                in: .named(RuneInspectorScaffoldLayout.coordinateSpaceName)
                            )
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
    func runeInspectorScaffoldLayoutReporting(
        _ onChange: ((RuneInspectorScaffoldLayoutSnapshot) -> Void)?
    ) -> some View {
        if let onChange {
            coordinateSpace(name: RuneInspectorScaffoldLayout.coordinateSpaceName)
                .onPreferenceChange(RuneInspectorScaffoldFramePreferenceKey.self) { frames in
                    onChange(RuneInspectorScaffoldLayoutSnapshot(frames: frames))
                }
        } else {
            self
        }
    }
}
