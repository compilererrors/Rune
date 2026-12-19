import AppKit
import Foundation
import struct RuneSharedCore.RuneLargeTextIndex
import struct RuneSharedCore.RuneLogLevelSet
import enum RuneSharedCore.RuneTextGrowth
import RuneCore
import SwiftUI

enum ResourceLogsPresentationStyle: Hashable {
    case regular
    case terminalCompact
}

struct ResourceLogsLayoutMetrics {
    static let regularOutputMinimumHeight: CGFloat = 280
    static let terminalCompactOutputMinimumHeight: CGFloat = 210
    static let sourcePickerWidth: CGFloat = 180
    static let podPickerWidth: CGFloat = 280
    /// The log viewer header: a fixed range picker and a search field that
    /// keeps room for a useful query before the buttons drop their labels.
    static let rangePickerWidth: CGFloat = 168
    static let compactRangePickerWidth: CGFloat = 128
    /// Flexible source pickers ask for this much before the row drops its captions.
    static let sourcePickerIdealWidth: CGFloat = 220
    static let searchChromeHeight: CGFloat = RuneUILayoutMetrics.inspectorControlRowHeight
    static let searchChromeMinimumWidth: CGFloat = 210
    static let searchChromeIdealWidth: CGFloat = 420
    static let searchFieldMinimumWidth: CGFloat = 48
    static let searchFieldIdealWidth: CGFloat = 200
    static let searchMatchStatusWidth: CGFloat = 52
    static let insightsRowHeight: CGFloat = RuneUILayoutMetrics.inspectorControlRowHeight
    static let querySearchDebounceNanoseconds: UInt64 = 25_000_000
    static let streamedTextSearchDebounceNanoseconds: UInt64 = 0
    static let streamedTextSummaryDebounceNanoseconds: UInt64 = 120_000_000

    static func outputMinimumHeight(for presentationStyle: ResourceLogsPresentationStyle) -> CGFloat {
        switch presentationStyle {
        case .regular:
            return regularOutputMinimumHeight
        case .terminalCompact:
            return terminalCompactOutputMinimumHeight
        }
    }

    static func startsWithStructuredSummaryCollapsed(
        for presentationStyle: ResourceLogsPresentationStyle
    ) -> Bool {
        presentationStyle == .terminalCompact
    }
}

/// An action a container adds to a log viewer's More menu (for example the
/// Terminal's "Use in Pod Shell"), instead of a button floating above it.
struct RuneLogExtraAction: Identifiable {
    let id: String
    let title: String
    let systemImage: String
    let help: String
    let action: () -> Void
}

private struct RuneLogExtraActionsKey: EnvironmentKey {
    static var defaultValue: [RuneLogExtraAction] { [] }
}

extension EnvironmentValues {
    var runeLogExtraActions: [RuneLogExtraAction] {
        get { self[RuneLogExtraActionsKey.self] }
        set { self[RuneLogExtraActionsKey.self] = newValue }
    }
}

/// Text labels when the row has room, icons with tooltips when it does not.
/// The log header's action row: playback buttons, the search field, the file
/// menus. With labels when everything fits beside the search field's
/// minimum, else icons, else the buttons on one line and search below. The
/// button groups are `ViewThatFits` of labels and icons, so proposing a
/// group its labelled or its icon width picks the form.
struct LogActionRowLayout: Layout {
    var spacing: CGFloat
    var lineSpacing: CGFloat

    private struct Measure {
        let leading: (labels: CGSize, icons: CGSize)
        let trailing: (labels: CGSize, icons: CGSize)
        let searchMinimum: CGSize

        func oneLineWidth(labels: Bool, spacing: CGFloat) -> CGFloat {
            (labels ? leading.labels.width + trailing.labels.width : leading.icons.width + trailing.icons.width)
                + searchMinimum.width + spacing * 2
        }
    }

    private enum Form { case labels, icons, searchBelow }

    private func measure(_ subviews: Subviews) -> Measure {
        func forms(_ view: LayoutSubview) -> (CGSize, CGSize) {
            (view.sizeThatFits(.unspecified), view.sizeThatFits(ProposedViewSize(width: 0, height: nil)))
        }
        return Measure(leading: forms(subviews[0]), trailing: forms(subviews[2]),
                       searchMinimum: subviews[1].sizeThatFits(ProposedViewSize(width: 0, height: nil)))
    }

    private func form(for width: CGFloat?, _ m: Measure) -> Form {
        guard let width else { return .labels }
        if m.oneLineWidth(labels: true, spacing: spacing) <= width { return .labels }
        if m.oneLineWidth(labels: false, spacing: spacing) <= width { return .icons }
        return .searchBelow
    }

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        guard subviews.count == 3 else { return .zero }
        let m = measure(subviews)
        let form = form(for: proposal.width, m)
        let width = proposal.width ?? m.oneLineWidth(labels: true, spacing: spacing)
        switch form {
        case .labels:
            return CGSize(width: width, height: max(m.leading.labels.height, m.trailing.labels.height, m.searchMinimum.height))
        case .icons:
            return CGSize(width: width, height: max(m.leading.icons.height, m.trailing.icons.height, m.searchMinimum.height))
        case .searchBelow:
            return CGSize(width: width, height: max(m.leading.icons.height, m.trailing.icons.height) + lineSpacing + m.searchMinimum.height)
        }
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        guard subviews.count == 3 else { return }
        let m = measure(subviews)
        let form = form(for: bounds.width, m)
        let leading = form == .labels ? m.leading.labels : m.leading.icons
        let trailing = form == .labels ? m.trailing.labels : m.trailing.icons
        let lineHeight = form == .searchBelow ? max(leading.height, trailing.height) : bounds.height
        subviews[0].place(at: CGPoint(x: bounds.minX, y: bounds.minY + lineHeight / 2), anchor: .leading,
                          proposal: ProposedViewSize(leading))
        subviews[2].place(at: CGPoint(x: bounds.maxX, y: bounds.minY + lineHeight / 2), anchor: .trailing,
                          proposal: ProposedViewSize(trailing))
        if form == .searchBelow {
            subviews[1].place(at: CGPoint(x: bounds.minX, y: bounds.minY + lineHeight + lineSpacing), anchor: .topLeading,
                              proposal: ProposedViewSize(width: bounds.width, height: m.searchMinimum.height))
        } else {
            let searchWidth = max(0, bounds.width - leading.width - trailing.width - spacing * 2)
            subviews[1].place(at: CGPoint(x: bounds.minX + leading.width + spacing, y: bounds.midY), anchor: .leading,
                              proposal: ProposedViewSize(width: searchWidth, height: m.searchMinimum.height))
        }
    }
}

private struct LogHeaderLabelVisibility: ViewModifier {
    let showsLabels: Bool

    func body(content: Content) -> some View {
        if showsLabels {
            content.labelStyle(.titleAndIcon)
        } else {
            content.labelStyle(.iconOnly)
        }
    }
}

/// A control with a short caption in front of it, so a picker says what it
/// picks ("Pod", "Range") without a label row above it.
struct LogHeaderLabeledField<Content: View>: View {
    let title: String
    var flexible = true
    @ViewBuilder let content: Content

    init(_ title: String, flexible: Bool = true, @ViewBuilder content: () -> Content) {
        self.title = title
        self.flexible = flexible
        self.content = content()
    }

    /// Two parts for `LogSourceRowLayout`: the caption, then the control.
    var body: some View {
        ViewThatFits(in: .horizontal) {
            Text(title)
                .runeText(.caption)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .fixedSize()
            Color.clear.frame(width: 0, height: 0)
        }
        .accessibilityHidden(true)
        .layoutValue(key: LogSourceRowRole.self, value: .caption)
        Group {
            if flexible {
                content
                    .frame(
                        minWidth: 0,
                        idealWidth: ResourceLogsLayoutMetrics.sourcePickerIdealWidth,
                        maxWidth: .infinity,
                        alignment: .leading
                    )
            } else {
                content
            }
        }
        .help(title)
        .accessibilityLabel(title)
        .layoutValue(key: LogSourceRowRole.self, value: flexible ? .flexible : .fixed)
    }
}

/// What a part of the log header's source row is to `LogSourceRowLayout`.
enum LogSourceRowRole: LayoutValueKey {
    case caption, flexible, fixed
    static let defaultValue = LogSourceRowRole.flexible
}

/// The source row: captions and their controls. Captions show when the row
/// fits at its ideal width with them, else none do. Fixed controls (Range)
/// grow from their minimum to their ideal first, then flexible ones share
/// what is left. Decided from the proposal alone, so controls keep their
/// identity at every width.
struct LogSourceRowLayout: Layout {
    var spacing: CGFloat
    var captionSpacing: CGFloat

    private struct Part {
        let role: LogSourceRowRole
        let minimum: CGFloat
        let ideal: CGSize
    }

    private func parts(_ subviews: Subviews) -> [Part] {
        subviews.map {
            Part(role: $0[LogSourceRowRole.self],
                 minimum: $0.sizeThatFits(ProposedViewSize(width: 0, height: nil)).width,
                 ideal: $0.sizeThatFits(.unspecified))
        }
    }

    private func visible(_ parts: [Part], captions: Bool) -> [Int] {
        parts.indices.filter { captions || parts[$0].role != .caption }
    }

    private func gaps(_ indices: [Int], _ parts: [Part]) -> CGFloat {
        zip(indices, indices.dropFirst()).reduce(0) { total, pair in
            total + (parts[pair.0].role == .caption ? captionSpacing : spacing)
        }
    }

    private func idealWidth(_ parts: [Part], captions: Bool) -> CGFloat {
        let indices = visible(parts, captions: captions)
        return indices.reduce(0) { $0 + parts[$1].ideal.width } + gaps(indices, parts)
    }

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        let parts = parts(subviews)
        return CGSize(width: proposal.width ?? idealWidth(parts, captions: true),
                      height: parts.map(\.ideal.height).max() ?? 0)
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        let parts = parts(subviews)
        let captions = idealWidth(parts, captions: true) <= bounds.width + 0.5
        let indices = visible(parts, captions: captions)
        var widths = parts.map { $0.role == .caption ? $0.ideal.width : $0.minimum }
        var extra = bounds.width - gaps(indices, parts) - indices.reduce(0) { $0 + widths[$1] }
        for index in indices where parts[index].role == .fixed && extra > 0 {
            let grow = min(extra, max(0, parts[index].ideal.width - widths[index]))
            widths[index] += grow
            extra -= grow
        }
        let flexible = indices.filter { parts[$0].role == .flexible }
        if extra > 0, !flexible.isEmpty {
            for index in flexible { widths[index] += extra / CGFloat(flexible.count) }
        }
        for index in parts.indices where !indices.contains(index) {
            subviews[index].place(at: CGPoint(x: bounds.minX, y: bounds.midY), anchor: .leading, proposal: .zero)
        }
        var x = bounds.minX
        for (position, index) in indices.enumerated() {
            subviews[index].place(at: CGPoint(x: x, y: bounds.midY), anchor: .leading,
                                  proposal: ProposedViewSize(width: widths[index], height: parts[index].ideal.height))
            x += widths[index]
            if position + 1 < indices.count {
                x += parts[index].role == .caption ? captionSpacing : spacing
            }
        }
    }
}

struct ResourceLogsToolbar: View {
    @Binding var selectedLogPreset: PodLogPreset
    @Binding var includePreviousLogs: Bool
    @Binding var selectedContainer: String
    @Binding var isTailModeEnabled: Bool
    @Binding var isStreamPaused: Bool
    let statusText: String
    var podOptions: [PodSummary] = []
    var selectedPodID: Binding<String>? = nil
    var isFavoritePod: (PodSummary) -> Bool = { _ in false }
    var onToggleFavoritePod: (PodSummary) -> Void = { _ in }
    var presentationStyle: ResourceLogsPresentationStyle = .regular
    var showsContainerPicker: Bool = true
    let containerOptions: [String]
    var sourceSummaryTitle: String? = nil
    var sourceSummaryValues: [String] = []
    @RuneLongText var visibleLogText: String
    let onReload: () -> Void
    let onSave: () -> Void
    var onSaveToExportFolder: () -> Void = {}
    var onSaveAndOpen: () -> Void = {}
    let onSaveVisibleZip: (String) -> Void
    var onSaveVisibleZipToExportFolder: (String) -> Void = { _ in }
    var onSaveVisibleZipAndOpen: (String) -> Void = { _ in }
    let onSaveFullZip: () -> Void
    var onSaveFullZipToExportFolder: () -> Void = {}
    var onSaveFullZipAndOpen: () -> Void = {}
    let onSaveAllPodsZip: () -> Void
    var onSaveAllPodsZipToExportFolder: () -> Void = {}
    var onSaveAllPodsZipAndOpen: () -> Void = {}
    let onCopySelection: () -> Void
    let onCopyAll: () -> Void
    let onToggleStreamPause: () -> Void
    var interfaceLanguageRaw: String = RuneSettingsKeys.interfaceLanguageDefault
    /// The log search field, placed in the header's action row when the
    /// toolbar heads a log document.
    var searchField: AnyView? = nil
    /// Shows or hides the insights line under the log; nil when the log has
    /// no insights to show.
    var showsInsights: Binding<Bool>? = nil
    /// Tints error and warning lines; a view option, so it sits with the
    /// other view options in "…", not with the filters.
    var tintsLogLevels: Binding<Bool>? = nil
    @Environment(\.dynamicTypeSize) private var dynamicTypeSize
    @Environment(\.runeInterfaceFontSize) private var interfaceFontSize
    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded
    @Environment(\.runeLogExtraActions) private var extraActions

    var body: some View {
        if isEmbedded {
            logViewerHeader
        } else {
            switch presentationStyle {
            case .regular:
                regularBody
            case .terminalCompact:
                terminalCompactBody
            }
        }
    }

    // MARK: Log viewer header

    /// Two rows, as in Console, Lens and Loki/Datadog explorers: the source
    /// (pod or container, and the time range) on the first; Follow, the
    /// search field and one "…" menu on the second. Search and filter
    /// options are named items in the field's own menu. Follow keeps its
    /// label while it fits; narrower it shows its symbol with a tooltip.
    private var logViewerHeader: some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.documentFrameBarVerticalInset) {
            sourceHeaderRow
            // One search field whatever the width: the layout only decides
            // labels or icons, and whether search gets its own line, from the
            // proposed width, with no state that could feed back into layout.
            LogActionRowLayout(
                spacing: RuneUILayoutMetrics.inspectorToolbarControlSpacing,
                lineSpacing: RuneUILayoutMetrics.documentFrameBarVerticalInset
            ) {
                ViewThatFits(in: .horizontal) {
                    playbackButtons.modifier(LogHeaderLabelVisibility(showsLabels: true))
                    playbackButtons.modifier(LogHeaderLabelVisibility(showsLabels: false))
                }
                searchSlot
                ViewThatFits(in: .horizontal) {
                    fileMenus.modifier(LogHeaderLabelVisibility(showsLabels: true))
                    fileMenus.modifier(LogHeaderLabelVisibility(showsLabels: false))
                }
            }
            .frame(minWidth: 0, maxWidth: .infinity, alignment: .leading)
        }
        .controlSize(toolbarControlSize)
        .accessibilityElement(children: .contain)
        .accessibilityLabel(t(.logsControlsAccessibility))
    }

    /// The pickers keep their identity at every width; the layout only shows
    /// or hides the captions in front of them.
    private var sourceHeaderRow: some View {
        LogSourceRowLayout(spacing: RuneUILayoutMetrics.inspectorToolbarControlSpacing, captionSpacing: RuneSpacing.tight) {
            if let selectedPodID, !podOptions.isEmpty {
                LogHeaderLabeledField(t(.pod)) {
                    FavoritePodPicker(
                        title: t(.pod),
                        pods: podOptions,
                        width: ResourceLogsLayoutMetrics.podPickerWidth,
                        rowTitle: { $0.name },
                        rowDetail: { "\($0.namespace) - \($0.status)" },
                        isFavoritePod: isFavoritePod,
                        onToggleFavoritePod: onToggleFavoritePod,
                        selection: selectedPodID,
                        fillsWidth: true,
                        showsFavoriteButton: false
                    )
                    .accessibilityIdentifier("pod-log-favorite-picker")
                }
            }

            if showsContainerPicker, !containerOptions.isEmpty {
                LogHeaderLabeledField(t(.container)) {
                    LogToolbarPopupPicker(
                        t(.container),
                        selection: $selectedContainer,
                        options: [
                            .init(value: "", title: t(.allContainers))
                        ] + containerOptions.map { container in
                            .init(value: container, title: container)
                        }
                    )
                    .modifier(RuneToolbarControlSurface(fillsWidth: true))
                    .help(t(.chooseContainerHelp))
                }
            }

            if let sourceSummaryTitle, !sourceSummaryValues.isEmpty {
                LogHeaderLabeledField(sourceSummaryTitle) {
                    Text(sourceSummaryValues.joined(separator: ", "))
                        .runeText(.caption)
                        .lineLimit(1)
                        .truncationMode(.middle)
                        .help(t(.logsSourceSummaryHelp, [
                            "title": sourceSummaryTitle,
                            "values": sourceSummaryValues.joined(separator: ", ")
                        ]))
                }
            }

            // Range follows the source; alone, it starts the row.
            LogHeaderLabeledField(t(.logsRange), flexible: false) {
                LogToolbarPopupPicker(
                    t(.logsRangeAccessibility),
                    selection: $selectedLogPreset,
                    options: PodLogPreset.allCases.map { preset in
                        .init(value: preset, title: preset.localizedTitle(language))
                    }
                )
                .modifier(RuneToolbarControlSurface(fillsWidth: true))
                .frame(minWidth: ResourceLogsLayoutMetrics.compactRangePickerWidth,
                       idealWidth: ResourceLogsLayoutMetrics.rangePickerWidth,
                       maxWidth: ResourceLogsLayoutMetrics.rangePickerWidth)
                .help(t(.logsRangeHelp))
            }
        }
        .frame(maxWidth: .infinity, minHeight: RuneControlHeight.toolbar, alignment: .leading)
    }

    private var hasSourcePickers: Bool {
        (selectedPodID != nil && !podOptions.isEmpty)
            || (showsContainerPicker && !containerOptions.isEmpty)
            || (sourceSummaryTitle != nil && !sourceSummaryValues.isEmpty)
    }

    /// Follow is the one action beside the search field; reload lives in
    /// the inspector header and in the "…" menu.
    private var playbackButtons: some View {
        followButton
            .fixedSize()
    }

    private var fileMenus: some View {
        moreMenu
            .labelStyle(.iconOnly)
            .fixedSize()
    }

    /// The search field fills the space between the actions; its ideal width
    /// is its real minimum, so the row picks labels only when they truly fit.
    @ViewBuilder
    private var searchSlot: some View {
        if let searchField {
            searchField
                .frame(
                    minWidth: ResourceLogsLayoutMetrics.searchChromeMinimumWidth,
                    idealWidth: ResourceLogsLayoutMetrics.searchChromeMinimumWidth,
                    maxWidth: .infinity
                )
        } else {
            Spacer(minLength: 0)
        }
    }

    /// Follow (live tail) as a labelled toggle with a visible state, as in
    /// Console's streaming control and Loki's Live: "Follow" when off,
    /// "Following" while streaming, "Paused" when paused. Accessibility keeps
    /// the action name and the stream status.
    private var followButton: some View {
        Button(action: toggleTailPlayback) {
            Label {
                RuneStableLabel(followTitle, reserving: [t(.logsFollow), t(.logsFollowing), t(.logsPaused)])
            } icon: {
                Image(systemName: followSymbol)
            }
        }
        .buttonStyle(RuneToolbarButtonStyle(isSelected: isTailModeEnabled && !isStreamPaused))
        .fixedSize(horizontal: true, vertical: false)
        .help(t(.logsTailStatusHelp, ["status": statusText, "help": tailActionHelp]))
        .accessibilityLabel(tailActionTitle)
        .accessibilityValue(statusText)
        .accessibilityIdentifier("log-tail-playback")
        .contextMenu {
            if isTailModeEnabled {
                Button(t(.stopTail)) {
                    isTailModeEnabled = false
                    isStreamPaused = false
                }
            }
        }
    }

    private var followTitle: String {
        guard isTailModeEnabled else { return t(.logsFollow) }
        return isStreamPaused ? t(.logsPaused) : t(.logsFollowing)
    }

    private var followSymbol: String {
        guard isTailModeEnabled else { return "dot.radiowaves.left.and.right" }
        return isStreamPaused ? "pause.fill" : "dot.radiowaves.left.and.right"
    }

    /// Every way to keep the logs, as one submenu of "…".
    private var saveMenu: some View {
        Menu {
            Button(action: onSave) {
                Label(t(.logsSaveLogsEllipsis), systemImage: "square.and.arrow.down")
            }
            Button(action: onSaveToExportFolder) {
                Label(t(.logsSaveToExportFolder), systemImage: "folder.badge.plus")
            }
            .accessibilityIdentifier("log-quick-save")
            Button(action: onSaveAndOpen) {
                Label(t(.logsSaveAndOpen), systemImage: "arrow.up.right.square")
            }

            Divider()

            Menu {
                Button(t(.logsSaveAs)) { onSaveVisibleZip(visibleLogText) }
                Button(t(.logsSaveToExportFolder)) { onSaveVisibleZipToExportFolder(visibleLogText) }
                Button(t(.logsSaveAndOpen)) { onSaveVisibleZipAndOpen(visibleLogText) }
            } label: {
                Label(t(.exportVisibleResultsZip), systemImage: "doc.zipper")
            }
            Menu {
                Button(t(.logsSaveAs), action: onSaveFullZip)
                Button(t(.logsSaveToExportFolder), action: onSaveFullZipToExportFolder)
                Button(t(.logsSaveAndOpen), action: onSaveFullZipAndOpen)
            } label: {
                Label(t(.exportFullUnfilteredZip), systemImage: "archivebox")
            }
            Menu {
                Button(t(.logsSaveAs), action: onSaveAllPodsZip)
                Button(t(.logsSaveToExportFolder), action: onSaveAllPodsZipToExportFolder)
                Button(t(.logsSaveAndOpen), action: onSaveAllPodsZipAndOpen)
            } label: {
                Label(t(.exportAllPodsFullZip), systemImage: "shippingbox")
            }
        } label: {
            Label(t(.logsSaveMenu), systemImage: "square.and.arrow.down")
        }
        .accessibilityLabel(t(.saveLogs))
    }

    /// Everything else, each item named: reload, save, copy, text size,
    /// previous-container logs, the insights line and hand-offs.
    private var moreMenu: some View {
        RuneToolbarMenu {
            Button(action: onReload) {
                Label(t(.reload), systemImage: "arrow.clockwise")
            }
            .accessibilityIdentifier("log-reload")
            saveMenu

            Divider()

            Button(action: onCopySelection) {
                Label(t(.copySelection), systemImage: "doc.on.doc")
            }
            Button(action: onCopyAll) {
                Label(t(.copyAll), systemImage: "doc.on.clipboard")
            }

            Divider()

            RuneTextSizeMenu()
            if let tintsLogLevels {
                Toggle(isOn: tintsLogLevels) {
                    Label(t(.logsTintLinesByLevel), systemImage: "paintbrush")
                }
            }
            Toggle(isOn: $includePreviousLogs) {
                Label(t(.logsIncludePreviousContainer), systemImage: "clock.arrow.circlepath")
            }
            .help(t(.previousLogsHelp))

            if let showsInsights {
                Toggle(isOn: showsInsights) {
                    Label(t(.logsShowInsights), systemImage: "text.line.first.and.arrowtriangle.forward")
                }
                .accessibilityIdentifier("log-show-insights")
            }

            if !extraActions.isEmpty {
                Divider()
                ForEach(extraActions) { action in
                    Button(action: action.action) {
                        Label(action.title, systemImage: action.systemImage)
                    }
                    .help(action.help)
                    .accessibilityIdentifier(action.id)
                }
            }
        } label: {
            Label(t(.more), systemImage: "ellipsis.circle")
                .labelStyle(.iconOnly)
        }
        .help(t(.logsMoreMenuHelp))
        .accessibilityLabel(t(.more))
    }

    /// Sources on one row, actions on the next, at every width, so resizing
    /// the pane never changes the bar's height. Inside the log document's
    /// header bar the groups have no cards.
    private var regularBody: some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorControlRowSpacing) {
            sourceRow
                .controlSize(toolbarControlSize)

            toolbarActions
                .controlSize(toolbarControlSize)
        }
    }

    private var terminalCompactBody: some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorCompactSectionSpacing) {
            sourceRow
                .controlSize(toolbarControlSize)

            toolbarActions
                .controlSize(toolbarControlSize)
        }
    }

    private var toolbarControlSize: ControlSize {
        if dynamicTypeSize.isAccessibilitySize
            || interfaceFontSize > RuneInterfaceTypography.standardMenuFontSize + 1 {
            return .regular
        }
        return .small
    }

    private var sourceControls: some View {
        LogToolbarGroup(role: .source) {
            sourceItems
        }
    }

    /// The source pickers as separate items, so a narrow bar wraps them one
    /// by one instead of clipping a picker at the frame edge.
    @ViewBuilder
    private var sourceItems: some View {
            LogToolbarPickerField(title: t(.window), role: .window) {
                LogToolbarPopupPicker(
                    t(.logsWindowAccessibility),
                    selection: $selectedLogPreset,
                    options: PodLogPreset.allCases.map { preset in
                        .init(value: preset, title: preset.localizedTitle(language))
                    }
                )
                .modifier(RuneToolbarControlSurface(fillsWidth: true))
                .frame(width: isEmbedded ? nil : ResourceLogsLayoutMetrics.sourcePickerWidth)
            }

            if let selectedPodID, !podOptions.isEmpty {
                LogToolbarPickerField(title: t(.pod), role: .pod) {
                    FavoritePodPicker(
                        title: t(.pod),
                        pods: podOptions,
                        width: ResourceLogsLayoutMetrics.podPickerWidth,
                        rowTitle: { $0.name },
                        rowDetail: { "\($0.namespace) - \($0.status)" },
                        isFavoritePod: isFavoritePod,
                        onToggleFavoritePod: onToggleFavoritePod,
                        selection: selectedPodID,
                        fillsWidth: isEmbedded
                    )
                    .accessibilityIdentifier("pod-log-favorite-picker")
                }
            }

            if showsContainerPicker, !containerOptions.isEmpty {
                LogToolbarPickerField(title: t(.container), role: .container) {
                    LogToolbarPopupPicker(
                        t(.container),
                        selection: $selectedContainer,
                        options: [
                            .init(value: "", title: t(.allContainers))
                        ] + containerOptions.map { container in
                            .init(value: container, title: container)
                        }
                    )
                    .modifier(RuneToolbarControlSurface(fillsWidth: true))
                    .frame(width: isEmbedded ? nil : ResourceLogsLayoutMetrics.sourcePickerWidth)
                    .help(t(.chooseContainerHelp))
                }
            }

            if let sourceSummaryTitle, !sourceSummaryValues.isEmpty {
                LogToolbarSourceSummary(
                    title: sourceSummaryTitle,
                    values: sourceSummaryValues
                )
            }
    }

    /// In the log document's bar the pickers share the full width equally;
    /// on their own they keep fixed widths and scroll.
    @ViewBuilder
    private var sourceRow: some View {
        if isEmbedded {
            HStack(alignment: .center, spacing: RuneUILayoutMetrics.inspectorToolbarGroupSpacing) {
                sourceItems
            }
            .frame(maxWidth: .infinity, alignment: .leading)
        } else {
            LogToolbarScrollRow {
                primaryControls
            }
        }
    }

    private var primaryControls: some View {
        HStack(alignment: .center, spacing: RuneUILayoutMetrics.inspectorToolbarGroupSpacing) {
            sourceControls
        }
        .fixedSize(horizontal: true, vertical: false)
    }

    private var tailControl: some View {
        Button(action: toggleTailPlayback) {
            LogToolbarStatusIndicator(
                statusText: statusText,
                isTailModeEnabled: isTailModeEnabled,
                isStreamPaused: isStreamPaused
            )
        }
        .buttonStyle(RuneToolbarButtonStyle(isIconOnly: true))
        .help(t(.logsTailStatusHelp, ["status": statusText, "help": tailActionHelp]))
        .accessibilityLabel(tailActionTitle)
        .accessibilityValue(statusText)
        .accessibilityIdentifier("log-tail-playback")
        .contextMenu {
            if isTailModeEnabled {
                Button(t(.stopTail)) {
                    isTailModeEnabled = false
                    isStreamPaused = false
                }
            }
        }
    }

    private var tailActionTitle: String {
        guard isTailModeEnabled else { return t(.tail) }
        return isStreamPaused ? t(.resume) : t(.pause)
    }

    private var tailActionHelp: String {
        guard isTailModeEnabled else { return t(.startTailHelp) }
        return isStreamPaused ? t(.resumeTailHelp) : t(.pauseTailHelp)
    }

    private func toggleTailPlayback() {
        if isTailModeEnabled {
            onToggleStreamPause()
        } else {
            isTailModeEnabled = true
            isStreamPaused = false
        }
    }

    private var toolbarActions: some View {
        ViewThatFits(in: .horizontal) {
            if isEmbedded {
                // Playback on the left, saving on the right, across the full bar.
                HStack(alignment: .center, spacing: RuneUILayoutMetrics.inspectorToolbarControlSpacing) {
                    LogToolbarGroup { playbackActions }
                    Spacer(minLength: RuneUILayoutMetrics.inspectorToolbarControlSpacing)
                    LogToolbarGroup { exportActions }
                }
                .frame(maxWidth: .infinity)
            } else {
                LogToolbarGroup {
                    playbackActions
                    exportActions
                }
            }
            VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorWrappedActionRowSpacing) {
                LogToolbarScrollRow {
                    LogToolbarGroup { playbackActions }
                }
                LogToolbarScrollRow {
                    LogToolbarGroup { exportActions }
                }
            }
        }
    }

    @ViewBuilder
    private var playbackActions: some View {
        tailControl

        Button(action: onReload) {
            Label(t(.reload), systemImage: "arrow.clockwise")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .logToolbarButtonFrame()
        .help(t(.reloadLogsHelp))

        Toggle(isOn: $includePreviousLogs) {
            toolbarIconLabel(t(.previous), systemImage: "clock.arrow.circlepath", help: t(.previousLogsHelp))
        }
        .toggleStyle(RuneToolbarToggleStyle(isIconOnly: true))
        .logToolbarIconButtonFrame()
        .help(t(.previousLogsHelp))
        .accessibilityLabel(t(.previous))
    }

    @ViewBuilder
    private var exportActions: some View {
        Button(action: onSave) {
            Label(t(.saveLogs), systemImage: "square.and.arrow.down")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .logToolbarButtonFrame()
        .help(t(.saveCurrentLogsHelp))

        Button(action: onSaveToExportFolder) {
            toolbarIconLabel(t(.quickSaveLogs), systemImage: "folder.badge.plus", help: t(.quickSaveLogsHelp))
        }
        .buttonStyle(RuneToolbarButtonStyle(isIconOnly: true))
        .logToolbarIconButtonFrame()
        .help(t(.quickSaveLogsHelp))
        .accessibilityLabel(t(.quickSaveLogs))
        .accessibilityIdentifier("log-quick-save")

        RuneToolbarMenu {
            Button(action: onCopySelection) {
                Label(t(.copySelection), systemImage: "doc.on.doc")
            }
            Button(action: onCopyAll) {
                Label(t(.copyAll), systemImage: "doc.on.clipboard")
            }

            Divider()

            Menu {
                Button(action: onSaveToExportFolder) {
                    Label(t(.logsSaveToExportFolder), systemImage: "folder")
                }
                Button(action: onSaveAndOpen) {
                    Label(t(.logsSaveAndOpen), systemImage: "arrow.up.right.square")
                }
            } label: {
                Label(t(.logsCurrentLogs), systemImage: "doc.text")
            }

            Divider()

            Menu {
                Button {
                    onSaveVisibleZip(visibleLogText)
                } label: {
                    Label(t(.logsSaveAsDots), systemImage: "doc.zipper")
                }
                Button {
                    onSaveVisibleZipToExportFolder(visibleLogText)
                } label: {
                    Label(t(.logsSaveToExportFolder), systemImage: "folder.badge.plus")
                }
                Button {
                    onSaveVisibleZipAndOpen(visibleLogText)
                } label: {
                    Label(t(.logsSaveAndOpen), systemImage: "archivebox")
                }
            } label: {
                Label(t(.exportVisibleResultsZip), systemImage: "doc.zipper")
            }

            Menu {
                Button(action: onSaveFullZip) {
                    Label(t(.logsSaveAsDots), systemImage: "archivebox")
                }
                Button(action: onSaveFullZipToExportFolder) {
                    Label(t(.logsSaveToExportFolder), systemImage: "folder.badge.plus")
                }
                Button(action: onSaveFullZipAndOpen) {
                    Label(t(.logsSaveAndOpen), systemImage: "archivebox")
                }
            } label: {
                Label(t(.exportFullUnfilteredZip), systemImage: "archivebox")
            }

            Menu {
                Button(action: onSaveAllPodsZip) {
                    Label(t(.logsSaveAsDots), systemImage: "shippingbox")
                }
                Button(action: onSaveAllPodsZipToExportFolder) {
                    Label(t(.logsSaveToExportFolder), systemImage: "folder.badge.plus")
                }
                Button(action: onSaveAllPodsZipAndOpen) {
                    Label(t(.logsSaveAndOpen), systemImage: "archivebox")
                }
            } label: {
                Label(t(.exportAllPodsFullZip), systemImage: "shippingbox")
            }
        } label: {
            Label(t(.more), systemImage: "ellipsis.circle")
                .labelStyle(.iconOnly)
        }
        .help(t(.copyAndExportLogOutputHelp))
        .accessibilityLabel(t(.more))
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }

    private func t(_ key: RuneLocalizedStringKey, _ arguments: [String: String]) -> String {
        language.text(key, arguments)
    }

    private func toolbarIconLabel(_ title: String, systemImage: String, help: String) -> some View {
        Label(title, systemImage: systemImage)
            .help(help)
            .accessibilityLabel(title)
    }
}

private extension View {
    func logToolbarButtonFrame() -> some View {
        labelStyle(.titleAndIcon)
            .fixedSize(horizontal: true, vertical: false)
    }

    func logToolbarIconButtonFrame() -> some View {
        labelStyle(.iconOnly)
            .fixedSize(horizontal: true, vertical: false)
    }
}

private enum LogToolbarGroupRole {
    case source
    case action

    var height: CGFloat {
        switch self {
        case .source:
            return RuneUILayoutMetrics.inspectorToolbarSourceGroupHeight
        case .action:
            return RuneUILayoutMetrics.inspectorToolbarActionGroupHeight
        }
    }

    var verticalPadding: CGFloat {
        switch self {
        case .source:
            return RuneUILayoutMetrics.inspectorToolbarGroupVerticalPadding
        case .action:
            return RuneUILayoutMetrics.inspectorControlSurfaceVerticalPadding
        }
    }
}

private struct LogToolbarGroup<Content: View>: View {
    var role: LogToolbarGroupRole = .action
    var spacing: CGFloat = RuneUILayoutMetrics.inspectorToolbarControlSpacing
    @ViewBuilder let content: Content
    @Environment(\.runeThemePalette) private var runeThemePalette

    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded

    var body: some View {
        // In the log document's header bar the bar is the container: no card.
        if isEmbedded {
            HStack(alignment: .center, spacing: spacing) {
                content
            }
            .fixedSize(horizontal: true, vertical: false)
        } else {
            HStack(alignment: .center, spacing: spacing) {
                content
            }
            .padding(.horizontal, RuneUILayoutMetrics.inspectorToolbarGroupHorizontalPadding)
            .padding(.vertical, role.verticalPadding)
            .frame(minHeight: role.height)
            .modifier(RuneCardSurface())
            .fixedSize(horizontal: true, vertical: false)
        }
    }
}

private struct LogToolbarScrollRow<Content: View>: View {
    @ViewBuilder let content: Content

    var body: some View {
        ScrollView(.horizontal, showsIndicators: false) {
            HStack(alignment: .center, spacing: RuneUILayoutMetrics.inspectorToolbarGroupSpacing) {
                content
            }
            .fixedSize(horizontal: true, vertical: false)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }
}

private struct LogToolbarPickerField<Content: View>: View {
    enum Role {
        case window
        case pod
        case container
    }

    let title: String
    let role: Role
    @ViewBuilder let content: Content
    @Environment(\.runeThemePalette) private var runeThemePalette

    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded

    var body: some View {
        if isEmbedded {
            // In a bar the picker's own value names it; the title stays as
            // help, and the pickers share the bar's width.
            content
                .help(title)
                .frame(minWidth: 0, maxWidth: .infinity, alignment: .leading)
        } else {
            labelledBody
        }
    }

    private var labelledBody: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            Text(title.uppercased())
                .runeInterfaceFont(relativeSize: -2, weight: .bold)
                .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                .lineLimit(1)
                .tracking(0.3)
            content
        }
        .frame(width: fieldWidth, alignment: .leading)
        .fixedSize(horizontal: true, vertical: false)
    }

    private var fieldWidth: CGFloat {
        switch role {
        case .pod:
            return ResourceLogsLayoutMetrics.podPickerWidth
        case .container, .window:
            return ResourceLogsLayoutMetrics.sourcePickerWidth
        }
    }

}

struct LogToolbarPopupPicker<Value: Hashable>: NSViewRepresentable {
    struct Option: Hashable {
        let value: Value
        let title: String
    }

    let accessibilityLabel: String
    @Binding var selection: Value
    let options: [Option]
    @Environment(\.runeInterfaceFontSize) private var interfaceMenuFontSize

    init(
        _ accessibilityLabel: String,
        selection: Binding<Value>,
        options: [Option]
    ) {
        self.accessibilityLabel = accessibilityLabel
        _selection = selection
        self.options = options
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(parent: self)
    }

    func makeNSView(context: Context) -> NSPopUpButton {
        let popup = NSPopUpButton(frame: .zero, pullsDown: false)
        context.coordinator.attach(to: popup)
        return popup
    }

    func updateNSView(_ popup: NSPopUpButton, context: Context) {
        context.coordinator.update(parent: self, popup: popup)
    }

    /// The same 13 pt medium label as every toolbar control.
    private var popupFont: NSFont {
        NSFont.systemFont(
            ofSize: interfaceMenuFontSize + RuneControlSize.large.labelRelativeSize,
            weight: .medium
        )
    }

    @MainActor
    final class Coordinator: NSObject, NSMenuDelegate {
        private struct Projection {
            let options: [Option]
            let selection: Value
        }

        var parent: LogToolbarPopupPicker
        private(set) var displayedOptions: [Option] = []
        private var trackedOptions: [Option] = []
        private var deferredProjection: Projection?
        private var pendingUserSelection: Value?
        private var isMenuTracking = false
        private var isAwaitingMenuAction = false
        private var menuCloseGeneration: UInt64 = 0
        private weak var popup: NSPopUpButton?

        init(parent: LogToolbarPopupPicker) {
            self.parent = parent
        }

        func attach(to popup: NSPopUpButton) {
            self.popup = popup
            // Drawn on the shared toolbar surface (RuneToolbarControlSurface):
            // the popup itself is borderless and keeps only its title and arrows.
            popup.controlSize = .regular
            popup.isBordered = false
            (popup.cell as? NSPopUpButtonCell)?.arrowPosition = .arrowAtCenter
            popup.setContentHuggingPriority(.defaultLow, for: .horizontal)
            popup.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
            popup.target = self
            popup.action = #selector(selectionChanged(_:))
            popup.menu?.delegate = self
            update(parent: parent, popup: popup)
        }

        func update(parent: LogToolbarPopupPicker, popup: NSPopUpButton) {
            self.parent = parent
            self.popup = popup
            popup.menu?.delegate = self
            popup.font = parent.popupFont
            popup.setAccessibilityLabel(parent.accessibilityLabel)

            let projection = Projection(
                options: parent.options,
                selection: parent.selection
            )
            guard !isMenuTracking, !isAwaitingMenuAction else {
                deferredProjection = projection
                return
            }
            apply(projection, to: popup)
        }

        func menuWillOpen(_ menu: NSMenu) {
            guard let popup, popup.menu === menu else { return }
            if isAwaitingMenuAction {
                finishDeferredProjection(on: popup)
            }
            menuCloseGeneration &+= 1
            isMenuTracking = true
            isAwaitingMenuAction = false
            trackedOptions = displayedOptions
            deferredProjection = nil
        }

        func menuDidClose(_ menu: NSMenu) {
            guard let popup, popup.menu === menu else { return }
            isMenuTracking = false
            isAwaitingMenuAction = true
            menuCloseGeneration &+= 1
            let generation = menuCloseGeneration

            // AppKit can close the menu before delivering its target/action. Waiting one
            // main-loop turn keeps the displayed option snapshot alive for that action.
            DispatchQueue.main.async { [weak self, weak popup] in
                guard let self, let popup,
                      self.menuCloseGeneration == generation,
                      self.isAwaitingMenuAction else {
                    return
                }
                self.finishDeferredProjection(on: popup)
            }
        }

        @objc func selectionChanged(_ sender: NSPopUpButton) {
            let index = sender.indexOfSelectedItem
            let actionOptions = (isMenuTracking || isAwaitingMenuAction)
                ? trackedOptions
                : displayedOptions
            guard actionOptions.indices.contains(index) else { return }
            let option = actionOptions[index]
            setSelectedOptionHelp(option.title, on: sender)
            let value = option.value
            pendingUserSelection = value
            parent.selection = value
        }

        func finishDeferredProjection(on popup: NSPopUpButton) {
            menuCloseGeneration &+= 1
            isMenuTracking = false
            isAwaitingMenuAction = false
            let projection = deferredProjection ?? Projection(
                options: parent.options,
                selection: parent.selection
            )
            deferredProjection = nil
            apply(projection, to: popup)
            trackedOptions = []
        }

        private func apply(_ projection: Projection, to popup: NSPopUpButton) {
            let protectedSelection: Value
            if let pendingUserSelection {
                if projection.selection == pendingUserSelection {
                    protectedSelection = pendingUserSelection
                    self.pendingUserSelection = nil
                } else if projection.options.contains(where: { $0.value == pendingUserSelection }) {
                    protectedSelection = pendingUserSelection
                } else {
                    protectedSelection = projection.selection
                    self.pendingUserSelection = nil
                }
            } else {
                protectedSelection = projection.selection
            }

            let titles = projection.options.map(\.title)
            if popup.itemTitles != titles {
                popup.removeAllItems()
                popup.addItems(withTitles: titles)
            }
            displayedOptions = projection.options
            if let selectedIndex = projection.options.firstIndex(where: {
                $0.value == protectedSelection
            }) {
                popup.selectItem(at: selectedIndex)
                setSelectedOptionHelp(projection.options[selectedIndex].title, on: popup)
            } else {
                popup.select(nil)
                setSelectedOptionHelp(nil, on: popup)
            }
            popup.isEnabled = !projection.options.isEmpty
        }

        private func setSelectedOptionHelp(_ text: String?, on popup: NSPopUpButton) {
            popup.toolTip = text
            popup.setAccessibilityHelp(text)
        }
    }
}

private struct LogToolbarStatusIndicator: View {
    let statusText: String
    let isTailModeEnabled: Bool
    let isStreamPaused: Bool
    @Environment(\.runeThemePalette) private var runeThemePalette

    var body: some View {
        Image(systemName: isTailModeEnabled && !isStreamPaused ? "pause.fill" : "play.fill")
            .foregroundStyle(statusColor)
            .overlay(alignment: .topTrailing) {
                Circle()
                    .fill(statusColor)
                    .frame(width: 4, height: 4)
                    .offset(x: 5, y: -3)
                    .accessibilityHidden(true)
            }
    }

    private var statusColor: Color {
        let normalized = statusText.lowercased()
        if normalized.contains("failed") || normalized.contains("error") {
            return RuneSemanticColorRole.danger.color(in: runeThemePalette)
        }
        if normalized.contains("loading") || normalized.contains("reloading") {
            return RuneSemanticColorRole.info.color(in: runeThemePalette)
        }
        if isTailModeEnabled && isStreamPaused {
            return RuneSemanticColorRole.warning.color(in: runeThemePalette)
        }
        guard isTailModeEnabled else {
            return runeThemePalette?.secondaryText ?? Color.secondary
        }
        return RuneSemanticColorRole.success.color(in: runeThemePalette)
    }
}

private struct LogToolbarSourceSummary: View {
    let title: String
    let values: [String]
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded

    var body: some View {
        if isEmbedded {
            // In a bar the values speak for themselves; the title stays as help.
            sourceLabel
                .frame(minWidth: 0, maxWidth: .infinity, alignment: .leading)
                .accessibilityLabel(summaryText)
        } else {
            labelledBody
        }
    }

    private var sourceLabel: some View {
        Label(joinedValues, systemImage: "square.stack.3d.forward.dottedline")
            .runeInterfaceFont(relativeSize: -1, weight: .medium)
            .foregroundStyle(runeThemePalette?.foreground ?? Color.primary)
            .lineLimit(1)
            .truncationMode(.middle)
            .help(summaryText)
    }

    private var labelledBody: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            Text(title.uppercased())
                .runeInterfaceFont(relativeSize: -2, weight: .bold)
                .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                .lineLimit(1)
                .tracking(0.3)

            Label(joinedValues, systemImage: "square.stack.3d.forward.dottedline")
                .runeInterfaceFont(relativeSize: -1, weight: .medium)
                .foregroundStyle(runeThemePalette?.foreground ?? Color.primary)
                .lineLimit(1)
                .truncationMode(.middle)
                .help(summaryText)
        }
        .frame(width: 240, alignment: .leading)
        .fixedSize(horizontal: true, vertical: false)
        .accessibilityLabel(summaryText)
    }

    private var joinedValues: String {
        values.joined(separator: ", ")
    }

    private var summaryText: String {
        language.text(.logsSourceSummaryHelp, ["title": title, "values": joinedValues])
    }
}

struct ResourceStructuredLogSummaryPanel: View {
    let summary: ResourceStructuredLogSummary
    let onSearchFieldSample: (ResourceStructuredLogField, String) -> Void
    let onSearchDuplicate: (ResourceDuplicateLogLine) -> Void
    var presentationStyle: ResourceLogsPresentationStyle = .regular
    @State private var isCompactSummaryExpanded = false
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @Environment(\.runeThemePalette) private var runeThemePalette

    var body: some View {
        if hasInsights {
            summaryContent
                .accessibilityLabel(summarySubtitle)
        }
    }

    var hasInsights: Bool {
        summary.isStructured || !summary.duplicateLines.isEmpty
    }

    @ViewBuilder
    private var summaryContent: some View {
        if ResourceLogsLayoutMetrics.startsWithStructuredSummaryCollapsed(for: presentationStyle) {
            RuneDisclosureSection(
                language.text(.logsInsightsTitleWithSummary, ["title": summaryTitle, "summary": summarySubtitle]),
                isExpanded: $isCompactSummaryExpanded
            ) {
                summaryDetails
                    .padding(.top, RuneSpacing.xs)
            } label: {
                summaryHeader
            }
        } else {
            ScrollView(.horizontal, showsIndicators: false) {
                HStack(alignment: .center, spacing: RuneSpacing.xs) {
                    summaryHeader
                    summaryControlContent
                }
                .fixedSize(horizontal: true, vertical: false)
            }
            .frame(
                maxWidth: .infinity,
                minHeight: ResourceLogsLayoutMetrics.insightsRowHeight,
                maxHeight: ResourceLogsLayoutMetrics.insightsRowHeight,
                alignment: .leading
            )
        }
    }

    private var summaryHeader: some View {
        RuneInspectorControlGridRow {
            Image(systemName: summary.isStructured ? "curlybraces" : "text.line.first.and.arrowtriangle.forward")
                .runeText(.microEmphasis)
                .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
        } content: {
            HStack(alignment: .center, spacing: RuneSpacing.xs) {
                Text(summaryTitle)
                    .runeText(.microEmphasis)
                    .foregroundStyle(runeThemePalette?.foreground ?? Color.primary)

                Text(summarySubtitle)
                    .runeText(.micro)
                    .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                    .lineLimit(1)
                    .truncationMode(.middle)
            }
        }
        .fixedSize(horizontal: true, vertical: false)
    }

    private var summaryDetails: some View {
        ScrollView(.horizontal, showsIndicators: false) {
            HStack(alignment: .center, spacing: RuneSpacing.tight) {
                summaryControlContent
            }
            .fixedSize(horizontal: true, vertical: false)
        }
        .frame(minHeight: ResourceLogsLayoutMetrics.insightsRowHeight, alignment: .leading)
    }

    @ViewBuilder
    private var summaryControlContent: some View {
        ForEach(summary.fields.prefix(6), id: \.key) { field in
            fieldMenu(field)
        }

        if !summary.fields.isEmpty, !summary.duplicateLines.isEmpty {
            Rectangle()
                .fill(runeThemePalette?.divider ?? Color(nsColor: .separatorColor).opacity(0.35))
                .frame(width: 1, height: 16)
        }

        ForEach(summary.duplicateLines.prefix(4), id: \.fingerprint) { duplicate in
            Button {
                onSearchDuplicate(duplicate)
            } label: {
                Label(language.text(.logsDuplicateRepeatCount, count: duplicate.count), systemImage: "square.stack.3d.up")
                    .labelStyle(.titleAndIcon)
                    .monospacedDigit()
                    .padding(.horizontal, RuneSpacing.xs)
            }
            .buttonStyle(RuneCompactButtonStyle())
            .help(language.text(.logsSearchRepeatedLineHelp, ["line": duplicate.fingerprint]))
        }
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private var summaryTitle: String {
        language.text(summary.isStructured ? .logsStructuredLogs : .logsRepeatedLines)
    }

    private var summarySubtitle: String {
        if summary.isStructured {
            let percent = Int((summary.structuredRatio * 100).rounded())
            return language.text(.logsStructuredLineSummary, count: summary.totalLineCount, [
                "json": summary.jsonLineCount.formatted(.number.locale(language.numberLocale)),
                "percent": percent.formatted(.number.locale(language.numberLocale))
            ])
        }
        if let duplicate = summary.duplicateLines.first {
            return language.text(.logsTopDuplicateCount, count: duplicate.count)
        }
        return RuneLocalizedStrings.shared.string(
            .lineCount,
            count: summary.totalLineCount,
            language: language
        )
    }

    private func fieldMenu(_ field: ResourceStructuredLogField) -> some View {
        RuneToolbarMenu {
            ForEach(field.sampleValues, id: \.self) { value in
                Button {
                    onSearchFieldSample(field, value)
                } label: {
                    Text(value)
                }
            }
        } label: {
            Label("\(field.localizedTitle(language)) \(field.nonEmptyCount)", systemImage: "number")
        }
        .help(language.text(.logsSearchStructuredFieldHelp, ["field": field.localizedTitle(language)]))
    }
}

struct ResourceLogsPaneActions {
    let onReload: () -> Void
    let onSave: () -> Void
    var onSaveToExportFolder: () -> Void = {}
    var onSaveAndOpen: () -> Void = {}
    let onSaveVisibleZip: (String) -> Void
    var onSaveVisibleZipToExportFolder: (String) -> Void = { _ in }
    var onSaveVisibleZipAndOpen: (String) -> Void = { _ in }
    let onSaveFullZip: () -> Void
    var onSaveFullZipToExportFolder: () -> Void = {}
    var onSaveFullZipAndOpen: () -> Void = {}
    let onSaveAllPodsZip: () -> Void
    var onSaveAllPodsZipToExportFolder: () -> Void = {}
    var onSaveAllPodsZipAndOpen: () -> Void = {}
    let onCopySelection: () -> Void
    let onCopyAll: () -> Void
    let onToggleStreamPause: () -> Void
}

private struct ResourceLogsPaneSourceAdapter {
    let selectedContainer: Binding<String>
    let podOptions: [PodSummary]
    let selectedPodID: Binding<String>?
    let isFavoritePod: (PodSummary) -> Bool
    let onToggleFavoritePod: (PodSummary) -> Void
    let showsContainerPicker: Bool
    let containerOptions: [String]
    let sourcePanelTitle: String?
    let sourcePanelValues: [String]
    let emptyMessage: String
    let noMatchesMessage: String

    static func pod(
        selectedContainer: Binding<String>,
        podOptions: [PodSummary],
        selectedPodID: Binding<String>?,
        isFavoritePod: @escaping (PodSummary) -> Bool,
        onToggleFavoritePod: @escaping (PodSummary) -> Void,
        showsContainerPicker: Bool,
        containerOptions: [String]
    ) -> Self {
        Self(
            selectedContainer: selectedContainer,
            podOptions: podOptions,
            selectedPodID: selectedPodID,
            isFavoritePod: isFavoritePod,
            onToggleFavoritePod: onToggleFavoritePod,
            showsContainerPicker: showsContainerPicker,
            containerOptions: containerOptions,
            sourcePanelTitle: nil,
            sourcePanelValues: [],
            emptyMessage: RuneLanguage.current.text(.logsPodEmptyMessage),
            noMatchesMessage: RuneLanguage.current.text(.logsPodNoMatchesMessage)
        )
    }

    static func unified(podNames: [String]) -> Self {
        Self(
            selectedContainer: .constant(""),
            podOptions: [],
            selectedPodID: nil,
            isFavoritePod: { _ in false },
            onToggleFavoritePod: { _ in },
            showsContainerPicker: false,
            containerOptions: [],
            sourcePanelTitle: RuneLanguage.current.text(.pods),
            sourcePanelValues: podNames,
            emptyMessage: RuneLanguage.current.text(.logsUnifiedEmptyMessage),
            noMatchesMessage: RuneLanguage.current.text(.logsUnifiedNoMatchesMessage)
        )
    }
}

struct ResourceLogsExplorePanel: View {
    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded
    @Environment(\.runeLanguage) private var language
    @Binding var searchQuery: String
    @Binding var searchMatchCase: Bool
    @Binding var selectedSearchMatchIndex: Int
    let searchFocusRequestID: Int
    let searchResult: ResourceLogSearchResult?
    let structuredSummary: ResourceStructuredLogSummary
    let showsInsights: Bool
    let presentationStyle: ResourceLogsPresentationStyle
    let placeholder: String
    let findHelp: String
    let matchCaseHelp: String
    let onSearchFieldSample: (ResourceStructuredLogField, String) -> Void
    let onSearchDuplicate: (ResourceDuplicateLogLine) -> Void
    var onSearchNavigate: () -> Void = {}

    var body: some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorControlRowSpacing) {
            ResourceLogsSearchBar(
                query: $searchQuery,
                matchCase: $searchMatchCase,
                selectedMatchIndex: $selectedSearchMatchIndex,
                focusRequestID: searchFocusRequestID,
                searchSummary: searchResult,
                placeholder: placeholder,
                findHelp: findHelp,
                matchCaseHelp: matchCaseHelp,
                onNavigate: onSearchNavigate
            )

            if showsInsights && (structuredSummary.isStructured || !structuredSummary.duplicateLines.isEmpty) {
                ResourceStructuredLogSummaryPanel(
                    summary: structuredSummary,
                    onSearchFieldSample: onSearchFieldSample,
                    onSearchDuplicate: onSearchDuplicate,
                    presentationStyle: presentationStyle
                )
            }
        }
        .modifier(ResourceLogsExploreChrome(isEmbedded: isEmbedded))
        .accessibilityElement(children: .contain)
        .accessibilityLabel(language.text(.logsSearchAndInsightsAccessibility))
    }
}

/// Inside the log document's header bar the search sits directly in the bar.
private struct ResourceLogsExploreChrome: ViewModifier {
    let isEmbedded: Bool

    func body(content: Content) -> some View {
        if isEmbedded {
            content
                .frame(maxWidth: .infinity, alignment: .leading)
        } else {
            content
                .padding(.horizontal, RuneUILayoutMetrics.inspectorControlContentInset)
                .padding(.vertical, RuneUILayoutMetrics.inspectorControlSurfaceVerticalPadding)
                .frame(maxWidth: .infinity, alignment: .leading)
                .background(RuneSurfaceBackground(kind: .inset))
        }
    }
}

actor ResourceLogsLatestWorkLane<Output: Sendable> {
    private var generation: UInt64 = 0
    private var currentTask: Task<Output, Error>?

    func run(
        priority: TaskPriority,
        operation: @escaping @Sendable () throws -> Output
    ) async throws -> Output {
        generation &+= 1
        let requestedGeneration = generation

        if let currentTask {
            currentTask.cancel()
            _ = await currentTask.result
        }

        try Task.checkCancellation()
        guard requestedGeneration == generation else { throw CancellationError() }

        let workTask = Task.detached(priority: priority) {
            try Task.checkCancellation()
            let output = try operation()
            try Task.checkCancellation()
            return output
        }
        currentTask = workTask

        let output = try await withTaskCancellationHandler {
            try await workTask.value
        } onCancel: {
            workTask.cancel()
        }

        try Task.checkCancellation()
        guard requestedGeneration == generation else { throw CancellationError() }
        currentTask = nil
        return output
    }

    func cancel() {
        generation &+= 1
        currentTask?.cancel()
    }
}

private struct ResourceLogsInspectorPaneCore: View {
    @Binding var selectedLogPreset: PodLogPreset
    @Binding var includePreviousLogs: Bool
    @Binding var isTailModeEnabled: Bool
    @Binding var isStreamPaused: Bool
    let isLoadingLogs: Bool
    let isLoadingResources: Bool
    let errorMessage: String?
    let statusText: String
    let source: ResourceLogsPaneSourceAdapter
    let presentationStyle: ResourceLogsPresentationStyle
    @RuneLongText var logText: String
    let readOnlyResetID: String
    let actions: ResourceLogsPaneActions
    @RuneSetting(RuneSettingsKeys.simpleMode) private var simpleMode = false
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @Environment(\.runeSurfaceTabs) private var surfaceTabs
    /// Insights (structured fields, repeated lines) sit in a slim line at the
    /// bottom of the log. Closing it is remembered, and the More menu shows
    /// it again.
    @RuneSetting(RuneSettingsKeys.logsShowInsights) private var showsInsightsSetting = true
    @State private var searchQuery = ""
    @State private var searchMatchCase = false
    @State private var searchUsesRegex = false
    /// Whether the query only marks matches, or shows or hides their lines.
    @State private var lineFilterMode: ResourceLogLineFilterMode = .highlight
    @State private var shownLevels: RuneLogLevelSet = .all
    /// The source line of the selected match while a filter change is
    /// computed, so the same match stays selected.
    @State private var filterAnchorSourceLine: Int?
    @RuneSetting(RuneSettingsKeys.logsTintLevels) private var tintsLogLevels = true
    @State private var selectedSearchMatchIndex = 0
    @State private var searchNavigationSequence = 0
    @State private var searchFocusRequestID = 0
    @State private var searchResult = ResourceLogSearchResult.make(text: "", query: "")
    @State private var searchTask: Task<Void, Never>?
    @State private var searchLifecycleGeneration = 0
    @State private var searchWorkLane =
        RuneSingleFlightLatestPendingWorkLane<ResourceLogSearchResult>()
    @State private var searchSubmission = ResourceLogSearchSubmission()
    @State private var isInitialSearchNavigationPending = false
    @State private var structuredLogSummary = ResourceStructuredLogAnalyzer.analyze(text: "")
    @State private var structuredSummaryTask: Task<Void, Never>?
    @State private var structuredSummaryWorkLane = ResourceLogsLatestWorkLane<ResourceStructuredLogSummary>()

    var body: some View {
        let activeSearchResult = searchResult.isSearchNavigableSnapshot(
            for: logText,
            options: searchOptions
        ) ? searchResult : nil
        let renderSearchResult = searchResult.isRenderableSnapshot(for: logText)
            ? searchResult
            : nil
        let resolvedSearchMatchIndex = activeSearchResult?.clampedMatchIndex(selectedSearchMatchIndex) ?? 0

        // One framed log document: source, actions and search in a bar
        // attached to its top edge, any tabs that switch the log on that
        // edge, the output below. No cards inside.
        // One framed log document: a
        // two-row header attached to its top edge (source and range; follow,
        // reload, search, save, more), any tabs that switch the log on that
        // edge, the output, and insights as a slim line at the bottom.
        let hiddenLineCount = renderSearchResult?.hiddenLineCount ?? 0
        RuneDocumentFrame(
            showsTabs: surfaceTabs != nil,
            showsStatus: showsInsightsLine || renderSearchResult?.hidesLines == true
        ) {
            ResourceLogsToolbar(
                selectedLogPreset: $selectedLogPreset,
                includePreviousLogs: $includePreviousLogs,
                selectedContainer: source.selectedContainer,
                isTailModeEnabled: $isTailModeEnabled,
                isStreamPaused: $isStreamPaused,
                statusText: statusText,
                podOptions: source.podOptions,
                selectedPodID: source.selectedPodID,
                isFavoritePod: source.isFavoritePod,
                onToggleFavoritePod: source.onToggleFavoritePod,
                presentationStyle: presentationStyle,
                showsContainerPicker: source.showsContainerPicker,
                containerOptions: source.containerOptions,
                sourceSummaryTitle: source.sourcePanelTitle,
                sourceSummaryValues: source.sourcePanelValues,
                visibleLogText: renderSearchResult.map { $0.hidesLines ? $0.shownDocumentText : logText } ?? logText,
                onReload: actions.onReload,
                onSave: actions.onSave,
                onSaveToExportFolder: actions.onSaveToExportFolder,
                onSaveAndOpen: actions.onSaveAndOpen,
                onSaveVisibleZip: actions.onSaveVisibleZip,
                onSaveVisibleZipToExportFolder: actions.onSaveVisibleZipToExportFolder,
                onSaveVisibleZipAndOpen: actions.onSaveVisibleZipAndOpen,
                onSaveFullZip: actions.onSaveFullZip,
                onSaveFullZipToExportFolder: actions.onSaveFullZipToExportFolder,
                onSaveFullZipAndOpen: actions.onSaveFullZipAndOpen,
                onSaveAllPodsZip: actions.onSaveAllPodsZip,
                onSaveAllPodsZipToExportFolder: actions.onSaveAllPodsZipToExportFolder,
                onSaveAllPodsZipAndOpen: actions.onSaveAllPodsZipAndOpen,
                onCopySelection: actions.onCopySelection,
                onCopyAll: {
                    // What is shown: the kept lines while a filter hides some.
                    if let renderSearchResult, renderSearchResult.hidesLines {
                        NSPasteboard.general.clearContents()
                        NSPasteboard.general.setString(renderSearchResult.displayedText, forType: .string)
                    } else {
                        actions.onCopyAll()
                    }
                },
                onToggleStreamPause: actions.onToggleStreamPause,
                interfaceLanguageRaw: interfaceLanguageRaw,
                searchField: AnyView(logSearchBar(activeSearchResult: activeSearchResult)),
                showsInsights: hasInsights ? $showsInsightsSetting : nil,
                tintsLogLevels: $tintsLogLevels
            )
            .id(interfaceLanguageRaw)
            .frame(maxWidth: .infinity, alignment: .leading)
        } tabs: {
            if let surfaceTabs {
                surfaceTabs
            }
        } content: {
            ResourceLogsOutputSurface(
                isLoadingLogs: isLoadingLogs,
                isLoadingResources: isLoadingResources,
                errorMessage: errorMessage,
                logText: logText,
                renderSearchResult: renderSearchResult,
                navigationSearchResult: activeSearchResult,
                selectedSearchMatchIndex: resolvedSearchMatchIndex,
                searchNavigationSequence: searchNavigationSequence,
                emptyTitle: t(.logsNoOutputTitle),
                emptyMessage: source.emptyMessage,
                noMatchesMessage: source.noMatchesMessage,
                readOnlyResetID: readOnlyResetID,
                onReload: actions.onReload,
                presentationStyle: presentationStyle,
                tintsLogLevels: tintsLogLevels,
                followsEnd: isTailModeEnabled && !isStreamPaused
            )
            .frame(maxWidth: .infinity, alignment: .leading)
        } status: {
            HStack(alignment: .firstTextBaseline, spacing: RuneSpacing.xs) {
                if renderSearchResult?.hidesLines == true {
                    ResourceLogsHiddenLinesNote(hiddenLineCount: hiddenLineCount) {
                        lineFilterMode = .highlight
                        shownLevels = .all
                    }
                    .layoutPriority(1)
                }
                if showsInsightsLine {
                    insightsLine
                } else {
                    Spacer(minLength: 0)
                }
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
        .onChange(of: searchQuery) { _, _ in
            selectedSearchMatchIndex = 0
            isInitialSearchNavigationPending =
                !searchQuery.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            scheduleSearch(
                for: logText,
                debounceNanoseconds: ResourceLogsLayoutMetrics.querySearchDebounceNanoseconds
            )
        }
        .onChange(of: searchMatchCase) { _, _ in
            restartSearchFromFirstMatch()
        }
        .onChange(of: searchUsesRegex) { _, _ in
            restartSearchFromFirstMatch()
        }
        .onChange(of: lineFilterMode) { _, _ in
            refilterKeepingSelectedMatch()
        }
        .onChange(of: shownLevels) { _, _ in
            refilterKeepingSelectedMatch()
        }
        .onChange(of: _logText) { _, newText in
            scheduleSearch(
                for: newText.wrappedValue,
                debounceNanoseconds: ResourceLogsLayoutMetrics.streamedTextSearchDebounceNanoseconds
            )
            scheduleStructuredSummary(for: newText.wrappedValue, debounced: true)
        }
        .onChange(of: simpleMode) { _, _ in
            scheduleStructuredSummary(for: logText, debounced: false)
        }
        .onAppear {
            isInitialSearchNavigationPending =
                !searchQuery.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            scheduleSearch(for: logText, debounceNanoseconds: 0)
            scheduleStructuredSummary(for: logText, debounced: false)
        }
        .onDisappear {
            searchLifecycleGeneration &+= 1
            searchTask?.cancel()
            structuredSummaryTask?.cancel()
            Task {
                await searchWorkLane.cancel()
                await structuredSummaryWorkLane.cancel()
            }
        }
    }

    private var searchOptions: ResourceLogSearchOptions {
        ResourceLogSearchOptions(
            query: searchQuery,
            matchCase: searchMatchCase,
            usesRegex: searchUsesRegex,
            lineFilter: lineFilterMode,
            shownLevels: shownLevels
        )
    }

    private var insightsLine: some View {
        HStack(alignment: .firstTextBaseline, spacing: RuneSpacing.xs) {
            ResourceStructuredLogSummaryPanel(
                summary: structuredLogSummary,
                onSearchFieldSample: { field, value in
                    applyLogSearchQuery(ResourceStructuredLogFieldSearch.query(field: field, value: value))
                },
                onSearchDuplicate: { duplicate in
                    applyLogSearchQuery(duplicate.fingerprint)
                },
                presentationStyle: .terminalCompact
            )
            .frame(maxWidth: .infinity, alignment: .leading)
            RuneIconButton(t(.logsHideInsights), systemImage: "xmark") {
                showsInsightsSetting = false
            }
        }
    }

    /// Match case or regex changed: the matches are new, so start at the first.
    private func restartSearchFromFirstMatch() {
        selectedSearchMatchIndex = 0
        isInitialSearchNavigationPending =
            !searchQuery.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        scheduleSearch(
            for: logText,
            debounceNanoseconds: ResourceLogsLayoutMetrics.querySearchDebounceNanoseconds
        )
    }

    /// Lines were shown or hidden: keep the selected match, or the nearest
    /// one, selected and in view.
    private func refilterKeepingSelectedMatch() {
        if searchResult.isRenderableSnapshot(for: logText) {
            filterAnchorSourceLine = searchResult.sourceLineNumber(ofMatch: selectedSearchMatchIndex)
        }
        isInitialSearchNavigationPending =
            !searchQuery.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        scheduleSearch(for: logText, debounceNanoseconds: 0)
    }

    private var showsInsightsLine: Bool {
        showsInsightsSetting && hasInsights
    }

    private var hasInsights: Bool {
        !simpleMode
            && (structuredLogSummary.isStructured || !structuredLogSummary.duplicateLines.isEmpty)
    }

    private func logSearchBar(activeSearchResult: ResourceLogSearchResult?) -> some View {
        ResourceLogsSearchBar(
            query: $searchQuery,
            matchCase: $searchMatchCase,
            usesRegex: $searchUsesRegex,
            lineFilter: $lineFilterMode,
            shownLevels: $shownLevels,
            selectedMatchIndex: $selectedSearchMatchIndex,
            focusRequestID: searchFocusRequestID,
            searchSummary: activeSearchResult,
            placeholder: t(.logsSearchPlaceholder),
            findHelp: t(.findInLogs),
            matchCaseHelp: t(.matchCase),
            onNavigate: {
                searchNavigationSequence &+= 1
            }
        )
    }

    private func scheduleStructuredSummary(for text: String, debounced: Bool) {
        structuredSummaryTask?.cancel()
        guard !simpleMode else {
            structuredLogSummary = ResourceStructuredLogAnalyzer.analyze(text: "")
            return
        }

        structuredSummaryTask = Task { @MainActor in
            if debounced {
                try? await Task.sleep(
                    nanoseconds: ResourceLogsLayoutMetrics.streamedTextSummaryDebounceNanoseconds
                )
            }
            guard !Task.isCancelled else { return }

            guard let summary = try? await structuredSummaryWorkLane.run(
                priority: .utility,
                operation: {
                    try ResourceStructuredLogAnalyzer.analyze(
                        text: text,
                        cancellationCheck: { try Task.checkCancellation() }
                    )
                }
            ) else { return }
            guard !Task.isCancelled, !simpleMode, RuneTextGrowth.isSame(logText, text) else { return }
            structuredLogSummary = summary
        }
    }

    private func scheduleSearch(for text: String, debounceNanoseconds: UInt64) {
        searchTask?.cancel()
        let requestedOptions = searchOptions
        let lifecycleGeneration = searchLifecycleGeneration
        let reusableTextIndex = RuneTextGrowth.isSame(searchResult.originalText, text) ? searchResult.fullTextIndex : nil
        let task = Task { @MainActor in
            if debounceNanoseconds > 0 {
                try? await Task.sleep(nanoseconds: debounceNanoseconds)
            }
            guard !Task.isCancelled,
                  searchLifecycleGeneration == lifecycleGeneration else {
                return
            }
            if debounceNanoseconds > 0 {
                searchTask = nil
            }

            // A search for other options is no longer wanted; one for the
            // same options on older text still is, and is left to finish.
            let replacesRunningSearch = searchSubmission.options != requestedOptions
            searchSubmission.options = requestedOptions
            // A followed log only gets lines at its end: the result on
            // screen is carried over and the new lines alone are read.
            let shownResult = searchResult
            guard let result = await searchWorkLane.submit(
                priority: .userInitiated,
                replacingRunningWork: replacesRunningSearch,
                operation: {
                    try ResourceLogSearchResult.makeForInspector(
                        text: text,
                        textIndex: reusableTextIndex,
                        previous: shownResult,
                        options: requestedOptions,
                        cancellationCheck: { try Task.checkCancellation() }
                    )
                }
            ) else { return }

            guard searchLifecycleGeneration == lifecycleGeneration,
                  searchOptions == requestedOptions else {
                return
            }
            searchResult = result
            if let anchor = filterAnchorSourceLine {
                filterAnchorSourceLine = nil
                selectedSearchMatchIndex = result.matchIndex(nearSourceLine: anchor) ?? 0
            } else {
                selectedSearchMatchIndex = result.clampedMatchIndex(selectedSearchMatchIndex)
            }
            if isInitialSearchNavigationPending {
                isInitialSearchNavigationPending = false
                searchNavigationSequence &+= 1
            }
        }
        if debounceNanoseconds > 0 {
            searchTask = task
        }
    }

    private func applyLogSearchQuery(_ query: String) {
        searchQuery = query
        searchFocusRequestID += 1
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func t(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: language)
    }
}

struct PodLogsInspectorPane: View {
    @Binding var selectedLogPreset: PodLogPreset
    @Binding var includePreviousLogs: Bool
    @Binding var selectedContainer: String
    @Binding var isTailModeEnabled: Bool
    @Binding var isStreamPaused: Bool
    let isLoadingLogs: Bool
    let isLoadingResources: Bool
    let errorMessage: String?
    let statusText: String
    var podOptions: [PodSummary] = []
    var selectedPodID: Binding<String>? = nil
    var isFavoritePod: (PodSummary) -> Bool = { _ in false }
    var onToggleFavoritePod: (PodSummary) -> Void = { _ in }
    var presentationStyle: ResourceLogsPresentationStyle = .regular
    var showsContainerPicker: Bool = true
    let containerOptions: [String]
    @RuneLongText var logText: String
    let readOnlyResetID: String
    let onReload: () -> Void
    let onSave: () -> Void
    var onSaveToExportFolder: () -> Void = {}
    var onSaveAndOpen: () -> Void = {}
    let onSaveVisibleZip: (String) -> Void
    var onSaveVisibleZipToExportFolder: (String) -> Void = { _ in }
    var onSaveVisibleZipAndOpen: (String) -> Void = { _ in }
    let onSaveFullZip: () -> Void
    var onSaveFullZipToExportFolder: () -> Void = {}
    var onSaveFullZipAndOpen: () -> Void = {}
    let onSaveAllPodsZip: () -> Void
    var onSaveAllPodsZipToExportFolder: () -> Void = {}
    var onSaveAllPodsZipAndOpen: () -> Void = {}
    let onCopySelection: () -> Void
    let onCopyAll: () -> Void
    let onToggleStreamPause: () -> Void

    var body: some View {
        ResourceLogsInspectorPaneCore(
            selectedLogPreset: $selectedLogPreset,
            includePreviousLogs: $includePreviousLogs,
            isTailModeEnabled: $isTailModeEnabled,
            isStreamPaused: $isStreamPaused,
            isLoadingLogs: isLoadingLogs,
            isLoadingResources: isLoadingResources,
            errorMessage: errorMessage,
            statusText: statusText,
            source: .pod(
                selectedContainer: $selectedContainer,
                podOptions: podOptions,
                selectedPodID: selectedPodID,
                isFavoritePod: isFavoritePod,
                onToggleFavoritePod: onToggleFavoritePod,
                showsContainerPicker: showsContainerPicker,
                containerOptions: containerOptions
            ),
            presentationStyle: presentationStyle,
            logText: logText,
            readOnlyResetID: readOnlyResetID,
            actions: actions
        )
    }

    private var actions: ResourceLogsPaneActions {
        ResourceLogsPaneActions(
            onReload: onReload,
            onSave: onSave,
            onSaveToExportFolder: onSaveToExportFolder,
            onSaveAndOpen: onSaveAndOpen,
            onSaveVisibleZip: onSaveVisibleZip,
            onSaveVisibleZipToExportFolder: onSaveVisibleZipToExportFolder,
            onSaveVisibleZipAndOpen: onSaveVisibleZipAndOpen,
            onSaveFullZip: onSaveFullZip,
            onSaveFullZipToExportFolder: onSaveFullZipToExportFolder,
            onSaveFullZipAndOpen: onSaveFullZipAndOpen,
            onSaveAllPodsZip: onSaveAllPodsZip,
            onSaveAllPodsZipToExportFolder: onSaveAllPodsZipToExportFolder,
            onSaveAllPodsZipAndOpen: onSaveAllPodsZipAndOpen,
            onCopySelection: onCopySelection,
            onCopyAll: onCopyAll,
            onToggleStreamPause: onToggleStreamPause
        )
    }
}

struct UnifiedResourceLogsInspectorPane: View {
    @Binding var selectedLogPreset: PodLogPreset
    @Binding var includePreviousLogs: Bool
    @Binding var isTailModeEnabled: Bool
    @Binding var isStreamPaused: Bool
    let isLoadingLogs: Bool
    let isLoadingResources: Bool
    let errorMessage: String?
    let statusText: String
    let podNames: [String]
    @RuneLongText var logText: String
    let readOnlyResetID: String
    let onReload: () -> Void
    let onSave: () -> Void
    var onSaveToExportFolder: () -> Void = {}
    var onSaveAndOpen: () -> Void = {}
    let onSaveVisibleZip: (String) -> Void
    var onSaveVisibleZipToExportFolder: (String) -> Void = { _ in }
    var onSaveVisibleZipAndOpen: (String) -> Void = { _ in }
    let onSaveFullZip: () -> Void
    var onSaveFullZipToExportFolder: () -> Void = {}
    var onSaveFullZipAndOpen: () -> Void = {}
    let onSaveAllPodsZip: () -> Void
    var onSaveAllPodsZipToExportFolder: () -> Void = {}
    var onSaveAllPodsZipAndOpen: () -> Void = {}
    let onCopySelection: () -> Void
    let onCopyAll: () -> Void
    let onToggleStreamPause: () -> Void

    var body: some View {
        ResourceLogsInspectorPaneCore(
            selectedLogPreset: $selectedLogPreset,
            includePreviousLogs: $includePreviousLogs,
            isTailModeEnabled: $isTailModeEnabled,
            isStreamPaused: $isStreamPaused,
            isLoadingLogs: isLoadingLogs,
            isLoadingResources: isLoadingResources,
            errorMessage: errorMessage,
            statusText: statusText,
            source: .unified(podNames: podNames),
            presentationStyle: .regular,
            logText: logText,
            readOnlyResetID: readOnlyResetID,
            actions: actions
        )
    }

    private var actions: ResourceLogsPaneActions {
        ResourceLogsPaneActions(
            onReload: onReload,
            onSave: onSave,
            onSaveToExportFolder: onSaveToExportFolder,
            onSaveAndOpen: onSaveAndOpen,
            onSaveVisibleZip: onSaveVisibleZip,
            onSaveVisibleZipToExportFolder: onSaveVisibleZipToExportFolder,
            onSaveVisibleZipAndOpen: onSaveVisibleZipAndOpen,
            onSaveFullZip: onSaveFullZip,
            onSaveFullZipToExportFolder: onSaveFullZipToExportFolder,
            onSaveFullZipAndOpen: onSaveFullZipAndOpen,
            onSaveAllPodsZip: onSaveAllPodsZip,
            onSaveAllPodsZipToExportFolder: onSaveAllPodsZipToExportFolder,
            onSaveAllPodsZipAndOpen: onSaveAllPodsZipAndOpen,
            onCopySelection: onCopySelection,
            onCopyAll: onCopyAll,
            onToggleStreamPause: onToggleStreamPause
        )
    }
}

/// What the log surface shows. Lines already read stay on screen whatever
/// happens next: more are being fetched, a list refreshes, or a read fails.
/// A failed read then says so above the lines instead of replacing them.
enum ResourceLogsOutputPresentation: Equatable {
    case loading
    case error(String)
    case empty
    case document(error: String?)

    static func resolve(hasLines: Bool, isLoading: Bool, errorMessage: String?) -> ResourceLogsOutputPresentation {
        if hasLines { return .document(error: errorMessage) }
        if isLoading { return .loading }
        if let errorMessage { return .error(errorMessage) }
        return .empty
    }
}

struct ResourceLogsOutputSurface: View {
    let isLoadingLogs: Bool
    let isLoadingResources: Bool
    let errorMessage: String?
    @RuneLongText var logText: String
    let renderSearchResult: ResourceLogSearchResult?
    let navigationSearchResult: ResourceLogSearchResult?
    let selectedSearchMatchIndex: Int
    let searchNavigationSequence: Int
    let emptyTitle: String
    let emptyMessage: String
    let noMatchesMessage: String
    let readOnlyResetID: String
    let onReload: () -> Void
    let presentationStyle: ResourceLogsPresentationStyle
    var tintsLogLevels = false
    /// Following the log: the newest line stays in view.
    var followsEnd = false
    @Environment(\.runeLanguage) private var language

    var body: some View {
        InspectorTextSurface(
            minHeight: ResourceLogsLayoutMetrics.outputMinimumHeight(for: presentationStyle)
        ) {
            Group {
                // Following a log reloads it every few seconds, and a list
                // refresh sets the resources flag. Swapping the document for
                // a placeholder or an error each time blinked and lost the
                // scroll position.
                switch ResourceLogsOutputPresentation.resolve(
                    hasLines: !logText.allSatisfy(\.isWhitespace),
                    isLoading: isLoadingLogs || isLoadingResources,
                    errorMessage: errorMessage
                ) {
                case .loading:
                    ResourceLogsLoadingPlaceholder()
                case let .error(message):
                    ResourceLogsErrorView(message: message, onReload: onReload)
                case .empty:
                    ResourceLogsEmptyPlaceholder(title: emptyTitle, message: emptyMessage)
                case let .document(error):
                    VStack(alignment: .leading, spacing: 0) {
                        if let error {
                            ResourceLogsFailedReadNotice(message: error, onReload: onReload)
                        }
                        if let renderSearchResult, renderSearchResult.hidesLines, renderSearchResult.shownLineCount == 0 {
                            ResourceLogsEmptyPlaceholder(
                                title: language.text(.logsNoLinesShownTitle),
                                message: language.text(.logsAllLinesHiddenMessage)
                            )
                        } else {
                            document
                        }
                    }
                }
            }
        }
        .layoutPriority(presentationStyle == .terminalCompact ? 1 : 0)
    }

    private var document: some View {
        let outputResetID = "\(readOnlyResetID):logs"
        let usesLargeTextSurface =
            ResourceLogsDeferredRenderingPolicy.shouldDeferOutputMount(for: logText)
        // While a filter hides lines, the document is the kept lines; the
        // search ranges are counted in them.
        let documentText = renderSearchResult.map { $0.hidesLines ? $0.shownDocumentText : logText } ?? logText
        return InspectorReadOnlyTextView(
            text: documentText,
            resetID: outputResetID,
            resetScrollOnExternalChange: false,
            contentStyle: .ansiLogs,
            usesLargeTextSurface: usesLargeTextSurface,
            allowsAutomaticLargeTextSurface: false,
            largeTextIndex: renderSearchResult?.textIndex,
            largeTextScrollTargetLine: navigationSearchResult?.matchLineNumber(selectedIndex: selectedSearchMatchIndex),
            largeTextScrollTargetRevision: navigationSearchResult?.largeTextNavigationRevision(
                selectedIndex: selectedSearchMatchIndex,
                sequence: searchNavigationSequence
            ),
            largeTextScrollsOnTargetLineChange: false,
            largeTextShowsLineNumbers: false,
            searchQuery: navigationSearchResult?.query ?? "",
            searchMatchCase: navigationSearchResult?.matchCase ?? false,
            selectedSearchMatchIndex: selectedSearchMatchIndex,
            searchMatchRanges: navigationSearchResult?.matchRanges ?? [],
            searchNavigationRevision: searchNavigationSequence,
            tintsLogLevels: tintsLogLevels,
            followsEnd: followsEnd
        )
    }
}

/// The options of the search last handed to the work lane. A reference, so
/// noting them redraws nothing.
@MainActor
final class ResourceLogSearchSubmission {
    var options: ResourceLogSearchOptions?
}

/// The status line's note while a filter hides lines: how many, and a way
/// to show them all again.
struct ResourceLogsHiddenLinesNote: View {
    let hiddenLineCount: Int
    let onShowAll: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: RuneSpacing.xs) {
            Label {
                Text(language.text(.logsHiddenLinesNote, count: hiddenLineCount))
                    .monospacedDigit()
            } icon: {
                Image(systemName: "line.3.horizontal.decrease")
            }
            .runeText(.caption)
            .foregroundStyle(.runeSecondary)
            .lineLimit(1)
            .fixedSize(horizontal: true, vertical: false)
            Button(language.text(.logsShowAllLines), action: onShowAll)
                .buttonStyle(RuneCompactButtonStyle())
                .fixedSize()
                .accessibilityIdentifier("log-show-all-lines")
        }
        .accessibilityElement(children: .contain)
    }
}

enum ResourceLogsDeferredRenderingPolicy {
    static let deferredOutputThreshold = 250_000

    static func shouldDeferOutputMount(for result: ResourceLogSearchResult) -> Bool {
        result.displayedText.utf8.count > deferredOutputThreshold
    }

    /// Matches the indexed policy while a fresh index is pending, including payloads
    /// made up of relatively few very wide lines.
    static func shouldDeferOutputMount(for text: String) -> Bool {
        text.utf8.count > deferredOutputThreshold
    }
}

struct ResourceLogsSearchBar: View {
    @Binding var query: String
    @Binding var matchCase: Bool
    var usesRegex: Binding<Bool> = .constant(false)
    /// Whether the query marks matches, or shows or hides their lines.
    var lineFilter: Binding<ResourceLogLineFilterMode> = .constant(.highlight)
    /// The levels whose lines show, and whether lines are tinted by level;
    /// nil where the log has no level controls.
    var shownLevels: Binding<RuneLogLevelSet>? = nil
    @Binding var selectedMatchIndex: Int
    let focusRequestID: Int
    let searchSummary: ResourceLogSearchResult?
    let placeholder: String
    let findHelp: String
    let matchCaseHelp: String
    var onNavigate: () -> Void = {}
    @RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw =
        RuneSettingsKeys.interfaceLanguageDefault
    @State private var isJumpPopoverPresented = false
    @State private var jumpText = ""
    @State private var jumpMatchCount = 0
    @FocusState private var isSearchFocused: Bool
    @Environment(\.runeThemePalette) private var runeThemePalette

    var body: some View {
        // The options menu is wider than the grid's 24 pt accessory column
        // (magnifier and chevron), so the row is a plain stack.
        HStack(alignment: .center, spacing: RuneSpacing.tight) {
            optionsMenu
            HStack(spacing: RuneSpacing.hairline) {
                TextField(
                    "",
                    text: $query,
                    prompt: Text(placeholder)
                        .foregroundStyle(runeThemePalette?.mutedText ?? Color.secondary)
                )
                .textFieldStyle(.plain)
                .runeInterfaceFont(relativeSize: RuneControlSize.large.labelRelativeSize)
                .foregroundStyle(runeThemePalette?.foreground ?? Color.primary)
                .tint(runeThemePalette?.accent ?? Color.accentColor)
                .focused($isSearchFocused)
                .frame(
                    minWidth: ResourceLogsLayoutMetrics.searchFieldMinimumWidth,
                    idealWidth: ResourceLogsLayoutMetrics.searchFieldIdealWidth,
                    maxWidth: .infinity
                )
                .layoutPriority(1)
                .accessibilityLabel(language.text(.searchLogs))
                .accessibilityIdentifier("resource-log-search-input")
                .onSubmit {
                    selectNextMatch()
                }
                .onKeyPress(.return, phases: .down) { press in
                    guard press.modifiers.contains(.shift) else { return .ignored }
                    selectPreviousMatch()
                    return .handled
                }
                .runeTextInputCursor()

                searchAccessories
                    .layoutPriority(2)
            }
        }
        .frame(
            minWidth: ResourceLogsLayoutMetrics.searchChromeMinimumWidth,
            idealWidth: ResourceLogsLayoutMetrics.searchChromeIdealWidth,
            maxWidth: .infinity,
            minHeight: ResourceLogsLayoutMetrics.searchChromeHeight,
            maxHeight: ResourceLogsLayoutMetrics.searchChromeHeight,
            alignment: .leading
        )
        .background(RuneSurfaceBackground(kind: .editor))
        .background { matchStepShortcuts }
        .runePointerCursor()
        .onChange(of: focusRequestID) { _, _ in
            isSearchFocused = true
        }
        .onChange(of: query) { _, _ in
            isJumpPopoverPresented = false
        }
        .onChange(of: matchCase) { _, _ in
            isJumpPopoverPresented = false
        }
        .onChange(of: usesRegex.wrappedValue) { _, _ in
            isJumpPopoverPresented = false
        }
        .transaction { transaction in
            transaction.animation = nil
        }
        .accessibilityElement(children: .contain)
        .accessibilityLabel(language.text(.logsFindControlsAccessibility))
        .accessibilityIdentifier("resource-log-search-chrome")
    }

    /// Match case and regular expression, then the line filter and levels as
    /// submenus whose titles say the current choice ("Line filter:
    /// Highlight", "Levels: All"). Nothing is checked by default: a checkmark
    /// means an option is in effect (HIG, Menus), as in Console and Mail.
    private var optionsMenu: some View {
        RuneFieldOptionsMenu(title: language.text(.logsSearchOptions), isActive: hasActiveOptions) {
            Toggle(language.text(.matchCase), isOn: $matchCase)
            Toggle(language.text(.logsRegularExpression), isOn: usesRegex)
            Divider()
            Menu(menuValueTitle(.logsLineFilter, lineFilterShortTitle)) {
                Picker(language.text(.logsLineFilter), selection: lineFilter) {
                    Text(language.text(.logsHighlightMatches)).tag(ResourceLogLineFilterMode.highlight)
                    Text(language.text(.logsShowMatchingLines)).tag(ResourceLogLineFilterMode.showMatching)
                    Text(language.text(.logsHideMatchingLines)).tag(ResourceLogLineFilterMode.hideMatching)
                }
                .pickerStyle(.inline)
                .labelsHidden()
            }
            if let shownLevels {
                Menu(menuValueTitle(.logsLevels, ResourceLogLevelsMenuItems.summary(shownLevels.wrappedValue, language: language))) {
                    ResourceLogLevelsMenuItems(shownLevels: shownLevels)
                }
            }
        }
        .accessibilityIdentifier("resource-log-search-options")
    }

    private func menuValueTitle(_ title: RuneLocalizedStringKey, _ value: String) -> String {
        language.text(.logsMenuValueTitle, ["title": language.text(title), "value": value])
    }

    private var lineFilterShortTitle: String {
        switch lineFilter.wrappedValue {
        case .highlight: language.text(.logsLineFilterShortHighlight)
        case .showMatching: language.text(.logsLineFilterShortOnlyMatching)
        case .hideMatching: language.text(.logsLineFilterShortHideMatching)
        }
    }

    private var hasActiveOptions: Bool {
        matchCase || usesRegex.wrappedValue || lineFilter.wrappedValue != .highlight
            || (shownLevels.map { $0.wrappedValue != .all } ?? false)
    }

    private var searchAccessories: some View {
        ResourceLogSearchAccessories(
            hasQuery: !normalizedQuery.isEmpty,
            hasMatches: searchSummary?.hasMatches == true,
            status: matchStatusText,
            statusLabel: matchStatusAccessibilityLabel,
            statusColor: matchStatusColor,
            statusHelp: patternProblemText ?? hiddenMatchCount.map { language.text(.logsHiddenMatchCount, count: $0) },
            compactStatus: hiddenMatchCount.map { $0.formatted(.number.locale(language.numberLocale)) }
        ) { action in
            switch action {
            case .clear: query = ""
            case .previous: selectPreviousMatch()
            case .next: selectNextMatch()
            case .jump:
                if let searchSummary { prepareJumpPopover(for: searchSummary) }
            }
        }
        .frame(width: ResourceLogSearchAccessories.width, height: RuneUILayoutMetrics.iconButtonSize)
        .popover(isPresented: $isJumpPopoverPresented, arrowEdge: .bottom) {
            if jumpMatchCount > 0 { jumpToMatchPopover(matchCount: jumpMatchCount) }
        }
    }

    /// ⌘G and ⇧⌘G step through matches, as in every Mac find bar; the
    /// buttons carry only the shortcuts and take no space.
    private var matchStepShortcuts: some View {
        ZStack {
            Button(findHelp) { isSearchFocused = true }
                .keyboardShortcut("f", modifiers: [.command])
            Button(language.text(.findNextMatch), action: selectNextMatch)
                .keyboardShortcut("g", modifiers: [.command])
            Button(language.text(.findPreviousMatch), action: selectPreviousMatch)
                .keyboardShortcut("g", modifiers: [.command, .shift])
        }
        .buttonStyle(.plain)
        .frame(width: 0, height: 0)
        .opacity(0)
        .allowsHitTesting(false)
        .accessibilityHidden(true)
    }

    private func selectPreviousMatch() {
        guard let searchSummary else { return }
        selectedMatchIndex = searchSummary.previousMatchIndex(from: selectedMatchIndex)
        onNavigate()
    }

    private func selectNextMatch() {
        guard let searchSummary else { return }
        selectedMatchIndex = searchSummary.nextMatchIndex(from: selectedMatchIndex)
        onNavigate()
    }

    private var normalizedQuery: String {
        query.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    /// Why the regular expression cannot be used, once the search says so.
    private var patternProblemText: String? {
        switch searchSummary?.patternProblem {
        case .invalid: language.text(.logsPatternInvalid)
        case .unsafe: language.text(.logsPatternUnsafe)
        case .tooLong: language.text(.logsPatternTooLong)
        case nil: nil
        }
    }

    /// Matching lines are hidden: the count says how many went.
    private var hiddenMatchCount: Int? {
        guard let searchSummary, searchSummary.lineFilter == .hideMatching,
              searchSummary.patternProblem == nil else { return nil }
        return searchSummary.matchedSourceLineCount
    }

    private var matchStatusText: String {
        guard !normalizedQuery.isEmpty else { return "\u{00a0}" }
        guard let searchSummary else { return "…" }
        if searchSummary.patternProblem != nil {
            return language.text(.logsPatternInvalidShort)
        }
        if let hiddenMatchCount {
            return language.text(.logsHiddenMatchCount, count: hiddenMatchCount)
        }
        guard searchSummary.hasMatches else {
            return RuneLocalizedStrings.shared.string(.noResults, language: language)
        }
        return searchSummary.matchPositionText(
            selectedIndex: selectedMatchIndex,
            language: language
        )
    }

    private var matchStatusColor: Color {
        guard !normalizedQuery.isEmpty else { return .clear }
        guard let searchSummary else {
            return runeThemePalette?.mutedText ?? Color.secondary.opacity(0.72)
        }
        if searchSummary.patternProblem != nil {
            return RuneSemanticColorRole.danger.color(in: runeThemePalette)
        }
        if hiddenMatchCount != nil {
            return runeThemePalette?.secondaryText ?? Color.secondary
        }
        if !searchSummary.hasMatches {
            return RuneSemanticColorRole.danger.color(in: runeThemePalette)
        }
        return runeThemePalette?.secondaryText ?? Color.secondary
    }

    private var matchStatusAccessibilityLabel: String {
        guard !normalizedQuery.isEmpty else { return language.text(.logsSearchMatchPosition) }
        guard let searchSummary else { return language.text(.logsSearchingLogs) }
        if let patternProblemText { return patternProblemText }
        if let hiddenMatchCount { return language.text(.logsHiddenMatchCount, count: hiddenMatchCount) }
        guard searchSummary.hasMatches else { return language.text(.logsNoSearchResults) }
        return language.text(.logsSearchMatchAccessibility, [
            "position": searchSummary.matchPositionText(selectedIndex: selectedMatchIndex, language: language)
        ])
    }

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    private func prepareJumpPopover(for searchSummary: ResourceLogSearchResult) {
        guard searchSummary.hasMatches else { return }
        jumpText = "\(searchSummary.clampedMatchIndex(selectedMatchIndex) + 1)"
        jumpMatchCount = searchSummary.matchRanges.count
        isJumpPopoverPresented = true
    }

    private func jumpToMatchPopover(matchCount: Int) -> some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            Text(language.text(.logsGoToMatch))
                .runeText(.headline)

            HStack(spacing: RuneSpacing.xs) {
                TextField(language.text(.logsJumpMatchField), text: $jumpText)
                    .textFieldStyle(RuneControlTextFieldStyle())
                    .fontDesign(.monospaced)
                    .frame(width: 82)
                    .onSubmit {
                        commitJump(matchCount: matchCount)
                    }
                    .runeTextInputCursor()

                Text(language.text(.logsJumpOfTotal, count: matchCount))
                    .runeText(.micro, weight: .medium)
                    .foregroundStyle(.runeSecondary)
                    .monospacedDigit()
            }

            HStack {
                Spacer()
                Button(language.text(.logsJumpGo)) {
                    commitJump(matchCount: matchCount)
                }
                .keyboardShortcut(.defaultAction)
            }
        }
        .padding(RuneSpacing.sm)
        .frame(width: 180)
        .runePointerCursor()
    }

    private func commitJump(matchCount: Int) {
        guard matchCount > 0 else { return }
        let requestedMatch = Int(jumpText.trimmingCharacters(in: .whitespacesAndNewlines)) ?? 1
        selectedMatchIndex = min(max(requestedMatch, 1), matchCount) - 1
        onNavigate()
        isJumpPopoverPresented = false
    }

}

private struct ResourceLogsLoadingPlaceholder: View {
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneContentStateView(
            .loading(
                title: language.text(.logsLoadingTitle),
                message: language.text(.logsLoadingMessage)
            ),
            variant: .centered
        )
    }
}

private struct ResourceLogsErrorView: View {
    let message: String
    let onReload: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneContentStateView(
            .retryableError(title: language.text(.logsCouldNotLoad), message: message),
            variant: .centered,
            action: RuneContentStateAction(
                language.text(.retry),
                systemImage: "arrow.clockwise",
                perform: onReload
            )
        )
    }
}

/// A read failed while lines were on screen. They stay, and this says above
/// them what the cluster answered, word for word and selectable.
private struct ResourceLogsFailedReadNotice: View {
    let message: String
    let onReload: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneContentStateView(
            .retryableError(title: language.text(.logsCouldNotRefresh), message: message),
            variant: .inline,
            action: RuneContentStateAction(
                language.text(.retry),
                systemImage: "arrow.clockwise",
                perform: onReload
            )
        )
        .padding(.horizontal, RuneUILayoutMetrics.inspectorDocumentHorizontalInset)
    }
}

private struct ResourceLogsEmptyPlaceholder: View {
    let title: String
    let message: String

    var body: some View {
        RuneContentStateView(
            .empty(title: title, message: message),
            variant: .centered
        )
    }
}

/// Shows or hides lines by the level they report, and turns the level tints
/// on or off. The symbol fills while some level is hidden.
/// The Levels submenu. "All Levels" is the default and the only item
/// checked then; choosing a level narrows to it, further levels add to it,
/// and clearing the last one returns to all, as in Things' and Proxyman's
/// filters. A checkmark therefore always means a filter is in effect.
struct ResourceLogLevelsMenuItems: View {
    @Binding var shownLevels: RuneLogLevelSet
    @Environment(\.runeLanguage) private var language

    static let levels: [(RuneLogLevelSet, RuneLocalizedStringKey)] = [
        (.error, .logsLevelErrors),
        (.warning, .logsLevelWarnings),
        (.info, .logsLevelInfo),
        (.debug, .logsLevelDebug),
        (.unleveled, .logsLevelOther)
    ]

    var body: some View {
        Toggle(language.text(.logsShowAllLevels), isOn: Binding(
            get: { shownLevels == .all },
            set: { if $0 { shownLevels = .all } }
        ))
        Divider()
        ForEach(Self.levels, id: \.0.rawValue) { level, key in
            Toggle(language.text(key), isOn: Binding(
                get: { Self.isNarrowed(to: level, in: shownLevels) },
                set: { _ in shownLevels = Self.toggling(level, in: shownLevels) }
            ))
        }
    }

    static func isNarrowed(to level: RuneLogLevelSet, in shown: RuneLogLevelSet) -> Bool {
        shown != .all && shown.contains(level)
    }

    /// From all levels a choice narrows to that level; otherwise it adds or
    /// removes it, and removing the last one shows all levels again.
    static func toggling(_ level: RuneLogLevelSet, in shown: RuneLogLevelSet) -> RuneLogLevelSet {
        if shown == .all { return level }
        var next = shown
        if next.contains(level) { next.remove(level) } else { next.insert(level) }
        return next.isEmpty || next == .all ? .all : next
    }

    /// "All", or the chosen levels as a list in the interface language.
    static func summary(_ shown: RuneLogLevelSet, language: RuneLanguage) -> String {
        guard shown != .all else { return language.text(.logsLevelsAllShort) }
        let names = levels.filter { shown.contains($0.0) }.map { language.text($0.1) }
        let formatter = ListFormatter()
        formatter.locale = language.numberLocale
        return formatter.string(from: names) ?? names.joined(separator: ", ")
    }
}
