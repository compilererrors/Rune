import SwiftUI
import RuneCore

private enum TerminalPortForwardPanelLayoutMetrics {
    static let headerTitleMinimumWidth: CGFloat = 120
    static let compactPodMinimumWidth: CGFloat = 72
    static let actionSpacing: CGFloat = RuneAdaptiveToolbarMetrics.groupSpacing
    static let rowSpacing: CGFloat = RuneAdaptiveToolbarMetrics.rowSpacing
}

private struct TerminalPortForwardReservedActionRailLayout: Layout {
    let primaryMinimumWidth: CGFloat
    let minimumRowHeight: CGFloat
    let forcesStackedLayout: Bool

    func sizeThatFits(
        proposal: ProposedViewSize,
        subviews: Subviews,
        cache: inout ()
    ) -> CGSize {
        guard subviews.count == 2 else { return .zero }

        let actionSize = subviews[1].sizeThatFits(.unspecified)
        let inlineMinimumWidth = primaryMinimumWidth
            + TerminalPortForwardPanelLayoutMetrics.actionSpacing
            + actionSize.width
        let width = proposal.width ?? inlineMinimumWidth

        if !forcesStackedLayout, width >= inlineMinimumWidth {
            let primaryWidth = width
                - TerminalPortForwardPanelLayoutMetrics.actionSpacing
                - actionSize.width
            let primarySize = subviews[0].sizeThatFits(
                ProposedViewSize(width: primaryWidth, height: nil)
            )
            return CGSize(
                width: width,
                height: max(minimumRowHeight, primarySize.height, actionSize.height)
            )
        }

        let primarySize = subviews[0].sizeThatFits(
            ProposedViewSize(width: width, height: nil)
        )
        let fittedActionSize = subviews[1].sizeThatFits(
            ProposedViewSize(width: width, height: nil)
        )
        return CGSize(
            width: width,
            height: max(minimumRowHeight, primarySize.height)
                + TerminalPortForwardPanelLayoutMetrics.rowSpacing
                + max(minimumRowHeight, fittedActionSize.height)
        )
    }

    func placeSubviews(
        in bounds: CGRect,
        proposal: ProposedViewSize,
        subviews: Subviews,
        cache: inout ()
    ) {
        guard subviews.count == 2 else { return }

        let actionSize = subviews[1].sizeThatFits(.unspecified)
        let inlineMinimumWidth = primaryMinimumWidth
            + TerminalPortForwardPanelLayoutMetrics.actionSpacing
            + actionSize.width

        if !forcesStackedLayout, bounds.width >= inlineMinimumWidth {
            let primaryWidth = bounds.width
                - TerminalPortForwardPanelLayoutMetrics.actionSpacing
                - actionSize.width
            let primarySize = subviews[0].sizeThatFits(
                ProposedViewSize(width: primaryWidth, height: nil)
            )
            let rowHeight = max(minimumRowHeight, primarySize.height, actionSize.height)

            subviews[0].place(
                at: CGPoint(
                    x: bounds.minX,
                    y: bounds.minY + (rowHeight - primarySize.height) / 2
                ),
                anchor: .topLeading,
                proposal: ProposedViewSize(width: primaryWidth, height: primarySize.height)
            )
            subviews[1].place(
                at: CGPoint(
                    x: bounds.maxX,
                    y: bounds.minY + (rowHeight - actionSize.height) / 2
                ),
                anchor: .topTrailing,
                proposal: ProposedViewSize(width: actionSize.width, height: actionSize.height)
            )
            return
        }

        let primarySize = subviews[0].sizeThatFits(
            ProposedViewSize(width: bounds.width, height: nil)
        )
        let fittedActionSize = subviews[1].sizeThatFits(
            ProposedViewSize(width: bounds.width, height: nil)
        )
        let primaryRowHeight = max(minimumRowHeight, primarySize.height)
        let actionRowHeight = max(minimumRowHeight, fittedActionSize.height)

        subviews[0].place(
            at: CGPoint(
                x: bounds.minX,
                y: bounds.minY + (primaryRowHeight - primarySize.height) / 2
            ),
            anchor: .topLeading,
            proposal: ProposedViewSize(width: bounds.width, height: primarySize.height)
        )
        subviews[1].place(
            at: CGPoint(
                x: bounds.minX,
                y: bounds.minY
                    + primaryRowHeight
                    + TerminalPortForwardPanelLayoutMetrics.rowSpacing
                    + (actionRowHeight - fittedActionSize.height) / 2
            ),
            anchor: .topLeading,
            proposal: ProposedViewSize(
                width: fittedActionSize.width,
                height: fittedActionSize.height
            )
        )
    }
}

struct TerminalPortForwardPanelView: View {
    @Binding var isExpanded: Bool
    let contextName: String?
    let selectedPod: PodSummary?
    let availablePods: [PodSummary]
    let portForwardSessions: [PortForwardSession]
    let canApplyMutations: Bool
    @Binding var selectedPortForwardPodID: String
    @Binding var localPort: String
    @Binding var remotePort: String
    @Binding var address: String
    var isFavoritePod: (PodSummary) -> Bool = { _ in false }
    var onToggleFavoritePod: (PodSummary) -> Void = { _ in }
    let onStartPortForward: (PodSummary) -> Void
    let onStopPortForward: (PortForwardSession) -> Void
    let onOpenPortForwardInBrowser: (PortForwardSession) -> Void
    let onRetryPortForward: (PortForwardSession) -> Void
    let onClearPortForward: (PortForwardSession) -> Void
    let onClearInactivePortForwards: () -> Void
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.dynamicTypeSize) private var dynamicTypeSize
    @Environment(\.runeLanguage) private var language
    private let compactStatusHeight: CGFloat = 54
    private let activeSessionListHeight: CGFloat = 128

    private var activeOrStartingSessions: [PortForwardSession] {
        portForwardSessions.filter(\.isActiveOrStarting)
    }

    private var inactiveSessions: [PortForwardSession] {
        portForwardSessions.filter(\.isInactive)
    }

    private var primarySession: PortForwardSession? {
        activeOrStartingSessions.first ?? portForwardSessions.first
    }

    private var selectedStoppableSession: PortForwardSession? {
        guard let selectedPod else { return nil }
        return portForwardSessions.first {
            $0.targetKind == .pod
                && $0.targetName == selectedPod.name
                && $0.namespace == selectedPod.namespace
                && $0.contextName == contextName
                && $0.isActiveOrStarting
        }
    }

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            header

            if isExpanded {
                expandedControls
            } else {
                compactStatus
            }
        }
        .runePanelCard(padding: RuneUILayoutMetrics.paneInnerPadding)
    }

    private var header: some View {
        TerminalPortForwardReservedActionRailLayout(
            primaryMinimumWidth: TerminalPortForwardPanelLayoutMetrics.headerTitleMinimumWidth,
            minimumRowHeight: minimumActionRowHeight,
            forcesStackedLayout: dynamicTypeSize.isAccessibilitySize
        ) {
            titleBlock
            headerActions
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .fixedSize(horizontal: false, vertical: true)
        .accessibilityElement(children: .contain)
        .accessibilityLabel(language.text(.portForwardControlsAccessibility))
    }

    private var titleBlock: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            Label(language.text(.portForward), systemImage: "point.3.connected.trianglepath.dotted")
                .runeText(.headline)
                .lineLimit(1)

            Text(selectedPod.map { "\($0.namespace)/\($0.name)" } ?? language.text(.portForwardNoPodSelected))
                .runeText(.microEmphasis)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .help(selectedPod.map { "\($0.namespace)/\($0.name)" } ?? language.text(.portForwardNoPodSelected))
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private var headerActions: some View {
        PortForwardPrimaryActionLayout {
            primaryActionButton
        } utilities: {
            ViewThatFits(in: .horizontal) {
                HStack(spacing: TerminalActionLayoutMetrics.spacing) {
                    copyDraftKubectlButton
                    expansionButton
                }
                .fixedSize(horizontal: true, vertical: false)

                VStack(alignment: .leading, spacing: TerminalActionLayoutMetrics.spacing) {
                    copyDraftKubectlButton
                    expansionButton
                }
            }
        }
    }

    private var primaryActionButton: some View {
        PortForwardPrimaryActionButton(
            activeSession: selectedStoppableSession,
            startTitle: language.text(.portForwardStartShort),
            isStartDisabled: selectedPod == nil || !canApplyMutations,
            usesUniformWidth: true,
            onStart: {
                if let selectedPod {
                    onStartPortForward(selectedPod)
                }
            },
            onStop: onStopPortForward
        )
    }

    /// Well-known secondary actions are icon buttons with tooltips; Start
    /// keeps its label as the one primary action.
    private var expansionButton: some View {
        RuneIconButton(
            language.text(isExpanded ? .portForwardMinimizeControls : .portForwardExpandControls),
            systemImage: isExpanded ? "chevron.up" : "chevron.down"
        ) {
            isExpanded.toggle()
        }
        .accessibilityIdentifier("terminal-port-forward-expand")
    }

    private var copyDraftKubectlButton: some View {
        RuneIconButton(
            language.text(.portForwardCopyCommand),
            systemImage: "doc.on.doc",
            isDisabled: selectedPod == nil
        ) {
            copyDraftPortForwardCommand()
        }
        .accessibilityIdentifier("terminal-port-forward-copy-command")
    }

    private var expandedControls: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            TerminalPodSelectorRow(
                title: language.text(.portForwardPodTitle),
                systemImage: "point.3.connected.trianglepath.dotted",
                pods: availablePods,
                isFavoritePod: isFavoritePod,
                onToggleFavoritePod: onToggleFavoritePod,
                selection: $selectedPortForwardPodID
            )

            PortForwardEndpointFields(
                localPort: $localPort,
                remotePort: $remotePort,
                address: $address
            )

            activeSessionList
        }
    }

    private var compactStatus: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.tight) {
            HStack(alignment: .firstTextBaseline, spacing: RuneSpacing.xs) {
                if let session = primarySession {
                    statusDot(session.status)
                    Text("\(session.resourceLabel) \(session.localPort):\(session.remotePort)")
                        .runeText(.microEmphasis)
                        .lineLimit(1)
                        .help("\(session.resourceLabel) \(session.localPort):\(session.remotePort)")
                    Spacer(minLength: 0)
                    Text(TerminalStatusStyling.title(session.status, language: language))
                        .runeText(.microEmphasis)
                        .foregroundStyle(TerminalStatusStyling.color(session.status, palette: runeThemePalette))
                } else {
                    statusDot(.stopped)
                    Text(language.text(.portForwardNoActive))
                        .runeText(.microEmphasis)
                        .foregroundStyle(.runeSecondary)
                    Spacer(minLength: 0)
                    Text("\(localPort) → \(remotePort)")
                        .runeText(.micro).monospacedDigit()
                        .foregroundStyle(.runeSecondary)
                }
            }

            if let session = primarySession {
                TerminalPortForwardReservedActionRailLayout(
                    primaryMinimumWidth: TerminalPortForwardPanelLayoutMetrics.compactPodMinimumWidth,
                    minimumRowHeight: minimumActionRowHeight,
                    forcesStackedLayout: dynamicTypeSize.isAccessibilitySize
                ) {
                    selectedPodStatusLabel
                    sessionUtilityButtons(session)
                }
            }
        }
        // A status line inside the card, not a box in the card; the pod is
        // already named under the title, so it is not repeated here.
        .frame(minHeight: compactStatusHeight, alignment: .topLeading)
    }

    private var selectedPodStatusLabel: some View {
        HStack(spacing: RuneSpacing.xs) {
            Text(selectedPod.map(\.name) ?? language.text(.portForwardNoPodSelected))
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .lineLimit(1)
                .help(selectedPod.map { "\($0.namespace)/\($0.name)" } ?? language.text(.portForwardNoPodSelected))

            if activeOrStartingSessions.count > 1 {
                RuneChip(verticalPadding: 2) {
                    Text(language.text(.portForwardMoreSessions, count: activeOrStartingSessions.count - 1))
                        .runeText(.microEmphasis)
                }
                .fixedSize(horizontal: true, vertical: false)
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private var activeSessionList: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            HStack {
                Text(language.text(activeOrStartingSessions.isEmpty && !inactiveSessions.isEmpty ? .portForwardRecentList : .portForwardList))
                    .runeText(.microEmphasis)
                Spacer(minLength: 0)
                if !inactiveSessions.isEmpty {
                    Button(language.text(.portForwardClearInactive)) {
                        onClearInactivePortForwards()
                    }
                    .buttonStyle(RuneToolbarButtonStyle())
                    .controlSize(.small)
                    .help(language.text(.portForwardClearInactiveListHelp))
                }
            }

            ScrollView {
                VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                    if portForwardSessions.isEmpty {
                        Text(language.text(.portForwardNoSessions))
                            .runeText(.micro)
                            .foregroundStyle(.runeSecondary)
                            .frame(maxWidth: .infinity, minHeight: activeSessionListHeight - 8, alignment: .topLeading)
                    } else {
                        ForEach(portForwardSessions) { session in
                            VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                                HStack(alignment: .firstTextBaseline, spacing: RuneSpacing.xs) {
                                    statusDot(session.status)
                                    VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                                        Text("\(session.resourceLabel)  \(session.localPort):\(session.remotePort)")
                                            .runeText(.microEmphasis)
                                            .lineLimit(1)
                                            .help("\(session.resourceLabel) \(session.localPort):\(session.remotePort)")
                                        Text("\(session.contextName) - \(session.namespace)")
                                            .runeText(.micro)
                                            .foregroundStyle(.runeSecondary)
                                            .lineLimit(1)
                                            .help("\(session.contextName) - \(session.namespace)")
                                    }
                                    Spacer(minLength: 0)
                                    Text(TerminalStatusStyling.title(session.status, language: language))
                                        .runeText(.microEmphasis)
                                        .foregroundStyle(TerminalStatusStyling.color(session.status, palette: runeThemePalette))
                                }

                                sessionUtilityButtons(session)
                            }
                            .padding(.horizontal, RuneSpacing.xs)
                            .padding(.vertical, RuneSpacing.tight)
                            .background(RuneSurfaceBackground(kind: .listRow(isSelected: false)))
                        }
                    }
                }
            }
            .frame(height: activeSessionListHeight)
            .scrollContentBackground(.hidden)
        }
    }

    private func sessionUtilityButtons(_ session: PortForwardSession) -> some View {
        ViewThatFits(in: .horizontal) {
            HStack(spacing: TerminalActionLayoutMetrics.spacing) {
                sessionUtilityButtonContent(session)
            }
            .fixedSize(horizontal: true, vertical: false)

            VStack(alignment: .leading, spacing: TerminalActionLayoutMetrics.spacing) {
                sessionUtilityButtonContent(session)
            }
        }
        .controlSize(dynamicTypeSize.isAccessibilitySize ? .large : .regular)
        .accessibilityElement(children: .contain)
    }

    @ViewBuilder
    private func sessionUtilityButtonContent(_ session: PortForwardSession) -> some View {
        if session.status == .active, session.browserURL != nil {
            openInBrowserButton(session)
        }
        if session.status == .failed {
            retryButton(session)
        }
        copyPortForwardCommandButton(session)
        if session.isInactive {
            clearButton(session)
        }
    }

    private func openInBrowserButton(_ session: PortForwardSession) -> some View {
        Button {
            onOpenPortForwardInBrowser(session)
        } label: {
            Label(language.text(.portForwardOpenInBrowser), systemImage: "safari")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .help(session.browserURL.map { language.text(.portForwardOpenURLHelp, ["url": $0.absoluteString]) } ?? language.text(.portForwardOpenLocalURLHelp))
    }

    private func retryButton(_ session: PortForwardSession) -> some View {
        Button {
            onRetryPortForward(session)
        } label: {
            Label(language.text(.retry), systemImage: "arrow.clockwise")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .help(language.text(.portForwardRetryHelp))
    }

    private func clearButton(_ session: PortForwardSession) -> some View {
        Button {
            onClearPortForward(session)
        } label: {
            Label(language.text(.portForwardClearRow), systemImage: "xmark.circle")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .help(language.text(.portForwardClearRowHelp))
    }

    private func copyPortForwardCommandButton(_ session: PortForwardSession) -> some View {
        Button {
            TerminalKubectlCommandBuilder.copyToPasteboard(
                TerminalKubectlCommandBuilder.portForward(
                    contextName: session.contextName,
                    namespace: session.namespace,
                    targetKind: session.targetKind,
                    targetName: session.targetName,
                    localPort: session.localPort,
                    remotePort: session.remotePort,
                    address: session.address
                )
            )
        } label: {
            Label(language.text(.portForwardCopyKubectl), systemImage: "doc.on.doc")
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .help(language.text(.portForwardCopyCommand))
    }

    private func copyDraftPortForwardCommand() {
        guard let selectedPod else { return }
        TerminalKubectlCommandBuilder.copyToPasteboard(
            TerminalKubectlCommandBuilder.portForward(
                contextName: contextName,
                namespace: selectedPod.namespace,
                targetKind: .pod,
                targetName: selectedPod.name,
                localPort: localPort,
                remotePort: remotePort,
                address: address
            )
        )
    }

    private func statusDot(_ status: PortForwardStatus) -> some View {
        TerminalStatusDot(
            color: TerminalStatusStyling.color(status, palette: runeThemePalette),
            topPadding: 4
        )
    }

    private var minimumActionRowHeight: CGFloat {
        dynamicTypeSize.isAccessibilitySize
            ? RuneAdaptiveToolbarMetrics.accessibilityMinimumRowHeight
            : RuneAdaptiveToolbarMetrics.minimumRowHeight
    }
}
