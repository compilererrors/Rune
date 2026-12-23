import AppKit
import OSLog
import RuneCore
import RuneSecurity
import SwiftUI

extension RuneRootView {
    var productionBanner: some View {
        let productionText = interfaceLanguage.text(.productionContextActive)
        return RuneHeaderCapsule(
            productionText,
            role: .status,
            systemImage: "exclamationmark.triangle.fill",
            tint: RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette),
            foregroundColor: RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette),
            fill: RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette).opacity(0.16),
            helpText: productionText,
            accessibilityLabel: productionText
        )
    }

    var commandPalettePresentedBinding: Binding<Bool> {
        Binding(
            get: { viewModel.state.isCommandPalettePresented },
            set: { value in
                if value {
                    viewModel.presentCommandPalette()
                } else {
                    viewModel.dismissCommandPalette()
                }
            }
        )
    }

    var pendingWriteActionPresentedBinding: Binding<Bool> {
        Binding(
            get: { viewModel.pendingWriteAction != nil },
            set: { value in
                if !value {
                    guard !isConfirmingPendingWriteActionFromDialog else { return }
                    viewModel.cancelPendingWriteAction()
                }
            }
        )
    }

    var rootPendingWriteActionPresentedBinding: Binding<Bool> {
        Binding(
            get: { !isYAMLEditorSheetPresented && pendingWriteActionPresentedBinding.wrappedValue },
            set: { pendingWriteActionPresentedBinding.wrappedValue = $0 }
        )
    }

    func confirmPendingWriteActionFromDialog() {
        isConfirmingPendingWriteActionFromDialog = true
        viewModel.confirmPendingWriteAction()
        DispatchQueue.main.async {
            isConfirmingPendingWriteActionFromDialog = false
        }
    }

    func cancelPendingWriteActionFromDialog() {
        isConfirmingPendingWriteActionFromDialog = false
        viewModel.cancelPendingWriteAction()
    }

    var overviewStatusBanner: some View {
        HStack(spacing: RuneSpacing.xs) {
            Image(systemName: viewModel.isProductionContext ? "exclamationmark.shield.fill" : "checkmark.shield.fill")
                .foregroundStyle(viewModel.isProductionContext ? RuneTextStyle.danger : .success)
            Text(interfaceLanguage.text(viewModel.isProductionContext ? .productionContextActive : .nonProductionContext))
                .runeText(.microEmphasis)
            Spacer()
            // Freshness speaks up only when it needs attention; read-only
            // or read/write shows once, in the inspector header.
            if ResourceListFreshnessPresentation.isWorthShowing(viewModel.state.snapshotFreshness.status) {
                HStack(spacing: RuneSpacing.tight) {
                    RuneStatusDot(snapshotFreshnessColor)
                    Text(snapshotFreshnessText)
                        .runeText(.microEmphasis)
                        .lineLimit(1)
                }
                .help(viewModel.state.snapshotFreshness.message)
            }
        }
        .padding(RuneSpacing.sm)
        .background(panelFill, in: RoundedRectangle(cornerRadius: RuneUILayoutMetrics.groupedContentCornerRadius, style: .continuous))
    }

    @ViewBuilder
    var manualNamespaceBanner: some View {
        if viewModel.state.isManualNamespaceMode {
            HStack(alignment: .top, spacing: RuneSpacing.xs) {
                Image(systemName: "square.and.pencil")
                    .foregroundStyle(.runeWarning)
                VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                    Text(interfaceLanguage.text(.manualNamespaceMode))
                        .runeText(.microEmphasis)
                    Text(viewModel.state.namespaceAccessWarning ?? interfaceLanguage.text(.namespaceListForbiddenManualMode))
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
                Spacer()
                Button(interfaceLanguage.text(.enterNamespaceMenu)) {
                    manualNamespaceInput = viewModel.state.selectedNamespace
                    isManualNamespaceSheetPresented = true
                }
                .buttonStyle(RuneToolbarButtonStyle())
            }
            .padding(RuneSpacing.sm)
            .background(panelFill, in: RoundedRectangle(cornerRadius: RuneUILayoutMetrics.groupedContentCornerRadius, style: .continuous))
        }
    }

    @ViewBuilder
    var authDoctorPanel: some View {
        if shouldReserveAuthDoctorPanel {
            let hasChecks = !viewModel.state.authDoctorChecks.isEmpty
            let runLabel = viewModel.state.isRunningAuthDoctor
                ? interfaceLanguage.text(.authDoctorRunningButton)
                : interfaceLanguage.text(hasChecks ? .authDoctorRunAgain : .menuRunAuthDoctor)

            VStack(alignment: .leading, spacing: RuneSpacing.inset) {
                authDoctorHeader(runLabel: runLabel)

                if isAuthDoctorPanelExpanded {
                    Divider()

                    authDoctorResults
                }
            }
            .runePanelCard(padding: RuneSpacing.md)
            .task(id: viewModel.state.selectedContext?.name) {
                viewModel.refreshKubernetesRequestMetricsSummary()
            }
        }
    }

    var authDoctorSheet: some View {
        authDoctorSheetContent
            .task(id: viewModel.state.selectedContext?.name) {
                viewModel.refreshKubernetesRequestMetricsSummary()
            }
    }

    // The layout can be measured without starting the metrics task.
    var authDoctorSheetContent: some View {
        let language = interfaceLanguage
        let scope = [viewModel.state.selectedContext?.name, viewModel.state.selectedNamespace]
            .compactMap { $0 }.filter { !$0.isEmpty }.joined(separator: " · ")
        let runLabel = viewModel.state.isRunningAuthDoctor
            ? language.text(.authDoctorRunningButton)
            : language.text(viewModel.state.authDoctorChecks.isEmpty ? .menuRunAuthDoctor : .authDoctorRunAgain)
        return VStack(alignment: .leading, spacing: 0) {
            HStack(spacing: RuneSpacing.sm) {
                RuneDialogSymbol(name: "stethoscope", tint: .accentColor)
                VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                    Text(language.text(.authDoctor)).runeText(.title, weight: .semibold).accessibilityAddTraits(.isHeader)
                    if !scope.isEmpty {
                        Text(scope).runeText(.code).foregroundStyle(.runeSecondary)
                            .lineLimit(1).truncationMode(.middle).help(scope)
                    }
                }
                Spacer(minLength: 0)
                RuneDialogCloseButton(language.text(.close)) { viewModel.isAuthDoctorSheetPresented = false }
            }
            .padding(RuneUILayoutMetrics.dialogContentPadding)
            Divider()
            ScrollView {
                VStack(alignment: .leading, spacing: RuneSpacing.md) { authDoctorResults }
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .padding(RuneUILayoutMetrics.dialogContentPadding)
            }
            Divider()
            HStack(spacing: RuneSpacing.xs) {
                authDoctorSummaryChip
                Spacer(minLength: 0)
                authDoctorActions(runLabel: runLabel)
            }
            .padding(RuneUILayoutMetrics.dialogContentPadding)
        }
        .frame(minWidth: RuneUILayoutMetrics.compactDialogWidth, idealWidth: RuneUILayoutMetrics.standardDialogWidth,
               maxWidth: RuneUILayoutMetrics.standardDialogWidth, minHeight: RuneUILayoutMetrics.providerDialogBodyMinHeight,
               idealHeight: RuneUILayoutMetrics.providerDialogBodyIdealHeight, maxHeight: RuneUILayoutMetrics.providerDialogMaxHeight)
        .accessibilityIdentifier("rune.auth-doctor.sheet")
    }

    @ViewBuilder
    var authDoctorResults: some View {
        if viewModel.state.authDoctorChecks.isEmpty, !viewModel.state.isRunningAuthDoctor {
            HStack(alignment: .top, spacing: RuneSpacing.xs) {
                Image(systemName: "checkmark.shield")
                    .foregroundStyle(.runeSecondary)
                    .frame(width: 16)
                Text(interfaceLanguage.text(.authDoctorEmptyDetail))
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
        } else {
            let checks = viewModel.state.authDoctorChecks
            let ordered = checks.filter { $0.status == .failed }
                + checks.filter { $0.status == .warning }
                + checks.filter { $0.status == .running || $0.status == .passed }
            let health = ordered.filter { $0.id.hasPrefix("health-") }
            if !health.isEmpty {
                RuneSectionHeader(interfaceLanguage.text(.healthCluster), systemImage: "heart.text.square")
                ForEach(health) { check in
                    authDoctorCheckRow(check)
                }
                Divider()
            }
            ForEach(ordered.filter { !$0.id.hasPrefix("health-") }) { check in
                authDoctorCheckRow(check)
            }
        }
        Divider()
        RuneDisclosureRow(
            interfaceLanguage.text(.apiAttempts), isExpanded: showsDoctorMetrics,
            action: { showsDoctorMetrics.toggle() }
        ) {
            Label(interfaceLanguage.text(.apiAttempts), systemImage: "chart.bar.xaxis.ascending")
                .runeText(.microEmphasis)
            Text(viewModel.kubernetesRequestMetricsSummary.requestCountText)
                .runeText(.micro).foregroundStyle(.runeSecondary)
        }
        if showsDoctorMetrics { requestMetricsSummaryRow }
    }

    func authDoctorHeader(runLabel: String) -> some View {
        // The row must not be wider than a narrow pane: that pushed
        // Overview's scroll bar out of view. The button's text gives way
        // first, then the status's.
        HStack(spacing: RuneSpacing.xs) {
            authDoctorDisclosureButton
                .fixedSize(horizontal: true, vertical: false)
            authDoctorSummaryChip
                .lineLimit(1)
                .layoutPriority(1)
            Spacer(minLength: 0)
            authDoctorActions(runLabel: runLabel)
        }
    }

    var authDoctorDisclosureButton: some View {
        RuneDisclosureRow(
            interfaceLanguage.text(.authDoctor),
            isExpanded: isAuthDoctorPanelExpanded,
            fillsAvailableWidth: false,
            help: interfaceLanguage.text(isAuthDoctorPanelExpanded ? .authDoctorCollapseOutput : .authDoctorExpandOutput),
            action: {
                withAnimation(.snappy(duration: 0.16)) {
                    isAuthDoctorPanelExpanded.toggle()
                }
            }
        ) {
            Label(interfaceLanguage.text(.authDoctor), systemImage: "stethoscope")
                .runeText(.microEmphasis)
                .labelStyle(.titleAndIcon)
        }
    }

    func authDoctorActions(runLabel: String) -> some View {
        HStack(alignment: .center, spacing: RuneSpacing.tight) {
            Button {
                isAuthDoctorPanelExpanded = true
                viewModel.runAuthDoctor()
            } label: {
                RuneCollapsingLabel(runLabel, systemImage: "play.fill")
            }
            .buttonStyle(RuneToolbarButtonStyle(collapses: true))
            .disabled(viewModel.state.isRunningAuthDoctor)
            .help(interfaceLanguage.text(.authDoctorRunHelp))

            RuneToolbarMenu {
                if !viewModel.isAuthDoctorSheetPresented {
                    Button {
                        viewModel.isAuthDoctorSheetPresented = true
                    } label: {
                        Label(interfaceLanguage.text(.details), systemImage: "rectangle.expand.vertical")
                    }
                    Divider()
                }
                Button(interfaceLanguage.text(.authDoctorCopyIssues)) {
                    guard let report = authDoctorIssueReport else { return }
                    NSPasteboard.general.clearContents()
                    NSPasteboard.general.setString(report, forType: .string)
                }
                .disabled(authDoctorIssueReport == nil)

                Divider()

                Section(interfaceLanguage.text(.saveBundle)) {
                    Button(interfaceLanguage.text(.saveBundle)) {
                        viewModel.saveSupportBundle()
                    }
                    Button(interfaceLanguage.text(.saveBundleToExportFolder)) {
                        viewModel.saveSupportBundleToExportFolder(openAfterSave: false)
                    }
                    Button(interfaceLanguage.text(.saveBundleAndOpen)) {
                        viewModel.saveSupportBundleToExportFolder(openAfterSave: true)
                    }
                }
                Divider()
                Button {
                    withAnimation(.snappy(duration: 0.16)) {
                        viewModel.clearAuthDoctorOutput()
                        isAuthDoctorPanelExpanded = false
                        showsDoctorMetrics = false
                    }
                } label: {
                    Label(interfaceLanguage.text(.clear), systemImage: "xmark.circle")
                }
                .disabled(viewModel.state.isRunningAuthDoctor || viewModel.state.authDoctorChecks.isEmpty)
                .help(interfaceLanguage.text(.authDoctorClearHelp))
            } label: {
                Label(interfaceLanguage.text(.more), systemImage: "ellipsis.circle")
                    .labelStyle(.iconOnly)
            }
            .accessibilityLabel(interfaceLanguage.text(.authDoctor) + " · " + interfaceLanguage.text(.more))
            .help(interfaceLanguage.text(.authDoctorSaveMenuHelp))
            .fixedSize(horizontal: true, vertical: false)
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .controlSize(.small)
    }

    var requestMetricsSummaryRow: some View {
        let summary = viewModel.kubernetesRequestMetricsSummary

        return HStack(alignment: .top, spacing: RuneSpacing.xs) {
            Image(systemName: summary.hasFailures ? "chart.bar.xaxis.ascending.badge.exclamationmark" : "chart.bar.xaxis.ascending")
                .foregroundStyle(summary.hasFailures ? RuneTextStyle.warning : .secondary)
                .frame(width: 16)

            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                Text(interfaceLanguage.text(.apiAttempts))
                    .runeText(.microEmphasis)
                Text("\(summary.requestCountText) • \(summary.outcomeText)")
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .fixedSize(horizontal: false, vertical: true)
                Text("\(summary.transferText) • \(summary.retainedText)")
                    .runeText(.micro)
                    .foregroundStyle(.runeTertiary)
                    .fixedSize(horizontal: false, vertical: true)

                if !summary.endpointHighlights.isEmpty {
                    Text(interfaceLanguage.text(.apiRetainedEndpointHighlights))
                        .runeText(.microEmphasis)
                        .foregroundStyle(.runeSecondary)
                        .padding(.top, RuneSpacing.xxs)

                    ForEach(summary.endpointHighlights) { endpoint in
                        HStack(alignment: .firstTextBaseline, spacing: RuneSpacing.tight) {
                            Image(systemName: endpoint.hasIssues ? "exclamationmark.triangle.fill" : "clock")
                                .runeText(.micro)
                                .foregroundStyle(endpoint.hasIssues ? RuneTextStyle.warning : .secondary)
                            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                                Text("\(endpoint.method) \(endpoint.apiPath)")
                                    .runeText(.micro, design: .monospaced)
                                    .lineLimit(1)
                                    .truncationMode(.middle)
                                    .help("\(endpoint.method) \(endpoint.apiPath)")
                                Text("\(endpoint.outcomeText) • \(endpoint.maxDurationText)")
                                    .runeText(.micro)
                                    .foregroundStyle(.runeTertiary)
                            }
                        }
                    }
                }
            }

            Spacer(minLength: 8)

            Button {
                viewModel.refreshKubernetesRequestMetricsSummary()
            } label: {
                Label(interfaceLanguage.text(.refresh), systemImage: "arrow.clockwise")
            }
            .buttonStyle(RuneToolbarButtonStyle())
            .controlSize(.small)
            .disabled(viewModel.isRefreshingKubernetesRequestMetricsSummary)
            .help(interfaceLanguage.text(.apiRefreshMetricsHelp))
        }
    }

    var authDoctorIssueReport: String? {
        AuthDoctorIssueReport.text(
            checks: viewModel.state.authDoctorChecks,
            context: viewModel.state.selectedContext?.name,
            namespace: viewModel.state.selectedNamespace
        )
    }

    func authDoctorCheckRow(_ check: RuneHealthCheck) -> some View {
        HStack(alignment: .top, spacing: RuneSpacing.xs) {
            Image(systemName: authDoctorSymbol(for: check.status))
                .foregroundStyle(authDoctorColor(for: check.status))
                .frame(width: 16)

            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                Text(check.title)
                    .runeText(.body, weight: .semibold)
                Text(check.message)
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .textSelection(.enabled)
                    .fixedSize(horizontal: false, vertical: true)
                if let detail = check.detail {
                    RuneErrorDetail(detail)
                }
            }

            Spacer(minLength: 8)

            if let action = AuthDoctorEntryActionResolver.resolve(check: check, hasPodTarget: authDoctorTargetPod != nil) {
                Button {
                    if viewModel.isAuthDoctorSheetPresented {
                        pendingDoctorDestination = action
                        viewModel.isAuthDoctorSheetPresented = false
                    } else {
                        performAuthDoctorEntryAction(action)
                    }
                } label: {
                    Label(action.title, systemImage: action.systemImage)
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .controlSize(.small)
                .help(action.help)
            }
        }
    }

    func performAuthDoctorEntryAction(_ action: AuthDoctorEntryResolution) {
        switch action.destination {
        case let .section(section):
            viewModel.setSection(section)
        case let .resource(section, kind):
            viewModel.setSection(section)
            viewModel.setWorkloadKind(kind)
        case let .rbacCanIPreset(verb, resource, apiGroup, subresource, scope):
            viewModel.setSection(.rbac)
            viewModel.useRBACCanIPreset(
                verb: verb,
                resource: resource,
                apiGroup: apiGroup,
                subresource: subresource,
                scope: scope == .cluster ? .cluster : .namespace
            )
        case .podLogs:
            guard let pod = authDoctorTargetPod else { return }
            viewModel.setSection(.workloads)
            viewModel.selectPod(pod)
            podInspectorTab = .logs
            viewModel.reloadLogsForSelection()
        case .podExec:
            guard let pod = authDoctorTargetPod else { return }
            viewModel.setSection(.workloads)
            viewModel.selectPod(pod)
            podInspectorTab = .exec
        case .podPortForward:
            guard let pod = authDoctorTargetPod else { return }
            viewModel.setSection(.workloads)
            viewModel.selectPod(pod)
            podInspectorTab = .portForward
        case .kubeconfigReview:
            viewModel.reviewLoadedKubeConfigSources()
            isManualAddClusterExpanded = false
            addClusterPopoverPresented = true
        case let .documentation(url):
            NSWorkspace.shared.open(url)
        }
    }

    var authDoctorTargetPod: PodSummary? {
        viewModel.state.selectedPod
            ?? viewModel.visiblePods.first
            ?? viewModel.state.pods.first
            ?? viewModel.state.overviewPods.first
    }

    var shouldReserveAuthDoctorPanel: Bool {
        guard !simpleMode else { return false }
        switch viewModel.state.selectedSection {
        case .overview:
            return true
        default:
            return false
        }
    }

    @ViewBuilder
    var authDoctorSummaryChip: some View {
        let checks = viewModel.state.authDoctorChecks
        let failed = checks.filter { $0.status == .failed }.count
        let warnings = checks.filter { $0.status == .warning }.count
        let running = viewModel.state.isRunningAuthDoctor || checks.contains { $0.status == .running }
        let language = interfaceLanguage
        let text = running
            ? language.text(.authDoctorStatusRunning)
            : (checks.isEmpty ? language.text(.authDoctorStatusReady) : language.text(.authDoctorCheckCount, count: checks.count))
        let tone: RuneSemanticColorRole = failed > 0 ? .danger : warnings > 0 ? .warning : running || checks.isEmpty ? .info : .success
        let color = tone.color(in: activeAppearanceTheme.palette)
        let detail = failed > 0
            ? language.text(.authDoctorFailedCount, count: failed)
            : (warnings > 0 ? language.text(.authDoctorWarningCount, count: warnings) : language.text(.authDoctorStatusOK))
        HStack(spacing: RuneSpacing.tight) {
            RuneStatusDot(color)
            if failed + warnings > 0 {
                RuneCollapsingText(detail)
            } else {
                RuneCollapsingText(text)
            }
        }
        .runeText(.microEmphasis)
        .padding(.horizontal, RuneSpacing.xs)
        .frame(minHeight: RuneUILayoutMetrics.headerChipHeight)
        .background(color.opacity(0.10), in: Capsule())
        .help(checks.isEmpty || running ? text : text + " · " + detail)
    }

    func authDoctorSymbol(for status: RuneHealthCheckStatus) -> String {
        switch status {
        case .running: return "arrow.triangle.2.circlepath"
        case .passed: return "checkmark.circle.fill"
        case .warning: return "exclamationmark.triangle.fill"
        case .failed: return "xmark.octagon.fill"
        }
    }

    func authDoctorColor(for status: RuneHealthCheckStatus) -> Color {
        switch status {
        case .running: return RuneSemanticColorRole.info.color(in: activeAppearanceTheme.palette)
        case .passed: return RuneSemanticColorRole.success.color(in: activeAppearanceTheme.palette)
        case .warning: return RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette)
        case .failed: return RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette)
        }
    }

    var snapshotFreshnessText: String {
        switch viewModel.state.snapshotFreshness.status {
        case .idle: return interfaceLanguage.text(.freshnessNoData)
        case .refreshing: return interfaceLanguage.text(.freshnessRefreshing)
        case .reconnecting: return interfaceLanguage.text(.freshnessReconnecting)
        case .live: return interfaceLanguage.text(.freshnessLive)
        case .stale: return interfaceLanguage.text(.freshnessStale)
        case .failed: return interfaceLanguage.text(.freshnessFailed)
        }
    }

    var snapshotFreshnessColor: Color {
        switch viewModel.state.snapshotFreshness.status {
        case .idle: return .secondary
        case .refreshing: return RuneSemanticColorRole.info.color(in: activeAppearanceTheme.palette)
        case .reconnecting: return RuneSemanticColorRole.info.color(in: activeAppearanceTheme.palette)
        case .live: return RuneSemanticColorRole.success.color(in: activeAppearanceTheme.palette)
        case .stale: return RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette)
        case .failed: return RuneSemanticColorRole.danger.color(in: activeAppearanceTheme.palette)
        }
    }

    var currentResourceListFreshness: RuneResourceListFreshness? {
        guard let family = currentResourceListFamily else { return nil }
        return viewModel.state.freshness(for: family)
    }

    var currentResourceListFamily: RuneResourceListFamily? {
        switch viewModel.state.selectedSection {
        case .overview:
            return nil
        case .workloads:
            switch viewModel.state.selectedWorkloadKind {
            case .deployment: return .deployments
            case .statefulSet: return .statefulSets
            case .daemonSet: return .daemonSets
            case .job: return .jobs
            case .cronJob: return .cronJobs
            case .replicaSet: return .replicaSets
            case .horizontalPodAutoscaler: return .horizontalPodAutoscalers
            default: return .pods
            }
        case .networking:
            switch viewModel.state.selectedWorkloadKind {
            case .endpoint: return .endpoints
            case .ingress: return .ingresses
            case .networkPolicy: return .networkPolicies
            default: return .services
            }
        case .storage:
            switch viewModel.state.selectedWorkloadKind {
            case .persistentVolume: return .persistentVolumes
            case .storageClass: return .storageClasses
            case .node: return .nodes
            default: return .persistentVolumeClaims
            }
        case .config:
            return viewModel.state.selectedWorkloadKind == .secret ? .secrets : .configMaps
        case .rbac:
            switch viewModel.state.selectedWorkloadKind {
            case .serviceAccount: return .serviceAccounts
            case .roleBinding: return .rbacRoleBindings
            case .clusterRole: return .rbacClusterRoles
            case .clusterRoleBinding: return .rbacClusterRoleBindings
            default: return .rbacRoles
            }
        case .events:
            return .events
        case .helm:
            return effectiveHelmBrowserTab == .operatorResources ? .operatorResources : .helmReleases
        case .terminal:
            return .pods
        }
    }
}
