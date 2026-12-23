import AppKit
import OSLog
import RuneCore
import RuneSecurity
import SwiftUI

extension RuneRootView {
    var detailPane: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            ZStack(alignment: .topLeading) {
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous)
                    .fill(panelFill)

                Group {
                    switch viewModel.state.selectedSection {
                    case .overview:
                        if hasAvailableKubernetesContexts {
                            overviewDetails
                        } else {
                            // Without a cluster there is nothing to act on: one
                            // empty state, not actions that cannot do anything.
                            inspectorEmptyState(
                                .empty(
                                    title: appString(.noClusterSelected),
                                    message: appString(.inspectorNoClusterMessage)
                                ),
                                symbol: "point.3.connected.trianglepath.dotted"
                            )
                        }
                    case .workloads:
                        workloadDetails
                    case .networking:
                        networkingDetails
                    case .config:
                        configDetails
                    case .storage:
                        storageDetails
                    case .events:
                        eventDetails
                    case .helm:
                        helmDetails
                    case .rbac:
                        rbacDetails
                    case .terminal:
                        terminalDetails
                    }
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
                .padding(RuneSpacing.md)
                // Every inspector button without an explicit role uses the
                // toolbar family, never the native gray bezel.
                .buttonStyle(RuneToolbarButtonStyle())
            }
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
            .clipShape(RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous))
            .overlay {
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous)
                    .strokeBorder(Color(nsColor: .separatorColor).opacity(0.28), lineWidth: 1)
            }
        }
        // `minWidth: 0` lets split columns shrink correctly; without it, nested scroll views can force odd horizontal alignment.
        // `minHeight: 0` keeps the pane exactly as tall as its column, so content that reports a taller
        // minimum never grows the pane and gets it re-centred (the pane top would jump between tabs).
        .frame(minWidth: 0, maxWidth: .infinity, minHeight: 0, maxHeight: .infinity, alignment: .topLeading)
        .padding(RuneSpacing.sm)
        .background {
            ZStack(alignment: .leading) {
                RuneGlassPaneSurface(role: .inspector)
                RuneGlassPaneBorder(role: .inspector)
                layoutProbe(.detail)
                RuneInspectorDocumentAnchor()
                paneFocusOutline(isFocused: keyboardPaneFocus == .detail)
            }
        }

    }

    var overviewDetails: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            // The overview inspector describes the current cluster context.
            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                Text(viewModel.state.selectedContext?.name ?? appString(.noClusterSelected))
                    .runeText(.title, weight: .bold)
                    .lineLimit(1)
                    .truncationMode(.middle)
                    .accessibilityIdentifier("overview-inspector-title")
                // The same header block as every inspector: the context is the
                // title, so the facts below never repeat it; mode is the pill.
                HStack(spacing: RuneSpacing.xs) {
                    Text(inspectorSubtitle(appString(.cluster), namespace: viewModel.state.selectedNamespace))
                        .runeText(.caption)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(1)
                    RuneBadge(
                        viewModel.state.isReadOnlyMode ? appString(.readOnlyBadge) : appString(.readWriteBadge),
                        tone: viewModel.state.isReadOnlyMode ? .warning : .neutral
                    )
                    .accessibilityLabel(interfaceLanguage.text(.modeAccessibility, ["mode": viewModel.state.isReadOnlyMode ? appString(.readOnlyBadge) : appString(.readWriteBadge)]))
                }
            }

            // The sidebar opens sections and the toolbar reloads; the
            // inspector keeps only what is its own.
            inspectorActionButtonRow {
                if !simpleMode {
                    RuneToolbarMenu {
                        Button(appString(.saveBundle)) {
                            viewModel.saveSupportBundle()
                        }

                        Button(appString(.saveBundleToExportFolder)) {
                            viewModel.saveSupportBundleToExportFolder(openAfterSave: false)
                        }

                        Button(appString(.saveBundleAndOpen)) {
                            viewModel.saveSupportBundleToExportFolder(openAfterSave: true)
                        }
                    } label: {
                        Label(appString(.saveBundle), systemImage: "square.and.arrow.down")
                    }
                }
            }

            Divider()

            VStack(alignment: .leading, spacing: RuneSpacing.xs) {
                HStack(spacing: RuneSpacing.xs) {
                    Text(appString(.writeAudit))
                        .runeText(.headline)
                    Spacer(minLength: 0)
                    RuneToolbarMenu {
                        Button(appString(.exportJSON)) {
                            viewModel.saveVisibleWriteAuditLog()
                        }

                        Button(appString(.saveJSONToExportFolder)) {
                            viewModel.saveVisibleWriteAuditLogToExportFolder(openAfterSave: false)
                        }

                        Button(appString(.saveJSONAndOpen)) {
                            viewModel.saveVisibleWriteAuditLogToExportFolder(openAfterSave: true)
                        }
                    } label: {
                        Label(appString(.export), systemImage: "square.and.arrow.up")
                    }
                    .buttonStyle(RuneToolbarButtonStyle())
                    .controlSize(.small)
                    .disabled(viewModel.state.writeAuditLog.isEmpty)
                    .help(appString(.writeAuditExportHelp))
                }

                if viewModel.state.writeAuditLog.isEmpty {
                    Text(appString(.writeAuditEmpty))
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                } else {
                    TextField(appString(.writeAuditSearchPlaceholder), text: $viewModel.writeAuditSearchQuery)
                        .textFieldStyle(RuneControlTextFieldStyle())

                    if viewModel.visibleWriteAuditEntries.isEmpty {
                        Text(appString(.writeAuditNoMatches))
                            .runeText(.micro)
                            .foregroundStyle(.runeSecondary)
                    }

                    ForEach(viewModel.visibleWriteAuditEntries.prefix(8)) { entry in
                        VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                            HStack {
                                Text(RuneWriteAuditDisplay.action(entry.action, interfaceLanguage))
                                    .runeText(.microEmphasis)
                                Spacer(minLength: 8)
                                Text(RuneWriteAuditDisplay.status(entry.status, interfaceLanguage))
                                    .runeText(.microEmphasis)
                                    .foregroundStyle(entry.status == "Succeeded" ? RuneTextStyle.success : .danger)
                            }
                            Text(entry.resource)
                                .runeText(.micro)
                                .lineLimit(1)
                                .help(entry.resource)
                            Text("\(entry.contextName) · \(entry.namespace) · \(entry.timestamp.formatted(date: .omitted, time: .standard))")
                                .runeText(.micro)
                                .foregroundStyle(.runeSecondary)
                        }
                        .padding(.vertical, RuneSpacing.xxs)
                    }
                }
            }

            Spacer(minLength: 0)
        }
    }

    var workloadDetails: some View {
        Group {
            switch viewModel.state.selectedWorkloadKind {
            case .pod:
                podDetails
            case .deployment:
                deploymentDetails
            case .statefulSet:
                statefulSetDetails
            case .daemonSet:
                daemonSetDetails
            case .job:
                jobDetails
            case .cronJob:
                cronJobInspectorContent
            case .replicaSet:
                replicaSetDetails
            case .horizontalPodAutoscaler:
                horizontalPodAutoscalerDetails
            case .service, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                EmptyView()
            case .event:
                EmptyView()
            }
        }
    }

    var replicaSetDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedReplicaSet) {
            let relatedPods = viewModel.selectedReplicaSetRelatedPods
            if !relatedPods.isEmpty {
                RelatedPodsRelationshipSection(pods: relatedPods, open: viewModel.openReplicaSetRelatedPod)
            }
        }
    }

    var statefulSetDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedStatefulSet) {
            if viewModel.state.selectedStatefulSet != nil,
               let replicas = viewModel.selectedStatefulSetReplicaCounts {
                HStack(spacing: RuneSpacing.xs) {
                    RuneStatusDot((replicas.ready >= replicas.desired ? RuneSemanticColorRole.success : replicas.ready > 0 ? .warning : .danger).color(in: activeAppearanceTheme.palette))
                    Text(interfaceLanguage.text(.replicasReady, ["ready": "\(replicas.ready)", "desired": "\(replicas.desired)"]))
                        .runeText(.body, weight: .semibold)
                }

                WorkloadReplicaScaleControlsView(
                    label: appString(.replicas),
                    isDirty: viewModel.scaleReplicaInput != replicas.desired,
                    canMutate: viewModel.canApplyClusterMutations,
                    replicas: $viewModel.scaleReplicaInput,
                    action: viewModel.requestScaleSelectedStatefulSet
                )

                Button(appString(.restartRollout)) {
                    viewModel.requestRolloutRestartSelectedStatefulSet()
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .disabled(!viewModel.canApplyClusterMutations)

                Divider()
                    .opacity(0.45)
            }

            let relatedPods = viewModel.selectedStatefulSetRelatedPods
            if !relatedPods.isEmpty {
                RelatedPodsRelationshipSection(pods: relatedPods, open: viewModel.openStatefulSetRelatedPod)
            }
        }
    }

    var daemonSetDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedDaemonSet) {
            let relatedPods = viewModel.selectedDaemonSetRelatedPods
            if !relatedPods.isEmpty {
                RelatedPodsRelationshipSection(pods: relatedPods, open: viewModel.openDaemonSetRelatedPod)
            }
        }
    }

    var cronJobInspectorContent: some View {
        genericResourceDetails(resource: viewModel.state.selectedCronJob) {
            if viewModel.state.selectedCronJob != nil {
                HStack(spacing: RuneSpacing.inset) {
                    if viewModel.state.selectedCronJob?.secondaryText == "Suspended" {
                        Button(appString(.cronJobResume)) {
                            viewModel.setSelectedCronJobSuspended(false)
                        }
                        .disabled(!viewModel.canApplyClusterMutations)
                    } else {
                        Button(appString(.cronJobSuspend)) {
                            viewModel.setSelectedCronJobSuspended(true)
                        }
                        .disabled(!viewModel.canApplyClusterMutations)
                    }
                    Button(appString(.createJobNow)) {
                        viewModel.createManualJobFromSelectedCronJob()
                    }
                    .disabled(!viewModel.canApplyClusterMutations)
                }
            }
            let relatedJobs = viewModel.selectedCronJobRelatedJobs
            if !relatedJobs.isEmpty {
                ResourceRelationshipSection(title: appString(.relatedJobs), rowCount: relatedJobs.count) {
                    ForEach(relatedJobs) { job in
                        ResourceRelationshipLinkButton(
                            title: job.name,
                            subtitle: "\(job.namespace ?? viewModel.state.selectedNamespace) · \(job.primaryText)",
                            symbol: "checklist"
                        ) {
                            viewModel.openCronJobRelatedJob(job)
                        }
                    }
                }
            }
        }
    }

    var jobDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedJob) {
            let relatedPods = viewModel.selectedJobRelatedPods
            if !relatedPods.isEmpty {
                RelatedPodsRelationshipSection(pods: relatedPods, open: viewModel.openJobRelatedPod)
            }
        }
    }

    var horizontalPodAutoscalerDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedHorizontalPodAutoscaler) {
            if let target = viewModel.selectedHorizontalPodAutoscalerScaleTarget {
                ResourceRelationshipSection(title: appString(.scaleTarget)) {
                    ResourceRelationshipLinkButton(
                        title: target.name,
                        subtitle: target.subtitle,
                        symbol: target.symbol
                    ) {
                        viewModel.openHorizontalPodAutoscalerScaleTarget(target)
                    }
                }
            }
        }
    }

    var networkingDetails: some View {
        Group {
            switch viewModel.state.selectedWorkloadKind {
            case .service:
                serviceDetails
            case .ingress:
                ingressDetails
            case .endpoint:
                genericResourceDetails(resource: viewModel.state.selectedEndpoint)
            case .networkPolicy:
                genericResourceDetails(resource: viewModel.state.selectedNetworkPolicy)
            case .pod, .deployment, .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                EmptyView()
            }
        }
    }

    var ingressDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedIngress) {
            let relatedServices = viewModel.selectedIngressRelatedServices
            if !relatedServices.isEmpty {
                ResourceRelationshipSection(title: appString(.relatedServices), rowCount: relatedServices.count) {
                    ForEach(relatedServices) { service in
                        ResourceRelationshipLinkButton(
                            title: service.name,
                            subtitle: "\(service.namespace) · \(service.type) · \(service.clusterIP)",
                            symbol: "point.3.connected.trianglepath.dotted"
                        ) {
                            viewModel.openIngressRelatedService(service)
                        }
                    }
                }
            }
        }
    }

    var configDetails: some View {
        Group {
            switch viewModel.state.selectedWorkloadKind {
            case .configMap:
                genericResourceDetails(resource: viewModel.state.selectedConfigMap)
            case .secret:
                genericResourceDetails(resource: viewModel.state.selectedSecret)
            case .pod, .deployment, .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .service, .endpoint, .ingress, .networkPolicy, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                EmptyView()
            }
        }
    }

    var storageDetails: some View {
        Group {
            switch viewModel.state.selectedWorkloadKind {
            case .persistentVolumeClaim:
                persistentVolumeClaimDetails
            case .persistentVolume:
                persistentVolumeDetails
            case .storageClass:
                genericResourceDetails(resource: viewModel.state.selectedStorageClass)
            case .node:
                nodeDetails
            default:
                EmptyView()
            }
        }
    }

    var persistentVolumeClaimDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedPersistentVolumeClaim) {
            if let persistentVolume = viewModel.selectedPersistentVolumeClaimRelatedPersistentVolume {
                ResourceRelationshipSection(title: appString(.relatedPersistentVolume)) {
                    ResourceRelationshipLinkButton(
                        title: persistentVolume.name,
                        subtitle: "\(persistentVolume.primaryText) · \(persistentVolume.secondaryText)",
                        symbol: "externaldrive.badge.checkmark"
                    ) {
                        viewModel.openPersistentVolumeClaimRelatedPersistentVolume(persistentVolume)
                    }
                }
            }
        }
    }

    var persistentVolumeDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedPersistentVolume) {
            let relatedClaims = viewModel.selectedPersistentVolumeRelatedPersistentVolumeClaims
            if !relatedClaims.isEmpty {
                ResourceRelationshipSection(title: appString(.relatedPVCs), rowCount: relatedClaims.count) {
                    ForEach(relatedClaims) { pvc in
                        ResourceRelationshipLinkButton(
                            title: pvc.name,
                            subtitle: "\(pvc.namespace ?? viewModel.state.selectedNamespace) · \(pvc.primaryText)",
                            symbol: "externaldrive.badge.person.crop"
                        ) {
                            viewModel.openPersistentVolumeRelatedPersistentVolumeClaim(pvc)
                        }
                    }
                }
            }
        }
    }

    var nodeDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedNode) {
            let relatedPods = viewModel.selectedNodeRelatedPods
            if !relatedPods.isEmpty {
                RelatedPodsRelationshipSection(pods: relatedPods, open: viewModel.openNodeRelatedPod)
            }
        }
    }

    var rbacDetails: some View {
        genericResourceDetails(resource: viewModel.state.selectedRBACResource) {
            if let role = viewModel.selectedRBACBindingReferencedRole {
                ResourceRelationshipSection(title: appString(.referencedRole)) {
                    ResourceRelationshipLinkButton(
                        title: role.name,
                        subtitle: "\(role.namespace ?? appString(.clusterScope)) · \(role.primaryText)",
                        symbol: role.kind == .clusterRole ? "lock.shield" : "person.badge.key"
                    ) {
                        viewModel.openRBACBindingReferencedRole(role)
                    }
                }
            }

            let relatedBindings = viewModel.selectedRBACRoleRelatedBindings
            if !relatedBindings.isEmpty {
                ResourceRelationshipSection(title: appString(.relatedBindings), rowCount: relatedBindings.count) {
                    ForEach(relatedBindings) { binding in
                        ResourceRelationshipLinkButton(
                            title: binding.name,
                            subtitle: "\(binding.namespace ?? appString(.clusterScope)) · \(binding.secondaryText)",
                            symbol: binding.kind == .clusterRoleBinding ? "person.2.badge.key" : "person.badge.key"
                        ) {
                            viewModel.openRBACRoleRelatedBinding(binding)
                        }
                    }
                }
            }

            if !simpleMode {
                RBACCanISimulatorPanel(viewModel: viewModel)
            }
        }
    }

    var helmDetails: some View {
        Group {
            if let resource = viewModel.state.selectedOperatorResource {
                operatorResourceDetails(resource: resource)
            } else if let release = viewModel.state.selectedHelmRelease {
                RuneInspectorScaffold(
                    title: release.name,
                    subtitle: inspectorSubtitle(appString(.helmReleaseSubtitle), namespace: release.namespace),
                    status: RuneInspectorStatus(release.status.capitalized, tone: RuneInspectorStatus.tone(for: release.status)),
                    copyAccessibilityLabel: appString(.copyHelmReleaseName),
                    bodyScrollBehavior: helmInspectorTab == .overview || helmInspectorTab == .history
                        ? .vertical
                        : .selfManaged,
                    showsActions: helmInspectorTab != .overview,
                    onCopy: { copyToClipboard(release.name) },
                    onRefresh: refreshDetailPane,
                    info: {
                        EmptyView()
                    },
                    tabs: {
                        RuneTabBar("", selection: $helmInspectorTab, tabs: HelmInspectorTab.allCases) { $0.localizedTitle(appString) }
                        .accessibilityLabel(appString(.helmInspectorAccessibility))
                    },
                    actions: {
                        helmInspectorActions
                    },
                    content: {
                        switch helmInspectorTab {
                        case .overview:
                            helmReleaseCoreInfo(release)
                        case .values:
                            exportableTextPane(
                                text: viewModel.state.helmValues,
                                emptyText: appString(.noValuesLoaded)
                            )
                        case .manifest:
                            exportableTextPane(
                                text: viewModel.state.helmManifest,
                                emptyText: appString(.noManifestLoaded)
                            )
                        case .history:
                            helmHistoryPane
                        }
                    }
                )
            } else {
                inspectorEmptyState(
                    .unselected(
                        title: appString(.selectHelmRelease),
                        message: appString(.inspectorSelectItemMessage)
                    ),
                    symbol: "ferry"
                )
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
    }

    /// Every release fact in one grid on Overview; status is the header pill
    /// and the namespace is in the subtitle, so neither repeats here.
    func helmReleaseCoreInfo(_ release: HelmReleaseSummary) -> some View {
        RuneFactGrid(appString(.helmReleaseFacts)) {
            inspectorInfoRow(appString(.helmChart), value: release.chart)
            inspectorInfoRow(appString(.helmAppVersion), value: release.appVersion)
            inspectorInfoRow(appString(.revision), value: String(release.revision))
            inspectorInfoRow(appString(.helmUpdated), value: release.updated)
            if let first = release.firstDeployed, !first.isEmpty {
                inspectorInfoRow(appString(.helmFirstDeployed), value: first)
            }
            if let type = release.chartType, !type.isEmpty {
                inspectorInfoRow(appString(.resourceType), value: type)
            }
            if let api = release.chartAPIVersion, !api.isEmpty {
                inspectorInfoRow(appString(.helmChartAPIVersion), value: api)
            }
            if let count = release.hookCount {
                inspectorInfoRow(appString(.helmHooks), value: String(count))
            }
            if let current = viewModel.state.helmHistory.first(where: { $0.revision == release.revision }) {
                inspectorInfoRow(appString(.revisions), value: String(viewModel.state.helmHistory.count))
                if !current.description.isEmpty {
                    inspectorInfoRow(appString(.inspectorMessage), value: current.description)
                }
            }
        }
    }

    @ViewBuilder
    var helmInspectorActions: some View {
        switch helmInspectorTab {
        case .values:
            Button(appString(.saveValuesEllipsis), action: viewModel.saveCurrentHelmValues)
                .buttonStyle(RuneToolbarButtonStyle())
        case .manifest:
            Button(appString(.saveManifestEllipsis), action: viewModel.saveCurrentHelmManifest)
                .buttonStyle(RuneToolbarButtonStyle())
        case .history:
            Button(appString(.saveHistoryEllipsis), action: viewModel.saveCurrentHelmHistory)
                .buttonStyle(RuneToolbarButtonStyle())
        case .overview:
            EmptyView()
        }
    }

    @ViewBuilder
    var helmHistoryPane: some View {
        if viewModel.state.helmHistory.isEmpty {
            inspectorEmptyState(
                .empty(
                    title: appString(.noHistoryLoaded),
                    message: appString(.revisionHistoryEmptyMessage)
                ),
                symbol: "clock.arrow.circlepath"
            )
        } else {
            // Rollback options are one control cluster; revisions are rows
            // divided by hairlines under a section header, not a stack of cards.
            VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorGroupSpacing) {
                RuneControlCard(fillsWidth: true) {
                    HelmRollbackOptionsView(
                        wait: $viewModel.helmRollbackWait,
                        timeout: $viewModel.helmRollbackTimeoutInput,
                        cleanupOnFail: $viewModel.helmRollbackCleanupOnFail
                    )
                }

                VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                RuneSectionLabel(appString(.revisions))
                LazyVStack(alignment: .leading, spacing: 0) {
                    ForEach(viewModel.state.helmHistory) { entry in
                        VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                            HStack {
                                Text(interfaceLanguage.text(.revisionNumber, ["revision": "\(entry.revision)"]))
                                    .runeText(.microEmphasis)
                                Spacer()
                                Button(appString(.rollback)) {
                                    viewModel.requestHelmRollback(revision: entry.revision)
                                }
                                .disabled(!viewModel.canApplyClusterMutations)
                                Text(entry.status.capitalized)
                                    .runeText(.microEmphasis)
                                    .foregroundStyle(statusColor(for: entry.status))
                            }
                            Text(entry.chart + " • " + entry.appVersion)
                                .runeText(.micro)
                                .foregroundStyle(.runeSecondary)
                            Text(entry.description)
                                .runeText(.micro)
                            Text(entry.updated)
                                .runeText(.micro)
                                .foregroundStyle(.runeSecondary)
                        }
                        .padding(.vertical, RuneSpacing.xs)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .overlay(alignment: .top) {
                            RuneHairline()
                        }
                    }
                }
                .mask {
                    Rectangle().padding(.top, 1)
                }
                }
            }
        }
    }

    func operatorResourceDetails(resource: OperatorResourceSummary) -> some View {
        RuneInspectorScaffold(
            title: resource.name,
            subtitle: inspectorSubtitle(resource.kind, namespace: resource.namespace),
            status: resource.status.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty ? nil : RuneInspectorStatus(resource.status),
            copyAccessibilityLabel: interfaceLanguage.text(.copyKindName, ["kind": resource.kind]),
            bodyScrollBehavior: genericResourceManifestTab == .overview ? .vertical : .selfManaged,
            showsActions: false,
            onCopy: { copyToClipboard(resource.name) },
            onRefresh: refreshDetailPane,
            info: {
                EmptyView()
            },
            tabs: {
                RuneTabBar(appString(.manifest), selection: $genericResourceManifestTab, tabs: GenericResourceManifestTab.allCases) { $0.localizedTitle(appString) }
                .accessibilityLabel(appString(.inspectorAccessibility))
            },
            actions: {
                EmptyView()
            },
            content: {
                switch genericResourceManifestTab {
                case .overview:
                    operatorResourceOverview(resource)
                case .describe, .yaml:
                    manifestInspectorPane(activeTab: genericResourceManifestTab)
                }
            }
        )
    }

    func operatorResourceOverview(_ resource: OperatorResourceSummary) -> some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.inspectorGroupSpacing) {
            if !resource.message.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
                    RuneSectionLabel(appString(.inspectorMessage))
                    Text(resource.message)
                        .runeText(.body)
                        .textSelection(.enabled)
                        .fixedSize(horizontal: false, vertical: true)
                        .frame(maxWidth: .infinity, alignment: .leading)
                }
            }

            RuneFactGrid(appString(.details)) {
                inspectorInfoRow(appString(.operatorFamily), value: resource.family)
                if resource.namespace == nil {
                    inspectorInfoRow(appString(.scope), value: appString(.clusterScope))
                }
                inspectorInfoRow(appString(.apiPath), value: resource.apiPath)
                ForEach(Array(resource.printerColumns.enumerated()), id: \.offset) { _, column in
                    inspectorInfoRow(column.title, value: column.value)
                }
            }
        }
    }
}
