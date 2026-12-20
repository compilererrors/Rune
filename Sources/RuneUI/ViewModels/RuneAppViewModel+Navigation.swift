import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func navigateBack() {
        guard canNavigateBack else { return }
        invalidateDeferredSelectionRestores()
        cancelPendingEventSourceNavigation()
        navigationIndex -= 1
        applyNavigationCheckpoint(navigationHistory[navigationIndex])
        updateNavigationAvailability()
    }

    public func navigateForward() {
        guard canNavigateForward else { return }
        invalidateDeferredSelectionRestores()
        cancelPendingEventSourceNavigation()
        navigationIndex += 1
        applyNavigationCheckpoint(navigationHistory[navigationIndex])
        updateNavigationAvailability()
    }

    public func setSection(_ section: RuneSection) {
        setSection(section, trackHistory: true, triggerReload: true)
    }

    func setSection(_ section: RuneSection, trackHistory: Bool, triggerReload: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()
        let previousSection = state.selectedSection
        let previousKind = state.selectedWorkloadKind
        state.selectedSection = section
        if previousSection == .helm, section != .helm {
            invalidateHelmReleaseListRequest()
            invalidateOperatorResourceListRequest()
        }
        diagnostics.log("setSection -> \(section.rawValue)")
        switch section {
        case .workloads where !workloadKinds.contains(state.selectedWorkloadKind):
            state.selectedWorkloadKind = .pod
        case .networking where !networkingKinds.contains(state.selectedWorkloadKind):
            state.selectedWorkloadKind = .service
        case .config where !configKinds.contains(state.selectedWorkloadKind):
            state.selectedWorkloadKind = .configMap
        case .storage where !storageKinds.contains(state.selectedWorkloadKind):
            state.selectedWorkloadKind = .persistentVolumeClaim
        case .rbac where !rbacKinds.contains(state.selectedWorkloadKind):
            state.selectedWorkloadKind = .role
        default:
            break
        }
        if state.selectedSection != previousSection || state.selectedWorkloadKind != previousKind {
            clearResourceBulkSelections()
        }

        if triggerReload {
            let forceNamespaceRefresh = state.selectedContext.map { store.namespaces(context: $0).isEmpty } ?? false
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: forceNamespaceRefresh, debounced: false)
        }

        if section == .rbac {
            state.reconcileRBACSelection()
        }

        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func setWorkloadKind(_ kind: KubeResourceKind) {
        setWorkloadKind(kind, trackHistory: true, triggerReload: true)
    }

    public func setHelmBrowserResourceFamily(_ family: RuneResourceListFamily) {
        guard family == .helmReleases || family == .operatorResources else { return }
        guard helmBrowserResourceFamily != family else { return }
        if UserDefaults.standard.runeSimpleMode,
           helmBrowserResourceFamily == .helmReleases,
           family != .helmReleases {
            invalidateHelmReleaseListRequest()
        }
        if UserDefaults.standard.runeSimpleMode,
           helmBrowserResourceFamily == .operatorResources,
           family != .operatorResources {
            invalidateOperatorResourceListRequest()
        }
        helmBrowserResourceFamily = family
        activateHelmBrowserSelection(for: family)
        guard state.selectedSection == .helm else { return }
        let needsHydration = switch family {
        case .helmReleases:
            state.helmReleases.isEmpty
        case .operatorResources:
            state.operatorResources.isEmpty
        default:
            false
        }
        guard UserDefaults.standard.runeSimpleMode || needsHydration else { return }
        refreshSelectedHelmBrowserResource(family: family)
    }

    func activateHelmBrowserSelection(
        for family: RuneResourceListFamily,
        preservingDeferredRestore: Bool = false
    ) {
        let wasRunningDeferredSelectionRestore = isRunningDeferredSelectionRestore
        if preservingDeferredRestore {
            isRunningDeferredSelectionRestore = true
        }
        defer {
            if preservingDeferredRestore {
                isRunningDeferredSelectionRestore = wasRunningDeferredSelectionRestore
            }
        }

        switch family {
        case .helmReleases:
            guard state.selectedOperatorResource != nil || state.selectedHelmRelease == nil else { return }
            let release = state.selectedHelmRelease ?? state.helmReleases.first
            selectHelmRelease(release, trackHistory: false)
        case .operatorResources:
            operatorResourcePage = 0
            guard state.selectedHelmRelease != nil || state.selectedOperatorResource == nil else { return }
            let resource = state.selectedOperatorResource ?? state.operatorResources.first
            selectOperatorResource(resource, trackHistory: false)
        default:
            break
        }
    }

    func setWorkloadKind(_ kind: KubeResourceKind, trackHistory: Bool, triggerReload: Bool) {
        guard kind != .event else { return }
        prepareNavigationMutation(trackHistory: trackHistory)
        cancelPendingLogReload()
        if kind != state.selectedWorkloadKind {
            clearResourceBulkSelections()
        }
        state.selectedWorkloadKind = kind
        if state.selectedSection == .rbac {
            state.reconcileRBACSelection()
        }
        let willReload = triggerReload && shouldReloadForWorkloadKind(kind)
        diagnostics.trace("workloadKind", "setWorkloadKind kind=\(kind.rawValue) willReload=\(willReload)")
        if !willReload, isLiveStatusUpdatesEnabled {
            // The list is shown from memory, so no refresh moves the watch:
            // it stayed on the kind that was left, and then stopped.
            startLiveStatusUpdates(refreshingOnConnect: true)
        }
        if willReload {
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: false, debounced: false)
        } else if !shouldLoadResourceDetailsForCurrentSection {
            state.clearResourceDetails()
        } else if pendingCurrentViewRefreshID == nil {
            loadResourceDetailsForCurrentSelectionIfNeeded()
        } else {
            diagnostics.trace("workloadKind", "deferred resource details until current view refresh completes")
        }
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func presentCommandPalette(prefilledQuery: String? = nil) {
        commandPalettePrefillQuery = prefilledQuery ?? ""
        state.isCommandPalettePresented = true
    }

    public func dismissCommandPalette() {
        state.isCommandPalettePresented = false
    }

    public func consumeCommandPalettePrefillQuery() -> String {
        let query = commandPalettePrefillQuery
        commandPalettePrefillQuery = ""
        return query
    }

    public func setContextSearchQuery(_ query: String) {
        state.contextSearchQuery = query
    }

    public func setResourceSearchQuery(_ query: String) {
        state.resourceSearchQuery = Self.normalizedResourceSearchQueryInput(query)
    }

    public static func normalizedResourceSearchQueryInput(_ query: String) -> String {
        let containsPasteSeparator = query.unicodeScalars.contains { scalar in
            CharacterSet.newlines.contains(scalar) || scalar.value == 9
        }
        guard containsPasteSeparator else { return query }

        return query
            .components(separatedBy: .whitespacesAndNewlines)
            .filter { !$0.isEmpty }
            .joined(separator: " ")
    }

    public func togglePodSort(_ column: PodListSortColumn) {
        if podSortColumn == column {
            podSortAscending.toggle()
        } else {
            podSortColumn = column
            switch column {
            case .cpu, .memory, .cpuPercent, .memoryPercent, .restarts:
                podSortAscending = false
            case .age:
                podSortAscending = true
            case .name, .status:
                podSortAscending = true
            }
        }
        visiblePodsCache = nil
    }

    public func toggleDeploymentSort(_ column: DeploymentListSortColumn) {
        if deploymentSortColumn == column {
            deploymentSortAscending.toggle()
        } else {
            deploymentSortColumn = column
            switch column {
            case .name:
                deploymentSortAscending = true
            case .replicas:
                deploymentSortAscending = false
            }
        }
        visibleDeploymentsCache = nil
    }

    public func toggleServiceSort(_ column: ServiceListSortColumn) {
        if serviceSortColumn == column {
            serviceSortAscending.toggle()
        } else {
            serviceSortColumn = column
            serviceSortAscending = true
        }
        visibleServicesCache = nil
    }

    public func toggleGenericResourceSort(_ column: GenericResourceListSortColumn) {
        if genericResourceSortColumn == column {
            genericResourceSortAscending.toggle()
        } else {
            genericResourceSortColumn = column
            genericResourceSortAscending = column == .primary ? false : true
        }
        visibleGenericResourceCaches.removeAll(keepingCapacity: true)
    }

    public func toggleHelmReleaseSort(_ column: HelmReleaseListSortColumn) {
        if helmReleaseSortColumn == column {
            helmReleaseSortAscending.toggle()
        } else {
            helmReleaseSortColumn = column
            helmReleaseSortAscending = column == .revision ? false : true
        }
    }

    public func toggleEventSort(_ column: EventListSortColumn) {
        if eventSortColumn == column {
            eventSortAscending.toggle()
        } else {
            eventSortColumn = column
            eventSortAscending = column == .lastSeen ? false : true
        }
    }

    public func toggleOperatorResourceSort(_ column: OperatorResourceListSortColumn) {
        if operatorResourceSortColumn == column {
            operatorResourceSortAscending.toggle()
        } else {
            operatorResourceSortColumn = column
            operatorResourceSortAscending = true
        }
        operatorResourcePage = 0
    }

    public func setOperatorResourceFocus(_ focus: OperatorResourceFocus) {
        guard operatorResourceFocus != focus else { return }
        operatorResourceFocus = focus
        operatorResourcePage = 0
    }

    public func setReadOnlyMode(_ value: Bool) {
        state.isReadOnlyMode = value
    }

    public func toggleSidebarVisibility() {
        isSidebarVisible.toggle()
        UserDefaults.standard.runeLayoutSidebarVisible = isSidebarVisible
    }

    public func toggleDetailPaneVisibility() {
        isDetailPaneVisible.toggle()
        UserDefaults.standard.runeLayoutDetailPaneVisible = isDetailPaneVisible
    }

    public func setHelmAllNamespaces(_ value: Bool) {
        invalidateHelmReleaseListRequest()
        state.isHelmAllNamespaces = value

        guard state.selectedSection == .helm, let context = state.selectedContext else {
            return
        }

        Task {
            do {
                try await loadHelmReleases(context: context, namespace: state.selectedNamespace)
            } catch {
                if Self.isBenignCancellationError(error) {
                    diagnostics.trace("helm", "setHelmAllNamespaces load cancelled")
                    return
                }
                state.setError(error)
            }
        }
    }

    public func setContext(_ context: KubeContext) {
        setContext(context, preferredNamespace: nil, trackHistory: true, triggerReload: true)
    }

    func setContext(
        _ context: KubeContext,
        preferredNamespace: String?,
        trackHistory: Bool,
        triggerReload: Bool
    ) {
        supersedeContextListRequestForNavigation()
        if context.name == demoContextName {
            loadDemoCluster()
            return
        }
        prepareNavigationMutation(trackHistory: trackHistory)
        diagnostics.log("setContext -> \(context.name)")
        diagnostics.trace("context", "setContext context=<redacted-context> triggerReload=\(triggerReload)")
        let previousContextName = state.selectedContext?.name
        let previousNamespace = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        let isChangingContext = context.name != previousContextName
        if isChangingContext {
            invalidateHelmReleaseListRequest()
            invalidateOperatorResourceListRequest()
            latestReplicaSetListRequestID = UUID()
            clearSpecializedResourceListsForContextChange()
        }
        if isChangingContext, let previousContextName {
            stopAndClearTerminalSessions(contextName: previousContextName)
        }
        if isChangingContext {
            clearResourceBulkSelections()
        }
        overviewPrefetchTask?.cancel()
        invalidateContextOverviewPrefetch()
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()
        // Retire the leaving scope before publishing the target context. Otherwise observers can
        // briefly receive context B paired with context A's namespace list/selection.
        state.setNamespaces([])
        if isChangingContext {
            state.selectedNamespace = ""
        }
        state.selectedContext = context
        if isChangingContext {
            state.setOverviewClusterUsage(cpuPercent: nil, memoryPercent: nil)
            state.clearResourceListFreshness()
        }
        rememberRecentContext(context.name)
        let cachedNamespaces = store.namespaces(context: context)
        let carriedNamespace = isChangingContext ? previousNamespace : ""
        let verifiedCarriedNamespace = cachedNamespaces.first {
            $0.caseInsensitiveCompare(carriedNamespace) == .orderedSame
        } ?? ""
        let savedNamespace = contextPreferences.loadPreferredNamespace(for: context.name)?
            .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let requestedPreferredNamespace: String
        let namespaceCandidates: [String]
        if let preferredNamespace {
            requestedPreferredNamespace = preferredNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            namespaceCandidates = [requestedPreferredNamespace, savedNamespace]
        } else if !verifiedCarriedNamespace.isEmpty {
            requestedPreferredNamespace = verifiedCarriedNamespace
            namespaceCandidates = [verifiedCarriedNamespace, savedNamespace]
        } else {
            requestedPreferredNamespace = savedNamespace
            namespaceCandidates = [savedNamespace]
        }
        if requestedPreferredNamespace.isEmpty, context.name != previousContextName {
            pendingNamespaceRevalidationContextName = context.name
        } else {
            pendingNamespaceRevalidationContextName = nil
        }
        state.resourceSearchQuery = ""
        state.clearResourceDetails()

        if context.name == previousContextName, !cachedNamespaces.isEmpty {
            state.selectedNamespace = resolvedNamespace(
                contextName: context.name,
                preferred: requestedPreferredNamespace,
                availableNamespaces: cachedNamespaces,
                contextDefaultNamespace: nil
            )
        } else if !cachedNamespaces.isEmpty {
            state.selectedNamespace = resolvedNamespace(
                contextName: context.name,
                preferredCandidates: namespaceCandidates,
                availableNamespaces: cachedNamespaces,
                contextDefaultNamespace: nil
            )
        } else if !requestedPreferredNamespace.isEmpty {
            diagnostics.trace(
                "context",
                "checkpoint namespace=<redacted-namespace> context=<redacted-context> until namespace list is loaded"
            )
            // Navigation checkpoint supplies a namespace string before `listNamespaces` has run for this context.
            state.selectedNamespace = requestedPreferredNamespace
        } else {
            state.selectedNamespace = ""
        }
        if !isChangingContext,
           state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines) != previousNamespace {
            clearResourceBulkSelections()
        }
        // Apply store-backed lists directly so we avoid flashing an empty table before cached rows appear.
        applyCachedSnapshot(context: context, namespace: state.selectedNamespace)

        if triggerReload {
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: true, debounced: false)
        }

        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func setNamespace(_ namespace: String) {
        setNamespace(namespace, trackHistory: true, triggerReload: true)
    }

    func setNamespace(_ namespace: String, trackHistory: Bool, triggerReload: Bool) {
        let trimmed = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }

        supersedeContextListRequestForNavigation()
        prepareNavigationMutation(trackHistory: trackHistory)
        diagnostics.log("setNamespace -> \(trimmed)")
        let previousNamespace = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed != previousNamespace {
            invalidateHelmReleaseListRequest()
            invalidateOperatorResourceListRequest()
            latestReplicaSetListRequestID = UUID()
            clearSpecializedResourceListsForNamespaceChange()
        }
        if trimmed != previousNamespace, let contextName = state.selectedContext?.name {
            stopAndClearTerminalSessions(contextName: contextName, namespace: previousNamespace)
        }
        if trimmed != previousNamespace {
            clearResourceBulkSelections()
        }
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()
        pendingNamespaceRevalidationContextName = nil
        state.selectedNamespace = trimmed
        state.clearResourceListFreshness()
        if let contextName = state.selectedContext?.name {
            contextPreferences.savePreferredNamespace(trimmed, for: contextName)
            if !state.namespaces.contains(where: { $0.caseInsensitiveCompare(trimmed) == .orderedSame }) {
                rememberManualNamespace(trimmed, for: contextName)
            }
            rememberRecentNamespace(trimmed, for: contextName)
        }
        state.clearResourceDetails()
        if let context = state.selectedContext {
            applyCachedSnapshot(context: context, namespace: trimmed)
        }
        if triggerReload {
            // Namespace switches are explicit user intent; always revalidate namespace metadata
            // for this context to avoid stale cache ordering or missing namespace rows.
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: true, debounced: false)
        }
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func openOverviewModule(_ module: OverviewModule) {
        prepareNavigationMutation(trackHistory: true)
        switch module {
        case .pods:
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.pod, trackHistory: false, triggerReload: false)
        case .deployments:
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.deployment, trackHistory: false, triggerReload: false)
        case .services:
            setSection(.networking, trackHistory: false, triggerReload: false)
            setWorkloadKind(.service, trackHistory: false, triggerReload: false)
        case .ingresses:
            setSection(.networking, trackHistory: false, triggerReload: false)
            setWorkloadKind(.ingress, trackHistory: false, triggerReload: false)
        case .configMaps:
            setSection(.config, trackHistory: false, triggerReload: false)
            setWorkloadKind(.configMap, trackHistory: false, triggerReload: false)
        case .cronJobs:
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.cronJob, trackHistory: false, triggerReload: false)
        case .nodes:
            setSection(.storage, trackHistory: false, triggerReload: false)
            setWorkloadKind(.node, trackHistory: false, triggerReload: false)
        case .events:
            setSection(.events, trackHistory: false, triggerReload: false)
        }
        refreshCurrentView()
        recordNavigationCheckpoint()
    }

    public func openOverviewSignal(_ item: OverviewSignalItem) {
        if let operatorResourceID = item.operatorResourceID,
           let resource = state.operatorResources.first(where: { $0.id == operatorResourceID }) {
            prepareNavigationMutation(trackHistory: true)
            setSection(.helm, trackHistory: false, triggerReload: false)
            setOperatorResourceFocus(Self.isGitOpsOperatorResource(resource) ? .gitOps : .all)
            selectOperatorResource(resource)
            return
        }
        guard let target = item.target else { return }
        openOverviewReference(target)
    }

    public func openOverviewDependency(_ item: OverviewDependencyItem) {
        cancelPendingEventSourceNavigation()
        guard let target = item.primaryTarget else { return }
        openOverviewReference(target)
    }

    public func openOverviewGitOpsRollup(_ item: OverviewGitOpsRollupItem) {
        prepareNavigationMutation(trackHistory: true)
        setSection(.helm, trackHistory: false, triggerReload: false)
        switch item.controller {
        case .all:
            setOperatorResourceFocus(.gitOps)
        case .flux:
            setOperatorResourceFocus(.flux)
        case .argoCD:
            setOperatorResourceFocus(.argoCD)
        case .unhealthy:
            setOperatorResourceFocus(.unhealthy)
        }
    }

    private func shouldReloadForWorkloadKind(_ kind: KubeResourceKind) -> Bool {
        switch (state.selectedSection, kind) {
        case (.workloads, .pod):
            return state.pods.isEmpty
        case (.workloads, .deployment):
            return state.deployments.isEmpty
        case (.workloads, .statefulSet):
            return state.statefulSets.isEmpty
        case (.workloads, .daemonSet):
            return state.daemonSets.isEmpty
        case (.workloads, .job):
            return state.jobs.isEmpty
        case (.workloads, .cronJob):
            return state.cronJobs.isEmpty
        case (.workloads, .replicaSet):
            return state.replicaSets.isEmpty
        case (.networking, .service):
            return state.services.isEmpty
        case (.networking, .endpoint):
            return state.endpoints.isEmpty
        case (.networking, .ingress):
            return state.ingresses.isEmpty
        case (.config, .configMap):
            return state.configMaps.isEmpty
        case (.config, .secret):
            return state.secrets.isEmpty
        case (.storage, .persistentVolumeClaim):
            return state.persistentVolumeClaims.isEmpty
        case (.storage, .persistentVolume):
            return state.persistentVolumes.isEmpty
        case (.storage, .storageClass):
            return state.storageClasses.isEmpty
        case (.storage, .node):
            return state.nodes.isEmpty
        case (.workloads, .horizontalPodAutoscaler):
            return state.horizontalPodAutoscalers.isEmpty
        case (.networking, .networkPolicy):
            return state.networkPolicies.isEmpty
        case (.rbac, .serviceAccount):
            return state.serviceAccounts.isEmpty
        case (.rbac, .role):
            return state.rbacRoles.isEmpty
        case (.rbac, .roleBinding):
            return state.rbacRoleBindings.isEmpty
        case (.rbac, .clusterRole):
            return state.rbacClusterRoles.isEmpty
        case (.rbac, .clusterRoleBinding):
            return state.rbacClusterRoleBindings.isEmpty
        default:
            return false
        }
    }

    private func currentNavigationCheckpoint() -> NavigationCheckpoint {
        NavigationCheckpoint(
            contextName: state.selectedContext?.name,
            namespace: state.selectedNamespace,
            section: state.selectedSection,
            workloadKind: state.selectedWorkloadKind,
            selectedPodName: state.selectedPod?.name,
            selectedDeploymentName: state.selectedDeployment?.name,
            selectedServiceName: state.selectedService?.name,
            selectedEventID: state.selectedEvent?.id,
            selectedStatefulSetName: state.selectedStatefulSet?.name,
            selectedDaemonSetName: state.selectedDaemonSet?.name,
            selectedJobName: state.selectedJob?.name,
            selectedCronJobName: state.selectedCronJob?.name,
            selectedReplicaSetName: state.selectedReplicaSet?.name,
            selectedPersistentVolumeClaimName: state.selectedPersistentVolumeClaim?.name,
            selectedPersistentVolumeName: state.selectedPersistentVolume?.name,
            selectedStorageClassName: state.selectedStorageClass?.name,
            selectedHorizontalPodAutoscalerName: state.selectedHorizontalPodAutoscaler?.name,
            selectedNetworkPolicyName: state.selectedNetworkPolicy?.name,
            selectedEndpointName: state.selectedEndpoint?.name,
            selectedIngressName: state.selectedIngress?.name,
            selectedConfigMapName: state.selectedConfigMap?.name,
            selectedSecretName: state.selectedSecret?.name,
            selectedNodeName: state.selectedNode?.name,
            selectedRBACResourceID: state.selectedRBACResource?.id
        )
    }

    func prepareNavigationMutation(trackHistory: Bool) {
        invalidateDeferredSelectionRestores()
        if trackHistory {
            cancelPendingEventSourceNavigation()
        }
        cancelObsoleteSelectionRequests()
        guard trackHistory, !isApplyingNavigationCheckpoint, navigationHistory.isEmpty else { return }
        navigationHistory.append(currentNavigationCheckpoint())
        navigationIndex = 0
        updateNavigationAvailability()
    }

    func invalidateDeferredSelectionRestores() {
        guard !isRunningDeferredSelectionRestore else { return }
        deferredSelectionRestoreGeneration &+= 1
        pendingLastAppStateRestore = nil
        pendingLastAppStateRestoreGeneration = nil
        navigationSelectionRestoreTask?.cancel()
        navigationSelectionRestoreTask = nil
        savedWorkspaceRestoreTask?.cancel()
        savedWorkspaceRestoreTask = nil
    }

    private func cancelObsoleteSelectionRequests() {
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()
        resourceDetailsTask = nil
        latestResourceDetailsRequestID = UUID()
        if state.isLoadingResourceDetails {
            state.finishResourceDetailLoad()
        }
        state.isLoadingLogs = false
    }

    func recordNavigationCheckpoint() {
        guard !isApplyingNavigationCheckpoint else { return }
        let checkpoint = currentNavigationCheckpoint()
        if navigationIndex >= 0, navigationIndex < navigationHistory.count, navigationHistory[navigationIndex] == checkpoint {
            updateNavigationAvailability()
            return
        }

        if navigationIndex < navigationHistory.count - 1 {
            navigationHistory.removeSubrange((navigationIndex + 1)..<navigationHistory.count)
        }

        navigationHistory.append(checkpoint)
        navigationIndex = navigationHistory.count - 1
        updateNavigationAvailability()
    }

    private func applyNavigationCheckpoint(_ checkpoint: NavigationCheckpoint) {
        isApplyingNavigationCheckpoint = true
        defer { isApplyingNavigationCheckpoint = false }

        if let contextName = checkpoint.contextName,
           let context = state.contexts.first(where: { $0.name == contextName }) {
            setContext(
                context,
                preferredNamespace: checkpoint.namespace,
                trackHistory: false,
                triggerReload: false
            )
        } else if checkpoint.contextName != nil {
            return
        }

        setSection(checkpoint.section, trackHistory: false, triggerReload: false)
        setWorkloadKind(checkpoint.workloadKind, trackHistory: false, triggerReload: false)
        restoreSelection(from: checkpoint)
        refreshCurrentView()

        invalidateDeferredSelectionRestores()
        let restoreGeneration = deferredSelectionRestoreGeneration
        navigationSelectionRestoreTask = Task { @MainActor [weak self] in
            do {
                try await Task.sleep(nanoseconds: 250_000_000)
            } catch {
                return
            }
            guard !Task.isCancelled,
                  let self,
                  self.deferredSelectionRestoreGeneration == restoreGeneration
            else {
                return
            }
            self.isRunningDeferredSelectionRestore = true
            defer {
                self.isRunningDeferredSelectionRestore = false
                if self.deferredSelectionRestoreGeneration == restoreGeneration {
                    self.navigationSelectionRestoreTask = nil
                }
            }
            self.restoreSelection(from: checkpoint)
        }
    }

    private func restoreSelection(from checkpoint: NavigationCheckpoint) {
        switch checkpoint.workloadKind {
        case .pod:
            selectPod(state.pods.first(where: { $0.name == checkpoint.selectedPodName }), trackHistory: false)
        case .deployment:
            selectDeployment(state.deployments.first(where: { $0.name == checkpoint.selectedDeploymentName }), trackHistory: false)
        case .service:
            selectService(state.services.first(where: { $0.name == checkpoint.selectedServiceName }), trackHistory: false)
        case .statefulSet:
            selectStatefulSet(state.statefulSets.first(where: { $0.name == checkpoint.selectedStatefulSetName }), trackHistory: false)
        case .daemonSet:
            selectDaemonSet(state.daemonSets.first(where: { $0.name == checkpoint.selectedDaemonSetName }), trackHistory: false)
        case .job:
            selectJob(state.jobs.first(where: { $0.name == checkpoint.selectedJobName }), trackHistory: false)
        case .cronJob:
            selectCronJob(state.cronJobs.first(where: { $0.name == checkpoint.selectedCronJobName }), trackHistory: false)
        case .replicaSet:
            selectReplicaSet(state.replicaSets.first(where: { $0.name == checkpoint.selectedReplicaSetName }), trackHistory: false)
        case .ingress:
            selectIngress(state.ingresses.first(where: { $0.name == checkpoint.selectedIngressName }), trackHistory: false)
        case .endpoint:
            selectEndpoint(state.endpoints.first(where: { $0.name == checkpoint.selectedEndpointName }), trackHistory: false)
        case .configMap:
            selectConfigMap(state.configMaps.first(where: { $0.name == checkpoint.selectedConfigMapName }), trackHistory: false)
        case .secret:
            selectSecret(state.secrets.first(where: { $0.name == checkpoint.selectedSecretName }), trackHistory: false)
        case .node:
            selectNode(state.nodes.first(where: { $0.name == checkpoint.selectedNodeName }), trackHistory: false)
        case .persistentVolumeClaim:
            selectPersistentVolumeClaim(
                state.persistentVolumeClaims.first(where: { $0.name == checkpoint.selectedPersistentVolumeClaimName }),
                trackHistory: false
            )
        case .persistentVolume:
            selectPersistentVolume(
                state.persistentVolumes.first(where: { $0.name == checkpoint.selectedPersistentVolumeName }),
                trackHistory: false
            )
        case .storageClass:
            selectStorageClass(
                state.storageClasses.first(where: { $0.name == checkpoint.selectedStorageClassName }),
                trackHistory: false
            )
        case .horizontalPodAutoscaler:
            selectHorizontalPodAutoscaler(
                state.horizontalPodAutoscalers.first(where: { $0.name == checkpoint.selectedHorizontalPodAutoscalerName }),
                trackHistory: false
            )
        case .networkPolicy:
            selectNetworkPolicy(
                state.networkPolicies.first(where: { $0.name == checkpoint.selectedNetworkPolicyName }),
                trackHistory: false
            )
        case .event:
            selectEvent(state.events.first(where: { $0.id == checkpoint.selectedEventID }), trackHistory: false)
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            let lists = state.serviceAccounts + state.rbacRoles + state.rbacRoleBindings + state.rbacClusterRoles + state.rbacClusterRoleBindings
            let match = lists.first(where: { $0.id == checkpoint.selectedRBACResourceID })
            selectRBACResource(match, trackHistory: false)
        }
    }

    private func updateNavigationAvailability() {
        canNavigateBack = navigationIndex > 0
        canNavigateForward = navigationIndex >= 0 && navigationIndex < navigationHistory.count - 1
    }
}
