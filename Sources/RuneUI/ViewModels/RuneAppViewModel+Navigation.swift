import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func navigateBack() {
        moveInNavigationHistory(by: -1)
    }

    public func navigateForward() {
        moveInNavigationHistory(by: 1)
    }

    private func moveInNavigationHistory(by step: Int) {
        guard navigationHistory.indices.contains(navigationIndex + step) else { return }
        invalidateDeferredSelectionRestores()
        cancelPendingEventSourceNavigation()
        defer { updateNavigationAvailability() }
        // A removed context needs no file access. If the nearest binding
        // changed, validate the rest in one batch, then prune the gap once.
        var identities: [String: String]?
        var target = navigationIndex + step
        while navigationHistory.indices.contains(target) {
            let checkpoint = navigationHistory[target]
            guard let name = checkpoint.contextName else { break }
            if state.contexts.contains(where: { $0.name == name }) {
                guard let expected = checkpoint.sourceScopeID else { break }
                if let identities {
                    if identities[name] == expected { break }
                } else {
                    if lastAppStateSourceScopeIdentity(for: state.kubeConfigSources, contextName: name) == expected { break }
                    let remaining = step < 0 ? navigationHistory[..<target] : navigationHistory[(target + 1)...]
                    let names = Set(remaining.compactMap(\.contextName)).intersection(state.contexts.map(\.name))
                    identities = navigationSourceIdentities(for: names)
                }
            }
            target += step
        }
        let gap = (min(target, navigationIndex) + 1)..<max(target, navigationIndex)
        if !gap.isEmpty {
            navigationHistory.removeSubrange(gap)
            if step < 0 { navigationIndex -= gap.count }
        }
        guard navigationHistory.indices.contains(navigationIndex + step) else { return }
        navigationIndex += step
        applyNavigationCheckpoint(navigationHistory[navigationIndex])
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
            helmSelectionTask?.cancel()
            latestHelmDetailsRequestID = UUID()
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
        let enteringPods = kind == .pod && state.selectedWorkloadKind != .pod && state.selectedSection == .workloads
        if kind != state.selectedWorkloadKind {
            clearResourceBulkSelections()
        }
        state.selectedWorkloadKind = kind
        if state.selectedSection == .rbac {
            state.reconcileRBACSelection()
        }
        // A status-only list may carry a mix of old metrics and newly created pods.
        let willReload = triggerReload && (enteringPods || shouldReloadForWorkloadKind(kind))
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

    func applyHelmNamespaceScope(_ allNamespaces: Bool) {
        guard state.isHelmAllNamespaces != allNamespaces else { return }
        invalidateHelmReleaseListRequest()
        if !allNamespaces {
            // Drop foreign releases and rollback targets even if the next read fails.
            clearHelmReleaseList()
        }
        state.isHelmAllNamespaces = allNamespaces
    }

    public func setHelmAllNamespaces(_ value: Bool) {
        applyHelmNamespaceScope(value)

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
        if context.name != state.selectedContext?.name || preferredNamespace.map({ $0 != state.selectedNamespace }) == true {
            rememberLeavingScope()
        }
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
        let remembered = trackHistory && triggerReload && isChangingContext ? rememberedViews(for: context) : []
        let requestedPreferredNamespace: String
        let namespaceCandidates: [String]
        if let preferredNamespace {
            requestedPreferredNamespace = preferredNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            namespaceCandidates = [requestedPreferredNamespace, savedNamespace]
        } else if let last = remembered.first {
            requestedPreferredNamespace = last.namespace
            namespaceCandidates = [last.namespace, verifiedCarriedNamespace, savedNamespace]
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
            invalidateNamespaceResourceLists()
            clearResourceBulkSelections()
        }
        pendingScopeView = remembered.first { $0.namespace == state.selectedNamespace }
        // Apply store-backed lists directly so we avoid flashing an empty table before cached rows appear.
        applyCachedSnapshot(context: context, namespace: state.selectedNamespace)

        if triggerReload {
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: true, debounced: false)
        }

        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    private func invalidateNamespaceResourceLists() {
        invalidateHelmReleaseListRequest()
        invalidateOperatorResourceListRequest()
        latestReplicaSetListRequestID = UUID()
        clearSpecializedResourceListsForNamespaceChange()
    }

    public func setNamespace(_ namespace: String) {
        setNamespace(namespace, trackHistory: true, triggerReload: true)
    }

    func setNamespace(_ namespace: String, trackHistory: Bool, triggerReload: Bool) {
        let trimmed = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }
        if trimmed != state.selectedNamespace { rememberLeavingScope() }

        supersedeContextListRequestForNavigation()
        prepareNavigationMutation(trackHistory: trackHistory)
        diagnostics.log("setNamespace -> \(trimmed)")
        let previousNamespace = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed != previousNamespace {
            invalidateNamespaceResourceLists()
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
            if trackHistory, triggerReload, trimmed != previousNamespace {
                pendingScopeView = rememberedViews(for: context).first { $0.namespace == trimmed }
                if pendingScopeView != nil { state.resourceSearchQuery = "" }
            }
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
        if clusterHealthIssues.contains(where: { $0.id == item.id }) {
            isAuthDoctorSheetPresented = true
            runAuthDoctor()
            return
        }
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
            // Overview and Deployments can supply status-only rows.
            // Those rows do not mean the pod table has fetched usage.
            return state.pods.isEmpty || (podMetricsRefreshTask == nil &&
                state.pods.allSatisfy { $0.cpuUsage == nil && $0.memoryUsage == nil })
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
        let selection: String?
        switch state.selectedSection {
        case .events: selection = state.selectedEvent?.id
        case .rbac: selection = state.selectedRBACResource?.id
        case .helm:
            if let release = state.selectedHelmRelease {
                selection = "release:" + release.id
            } else {
                selection = state.selectedOperatorResource.map { "operator:" + $0.id }
            }
        case .overview, .terminal: selection = nil
        default: selection = selectedResourceName()
        }
        return NavigationCheckpoint(
            contextName: state.selectedContext?.name,
            namespace: state.selectedNamespace,
            section: state.selectedSection,
            workloadKind: state.selectedWorkloadKind,
            selection: selection,
            sourceScopeID: lastAppStateSourceScopeIdentity(
                for: state.kubeConfigSources, contextName: state.selectedContext?.name
            ),
            isHelmAllNamespaces: state.selectedSection == .helm ? state.isHelmAllNamespaces : nil,
            canPersist: UserDefaults.standard.runeRememberNavigationHistory
        )
    }

    func restoreNavigationHistory(_ saved: SavedNavigationHistory) {
        guard UserDefaults.standard.runeRememberNavigationHistory, navigationHistory.count <= 1 else { return }
        let back = saved.back.suffix(SavedNavigationHistory.limit)
        let forward = saved.forward.prefix(SavedNavigationHistory.limit - back.count)
        let names = Set((back + forward).map(\.contextName)).intersection(state.contexts.map(\.name))
        let sources = navigationSourceIdentities(for: names)
        func checkpoint(_ entry: SavedNavigationHistory.Destination) -> NavigationCheckpoint? {
            guard sources[entry.contextName] == entry.sourceScopeID, !entry.namespace.isEmpty,
                  let section = RuneSection(rawValue: entry.sectionID),
                  let kind = KubeResourceKind(rawValue: entry.workloadKindID) else { return nil }
            return NavigationCheckpoint(
                contextName: entry.contextName, namespace: entry.namespace,
                section: section, workloadKind: kind, selection: entry.selection, sourceScopeID: entry.sourceScopeID,
                isHelmAllNamespaces: entry.isHelmAllNamespaces
            )
        }
        navigationHistory = back.compactMap(checkpoint)
        navigationIndex = navigationHistory.count
        navigationHistory.append(currentNavigationCheckpoint())
        navigationHistory.append(contentsOf: forward.compactMap(checkpoint))
        updateNavigationAvailability()
    }

    func navigationPersistenceChanged(enabled: Bool, keepingLastSession: Bool) {
        if enabled {
            updateRestoredScopeCheckpoint()
            return
        }
        // Keep Back and Forward working in memory, but do not save these visits on re-enabling.
        for index in navigationHistory.indices { navigationHistory[index].canPersist = false }
        pendingLastAppStateRestore?.navigation = nil
        lastSavedAppStateSnapshot?.navigation = nil
        if keepingLastSession, var saved = lastAppStateStore.loadLastAppState(), saved.navigation != nil {
            saved.navigation = nil
            lastAppStateStore.saveLastAppState(saved)
        }
    }

    func updateRestoredScopeCheckpoint() {
        guard navigationHistory.indices.contains(navigationIndex),
              navigationHistory[navigationIndex].contextName == state.selectedContext?.name,
              navigationHistory[navigationIndex].namespace == state.selectedNamespace else { return }
        navigationHistory[navigationIndex] = currentNavigationCheckpoint()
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
        pendingScopeView = nil
        restoringScopeView = false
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

        if checkpoint.section == .helm, let allNamespaces = checkpoint.isHelmAllNamespaces {
            applyHelmNamespaceScope(allNamespaces)
        }
        if checkpoint.section == .helm, let selection = checkpoint.selection {
            helmBrowserResourceFamily = selection.hasPrefix("operator:") ? .operatorResources : .helmReleases
        }
        setSection(checkpoint.section, trackHistory: false, triggerReload: false)
        setWorkloadKind(checkpoint.workloadKind, trackHistory: false, triggerReload: false)
        restoreSelection(from: checkpoint)
        refreshCurrentView()

        invalidateDeferredSelectionRestores()
        let restoreGeneration = deferredSelectionRestoreGeneration
        let refresh = scheduledRefreshTask
        navigationSelectionRestoreTask = Task { @MainActor [weak self] in
            await refresh?.value
            guard !Task.isCancelled, let self,
                  self.deferredSelectionRestoreGeneration == restoreGeneration,
                  self.state.selectedContext?.name == checkpoint.contextName,
                  self.state.selectedNamespace == checkpoint.namespace
            else { return }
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
        guard state.selectedNamespace == checkpoint.namespace else { return }
        switch checkpoint.section {
        case .events:
            if let selection = checkpoint.selection {
                selectEvent(state.events.first { $0.id == selection }, trackHistory: false)
            }
            return
        case .helm:
            if let selection = checkpoint.selection,
               let release = state.helmReleases.first(where: { "release:" + $0.id == selection }) {
                selectHelmRelease(release, trackHistory: false)
            } else if let selection = checkpoint.selection,
                      let resource = state.operatorResources.first(where: { "operator:" + $0.id == selection }) {
                selectOperatorResource(resource, trackHistory: false)
            }
            return
        case .overview, .terminal: return
        default: break
        }
        switch checkpoint.workloadKind {
        case .pod:
            selectPod(state.pods.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .deployment:
            selectDeployment(state.deployments.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .service:
            selectService(state.services.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .statefulSet:
            selectStatefulSet(state.statefulSets.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .daemonSet:
            selectDaemonSet(state.daemonSets.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .job:
            selectJob(state.jobs.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .cronJob:
            selectCronJob(state.cronJobs.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .replicaSet:
            selectReplicaSet(state.replicaSets.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .ingress:
            selectIngress(state.ingresses.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .endpoint:
            selectEndpoint(state.endpoints.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .configMap:
            selectConfigMap(state.configMaps.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .secret:
            selectSecret(state.secrets.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .node:
            selectNode(state.nodes.first(where: { $0.name == checkpoint.selection }), trackHistory: false)
        case .persistentVolumeClaim:
            selectPersistentVolumeClaim(
                state.persistentVolumeClaims.first(where: { $0.name == checkpoint.selection }),
                trackHistory: false
            )
        case .persistentVolume:
            selectPersistentVolume(
                state.persistentVolumes.first(where: { $0.name == checkpoint.selection }),
                trackHistory: false
            )
        case .storageClass:
            selectStorageClass(
                state.storageClasses.first(where: { $0.name == checkpoint.selection }),
                trackHistory: false
            )
        case .horizontalPodAutoscaler:
            selectHorizontalPodAutoscaler(
                state.horizontalPodAutoscalers.first(where: { $0.name == checkpoint.selection }),
                trackHistory: false
            )
        case .networkPolicy:
            selectNetworkPolicy(
                state.networkPolicies.first(where: { $0.name == checkpoint.selection }),
                trackHistory: false
            )
        case .event:
            selectEvent(state.events.first(where: { $0.id == checkpoint.selection }), trackHistory: false)
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            let lists = state.serviceAccounts + state.rbacRoles + state.rbacRoleBindings + state.rbacClusterRoles + state.rbacClusterRoleBindings
            let match = lists.first(where: { $0.id == checkpoint.selection })
            selectRBACResource(match, trackHistory: false)
        }
    }

    private func updateNavigationAvailability() {
        canNavigateBack = navigationIndex > 0
        canNavigateForward = navigationIndex >= 0 && navigationIndex < navigationHistory.count - 1
        if UserDefaults.standard.runeRememberNavigationHistory { scheduleLastAppStatePersistence() }
    }
}
