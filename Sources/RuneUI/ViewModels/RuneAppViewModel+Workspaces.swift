import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func toggleFavoriteNamespace(_ namespace: String) {
        guard let id = favoriteNamespaceID(namespace) else { return }
        state.toggleFavoriteNamespace(id: id)
        contextPreferences.saveFavoriteNamespaceIDs(state.favoriteNamespaceIDs)
    }

    public func isFavoriteNamespace(_ namespace: String) -> Bool {
        guard let id = favoriteNamespaceID(namespace) else { return false }
        return state.isFavoriteNamespace(id: id)
    }

    public func saveCurrentWorkspace(named rawName: String) {
        let name = rawName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !name.isEmpty else { return }

        let snapshot = SavedWorkspaceSnapshot(
            name: name,
            contextName: state.selectedContext?.name,
            namespace: state.selectedNamespace,
            section: state.selectedSection,
            workloadKind: state.selectedWorkloadKind,
            isFavorite: existingSavedWorkspaceFavorite(named: name),
            resourceKind: selectedResourceKindLabel(),
            resourceName: selectedResourceName(),
            resourceNamespace: selectedResourceNamespace(),
            logPresetID: selectedLogPreset.rawValue,
            logContainer: selectedLogContainer,
            includePreviousLogs: includePreviousLogs,
            isLogTailModeEnabled: isLogTailModeEnabled,
            isSidebarVisible: isSidebarVisible,
            isDetailPaneVisible: isDetailPaneVisible,
            inspectorState: currentSavedWorkspaceInspectorState
        )
        savedWorkspaces = ([snapshot] + savedWorkspaces.filter {
            $0.name.caseInsensitiveCompare(name) != .orderedSame
        })
        persistSavedWorkspaces()
    }

    public func deleteSavedWorkspace(_ workspace: SavedWorkspaceSnapshot) {
        savedWorkspaces.removeAll { $0.id == workspace.id }
        persistSavedWorkspaces()
    }

    public func toggleSavedWorkspaceFavorite(_ workspace: SavedWorkspaceSnapshot) {
        savedWorkspaces = savedWorkspaces.map { current in
            guard current.id == workspace.id else { return current }
            return SavedWorkspaceSnapshot(
                id: current.id,
                name: current.name,
                contextName: current.contextName,
                namespace: current.namespace,
                section: current.section,
                workloadKind: current.workloadKind,
                isFavorite: !current.isFavorite,
                resourceKind: current.resourceKind,
                resourceName: current.resourceName,
                resourceNamespace: current.resourceNamespace,
                logPresetID: current.logPresetID,
                logContainer: current.logContainer,
                includePreviousLogs: current.includePreviousLogs,
                isLogTailModeEnabled: current.isLogTailModeEnabled,
                isSidebarVisible: current.isSidebarVisible,
                isDetailPaneVisible: current.isDetailPaneVisible,
                inspectorState: current.inspectorState
            )
        }
        persistSavedWorkspaces()
    }

    public func openSavedWorkspace(_ workspace: SavedWorkspaceSnapshot) {
        // A workspace belongs to its context. Without it nothing is applied:
        // its namespace, section and resource name would otherwise land on
        // whichever cluster is selected now.
        if let contextName = workspace.contextName,
           !state.contexts.contains(where: { $0.name == contextName }) {
            state.setErrorMessage(
                RuneLanguage.current.text(.workspaceContextNotLoaded, ["context": contextName])
            )
            return
        }
        invalidateDeferredSelectionRestores()
        prepareNavigationMutation(trackHistory: true)
        if let contextName = workspace.contextName,
           let context = state.contexts.first(where: { $0.name == contextName }) {
            setContext(context, preferredNamespace: workspace.namespace, trackHistory: false, triggerReload: false)
        }

        if !workspace.namespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            setNamespace(workspace.namespace, trackHistory: false, triggerReload: false)
        }

        setSection(workspace.section, trackHistory: false, triggerReload: false)
        setWorkloadKind(workspace.workloadKind, trackHistory: false, triggerReload: false)

        if let context = state.selectedContext {
            applyCachedSnapshot(context: context, namespace: state.selectedNamespace)
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: true, debounced: false)
        }
        restoreSavedWorkspaceResourceSelection(workspace)
        applySavedWorkspacePresentationState(workspace)
        recordNavigationCheckpoint()

        invalidateDeferredSelectionRestores()
        let restoreGeneration = deferredSelectionRestoreGeneration
        savedWorkspaceRestoreTask = Task { @MainActor [weak self] in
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
                    self.savedWorkspaceRestoreTask = nil
                }
            }
            self.restoreSavedWorkspaceResourceSelection(workspace)
        }
    }

    private func applySavedWorkspacePresentationState(_ workspace: SavedWorkspaceSnapshot) {
        if let logPresetID = workspace.logPresetID,
           let preset = PodLogPreset(rawValue: logPresetID) {
            selectedLogPreset = preset
        }
        if let includePreviousLogs = workspace.includePreviousLogs {
            self.includePreviousLogs = includePreviousLogs
        }
        if let logContainer = workspace.logContainer {
            selectedLogContainer = logContainer
        }
        if let isSidebarVisible = workspace.isSidebarVisible {
            self.isSidebarVisible = isSidebarVisible
            UserDefaults.standard.runeLayoutSidebarVisible = isSidebarVisible
        }
        if let isDetailPaneVisible = workspace.isDetailPaneVisible {
            self.isDetailPaneVisible = isDetailPaneVisible
            UserDefaults.standard.runeLayoutDetailPaneVisible = isDetailPaneVisible
        }
        if let isLogTailModeEnabled = workspace.isLogTailModeEnabled {
            self.isLogTailModeEnabled = isLogTailModeEnabled
        }
        if let inspectorState = workspace.inspectorState {
            savedWorkspaceInspectorRestoreRequest = SavedWorkspaceInspectorRestoreRequest(inspectorState: inspectorState)
        }
    }

    public func updateSavedWorkspaceInspectorState(_ inspectorState: SavedWorkspaceInspectorState) {
        currentSavedWorkspaceInspectorState = inspectorState
        scheduleLastAppStatePersistence()
    }

    func applyInitialLastAppState(_ snapshot: LastAppStateSnapshot) {
        if let sectionID = snapshot.sectionID,
           let section = RuneSection(rawValue: sectionID) {
            state.selectedSection = section
        }
        if let workloadKindID = snapshot.workloadKindID,
           let workloadKind = KubeResourceKind(rawValue: workloadKindID) {
            state.selectedWorkloadKind = workloadKind
        }
        if let logPresetID = snapshot.logPresetID {
            selectedLogPreset = PodLogPreset(rawValue: logPresetID) ?? .recentLines
        }
        if let includePreviousLogs = snapshot.includePreviousLogs {
            self.includePreviousLogs = includePreviousLogs
        }
        if let isHelmAllNamespaces = snapshot.isHelmAllNamespaces {
            applyHelmNamespaceScope(isHelmAllNamespaces)
        }
        if let raw = snapshot.podSortColumnID,
           let value = PodListSortColumn(rawValue: raw) {
            podSortColumn = value
        }
        if let value = snapshot.podSortAscending {
            podSortAscending = value
        }
        if let raw = snapshot.deploymentSortColumnID,
           let value = DeploymentListSortColumn(rawValue: raw) {
            deploymentSortColumn = value
        }
        if let value = snapshot.deploymentSortAscending {
            deploymentSortAscending = value
        }
        if let raw = snapshot.serviceSortColumnID,
           let value = ServiceListSortColumn(rawValue: raw) {
            serviceSortColumn = value
        }
        if let value = snapshot.serviceSortAscending {
            serviceSortAscending = value
        }
        if let raw = snapshot.genericResourceSortColumnID,
           let value = GenericResourceListSortColumn(rawValue: raw) {
            genericResourceSortColumn = value
        }
        if let value = snapshot.genericResourceSortAscending {
            genericResourceSortAscending = value
        }
        if let raw = snapshot.helmReleaseSortColumnID,
           let value = HelmReleaseListSortColumn(rawValue: raw) {
            helmReleaseSortColumn = value
        }
        if let value = snapshot.helmReleaseSortAscending {
            helmReleaseSortAscending = value
        }
        if let raw = snapshot.eventSortColumnID,
           let value = EventListSortColumn(rawValue: raw) {
            eventSortColumn = value
        }
        if let value = snapshot.eventSortAscending {
            eventSortAscending = value
        }
        if let raw = snapshot.operatorResourceSortColumnID,
           let value = OperatorResourceListSortColumn(rawValue: raw) {
            operatorResourceSortColumn = value
        }
        if let value = snapshot.operatorResourceSortAscending {
            operatorResourceSortAscending = value
        }
        if let raw = snapshot.operatorResourceFocusID,
           let value = OperatorResourceFocus(rawValue: raw) {
            operatorResourceFocus = value
        }
        if let inspectorState = snapshot.inspectorState {
            currentSavedWorkspaceInspectorState = inspectorState
            savedWorkspaceInspectorRestoreRequest = SavedWorkspaceInspectorRestoreRequest(
                inspectorState: inspectorState
            )
            if inspectorState.helmBrowserTabID == "operatorResources" {
                helmBrowserResourceFamily = .operatorResources
            } else if inspectorState.helmBrowserTabID == "releases" {
                helmBrowserResourceFamily = .helmReleases
            }
        }
        if snapshot.sectionID == RuneSection.helm.rawValue,
           let resourceKind = snapshot.resourceKind {
            helmBrowserResourceFamily = resourceKind == HelmReleaseSummary.savedWorkspaceKindLabel
                ? .helmReleases
                : .operatorResources
        }
    }

    private var currentLastAppStateSnapshot: LastAppStateSnapshot {
        let inspectorState = currentSavedWorkspaceInspectorState.map {
            SavedWorkspaceInspectorState(
                podTabID: $0.podTabID,
                serviceTabID: $0.serviceTabID,
                deploymentTabID: $0.deploymentTabID,
                genericManifestTabID: $0.genericManifestTabID,
                helmTabID: $0.helmTabID,
                helmBrowserTabID: $0.helmBrowserTabID,
                terminalTabID: $0.terminalTabID,
                isYAMLInlineEditing: nil,
                showsHistoricalDeploymentReplicaSets: $0.showsHistoricalDeploymentReplicaSets,
                expandedOverviewPanels: $0.expandedOverviewPanels,
                showsRestartedPods: $0.showsRestartedPods
            )
        }
        let logContainer: String?
        if state.selectedSection == .workloads,
           state.selectedWorkloadKind == .pod,
           state.selectedPod != nil {
            logContainer = selectedLogContainerName
        } else {
            logContainer = nil
        }
        var snapshot = LastAppStateSnapshot(
            sourceScopeID: lastAppStateSourceScopeIdentity(
                for: state.kubeConfigSources,
                contextName: state.selectedContext?.name
            ),
            contextName: state.selectedContext?.name,
            namespace: state.selectedNamespace,
            sectionID: state.selectedSection.rawValue,
            workloadKindID: state.selectedWorkloadKind.rawValue,
            resourceID: selectedResourceID(),
            resourceKind: selectedResourceKindLabel(),
            resourceName: selectedResourceName(),
            resourceNamespace: selectedResourceNamespace(),
            logPresetID: selectedLogPreset.rawValue,
            logContainer: logContainer,
            includePreviousLogs: includePreviousLogs,
            isHelmAllNamespaces: state.isHelmAllNamespaces,
            podSortColumnID: podSortColumn.rawValue,
            podSortAscending: podSortAscending,
            deploymentSortColumnID: deploymentSortColumn.rawValue,
            deploymentSortAscending: deploymentSortAscending,
            serviceSortColumnID: serviceSortColumn.rawValue,
            serviceSortAscending: serviceSortAscending,
            genericResourceSortColumnID: genericResourceSortColumn.rawValue,
            genericResourceSortAscending: genericResourceSortAscending,
            helmReleaseSortColumnID: helmReleaseSortColumn.rawValue,
            helmReleaseSortAscending: helmReleaseSortAscending,
            eventSortColumnID: eventSortColumn.rawValue,
            eventSortAscending: eventSortAscending,
            operatorResourceSortColumnID: operatorResourceSortColumn.rawValue,
            operatorResourceSortAscending: operatorResourceSortAscending,
            operatorResourceFocusID: operatorResourceFocus.rawValue,
            inspectorState: inspectorState
        )
        if UserDefaults.standard.runeRememberNavigationHistory, snapshot.sourceScopeID != nil {
            snapshot.navigation = SavedNavigationHistory(checkpoints: navigationHistory, index: navigationIndex)
        }
        if UserDefaults.standard.runeRememberScopeViews {
            let previous = previousScopeViews.filter {
                $0.sourceScopeID != snapshot.sourceScopeID || $0.namespace != snapshot.namespace
            }
            snapshot.previousViews = previous.isEmpty ? nil : previous
        }
        return snapshot
    }

    // Capture before the outgoing selection is cleared, including changes
    // made within the normal 120 ms save debounce.
    func rememberLeavingScope() {
        guard UserDefaults.standard.runeRememberScopeViews, pendingScopeView == nil,
              pendingLastAppStateRestore == nil, state.selectedContext != nil,
              !state.selectedNamespace.isEmpty,
              let view = RememberedScopeView(currentLastAppStateSnapshot) else { return }
        previousScopeViews.removeAll { $0.sourceScopeID == view.sourceScopeID && $0.namespace == view.namespace }
        previousScopeViews.insert(view, at: 0)
        if previousScopeViews.count > RememberedScopeView.limit { previousScopeViews.removeLast() }
    }

    func rememberedViews(for context: KubeContext) -> [RememberedScopeView] {
        guard UserDefaults.standard.runeRememberScopeViews, !previousScopeViews.isEmpty,
              let scope = lastAppStateSourceScopeIdentity(for: state.kubeConfigSources, contextName: context.name)
        else { return [] }
        return previousScopeViews.filter { $0.sourceScopeID == scope }
    }

    // The live namespace resolution can choose a fallback if a namespace
    // disappeared. Never open another namespace's inspector in that case.
    func restoreScopeViewIfNeeded(context: KubeContext, namespace: String) {
        guard let view = pendingScopeView else { return }
        pendingScopeView = nil
        guard UserDefaults.standard.runeRememberScopeViews, view.namespace == namespace,
              state.selectedContext == context, state.selectedNamespace == namespace,
              RuneSection(rawValue: view.sectionID) != nil,
              KubeResourceKind(rawValue: view.workloadKindID) != nil else {
            scheduleLastAppStatePersistence()
            return
        }
        let snapshot = view.snapshot(contextName: context.name)
        guard lastAppStateSourceScopeMatches(snapshot) else { return }
        restoringScopeView = true
        pendingLastAppStateRestore = snapshot
        pendingLastAppStateRestoreGeneration = deferredSelectionRestoreGeneration
        applyInitialLastAppState(snapshot)
    }

    func clearRememberedScopeViews(keepingLastSession: Bool) {
        guard !previousScopeViews.isEmpty || pendingScopeView != nil || restoringScopeView else { return }
        previousScopeViews.removeAll()
        pendingScopeView = nil
        if restoringScopeView { discardPendingLastAppStateRestore() }
        pendingLastAppStateRestore?.previousViews = nil
        lastSavedAppStateSnapshot?.previousViews = nil
        if keepingLastSession, var saved = lastAppStateStore.loadLastAppState(), saved.previousViews != nil {
            saved.previousViews = nil
            lastAppStateStore.saveLastAppState(saved)
        }
    }

    func scheduleLastAppStatePersistence() {
        guard UserDefaults.standard.runeSaveLastAppState,
              pendingLastAppStateRestore == nil
        else { return }

        lastAppStatePersistTask?.cancel()
        lastAppStatePersistTask = Task { @MainActor [weak self] in
            do {
                try await Task.sleep(nanoseconds: 120_000_000)
            } catch {
                return
            }
            guard let self,
                  UserDefaults.standard.runeSaveLastAppState,
                  self.pendingLastAppStateRestore == nil
            else { return }
            self.saveLastAppStateIfChanged()
            self.lastAppStatePersistTask = nil
        }
    }

    /// Writes the state only when it differs from what was last written:
    /// most settings writes that schedule a save change nothing in it.
    func saveLastAppStateIfChanged() {
        guard pendingScopeView == nil else { return }
        let snapshot = currentLastAppStateSnapshot
        guard snapshot != lastSavedAppStateSnapshot else { return }
        lastAppStateStore.saveLastAppState(snapshot)
        lastSavedAppStateSnapshot = snapshot
    }

    public func persistLastAppStateNow() {
        lastAppStatePersistTask?.cancel()
        lastAppStatePersistTask = nil
        guard UserDefaults.standard.runeSaveLastAppState,
              pendingScopeView == nil, pendingLastAppStateRestore == nil
        else { return }
        let snapshot = currentLastAppStateSnapshot
        lastAppStateStore.saveLastAppState(snapshot)
        lastSavedAppStateSnapshot = snapshot
    }

    public func loadPersistedTerminalWorkspaceState() -> TerminalWorkspaceStateSnapshot? {
        guard let currentScope = terminalWorkspacePersistenceScope,
              let snapshot = terminalWorkspaceStateStore.loadTerminalWorkspaceState(),
              snapshot.sourceScopeID == currentScope.sourceScopeID,
              snapshot.contextName == currentScope.contextName,
              snapshot.namespace == currentScope.namespace
        else { return nil }
        return snapshot
    }

    public func persistTerminalWorkspaceState(_ snapshot: TerminalWorkspaceStateSnapshot) {
        guard UserDefaults.standard.runeSaveLastAppState,
              let currentScope = terminalWorkspacePersistenceScope
        else { return }
        terminalWorkspaceStateStore.saveTerminalWorkspaceState(
            snapshot.scoped(
                sourceScopeID: currentScope.sourceScopeID,
                contextName: currentScope.contextName,
                namespace: currentScope.namespace
            )
        )
    }

    public func clearPersistedTerminalWorkspaceState() {
        terminalWorkspaceStateStore.clearTerminalWorkspaceState()
    }

    public var terminalWorkspaceRestoreScopeID: String? {
        guard let scope = terminalWorkspacePersistenceScope else { return nil }
        return [scope.sourceScopeID, scope.contextName, scope.namespace]
            .joined(separator: "\u{0}")
    }

    private var terminalWorkspacePersistenceScope:
        (sourceScopeID: String, contextName: String, namespace: String)? {
        guard let contextName = state.selectedContext?.name,
              let sourceScopeID = lastAppStateSourceScopeIdentity(
                  for: state.kubeConfigSources,
                  contextName: contextName
              )
        else { return nil }
        let namespace = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !namespace.isEmpty else { return nil }
        return (sourceScopeID, contextName, namespace)
    }

    func lastAppStateSourceScopeMatches(_ snapshot: LastAppStateSnapshot) -> Bool {
        guard let sourceScopeID = snapshot.sourceScopeID,
              let contextName = snapshot.contextName
        else { return false }
        return sourceScopeID == lastAppStateSourceScopeIdentity(
            for: state.kubeConfigSources,
            contextName: contextName
        )
    }

    private func lastAppStateCanRestoreInCurrentClusterScope(
        _ snapshot: LastAppStateSnapshot
    ) -> Bool {
        lastAppStateSourceScopeMatches(snapshot)
    }

    func preservePendingLastAppStateRestoreAfterFailure() {
        lastAppStatePersistTask?.cancel()
        lastAppStatePersistTask = nil
    }

    private func discardPendingLastAppStateRestore() {
        restoringScopeView = false
        pendingLastAppStateRestore = nil
        pendingLastAppStateRestoreGeneration = nil
    }

    func discardKnownUnsafePendingLastAppStateRestore(
        for sources: [KubeConfigSource]
    ) {
        guard let snapshot = pendingLastAppStateRestore else { return }
        guard let savedScopeID = snapshot.sourceScopeID,
              let contextName = snapshot.contextName
        else {
            discardPendingLastAppStateRestore()
            return
        }
        guard let currentScopeID = lastAppStateSourceScopeIdentity(
            for: sources,
            contextName: contextName
        ) else { return }
        if savedScopeID != currentScopeID {
            discardPendingLastAppStateRestore()
        }
    }

    private func resourceListFamilyRequiredToRestore(
        _ snapshot: LastAppStateSnapshot
    ) -> RuneResourceListFamily? {
        guard snapshot.resourceName != nil,
              let sectionID = snapshot.sectionID,
              let section = RuneSection(rawValue: sectionID)
        else { return nil }

        switch section {
        case .events:
            return .events
        case .helm:
            return snapshot.resourceKind == HelmReleaseSummary.savedWorkspaceKindLabel
                ? .helmReleases
                : .operatorResources
        case .rbac:
            return resourceListFamily(forResourceKindLabel: snapshot.resourceKind)
        case .workloads, .networking, .config, .storage:
            guard let kindID = snapshot.workloadKindID,
                  let kind = KubeResourceKind(rawValue: kindID)
            else { return resourceListFamily(forResourceKindLabel: snapshot.resourceKind) }
            return resourceListFamily(for: kind)
        case .overview, .terminal:
            return nil
        }
    }

    func resourceListFamily(for kind: KubeResourceKind) -> RuneResourceListFamily {
        switch kind {
        case .pod: return .pods
        case .deployment: return .deployments
        case .statefulSet: return .statefulSets
        case .daemonSet: return .daemonSets
        case .job: return .jobs
        case .cronJob: return .cronJobs
        case .replicaSet: return .replicaSets
        case .service: return .services
        case .endpoint: return .endpoints
        case .ingress: return .ingresses
        case .configMap: return .configMaps
        case .secret: return .secrets
        case .node: return .nodes
        case .event: return .events
        case .serviceAccount: return .serviceAccounts
        case .role: return .rbacRoles
        case .roleBinding: return .rbacRoleBindings
        case .clusterRole: return .rbacClusterRoles
        case .clusterRoleBinding: return .rbacClusterRoleBindings
        case .persistentVolumeClaim: return .persistentVolumeClaims
        case .persistentVolume: return .persistentVolumes
        case .storageClass: return .storageClasses
        case .horizontalPodAutoscaler: return .horizontalPodAutoscalers
        case .networkPolicy: return .networkPolicies
        }
    }

    func resourceListFamily(forResourceKindLabel label: String?) -> RuneResourceListFamily? {
        guard let label else { return nil }
        return KubeResourceKind.allCases
            .first { $0.kubernetesResourceName == label.lowercased() }
            .map { resourceListFamily(for: $0) }
    }

    func completePendingLastAppStateRestoreAfterSnapshot(
        failedFamilies: Set<RuneResourceListFamily> = [],
        hydratedHelmFamilies: Set<RuneResourceListFamily>? = nil
    ) async {
        guard let snapshot = pendingLastAppStateRestore else { return }
        guard pendingLastAppStateRestoreGeneration == deferredSelectionRestoreGeneration else {
            finishPendingLastAppStateRestore()
            return
        }

        guard lastAppStateCanRestoreInCurrentClusterScope(snapshot) else {
            finishPendingLastAppStateRestore()
            return
        }

        if let requiredFamily = resourceListFamilyRequiredToRestore(snapshot),
           failedFamilies.contains(requiredFamily) {
            preservePendingLastAppStateRestoreAfterFailure()
            return
        }

        guard snapshot.sectionID == RuneSection.helm.rawValue,
              let context = state.selectedContext,
              context.name == snapshot.contextName
        else {
            finishPendingLastAppStateRestore()
            return
        }

        let requestedFamily: RuneResourceListFamily
        if snapshot.resourceKind == HelmReleaseSummary.savedWorkspaceKindLabel {
            requestedFamily = .helmReleases
        } else if snapshot.resourceKind != nil {
            requestedFamily = .operatorResources
        } else {
            requestedFamily = helmBrowserResourceFamily
        }

        if let hydratedHelmFamilies {
            guard hydratedHelmFamilies.contains(requestedFamily) else {
                preservePendingLastAppStateRestoreAfterFailure()
                return
            }
            helmBrowserResourceFamily = requestedFamily
            activateHelmBrowserSelection(
                for: requestedFamily,
                preservingDeferredRestore: true
            )
            finishPendingLastAppStateRestore()
            return
        }

        let didHydrate = await hydrateInitialHelmBrowserFamilies(
            requestedFamily: requestedFamily,
            context: context
        )

        guard didHydrate else {
            // Keep the on-disk snapshot intact so a transient API/CLI failure
            // cannot replace a valid last session with partially loaded state.
            preservePendingLastAppStateRestoreAfterFailure()
            return
        }
        finishPendingLastAppStateRestore()
    }

    func completePendingLastAppStateRestoreOrHydrateInitialHelm(
        failedFamilies: Set<RuneResourceListFamily>
    ) async {
        let pendingRestoreWillHydrateHelm =
            pendingLastAppStateRestoreGeneration == deferredSelectionRestoreGeneration
            && pendingLastAppStateRestore?.sectionID == RuneSection.helm.rawValue
            && pendingLastAppStateRestore.map(lastAppStateCanRestoreInCurrentClusterScope) == true

        await completePendingLastAppStateRestoreAfterSnapshot(
            failedFamilies: failedFamilies
        )

        guard state.selectedSection == .helm,
              !pendingRestoreWillHydrateHelm,
              let context = state.selectedContext
        else { return }
        _ = await hydrateInitialHelmBrowserFamilies(
            requestedFamily: helmBrowserResourceFamily,
            context: context
        )
    }

    private func hydrateInitialHelmBrowserFamilies(
        requestedFamily: RuneResourceListFamily,
        context: KubeContext
    ) async -> Bool {
        guard !UserDefaults.standard.runeSimpleMode else {
            return await hydrateHelmBrowserFamily(
                requestedFamily,
                context: context
            )
        }

        let releasesHydrated = await hydrateHelmBrowserFamily(
            .helmReleases,
            context: context
        )
        let operatorsHydrated = await hydrateHelmBrowserFamily(
            .operatorResources,
            context: context
        )
        helmBrowserResourceFamily = requestedFamily
        activateHelmBrowserSelection(
            for: requestedFamily,
            preservingDeferredRestore: pendingLastAppStateRestore != nil
        )
        return requestedFamily == .helmReleases
            ? releasesHydrated
            : operatorsHydrated
    }

    private func hydrateHelmBrowserFamily(
        _ requestedFamily: RuneResourceListFamily,
        context: KubeContext
    ) async -> Bool {
        if requestedFamily == .helmReleases {
            helmBrowserResourceFamily = .helmReleases
            do {
                try await loadHelmReleases(
                    context: context,
                    namespace: state.selectedNamespace,
                    loadDetails: false
                )
                return true
            } catch {
                return false
            }
        }

        helmBrowserResourceFamily = .operatorResources
        return await loadOperatorResources(
            context: context,
            namespace: state.selectedNamespace,
            loadDetails: false
        )
    }

    private func finishPendingLastAppStateRestore() {
        guard let snapshot = pendingLastAppStateRestore else { return }
        let restoreGeneration = pendingLastAppStateRestoreGeneration
        let updateHistory = restoringScopeView
        restoringScopeView = false
        pendingLastAppStateRestore = nil
        pendingLastAppStateRestoreGeneration = nil

        if restoreGeneration == deferredSelectionRestoreGeneration,
           lastAppStateCanRestoreInCurrentClusterScope(snapshot),
           let contextName = snapshot.contextName,
           state.selectedContext?.name == contextName,
           snapshot.namespace == nil || snapshot.namespace == state.selectedNamespace,
           let resourceName = snapshot.resourceName {
            let workspace = SavedWorkspaceSnapshot(
                name: "Last app state",
                contextName: contextName,
                namespace: snapshot.namespace ?? state.selectedNamespace,
                section: RuneSection(rawValue: snapshot.sectionID ?? "") ?? state.selectedSection,
                workloadKind: KubeResourceKind(rawValue: snapshot.workloadKindID ?? "") ?? state.selectedWorkloadKind,
                resourceKind: snapshot.resourceKind,
                resourceName: resourceName,
                resourceNamespace: snapshot.resourceNamespace
            )
            isRunningDeferredSelectionRestore = true
            isApplyingLastAppStateRestore = true
            defer {
                isApplyingLastAppStateRestore = false
                isRunningDeferredSelectionRestore = false
            }

            if workspace.section == .workloads,
               workspace.workloadKind == .pod {
                let restoredPod = state.pods.first {
                    matchesSavedWorkspaceResource(
                        name: $0.name,
                        namespace: $0.namespace,
                        workspace: workspace
                    )
                }
                if let logContainer = snapshot.logContainer,
                   restoredPod?.logContainerNames.contains(logContainer) == true {
                    selectedLogContainer = logContainer
                } else {
                    selectedLogContainer = ""
                }
            } else {
                selectedLogContainer = ""
            }

            if workspace.section == .events,
               let resourceID = snapshot.resourceID {
                selectEvent(
                    state.events.first { $0.id == resourceID },
                    trackHistory: false
                )
            } else {
                restoreSavedWorkspaceResourceSelection(workspace)
            }
        }

        if updateHistory {
            updateRestoredScopeCheckpoint()
        } else if let history = snapshot.navigation,
                  restoreGeneration == deferredSelectionRestoreGeneration,
                  snapshot.contextName == state.selectedContext?.name,
                  snapshot.namespace == state.selectedNamespace,
                  lastAppStateCanRestoreInCurrentClusterScope(snapshot) {
            restoreNavigationHistory(history)
        }
        scheduleLastAppStatePersistence()
    }

    private func persistSavedWorkspaces() {
        let normalized = savedWorkspaces
        savedWorkspaceStore.saveSavedWorkspaces(normalized)
        savedWorkspaces = savedWorkspaceStore.loadSavedWorkspaces()
        if savedWorkspaces.isEmpty, !normalized.isEmpty {
            savedWorkspaces = normalized
        }
    }

    private func existingSavedWorkspaceFavorite(named name: String) -> Bool {
        savedWorkspaces.first {
            $0.name.caseInsensitiveCompare(name) == .orderedSame
        }?.isFavorite ?? false
    }

    private func restoreSavedWorkspaceResourceSelection(_ workspace: SavedWorkspaceSnapshot) {
        guard workspace.resourceName != nil else { return }

        switch workspace.section {
        case .workloads, .networking, .config, .storage:
            restoreSavedWorkspaceWorkloadResource(workspace)
        case .rbac:
            restoreSavedWorkspaceRBACResource(workspace)
        case .events:
            let event = state.events.first { event in
                event.objectName == workspace.resourceName
                    && namespaceMatches(event.involvedNamespace, workspace: workspace)
            }
            selectEvent(event, trackHistory: false)
        case .helm:
            if workspace.resourceKind == HelmReleaseSummary.savedWorkspaceKindLabel {
                let release = state.helmReleases.first { release in
                    release.name == workspace.resourceName
                        && namespaceMatches(release.namespace, workspace: workspace)
                }
                helmBrowserResourceFamily = .helmReleases
                selectHelmRelease(release, trackHistory: false)
            } else {
                let resource = state.operatorResources.first { resource in
                    resource.name == workspace.resourceName
                        && resource.apiPath == workspace.resourceKind
                        && namespaceMatches(resource.namespace, workspace: workspace)
                }
                helmBrowserResourceFamily = .operatorResources
                selectOperatorResource(resource, trackHistory: false)
            }
        default:
            break
        }
    }

    private func restoreSavedWorkspaceWorkloadResource(_ workspace: SavedWorkspaceSnapshot) {
        switch workspace.workloadKind {
        case .pod:
            selectPod(state.pods.first { matchesSavedWorkspaceResource(name: $0.name, namespace: $0.namespace, workspace: workspace) }, trackHistory: false)
        case .deployment:
            selectDeployment(state.deployments.first { matchesSavedWorkspaceResource(name: $0.name, namespace: $0.namespace, workspace: workspace) }, trackHistory: false)
        case .service:
            selectService(state.services.first { matchesSavedWorkspaceResource(name: $0.name, namespace: $0.namespace, workspace: workspace) }, trackHistory: false)
        case .statefulSet:
            selectStatefulSet(state.statefulSets.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .daemonSet:
            selectDaemonSet(state.daemonSets.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .job:
            selectJob(state.jobs.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .cronJob:
            selectCronJob(state.cronJobs.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .replicaSet:
            selectReplicaSet(state.replicaSets.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .persistentVolumeClaim:
            selectPersistentVolumeClaim(state.persistentVolumeClaims.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .persistentVolume:
            selectPersistentVolume(state.persistentVolumes.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .storageClass:
            selectStorageClass(state.storageClasses.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .horizontalPodAutoscaler:
            selectHorizontalPodAutoscaler(state.horizontalPodAutoscalers.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .networkPolicy:
            selectNetworkPolicy(state.networkPolicies.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .endpoint:
            selectEndpoint(state.endpoints.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .ingress:
            selectIngress(state.ingresses.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .configMap:
            selectConfigMap(state.configMaps.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .secret:
            selectSecret(state.secrets.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .node:
            selectNode(state.nodes.first { matchesSavedWorkspaceResource($0, workspace: workspace) }, trackHistory: false)
        case .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            break
        }
    }

    private func restoreSavedWorkspaceRBACResource(_ workspace: SavedWorkspaceSnapshot) {
        let lists = state.serviceAccounts + state.rbacRoles + state.rbacRoleBindings + state.rbacClusterRoles + state.rbacClusterRoleBindings
        selectRBACResource(
            lists.first {
                matchesSavedWorkspaceResource($0, workspace: workspace)
                    && (workspace.resourceKind == nil
                        || $0.kind.kubernetesResourceName == workspace.resourceKind)
            },
            trackHistory: false
        )
    }

    private func matchesSavedWorkspaceResource(_ resource: ClusterResourceSummary, workspace: SavedWorkspaceSnapshot) -> Bool {
        matchesSavedWorkspaceResource(name: resource.name, namespace: resource.namespace, workspace: workspace)
    }

    private func matchesSavedWorkspaceResource(name: String, namespace: String?, workspace: SavedWorkspaceSnapshot) -> Bool {
        name == workspace.resourceName && namespaceMatches(namespace, workspace: workspace)
    }

    private func namespaceMatches(_ namespace: String?, workspace: SavedWorkspaceSnapshot) -> Bool {
        guard let resourceNamespace = workspace.resourceNamespace else { return true }
        return (namespace ?? "").caseInsensitiveCompare(resourceNamespace) == .orderedSame
    }
}
