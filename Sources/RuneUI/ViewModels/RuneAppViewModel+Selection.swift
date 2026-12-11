import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func toggleFavorite(for context: KubeContext) {
        state.toggleFavoriteContext(named: context.name)
        contextPreferences.saveFavoriteContextNames(state.favoriteContextNames)
    }

    public func requestKubeConfigContextRemoval(_ context: KubeContext) {
        guard !isRemovingKubeConfigContext else { return }
        kubeConfigContextRemovalError = nil
        pendingKubeConfigContextRemoval = nil
        pendingKubeConfigContextRemovalScope = nil
        guard context.name != demoContextName else {
            state.setError(RuneError.invalidInput(message: "The demo context is controlled in Settings and has no kubeconfig entry to remove."))
            return
        }
        guard !state.resourceYAMLHasUnsavedEdits else {
            state.setError(RuneError.invalidInput(message: "Finish or discard the unsaved YAML edit before changing kubeconfig."))
            return
        }
        do {
            let sources = state.kubeConfigSources
            let identity = try ReviewedKubeConfigSourceIdentity(sources: sources)
            let preview = try kubeConfigContextRemover.previewRemoval(
                of: context.name,
                from: sources
            )
            guard try ReviewedKubeConfigSourceIdentity(sources: sources) == identity else {
                throw RuneError.invalidInput(message: "The kubeconfig changed while preparing this review. Review removal again.")
            }
            pendingKubeConfigContextRemovalScope = PendingKubeConfigContextRemovalScope(sources: sources, identity: identity)
            pendingKubeConfigContextRemoval = preview
            state.clearError()
        } catch {
            diagnostics.log("kubeconfig context removal preview failed: \(error.localizedDescription)")
            state.setError(error)
        }
    }

    public func cancelKubeConfigContextRemoval() {
        guard !isRemovingKubeConfigContext else { return }
        pendingKubeConfigContextRemoval = nil
        pendingKubeConfigContextRemovalScope = nil
        kubeConfigContextRemovalError = nil
    }

    public func confirmKubeConfigContextRemoval() {
        guard let pending = pendingKubeConfigContextRemoval,
              !isRemovingKubeConfigContext else { return }
        guard !state.resourceYAMLHasUnsavedEdits else {
            let message = "Finish or discard the unsaved YAML edit before changing kubeconfig."
            kubeConfigContextRemovalError = message
            state.setError(RuneError.invalidInput(message: message))
            return
        }

        guard let scope = pendingKubeConfigContextRemovalScope,
              state.kubeConfigSources == scope.sources,
              (try? ReviewedKubeConfigSourceIdentity(sources: scope.sources)) == scope.identity else {
            kubeConfigContextRemovalError = "The local kubeconfig changed after this review. Cancel and review removal again."
            return
        }
        kubeConfigContextRemovalError = nil
        isRemovingKubeConfigContext = true
        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.isRemovingKubeConfigContext = false }
            do {
                guard self.state.kubeConfigSources == scope.sources,
                      try ReviewedKubeConfigSourceIdentity(sources: scope.sources) == scope.identity else {
                    self.kubeConfigContextRemovalError = "The local kubeconfig changed after this review. Cancel and review removal again."
                    return
                }
                // Read before the entries are gone: the Keychain profile bound
                // to this context. The binding names the context, so no other
                // context shares it.
                let storedCredentialBindingID = (try? KubeConfigNativeAuthAnalyzer().analyze(sources: scope.sources))?
                    .contexts.first { $0.contextName == pending.contextName }?
                    .bindingID
                let completed = try self.kubeConfigContextRemover.removeContext(
                    named: pending.contextName,
                    from: scope.sources
                )
                self.pendingKubeConfigContextRemoval = nil
                self.pendingKubeConfigContextRemovalScope = nil
                if let storedCredentialBindingID {
                    // Keys or tokens Rune stored for the context go with it.
                    // Left behind they could not be reached from the UI, and
                    // a context imported again under the same name would
                    // use them unasked.
                    do {
                        try await self.nativeAuthConfigurator.removeProfile(for: storedCredentialBindingID)
                    } catch {
                        self.diagnostics.log(
                            "stored credentials of the removed context could not be deleted: \(error.localizedDescription)"
                        )
                    }
                }
                self.diagnostics.log(
                    "removed kubeconfig context from local sources count=\(completed.affectedSourceDisplayNames.count)"
                )
                _ = try await self.syncKubeConfigSourcesFromDiscovery(reason: "context-removal")
            } catch {
                self.kubeConfigContextRemovalError = "Rune could not update the local kubeconfig. Check file access and file validity, then try again."
                self.diagnostics.log("kubeconfig context removal failed: \(error.localizedDescription)")
                self.state.setError(error)
            }
        }
    }

    public func toggleProductionMark(for context: KubeContext) {
        guard let id = productionContextID(for: context) else { return }
        state.toggleManualProductionContext(id: id)
        contextPreferences.saveManualProductionContextIDs(state.manualProductionContextIDs)
    }

    public func isManuallyMarkedProduction(_ context: KubeContext) -> Bool {
        guard let id = productionContextID(for: context) else { return false }
        return state.isManualProductionContext(id: id)
    }

    public func isProductionContext(_ context: KubeContext) -> Bool {
        // The name marker is the common path and does not require constructing the
        // normalized preference identifier used by an explicit manual mark.
        let nameMarkerMatch: Bool
        if let cachedProductionNameMarker, cachedProductionNameMarker.contextName == context.name {
            nameMarkerMatch = cachedProductionNameMarker.isMatch
        } else {
            let normalizedName = context.name.lowercased()
            nameMarkerMatch = Self.productionContextNameMarkers.contains(where: { normalizedName.contains($0) })
            cachedProductionNameMarker = (context.name, nameMarkerMatch)
        }
        if nameMarkerMatch {
            return true
        }

        return isManuallyMarkedProduction(context)
    }

    public func toggleFavoriteResource(kind: KubeResourceKind, namespace: String?, name: String) {
        guard let id = favoriteResourceID(kind: kind, namespace: namespace, name: name) else { return }
        state.toggleFavoriteResource(id: id)
        contextPreferences.saveFavoriteResourceIDs(state.favoriteResourceIDs)
    }

    public func isFavoriteResource(kind: KubeResourceKind, namespace: String?, name: String) -> Bool {
        guard !state.favoriteResourceIDs.isEmpty,
              let id = favoriteResourceID(kind: kind, namespace: namespace, name: name) else { return false }
        return state.isFavoriteResource(id: id)
    }

    public func toggleFavoriteOperatorResource(_ resource: OperatorResourceSummary) {
        state.toggleFavoriteResource(id: favoriteOperatorResourceID(resource))
        contextPreferences.saveFavoriteResourceIDs(state.favoriteResourceIDs)
    }

    public func isFavoriteOperatorResource(_ resource: OperatorResourceSummary) -> Bool {
        state.isFavoriteResource(id: favoriteOperatorResourceID(resource))
    }

    public var operatorPrinterColumnFamilyForCustomization: String? {
        if let selected = state.selectedOperatorResource {
            return selected.family
        }
        return pagedOperatorResources.first?.family ?? visibleOperatorResources.first?.family
    }

    public var showsOperatorPrinterColumnsForCurrentFamily: Bool {
        guard let family = operatorPrinterColumnFamilyForCustomization else { return true }
        return !hiddenOperatorPrinterColumnFamilies.contains(family)
    }

    public func toggleOperatorPrinterColumnsForCurrentFamily() {
        guard let family = operatorPrinterColumnFamilyForCustomization else { return }
        if hiddenOperatorPrinterColumnFamilies.contains(family) {
            hiddenOperatorPrinterColumnFamilies.remove(family)
        } else {
            hiddenOperatorPrinterColumnFamilies.insert(family)
        }
        contextPreferences.saveHiddenOperatorPrinterColumnFamilies(hiddenOperatorPrinterColumnFamilies)
    }

    public func pageOperatorResourcesBackward() {
        let currentPage = clampedOperatorResourcePage(forResourceCount: visibleOperatorResources.count)
        operatorResourcePage = max(0, currentPage - 1)
    }

    public func pageOperatorResourcesForward() {
        guard canPageOperatorResourcesForward else { return }
        operatorResourcePage = clampedOperatorResourcePage(
            forResourceCount: visibleOperatorResources.count
        ) + 1
    }

    func clampedOperatorResourcePage(forResourceCount count: Int) -> Int {
        guard count > 0 else { return 0 }
        return min(operatorResourcePage, (count - 1) / Self.operatorResourcePageSize)
    }

    public func selectPod(_ pod: PodSummary?) {
        selectPod(pod, trackHistory: true)
    }

    public func focusTerminalPodInspector(_ pod: PodSummary, reloadLogs: Bool = false, loadDetails: Bool = false) {
        selectedLogContainer = reloadLogs ? defaultLogContainerName(for: pod) : ""
        selectPod(pod, trackHistory: false)
        if loadDetails {
            loadResourceDetailsForCurrentSelection()
        } else if reloadLogs {
            reloadLogsForSelection()
        }
    }

    private func defaultLogContainerName(for pod: PodSummary) -> String {
        pod.defaultLogContainerName ?? ""
    }

    func selectPod(_ pod: PodSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedPod(pod)
        if !selectedLogContainer.isEmpty,
           pod?.logContainerNames.contains(selectedLogContainer) != true {
            selectedLogContainer = ""
        }
        if state.selectedWorkloadKind != .pod {
            state.selectedWorkloadKind = .pod
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectDeployment(_ deployment: DeploymentSummary?) {
        selectDeployment(deployment, trackHistory: true)
    }

    func selectDeployment(_ deployment: DeploymentSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedDeployment(deployment)
        if state.selectedWorkloadKind != .deployment {
            state.selectedWorkloadKind = .deployment
        }
        if let deployment {
            scaleReplicaInput = max(0, deployment.desiredReplicas)
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectService(_ service: ServiceSummary?) {
        selectService(service, trackHistory: true)
    }

    func selectService(_ service: ServiceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedService(service)
        if state.selectedWorkloadKind != .service {
            state.selectedWorkloadKind = .service
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectEvent(_ event: EventSummary?) {
        selectEvent(event, trackHistory: true)
    }

    func selectEvent(_ event: EventSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedEvent(event)
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectHelmRelease(_ release: HelmReleaseSummary?) {
        selectHelmRelease(release, trackHistory: true)
    }

    func selectHelmRelease(_ release: HelmReleaseSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedOperatorResource(nil)
        state.setSelectedHelmRelease(release)
        loadHelmDetailsForCurrentSelection()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectOperatorResource(_ resource: OperatorResourceSummary?) {
        selectOperatorResource(resource, trackHistory: true)
    }

    func selectOperatorResource(_ resource: OperatorResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedHelmRelease(nil)
        state.setSelectedOperatorResource(resource)
        loadOperatorResourceDetailsForCurrentSelection()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectStatefulSet(_ resource: ClusterResourceSummary?) {
        selectStatefulSet(resource, trackHistory: true)
    }

    func selectStatefulSet(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedStatefulSet(resource)
        if state.selectedWorkloadKind != .statefulSet {
            state.selectedWorkloadKind = .statefulSet
        }
        if let replicas = Self.replicaCounts(from: resource?.primaryText)?.desired {
            scaleReplicaInput = max(0, replicas)
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectDaemonSet(_ resource: ClusterResourceSummary?) {
        selectDaemonSet(resource, trackHistory: true)
    }

    func selectDaemonSet(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedDaemonSet(resource)
        if state.selectedWorkloadKind != .daemonSet {
            state.selectedWorkloadKind = .daemonSet
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectJob(_ resource: ClusterResourceSummary?) {
        selectJob(resource, trackHistory: true)
    }

    func selectJob(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedJob(resource)
        if state.selectedWorkloadKind != .job {
            state.selectedWorkloadKind = .job
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectCronJob(_ resource: ClusterResourceSummary?) {
        selectCronJob(resource, trackHistory: true)
    }

    func selectCronJob(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedCronJob(resource)
        if state.selectedWorkloadKind != .cronJob {
            state.selectedWorkloadKind = .cronJob
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectReplicaSet(_ resource: ClusterResourceSummary?) {
        selectReplicaSet(resource, trackHistory: true)
    }

    func selectReplicaSet(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedReplicaSet(resource)
        if state.selectedWorkloadKind != .replicaSet {
            state.selectedWorkloadKind = .replicaSet
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectPersistentVolumeClaim(_ resource: ClusterResourceSummary?) {
        selectPersistentVolumeClaim(resource, trackHistory: true)
    }

    func selectPersistentVolumeClaim(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedPersistentVolumeClaim(resource)
        if state.selectedWorkloadKind != .persistentVolumeClaim {
            state.selectedWorkloadKind = .persistentVolumeClaim
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectPersistentVolume(_ resource: ClusterResourceSummary?) {
        selectPersistentVolume(resource, trackHistory: true)
    }

    func selectPersistentVolume(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedPersistentVolume(resource)
        if state.selectedWorkloadKind != .persistentVolume {
            state.selectedWorkloadKind = .persistentVolume
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectStorageClass(_ resource: ClusterResourceSummary?) {
        selectStorageClass(resource, trackHistory: true)
    }

    func selectStorageClass(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedStorageClass(resource)
        if state.selectedWorkloadKind != .storageClass {
            state.selectedWorkloadKind = .storageClass
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectHorizontalPodAutoscaler(_ resource: ClusterResourceSummary?) {
        selectHorizontalPodAutoscaler(resource, trackHistory: true)
    }

    func selectHorizontalPodAutoscaler(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedHorizontalPodAutoscaler(resource)
        if state.selectedWorkloadKind != .horizontalPodAutoscaler {
            state.selectedWorkloadKind = .horizontalPodAutoscaler
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectNetworkPolicy(_ resource: ClusterResourceSummary?) {
        selectNetworkPolicy(resource, trackHistory: true)
    }

    func selectNetworkPolicy(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedNetworkPolicy(resource)
        if state.selectedWorkloadKind != .networkPolicy {
            state.selectedWorkloadKind = .networkPolicy
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectEndpoint(_ resource: ClusterResourceSummary?) {
        selectEndpoint(resource, trackHistory: true)
    }

    func selectEndpoint(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedEndpoint(resource)
        if state.selectedWorkloadKind != .endpoint {
            state.selectedWorkloadKind = .endpoint
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func setSelectedCronJobSuspended(_ suspend: Bool) {
        guard writeActionsEnabled,
              let context = state.selectedContext,
              let cronJob = state.selectedCronJob else { return }
        let sources = state.kubeConfigSources
        let sourceFingerprint = kubeConfigSourceFingerprint(for: sources)
        let namespace = state.selectedNamespace
        let cronJobName = cronJob.name
        let navigationGeneration = deferredSelectionRestoreGeneration
        let target = CronJobSuspendTarget(
            kubeConfigSources: sources,
            sourceFingerprint: sourceFingerprint,
            context: context,
            namespace: namespace,
            cronJobName: cronJobName
        )
        guard pendingCronJobSuspendIntents[target] != suspend else { return }
        pendingCronJobSuspendIntents[target] = suspend
        let predecessor = cronJobSuspendTasks[target]
        let requestID = UUID()
        latestCronJobSuspendRequestIDs[target] = requestID
        let task = Task { @MainActor [weak self] in
            if let predecessor {
                await predecessor.value
            }
            guard let self else { return }
            defer {
                self.finishCronJobSuspendRequest(
                    target: target,
                    requestID: requestID
                )
            }
            do {
                try await cronJobSuspendPatch(
                    sources,
                    context,
                    namespace,
                    cronJobName,
                    suspend
                )
                guard cronJobSuspendRequestIsCurrent(
                    target: target,
                    requestID: requestID,
                    sources: sources,
                    sourceFingerprint: sourceFingerprint,
                    context: context,
                    namespace: namespace,
                    cronJobName: cronJobName,
                    navigationGeneration: navigationGeneration
                ) else { return }
                refreshCurrentView(debounced: false)
            } catch {
                guard cronJobSuspendRequestIsCurrent(
                    target: target,
                    requestID: requestID,
                    sources: sources,
                    sourceFingerprint: sourceFingerprint,
                    context: context,
                    namespace: namespace,
                    cronJobName: cronJobName,
                    navigationGeneration: navigationGeneration
                ) else { return }
                state.setError(error)
            }
        }
        cronJobSuspendTasks[target] = task
    }

    private func finishCronJobSuspendRequest(
        target: CronJobSuspendTarget,
        requestID: UUID
    ) {
        guard latestCronJobSuspendRequestIDs[target] == requestID else { return }
        latestCronJobSuspendRequestIDs[target] = nil
        cronJobSuspendTasks[target] = nil
        pendingCronJobSuspendIntents[target] = nil
    }

    private func cronJobSuspendRequestIsCurrent(
        target: CronJobSuspendTarget,
        requestID: UUID,
        sources: [KubeConfigSource],
        sourceFingerprint: KubeConfigSourceFingerprint,
        context: KubeContext,
        namespace: String,
        cronJobName: String,
        navigationGeneration: UInt64
    ) -> Bool {
        latestCronJobSuspendRequestIDs[target] == requestID
            && state.kubeConfigSources == sources
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources) == sourceFingerprint
            && state.selectedContext == context
            && state.selectedNamespace == namespace
            && state.selectedCronJob?.name == cronJobName
            && deferredSelectionRestoreGeneration == navigationGeneration
    }

    public func createManualJobFromSelectedCronJob() {
        guard writeActionsEnabled,
              let cronJob = state.selectedCronJob else { return }
        let jobName = "\(cronJob.name)-manual-\(Int(Date().timeIntervalSince1970))"
        pendingWriteAction = .createJobFromCronJob(cronJobName: cronJob.name, jobName: jobName)
    }

    public func selectIngress(_ resource: ClusterResourceSummary?) {
        selectIngress(resource, trackHistory: true)
    }

    func selectIngress(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedIngress(resource)
        if state.selectedWorkloadKind != .ingress {
            state.selectedWorkloadKind = .ingress
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectConfigMap(_ resource: ClusterResourceSummary?) {
        selectConfigMap(resource, trackHistory: true)
    }

    func selectConfigMap(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedConfigMap(resource)
        if state.selectedWorkloadKind != .configMap {
            state.selectedWorkloadKind = .configMap
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectSecret(_ resource: ClusterResourceSummary?) {
        selectSecret(resource, trackHistory: true)
    }

    func selectSecret(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedSecret(resource)
        if state.selectedWorkloadKind != .secret {
            state.selectedWorkloadKind = .secret
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectNode(_ resource: ClusterResourceSummary?) {
        selectNode(resource, trackHistory: true)
    }

    func selectNode(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedNode(resource)
        if state.selectedWorkloadKind != .node {
            state.selectedWorkloadKind = .node
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }

    public func selectRBACResource(_ resource: ClusterResourceSummary?) {
        selectRBACResource(resource, trackHistory: true)
    }

    func selectRBACResource(_ resource: ClusterResourceSummary?, trackHistory: Bool) {
        prepareNavigationMutation(trackHistory: trackHistory)
        state.setSelectedRBACResource(resource)
        if let resource {
            state.selectedWorkloadKind = resource.kind
            useSelectedRBACResourceForCanI()
        }
        loadResourceDetailsForCurrentSelectionIfNeeded()
        if trackHistory {
            recordNavigationCheckpoint()
        }
    }
}
