import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    func loadHelmReleases(
        context: KubeContext,
        namespace: String,
        kubeConfigSourcesOverride: [KubeConfigSource]? = nil,
        allNamespacesOverride: Bool? = nil,
        loadDetails: Bool = true
    ) async throws {
        let kubeConfigSources = kubeConfigSourcesOverride ?? state.kubeConfigSources
        let allNamespaces = allNamespacesOverride ?? state.isHelmAllNamespaces
        let requestScope = HelmReleaseListScope(
            kubeConfigSources: kubeConfigSources,
            sourceFingerprint: kubeConfigSourceFingerprint(for: kubeConfigSources),
            context: context,
            namespace: namespace,
            allNamespaces: allNamespaces
        )
        guard helmReleaseListScopeMatchesCurrentState(requestScope) else {
            throw CancellationError()
        }

        let requestID = UUID()
        removeLoadingOperations { operation in
            if case .helmReleaseList = operation { return true }
            return false
        }
        latestHelmReleaseListRequestID = requestID
        activeHelmReleaseListRequestID = requestID
        beginLoading(.helmReleaseList(requestID))
        defer {
            if activeHelmReleaseListRequestID == requestID {
                activeHelmReleaseListRequestID = nil
            }
            endLoading(.helmReleaseList(requestID))
        }

        let scope = allNamespaces ? RuneLanguage.current.text(.allNamespacesScope) : namespace
        state.markResourceListsRefreshing([.helmReleases], message: RuneLanguage.current.text(.listRefreshingScope, ["context": context.name, "scope": scope]))
        let releases: [HelmReleaseSummary]
        do {
            releases = try await helmReleaseList(
                kubeConfigSources,
                context,
                allNamespaces ? nil : namespace,
                allNamespaces
            )
        } catch {
            guard helmReleaseListRequestIsCurrent(requestID, scope: requestScope) else {
                recoverHelmReleaseListAfterFingerprintDiscardIfNeeded(
                    requestID: requestID,
                    scope: requestScope
                )
                throw CancellationError()
            }
            guard !Self.isBenignCancellationError(error) else {
                state.markResourceListsReconnecting(
                    [.helmReleases],
                    message: RuneLanguage.current.text(.helmRefreshCancelledReconnecting)
                )
                throw error
            }
            state.markResourceListsFailed([.helmReleases], message: error.localizedDescription)
            throw error
        }

        try Task.checkCancellation()
        guard helmReleaseListRequestIsCurrent(requestID, scope: requestScope) else {
            recoverHelmReleaseListAfterFingerprintDiscardIfNeeded(
                requestID: requestID,
                scope: requestScope
            )
            throw CancellationError()
        }
        state.setHelmReleases(
            releases,
            selectFallback: helmBrowserResourceFamily == .helmReleases
        )
        state.markResourceListsLive(
            [.helmReleases],
            message: RuneLanguage.current.text(.listLiveScope, ["context": context.name, "scope": scope])
        )
        if loadDetails {
            await loadHelmDetailsForCurrentSelectionAsync()
        }
    }

    private func helmReleaseListRequestIsCurrent(
        _ requestID: UUID,
        scope: HelmReleaseListScope
    ) -> Bool {
        latestHelmReleaseListRequestID == requestID
            && helmReleaseListScopeMatchesCurrentState(scope)
    }

    func invalidateHelmReleaseListRequest() {
        latestHelmReleaseListRequestID = UUID()
        activeHelmReleaseListRequestID = nil
        removeLoadingOperations { operation in
            if case .helmReleaseList = operation { return true }
            return false
        }
    }

    private func helmReleaseListScopeMatchesCurrentState(_ scope: HelmReleaseListScope) -> Bool {
        helmReleaseListScopeMatchesCurrentStateIgnoringFingerprint(scope)
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources) == scope.sourceFingerprint
    }

    private func helmReleaseListScopeMatchesCurrentStateIgnoringFingerprint(
        _ scope: HelmReleaseListScope
    ) -> Bool {
        state.selectedSection == .helm
            && (!UserDefaults.standard.runeSimpleMode || helmBrowserResourceFamily == .helmReleases)
            && state.kubeConfigSources == scope.kubeConfigSources
            && state.selectedContext == scope.context
            && state.selectedNamespace == scope.namespace
            && state.isHelmAllNamespaces == scope.allNamespaces
    }

    private func recoverHelmReleaseListAfterFingerprintDiscardIfNeeded(
        requestID: UUID,
        scope: HelmReleaseListScope
    ) {
        guard latestHelmReleaseListRequestID == requestID,
              helmReleaseListScopeMatchesCurrentStateIgnoringFingerprint(scope),
              kubeConfigSourceFingerprint(for: state.kubeConfigSources) != scope.sourceFingerprint
        else {
            return
        }
        state.markResourceListsReconnecting(
            [.helmReleases],
            message: RuneLanguage.current.text(.helmReloadAfterConfigChange)
        )
        refreshSelectedHelmBrowserResource(family: .helmReleases)
    }

    @discardableResult
    func loadOperatorResources(
        context: KubeContext,
        namespace: String,
        loadDetails: Bool = true
    ) async -> Bool {
        let requestID = UUID()
        latestOperatorResourceListRequestID = requestID
        let sources = state.kubeConfigSources
        let sourceFingerprint = kubeConfigSourceFingerprint(for: sources)
        state.markResourceListsRefreshing([.operatorResources], message: RuneLanguage.current.text(.listRefreshingScope, ["context": context.name, "scope": namespace]))
        let resources: [OperatorResourceSummary]
        do {
            resources = try await operatorResourceList(
                sources,
                context,
                namespace
            )
        } catch {
            guard operatorResourceListRequestIsCurrent(
                requestID,
                sources: sources,
                sourceFingerprint: sourceFingerprint,
                context: context,
                namespace: namespace
            ) else {
                recoverOperatorResourceListAfterFingerprintDiscardIfNeeded(
                    requestID: requestID,
                    sources: sources,
                    sourceFingerprint: sourceFingerprint,
                    context: context,
                    namespace: namespace
                )
                return false
            }
            if Self.isBenignCancellationError(error) {
                state.markResourceListsReconnecting(
                    [.operatorResources],
                    message: RuneLanguage.current.text(.operatorRefreshCancelledReconnecting)
                )
                return false
            }
            state.markResourceListsFailed([.operatorResources], message: error.localizedDescription)
            return false
        }
        guard operatorResourceListRequestIsCurrent(
            requestID,
            sources: sources,
            sourceFingerprint: sourceFingerprint,
            context: context,
            namespace: namespace
        ) else {
            recoverOperatorResourceListAfterFingerprintDiscardIfNeeded(
                requestID: requestID,
                sources: sources,
                sourceFingerprint: sourceFingerprint,
                context: context,
                namespace: namespace
            )
            return false
        }
        state.setOperatorResources(
            resources,
            selectFallback: helmBrowserResourceFamily == .operatorResources
        )
        operatorResourcePage = clampedOperatorResourcePage(
            forResourceCount: visibleOperatorResources.count
        )
        state.markResourceListsLive([.operatorResources], message: RuneLanguage.current.text(.listLiveScope, ["context": context.name, "scope": namespace]))
        if loadDetails,
           helmBrowserResourceFamily == .operatorResources,
           state.selectedOperatorResource != nil {
            loadOperatorResourceDetailsForCurrentSelection()
        }
        return true
    }

    private func operatorResourceListRequestIsCurrent(
        _ requestID: UUID,
        sources: [KubeConfigSource],
        sourceFingerprint: KubeConfigSourceFingerprint,
        context: KubeContext,
        namespace: String
    ) -> Bool {
        latestOperatorResourceListRequestID == requestID
            && operatorResourceListScopeMatchesCurrentStateIgnoringFingerprint(
                sources: sources,
                context: context,
                namespace: namespace
            )
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources) == sourceFingerprint
    }

    private func operatorResourceListScopeMatchesCurrentStateIgnoringFingerprint(
        sources: [KubeConfigSource],
        context: KubeContext,
        namespace: String
    ) -> Bool {
        state.kubeConfigSources == sources
            && state.selectedContext == context
            && state.selectedNamespace == namespace
            && state.selectedSection == .helm
            && (!UserDefaults.standard.runeSimpleMode || helmBrowserResourceFamily == .operatorResources)
    }

    private func recoverOperatorResourceListAfterFingerprintDiscardIfNeeded(
        requestID: UUID,
        sources: [KubeConfigSource],
        sourceFingerprint: KubeConfigSourceFingerprint,
        context: KubeContext,
        namespace: String
    ) {
        guard latestOperatorResourceListRequestID == requestID,
              operatorResourceListScopeMatchesCurrentStateIgnoringFingerprint(
                sources: sources,
                context: context,
                namespace: namespace
              ),
              kubeConfigSourceFingerprint(for: state.kubeConfigSources) != sourceFingerprint
        else {
            return
        }
        state.markResourceListsReconnecting(
            [.operatorResources],
            message: RuneLanguage.current.text(.operatorReloadAfterConfigChange)
        )
        refreshSelectedHelmBrowserResource(family: .operatorResources)
    }

    func invalidateOperatorResourceListRequest() {
        latestOperatorResourceListRequestID = UUID()
    }

    @discardableResult
    func loadSelectedHelmBrowserResource(
        family: RuneResourceListFamily? = nil,
        context: KubeContext,
        namespace: String
    ) async throws -> Bool {
        switch family ?? helmBrowserResourceFamily {
        case .operatorResources:
            return await loadOperatorResources(context: context, namespace: namespace)
        default:
            try await loadHelmReleases(context: context, namespace: namespace)
            return true
        }
    }

    func refreshSelectedHelmBrowserResource(family: RuneResourceListFamily? = nil) {
        guard let context = state.selectedContext else { return }
        let namespace = state.selectedNamespace
        let requestedFamily = family ?? helmBrowserResourceFamily
        Task { [weak self] in
            guard let self else { return }
            do {
                let didHydrate = try await self.loadSelectedHelmBrowserResource(
                    family: requestedFamily,
                    context: context,
                    namespace: namespace
                )
                if didHydrate {
                    await self.completePendingLastAppStateRestoreAfterSnapshot(
                        hydratedHelmFamilies: [requestedFamily]
                    )
                }
            } catch {
                if Self.isBenignCancellationError(error) { return }
                self.state.setError(error)
            }
        }
    }

    public func refreshReplicaSetsForCurrentNamespace() {
        guard let context = state.selectedContext else { return }
        let namespace = state.selectedNamespace
        let sources = state.kubeConfigSources
        let sourceFingerprint = kubeConfigSourceFingerprint(for: sources)
        guard !namespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return }
        let requestID = UUID()
        latestReplicaSetListRequestID = requestID
        state.markResourceListsRefreshing([.replicaSets], message: RuneLanguage.current.text(.listRefreshingScope, ["context": context.name, "scope": namespace]))

        Task { [weak self] in
            guard let self else { return }
            do {
                let replicaSets = try await self.replicaSetList(sources, context, namespace)
                guard self.replicaSetListRequestIsCurrent(
                    requestID,
                    sources: sources,
                    sourceFingerprint: sourceFingerprint,
                    context: context,
                    namespace: namespace
                ) else {
                    self.recoverReplicaSetListAfterFingerprintDiscardIfNeeded(
                        requestID: requestID,
                        sources: sources,
                        sourceFingerprint: sourceFingerprint,
                        context: context,
                        namespace: namespace
                    )
                    return
                }
                let cached = self.store.snapshot(context: context, namespace: namespace)
                self.store.cacheSnapshot(
                    context: context,
                    namespace: namespace,
                    pods: cached.pods,
                    deployments: cached.deployments,
                    statefulSets: cached.statefulSets,
                    daemonSets: cached.daemonSets,
                    jobs: cached.jobs,
                    cronJobs: cached.cronJobs,
                    replicaSets: replicaSets,
                    persistentVolumeClaims: cached.persistentVolumeClaims,
                    horizontalPodAutoscalers: cached.horizontalPodAutoscalers,
                    networkPolicies: cached.networkPolicies,
                    services: cached.services,
                    endpoints: cached.endpoints,
                    ingresses: cached.ingresses,
                    configMaps: cached.configMaps,
                    secrets: cached.secrets,
                    serviceAccounts: cached.serviceAccounts,
                    events: cached.events
                )
                self.state.setReplicaSets(replicaSets)
                self.state.markResourceListsLive([.replicaSets], message: RuneLanguage.current.text(.listLiveScope, ["context": context.name, "scope": namespace]))
            } catch {
                guard self.replicaSetListRequestIsCurrent(
                    requestID,
                    sources: sources,
                    sourceFingerprint: sourceFingerprint,
                    context: context,
                    namespace: namespace
                ) else {
                    self.recoverReplicaSetListAfterFingerprintDiscardIfNeeded(
                        requestID: requestID,
                        sources: sources,
                        sourceFingerprint: sourceFingerprint,
                        context: context,
                        namespace: namespace
                    )
                    return
                }
                if Self.isBenignCancellationError(error) {
                    self.state.markResourceListsReconnecting(
                        [.replicaSets],
                        message: RuneLanguage.current.text(.replicaSetRefreshCancelledReconnecting)
                    )
                    return
                }
                self.state.markResourceListsFailed([.replicaSets], message: error.localizedDescription)
            }
        }
    }

    private func replicaSetListRequestIsCurrent(
        _ requestID: UUID,
        sources: [KubeConfigSource],
        sourceFingerprint: KubeConfigSourceFingerprint,
        context: KubeContext,
        namespace: String
    ) -> Bool {
        latestReplicaSetListRequestID == requestID
            && state.kubeConfigSources == sources
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources) == sourceFingerprint
            && state.selectedContext == context
            && state.selectedNamespace == namespace
    }

    private func recoverReplicaSetListAfterFingerprintDiscardIfNeeded(
        requestID: UUID,
        sources: [KubeConfigSource],
        sourceFingerprint: KubeConfigSourceFingerprint,
        context: KubeContext,
        namespace: String
    ) {
        guard latestReplicaSetListRequestID == requestID,
              state.kubeConfigSources == sources,
              state.selectedContext == context,
              state.selectedNamespace == namespace,
              kubeConfigSourceFingerprint(for: state.kubeConfigSources) != sourceFingerprint
        else {
            return
        }
        state.markResourceListsReconnecting(
            [.replicaSets],
            message: RuneLanguage.current.text(.replicaSetReloadAfterConfigChange)
        )
        refreshReplicaSetsForCurrentNamespace()
    }

    func invalidateReplicaSetListRequest() {
        latestReplicaSetListRequestID = UUID()
    }
}
