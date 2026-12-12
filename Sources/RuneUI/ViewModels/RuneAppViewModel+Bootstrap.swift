import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func bootstrapIfNeeded() {
        guard !hasBootstrapped else { return }
        hasBootstrapped = true
        bootstrap()
    }

    public func bootstrap() {
        bootstrapTask?.cancel()
        let generation = clusterLoadGeneration
        bootstrapTask = Task { @MainActor [weak self] in
            guard let self else { return }
            await Task.yield()
            guard self.isCurrentClusterLoad(generation), !Task.isCancelled else { return }
            do {
                let discoveredURLs = self.kubeConfigDiscoverer.discoverCandidateFiles()
                guard self.isCurrentClusterLoad(generation), !Task.isCancelled else { return }
                self.diagnostics.log("bootstrap discovered kubeconfig files: \(discoveredURLs.map(\.path).joined(separator: ", "))")
                await Task.yield()
                guard self.isCurrentClusterLoad(generation), !Task.isCancelled else { return }

                let sources = try self.resolvedKubeConfigSources(
                    fallbackURLs: discoveredURLs
                )
                guard self.isCurrentClusterLoad(generation), !Task.isCancelled else { return }

                if self.state.kubeConfigSources != sources {
                    self.retireClusterBoundTerminalStateIfNeeded(
                        from: self.state.kubeConfigSources,
                        to: sources
                    )
                    self.state.setSources(sources)
                }
                self.latestKubeConfigSourceFingerprint = self.kubeConfigSourceFingerprint(for: sources)
                self.diagnostics.log("bootstrap resolved sources count=\(sources.count)")
                self.startKubeConfigSourceSync()
                self.discardKnownUnsafePendingLastAppStateRestore(for: sources)

                guard !sources.isEmpty else {
                    self.clearClusterDataForEmptyBootstrapIfNeeded()
                    if !self.state.contexts.isEmpty {
                        self.state.setContexts([])
                    }
                    self.preservePendingLastAppStateRestoreAfterFailure()
                    await self.finishLaunchExperience()
                    return
                }

                self.persistDiscoveredKubeConfigsInBackground(discoveredURLs)
                let scopedSnapshot = self.pendingLastAppStateRestore.flatMap { snapshot in
                    self.lastAppStateSourceScopeMatches(snapshot) ? snapshot : nil
                }
                try await self.reloadContexts(
                    loadInitialSnapshotSynchronously: false,
                    showsLoadingIndicator: false,
                    expectedClusterLoadGeneration: generation,
                    preferredContextName: scopedSnapshot?.contextName,
                    preferredNamespace: scopedSnapshot?.namespace
                )
            } catch {
                guard self.isCurrentClusterLoad(generation),
                      !Task.isCancelled
                else { return }
                if Self.isBenignCancellationError(error) {
                    self.diagnostics.trace("bootstrap", "context reload superseded")
                } else {
                    self.diagnostics.log("bootstrap failed: \(error.runeSupportDescription)")
                    self.state.setError(error)
                }
                self.preservePendingLastAppStateRestoreAfterFailure()
            }
            guard self.isCurrentClusterLoad(generation), !Task.isCancelled else { return }
            await self.finishLaunchExperience()
        }
    }

    func isCurrentClusterLoad(_ generation: UUID) -> Bool {
        clusterLoadGeneration == generation
    }

    private func finishLaunchExperience() async {
        guard isLaunchExperienceVisible else { return }
        let elapsed = launchExperienceStartedAt.duration(to: .now)
        let elapsedNanoseconds = UInt64(elapsed.components.seconds) * 1_000_000_000
            + UInt64(elapsed.components.attoseconds / 1_000_000_000)
        if elapsedNanoseconds < launchExperienceMinimumNanoseconds {
            try? await Task.sleep(nanoseconds: launchExperienceMinimumNanoseconds - elapsedNanoseconds)
        }
        isLaunchExperienceVisible = false
    }

    func clearClusterDataForEmptyBootstrapIfNeeded() {
        scheduledRefreshTask?.cancel()
        scheduledRefreshTask = nil
        pendingCurrentViewRefreshID = nil
        pendingForcedNamespaceRefresh = false
        invalidateContextListRequest()
        invalidateSnapshotRequest()
        invalidateHelmReleaseListRequest()
        invalidateOperatorResourceListRequest()
        invalidateReplicaSetListRequest()
        clearLoadingOperations()

        let hasClusterData = !state.contexts.isEmpty
            || !state.namespaces.isEmpty
            || !state.pods.isEmpty
            || !state.deployments.isEmpty
            || !state.statefulSets.isEmpty
            || !state.daemonSets.isEmpty
            || !state.jobs.isEmpty
            || !state.cronJobs.isEmpty
            || !state.replicaSets.isEmpty
            || !state.persistentVolumeClaims.isEmpty
            || !state.persistentVolumes.isEmpty
            || !state.storageClasses.isEmpty
            || !state.horizontalPodAutoscalers.isEmpty
            || !state.networkPolicies.isEmpty
            || !state.services.isEmpty
            || !state.endpoints.isEmpty
            || !state.ingresses.isEmpty
            || !state.configMaps.isEmpty
            || !state.secrets.isEmpty
            || !state.serviceAccounts.isEmpty
            || !state.nodes.isEmpty
            || !state.events.isEmpty
            || !state.helmReleases.isEmpty
            || !state.operatorResources.isEmpty
            || !state.overviewPods.isEmpty
            || state.overviewDeploymentsCount != 0
            || state.overviewServicesCount != 0
            || state.overviewIngressesCount != 0
            || state.overviewConfigMapsCount != 0
            || state.overviewCronJobsCount != 0
            || state.overviewNodesCount != 0
            || !state.overviewEvents.isEmpty

        if hasClusterData {
            state.setContexts([])
            state.setNamespaces([])
            state.setPods([])
            state.setDeployments([])
            state.setStatefulSets([])
            state.setDaemonSets([])
            state.setJobs([])
            state.setCronJobs([])
            state.setReplicaSets([])
            state.setPersistentVolumeClaims([])
            state.setPersistentVolumes([])
            state.setStorageClasses([])
            state.setHorizontalPodAutoscalers([])
            state.setNetworkPolicies([])
            state.setServices([])
            state.setEndpoints([])
            state.setIngresses([])
            state.setConfigMaps([])
            state.setSecrets([])
            state.setRBACData(roles: [], serviceAccounts: [], roleBindings: [], clusterRoles: [], clusterRoleBindings: [])
            rbacDataScope = nil
            state.setNodes([])
            state.setEvents([])
            state.setHelmReleases([])
            state.setOperatorResources([])
            operatorResourcePage = 0
            state.setOverviewSnapshot(
                pods: [],
                deploymentsCount: 0,
                servicesCount: 0,
                ingressesCount: 0,
                configMapsCount: 0,
                cronJobsCount: 0,
                nodesCount: 0,
                events: []
            )
        }
        state.clearResourceListFreshness()

        let hasResourceDetails = !state.podLogs.isEmpty
            || !state.unifiedServiceLogs.isEmpty
            || !state.unifiedServiceLogPods.isEmpty
            || !state.resourceYAML.isEmpty
            || !state.resourceYAMLBaseline.isEmpty
            || !state.resourceYAMLValidationIssues.isEmpty
            || state.isValidatingResourceYAML
            || !state.resourceDescribe.isEmpty
            || state.lastResourceYAMLError != nil
            || state.lastResourceDescribeError != nil
            || !state.deploymentRolloutHistory.isEmpty
            || !state.helmValues.isEmpty
            || !state.helmManifest.isEmpty
            || !state.helmHistory.isEmpty
            || state.isLoadingLogs
            || state.isLoadingResourceDetails
            || state.lastLogFetchError != nil

        if hasResourceDetails {
            state.clearResourceDetails()
        }

        if state.lastError != nil {
            state.clearError()
        }
    }
}
