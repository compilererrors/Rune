import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    @discardableResult
    func loadResourceSnapshot(
        context: KubeContext,
        namespace: String,
        requestID: UUID,
        forceNamespaceMetadataRefresh: Bool = false,
        kubeConfigSourcesOverride: [KubeConfigSource]? = nil,
        allowsBackgroundFollowUpReads: Bool = true
    ) async throws -> ResourceSnapshotLoadResult {
        defer { endLoading(.snapshot(requestID)) }
        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace) else {
            markOverviewCooldownBypass(contextName: context.name, namespace: namespace)
            diagnostics.log("loadResourceSnapshot ignored stale start context=\(context.name) namespace=\(namespace)")
            diagnostics.trace(
                "snapshot.stale",
                "ignored start context=<redacted-context> namespace=<redacted-namespace> request=\(requestID.uuidString)"
            )
            return .discarded
        }

        try Task.checkCancellation()

        diagnostics.trace(
            "snapshot",
            "loadResourceSnapshot start context=<redacted-context> namespace=<redacted-namespace> forceMeta=\(forceNamespaceMetadataRefresh) request=\(requestID.uuidString)"
        )
        diagnostics.log("loadResourceSnapshot start context=\(context.name) namespace=\(namespace)")

        let kubeClient = self.kubeClient
        let kubeConfigSources = kubeConfigSourcesOverride ?? state.kubeConfigSources
        let storeWasEmpty = store.namespaces(context: context).isEmpty
        var hydratedNamespacesFromDisk = false
        if UserDefaults.standard.runePersistNamespaceListCache,
           storeWasEmpty,
           let disk = namespaceListPersistence.load(
               contextName: context.name,
               scopeIdentity: namespacePersistenceScopeIdentity(for: kubeConfigSources)
           ),
           !disk.isEmpty {
            store.cacheNamespaces(disk, context: context)
            state.setNamespaces(disk)
            hydratedNamespacesFromDisk = true
            diagnostics.log("namespace list hydrated from disk context=\(context.name) count=\(disk.count)")
        }

        let cachedNamespaces = store.namespaces(context: context)
        /// Order before this snapshot’s API merge (memory or disk); used to preserve ordering when the cluster list updates.
        let orderBeforeFetch = cachedNamespaces
        let cachedNodes = store.nodes(context: context)
        let cachedPersistentVolumes = store.persistentVolumes(context: context)
        let cachedStorageClasses = store.storageClasses(context: context)
        let now = Date()
        let lastNamespaceRefresh = namespaceMetadataRefreshedAt[context.name]
        let namespaceMetadataIsStale = lastNamespaceRefresh.map { now.timeIntervalSince($0) > namespaceMetadataTTL } ?? true
        let namespaceInputIsEmpty = namespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        let shouldRefreshNamespaceMetadata = forceNamespaceMetadataRefresh
            || namespaceMetadataIsStale
            || namespaceInputIsEmpty
            || storeWasEmpty
            || cachedNamespaces.isEmpty

        var warnings: [String] = []
        let contextDefaultNamespace: String?
        let loadedNamespaces: [String]
        if shouldRefreshNamespaceMetadata {
            async let namespaceResult: Result<[String], Error> = captureSnapshotRead {
                try await kubeClient.listNamespaces(from: kubeConfigSources, context: context)
            }
            async let contextNamespaceResult: Result<String?, Error> = captureSnapshotRead {
                try await kubeClient.contextNamespace(from: kubeConfigSources, context: context)
            }

            switch await contextNamespaceResult {
            case let .success(value):
                contextDefaultNamespace = value
            case let .failure(error):
                diagnostics.log("context namespace fallback failed context=\(context.name): \(error.runeSupportDescription)")
                contextDefaultNamespace = nil
            }

            let resolvedNamespaceResult = await namespaceResult
            try Task.checkCancellation()
            guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace) else {
                markOverviewCooldownBypass(contextName: context.name, namespace: namespace)
                diagnostics.log("loadResourceSnapshot discarded stale namespace result context=\(context.name)")
                return .discarded
            }

            switch resolvedNamespaceResult {
            case let .success(value):
                loadedNamespaces = NamespaceListOrdering.merge(previousOrder: orderBeforeFetch, apiNames: value)
                state.clearManualNamespaceMode()
                reconcileManualNamespaces(
                    for: context.name,
                    verifiedNamespaces: loadedNamespaces
                )
                if UserDefaults.standard.runePersistNamespaceListCache {
                    namespaceListPersistence.save(
                        names: loadedNamespaces,
                        contextName: context.name,
                        scopeIdentity: namespacePersistenceScopeIdentity(for: kubeConfigSources)
                    )
                }
                namespaceMetadataRefreshedAt[context.name] = now
            case let .failure(error):
                if Self.isBenignCancellationError(error) {
                    markOverviewCooldownBypass(contextName: context.name, namespace: namespace)
                    diagnostics.log("snapshot namespaces cancelled")
                    throw CancellationError()
                }
                diagnostics.log("snapshot namespaces failed: \(error.runeSupportDescription)")
                state.setManualNamespaceMode(
                    true,
                    warning: RuneLanguage.current.text(.namespaceListForbiddenManualMode)
                )
                // Live namespace list is source of truth. If refresh fails, clear cached namespaces for
                // this context to avoid exposing stale/deleted namespaces in toolbar and command palette.
                loadedNamespaces = []
                store.cacheNamespaces([], context: context)
                state.setNamespaces([])
                namespaceMetadataRefreshedAt.removeValue(forKey: context.name)
                if hydratedNamespacesFromDisk {
                    diagnostics.log("discarded disk-hydrated namespaces after fetch failure context=\(context.name)")
                } else {
                    diagnostics.log("cleared cached namespaces after fetch failure context=\(context.name)")
                }
            }
        } else {
            contextDefaultNamespace = nil
            loadedNamespaces = cachedNamespaces
            diagnostics.log("loadResourceSnapshot using cached namespaces context=\(context.name) count=\(loadedNamespaces.count)")
        }

        try Task.checkCancellation()
        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace) else {
            markOverviewCooldownBypass(contextName: context.name, namespace: namespace)
            diagnostics.log("loadResourceSnapshot discarded stale result context=\(context.name) namespace=\(namespace)")
            diagnostics.trace(
                "snapshot.stale",
                "discarded after namespace metadata context=<redacted-context> namespace=<redacted-namespace> request=\(requestID.uuidString)"
            )
            return .discarded
        }

        let trimmedIncoming = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        let savedForContext = contextPreferences.loadPreferredNamespace(for: context.name)?
            .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let trimmedContextDefault = contextDefaultNamespace?
            .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let shouldRevalidateNamespace = pendingNamespaceRevalidationContextName == context.name
        let preferredCandidatesForResolution: [String]
        if loadedNamespaces.isEmpty {
            // No verified namespace list yet: keep explicit UI/checkpoint input, then a persisted
            // user-entered namespace for this context. Do not invent "default" without kubeconfig proof.
            let manualNamespaces = contextPreferences.loadManualNamespaces(for: context.name)
            if !trimmedIncoming.isEmpty {
                preferredCandidatesForResolution = [trimmedIncoming, savedForContext]
            } else if !savedForContext.isEmpty,
                      manualNamespaces.contains(where: { $0.caseInsensitiveCompare(savedForContext) == .orderedSame }) {
                preferredCandidatesForResolution = [savedForContext]
            } else {
                preferredCandidatesForResolution = []
            }
        } else if shouldRevalidateNamespace {
            // Fresh context switch without an explicit namespace: ignore carried/saved namespace for this one pass
            // and let context default / namespace suffix heuristics choose from the live namespace list.
            preferredCandidatesForResolution = []
        } else if !trimmedIncoming.isEmpty {
            preferredCandidatesForResolution = [trimmedIncoming, savedForContext]
        } else if !trimmedContextDefault.isEmpty {
            // On context switch with an empty incoming namespace, prefer kubeconfig's context default
            // over any older saved namespace for this context.
            preferredCandidatesForResolution = []
        } else if !savedForContext.isEmpty {
            preferredCandidatesForResolution = [savedForContext]
        } else {
            preferredCandidatesForResolution = []
        }

        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace) else {
            markOverviewCooldownBypass(contextName: context.name, namespace: namespace)
            diagnostics.log("loadResourceSnapshot discarded stale result before namespace apply context=\(context.name) namespace=\(namespace)")
            diagnostics.trace(
                "snapshot.stale",
                "discarded before namespace apply context=<redacted-context> namespace=<redacted-namespace> request=\(requestID.uuidString)"
            )
            return .discarded
        }

        let effectiveNamespace = resolvedNamespace(
            contextName: context.name,
            preferredCandidates: preferredCandidatesForResolution,
            availableNamespaces: loadedNamespaces,
            contextDefaultNamespace: contextDefaultNamespace,
            preferContextSuffixOverContextDefault: shouldRevalidateNamespace
        )
        if effectiveNamespace != trimmedIncoming {
            diagnostics.log("namespace adjusted from \(trimmedIncoming) to \(effectiveNamespace) for context=\(context.name)")
        }

        if state.selectedNamespace != effectiveNamespace {
            stopAndClearTerminalSessions(
                contextName: context.name,
                namespace: state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            )
            state.selectedNamespace = effectiveNamespace
        }
        if shouldRevalidateNamespace {
            pendingNamespaceRevalidationContextName = nil
        }
        if !effectiveNamespace.isEmpty {
            contextPreferences.savePreferredNamespace(effectiveNamespace, for: context.name)
            if loadedNamespaces.isEmpty {
                rememberManualNamespace(effectiveNamespace, for: context.name)
            }
            rememberRecentNamespace(effectiveNamespace, for: context.name)
        }

        // Namespace list is cheap compared to workload snapshots; publish it immediately so the toolbar menu is usable while pods/counts load.
        store.cacheNamespaces(loadedNamespaces, context: context)
        state.setNamespaces(loadedNamespaces)

        restoreScopeViewIfNeeded(context: context, namespace: effectiveNamespace)
        guard !effectiveNamespace.isEmpty else {
            state.setManualNamespaceMode(
                true,
                warning: RuneLanguage.current.text(.namespaceChooseManually)
            )
            state.clearResourceDetails()
            state.setPods([])
            state.setDeployments([])
            state.setServices([])
            state.setRBACData(
                roles: [],
                serviceAccounts: [],
                roleBindings: [],
                clusterRoles: [],
                clusterRoleBindings: []
            )
            rbacDataScope = nil
            state.setEvents([])
            state.setOverviewSnapshot(
                pods: [],
                deploymentsCount: 0,
                servicesCount: 0,
                ingressesCount: 0,
                configMapsCount: 0,
                cronJobsCount: 0,
                nodesCount: cachedNodes.count,
                clusterCPUPercent: nil,
                clusterMemoryPercent: nil,
                events: []
            )
            return .applied(failedFamilies: [])
        }

        let cachedSnapshot = store.snapshot(context: context, namespace: effectiveNamespace)
        let requestedRBACScope = RBACDataScope(
            kubeConfigSources: kubeConfigSources,
            context: context,
            namespace: effectiveNamespace
        )
        if rbacDataScope != requestedRBACScope {
            state.setRBACData(
                roles: [],
                serviceAccounts: cachedSnapshot.serviceAccounts,
                roleBindings: [],
                clusterRoles: [],
                clusterRoleBindings: []
            )
            rbacDataScope = requestedRBACScope
        }
        let plan = snapshotLoadPlan(
            section: state.selectedSection,
            kind: state.selectedWorkloadKind,
            simpleMode: UserDefaults.standard.runeSimpleMode
        )
        if plan.replicaSets {
            latestReplicaSetListRequestID = requestID
        }
        let plannedFreshnessFamilies = plan.resourceListFamilies
        state.markResourceListsRefreshing(
            plannedFreshnessFamilies,
            message: RuneLanguage.current.text(.freshnessRefreshingContext, ["context": context.name, "namespace": effectiveNamespace])
        )
        let isOverviewLoad = state.selectedSection == .overview
        try Task.checkCancellation()

        let warmOverview = await warmOverviewSnapshot(
            contextName: context.name,
            namespace: effectiveNamespace,
            reference: now,
            allowDiskCache: !forceNamespaceMetadataRefresh && plan.podStatuses
        )
        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: effectiveNamespace) else {
            return .discarded
        }
        let overviewCooldownKey = Self.overviewCacheKey(contextName: context.name, namespace: effectiveNamespace)
        let bypassOverviewCooldown = bypassOverviewCooldownKeys.remove(overviewCooldownKey) != nil
        let shouldUseWarmOverviewForHeavyRequests = Self.isOverviewCacheFresh(
            warmOverview,
            ttl: overviewHeavyRequestCooldownTTL,
            reference: now
        )
            && warmOverview?.hasCoreData == true
            && !forceNamespaceMetadataRefresh
            && !bypassOverviewCooldown
        // Rows already in memory answer only inside that cooldown. After it
        // every read below asks the cluster, and the rows are what is shown
        // if the request fails. The overview's signals read the deployment
        // and service rows, so those are listed with it.
        let shouldHydrateDeploymentsForOverview = isOverviewLoad
            && (cachedSnapshot.deployments.isEmpty || !shouldUseWarmOverviewForHeavyRequests)
        let shouldHydrateServicesForOverview = isOverviewLoad
            && (cachedSnapshot.services.isEmpty || !shouldUseWarmOverviewForHeavyRequests)
        try Task.checkCancellation()

        let canReuseRBACFallback = rbacDataScope == requestedRBACScope
        let preservedRBACRoles = canReuseRBACFallback ? state.rbacRoles : []
        let preservedServiceAccounts = canReuseRBACFallback ? state.serviceAccounts : cachedSnapshot.serviceAccounts
        let preservedRBACRoleBindings = canReuseRBACFallback ? state.rbacRoleBindings : []
        let preservedRBACClusterRoles = canReuseRBACFallback ? state.rbacClusterRoles : []
        let preservedRBACClusterRoleBindings = canReuseRBACFallback ? state.rbacClusterRoleBindings : []
        // Start the optional read alongside the list. Never make publishing
        // the rows wait for metrics-server, even on a cold namespace switch.
        let metricsRead = startPodMetricsRead(
            needed: allowsBackgroundFollowUpReads && plan.pods && state.selectedSection == .workloads,
            context: context, namespace: effectiveNamespace, sources: kubeConfigSources
        )
        var handedOffMetrics = false
        defer {
            if !handedOffMetrics, let metricsRead, latestSnapshotRequestID == requestID {
                metricsRead.cancel()
                podMetricsRead = nil
            }
        }

        async let podResult: Result<[PodSummary], Error> = captureSnapshotRead {
            if plan.pods {
                return try await kubeClient.listPodStatuses(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace
                )
            }
            if plan.podStatuses {
                // Watch notifications and explicit refreshes must re-list pods,
                // even inside the cooldown used for the overview's counters.
                if !isOverviewLoad && shouldUseWarmOverviewForHeavyRequests {
                    // A successful list, including an empty one, supersedes the warm overview.
                    if cachedSnapshot.hasLoadedPods {
                        return cachedSnapshot.pods
                    }
                    if let warmOverview {
                        return warmOverview.pods
                    }
                }
                let statuses = try await kubeClient.listPodStatuses(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace
                )
                return Self.podStatuses(statuses, keepingUsageFrom: cachedSnapshot.pods)
            }
            return cachedSnapshot.pods
        }
        async let deploymentResult: Result<[DeploymentSummary], Error> = captureSnapshotRead {
            guard plan.deployments || shouldHydrateDeploymentsForOverview else { return cachedSnapshot.deployments }
            return try await kubeClient.listDeployments(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let deploymentCountResult: Result<Int, Error> = captureSnapshotRead {
            guard plan.deploymentCount, !shouldHydrateDeploymentsForOverview else {
                return cachedSnapshot.deployments.count
            }
            let warm = warmOverview?.deploymentsCount
            if shouldUseWarmOverviewForHeavyRequests {
                if !cachedSnapshot.deployments.isEmpty {
                    return cachedSnapshot.deployments.count
                }
                if let warm {
                    return warm
                }
            }
            do {
                return try await kubeClient.countNamespacedResources(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace,
                    resource: "deployments"
                )
            } catch {
                if let warm {
                    return warm
                }
                throw error
            }
        }
        async let statefulSetResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.statefulSets else { return cachedSnapshot.statefulSets }
            return try await kubeClient.listStatefulSets(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let daemonSetResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.daemonSets else { return cachedSnapshot.daemonSets }
            return try await kubeClient.listDaemonSets(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let jobResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.jobs else { return cachedSnapshot.jobs }
            return try await kubeClient.listJobs(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let cronJobResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.cronJobs else { return cachedSnapshot.cronJobs }
            return try await kubeClient.listCronJobs(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let replicaSetResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.replicaSets else { return cachedSnapshot.replicaSets }
            return try await kubeClient.listReplicaSets(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let pvcResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.persistentVolumeClaims else { return cachedSnapshot.persistentVolumeClaims }
            return try await kubeClient.listPersistentVolumeClaims(
                from: kubeConfigSources,
                context: context,
                namespace: effectiveNamespace
            )
        }
        async let pvResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.persistentVolumes else { return cachedPersistentVolumes }
            return try await kubeClient.listPersistentVolumes(from: kubeConfigSources, context: context)
        }
        async let storageClassResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.storageClasses else { return cachedStorageClasses }
            return try await kubeClient.listStorageClasses(from: kubeConfigSources, context: context)
        }
        async let hpaResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.horizontalPodAutoscalers else { return cachedSnapshot.horizontalPodAutoscalers }
            return try await kubeClient.listHorizontalPodAutoscalers(
                from: kubeConfigSources,
                context: context,
                namespace: effectiveNamespace
            )
        }
        async let networkPolicyResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.networkPolicies else { return cachedSnapshot.networkPolicies }
            return try await kubeClient.listNetworkPolicies(
                from: kubeConfigSources,
                context: context,
                namespace: effectiveNamespace
            )
        }
        async let serviceResult: Result<[ServiceSummary], Error> = captureSnapshotRead {
            guard plan.services || shouldHydrateServicesForOverview else { return cachedSnapshot.services }
            return try await kubeClient.listServices(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let endpointResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.endpoints else { return cachedSnapshot.endpoints }
            return try await kubeClient.listEndpoints(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let serviceCountResult: Result<Int, Error> = captureSnapshotRead {
            guard plan.servicesCount, !shouldHydrateServicesForOverview else {
                return cachedSnapshot.services.count
            }
            let warm = warmOverview?.servicesCount
            if shouldUseWarmOverviewForHeavyRequests {
                if !cachedSnapshot.services.isEmpty {
                    return cachedSnapshot.services.count
                }
                if let warm {
                    return warm
                }
            }
            do {
                return try await kubeClient.countNamespacedResources(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace,
                    resource: "services"
                )
            } catch {
                if let warm {
                    return warm
                }
                throw error
            }
        }
        async let ingressResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.ingresses else { return cachedSnapshot.ingresses }
            return try await kubeClient.listIngresses(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let ingressCountResult: Result<Int, Error> = captureSnapshotRead {
            guard plan.ingressesCount else { return cachedSnapshot.ingresses.count }
            let warm = warmOverview?.ingressesCount
            if shouldUseWarmOverviewForHeavyRequests {
                if !cachedSnapshot.ingresses.isEmpty {
                    return cachedSnapshot.ingresses.count
                }
                if let warm {
                    return warm
                }
            }
            do {
                return try await kubeClient.countNamespacedResources(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace,
                    resource: "ingresses"
                )
            } catch {
                if let warm {
                    return warm
                }
                throw error
            }
        }
        async let configMapResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.configMaps else { return cachedSnapshot.configMaps }
            return try await kubeClient.listConfigMaps(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let configMapCountResult: Result<Int, Error> = captureSnapshotRead {
            guard plan.configMapsCount else { return cachedSnapshot.configMaps.count }
            let warm = warmOverview?.configMapsCount
            if shouldUseWarmOverviewForHeavyRequests {
                if !cachedSnapshot.configMaps.isEmpty {
                    return cachedSnapshot.configMaps.count
                }
                if let warm {
                    return warm
                }
            }
            do {
                return try await kubeClient.countNamespacedResources(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace,
                    resource: "configmaps"
                )
            } catch {
                if let warm {
                    return warm
                }
                throw error
            }
        }
        async let cronJobsCountResult: Result<Int, Error> = captureSnapshotRead {
            guard plan.cronJobsCount else { return cachedSnapshot.cronJobs.count }
            let warm = warmOverview?.cronJobsCount
            if shouldUseWarmOverviewForHeavyRequests {
                if !cachedSnapshot.cronJobs.isEmpty {
                    return cachedSnapshot.cronJobs.count
                }
                if let warm {
                    return warm
                }
            }
            do {
                return try await kubeClient.countNamespacedResources(
                    from: kubeConfigSources,
                    context: context,
                    namespace: effectiveNamespace,
                    resource: "cronjobs"
                )
            } catch {
                if let warm {
                    return warm
                }
                throw error
            }
        }
        async let secretResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.secrets else { return cachedSnapshot.secrets }
            return try await kubeClient.listSecrets(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let nodeResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.nodes else { return cachedNodes }
            return try await kubeClient.listNodes(from: kubeConfigSources, context: context)
        }
        async let nodeCountResult: Result<Int, Error> = captureSnapshotRead {
            guard plan.nodesCount else { return cachedNodes.count }
            let warm = warmOverview?.nodesCount
            if shouldUseWarmOverviewForHeavyRequests {
                if !cachedNodes.isEmpty {
                    return cachedNodes.count
                }
                if let warm {
                    return warm
                }
            }
            do {
                return try await kubeClient.countClusterResources(
                    from: kubeConfigSources,
                    context: context,
                    resource: "nodes"
                )
            } catch {
                if let warm {
                    return warm
                }
                throw error
            }
        }
        async let eventResult: Result<[EventSummary], Error> = captureSnapshotRead {
            guard plan.events else { return cachedSnapshot.events }
            return try await kubeClient.listEvents(from: kubeConfigSources, context: context, namespace: effectiveNamespace)
        }
        async let rbacRolesResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.rbacRoles else { return preservedRBACRoles }
            return try await kubeClient.listRoles(
                from: kubeConfigSources,
                context: context,
                namespace: effectiveNamespace
            )
        }
        async let serviceAccountResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.serviceAccounts else { return preservedServiceAccounts }
            return try await kubeClient.listServiceAccounts(
                from: kubeConfigSources,
                context: context,
                namespace: effectiveNamespace
            )
        }
        async let rbacRoleBindingsResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.rbacRoleBindings else { return preservedRBACRoleBindings }
            return try await kubeClient.listRoleBindings(
                from: kubeConfigSources,
                context: context,
                namespace: effectiveNamespace
            )
        }
        async let rbacClusterRolesResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.rbacClusterRoles else { return preservedRBACClusterRoles }
            return try await kubeClient.listClusterRoles(from: kubeConfigSources, context: context)
        }
        async let rbacClusterRoleBindingsResult: Result<[ClusterResourceSummary], Error> = captureSnapshotRead {
            guard plan.rbacClusterRoleBindings else { return preservedRBACClusterRoleBindings }
            return try await kubeClient.listClusterRoleBindings(from: kubeConfigSources, context: context)
        }

        let loadedPods = unwrap(await podResult, label: "pods", fallback: cachedSnapshot.pods, warnings: &warnings)
        let loadedDeployments = unwrap(await deploymentResult, label: "deployments", fallback: cachedSnapshot.deployments, warnings: &warnings)
        let loadedStatefulSets = unwrap(await statefulSetResult, label: "statefulsets", fallback: cachedSnapshot.statefulSets, warnings: &warnings)
        let loadedDaemonSets = unwrap(await daemonSetResult, label: "daemonsets", fallback: cachedSnapshot.daemonSets, warnings: &warnings)
        let loadedJobs = unwrap(await jobResult, label: "jobs", fallback: cachedSnapshot.jobs, warnings: &warnings)
        let loadedCronJobs = unwrap(await cronJobResult, label: "cronjobs", fallback: cachedSnapshot.cronJobs, warnings: &warnings)
        let loadedReplicaSets = unwrap(await replicaSetResult, label: "replicasets", fallback: cachedSnapshot.replicaSets, warnings: &warnings)
        let loadedPVCs = unwrap(await pvcResult, label: "pvcs", fallback: cachedSnapshot.persistentVolumeClaims, warnings: &warnings)
        let loadedPVs = unwrap(await pvResult, label: "pvs", fallback: cachedPersistentVolumes, warnings: &warnings)
        let loadedStorageClasses = unwrap(await storageClassResult, label: "storageclasses", fallback: cachedStorageClasses, warnings: &warnings)
        let loadedHPAs = unwrap(await hpaResult, label: "hpas", fallback: cachedSnapshot.horizontalPodAutoscalers, warnings: &warnings)
        let loadedNetworkPolicies = unwrap(
            await networkPolicyResult,
            label: "networkpolicies",
            fallback: cachedSnapshot.networkPolicies,
            warnings: &warnings
        )
        let loadedServices = unwrap(await serviceResult, label: "services", fallback: cachedSnapshot.services, warnings: &warnings)
        let loadedEndpoints = unwrap(await endpointResult, label: "endpoints", fallback: cachedSnapshot.endpoints, warnings: &warnings)
        let loadedIngresses = unwrap(await ingressResult, label: "ingresses", fallback: cachedSnapshot.ingresses, warnings: &warnings)
        let loadedConfigMaps = unwrap(await configMapResult, label: "configmaps", fallback: cachedSnapshot.configMaps, warnings: &warnings)
        let loadedSecrets = unwrap(await secretResult, label: "secrets", fallback: cachedSnapshot.secrets, warnings: &warnings)
        let loadedNodes = unwrap(await nodeResult, label: "nodes", fallback: cachedNodes, warnings: &warnings)
        let loadedEvents = unwrap(await eventResult, label: "events", fallback: cachedSnapshot.events, warnings: &warnings)
        let loadedDeploymentCount = (plan.deploymentCount && !shouldHydrateDeploymentsForOverview)
            ? unwrap(await deploymentCountResult, label: "deployments-count", fallback: loadedDeployments.count, warnings: &warnings)
            : loadedDeployments.count
        let loadedServiceCount = (plan.servicesCount && !shouldHydrateServicesForOverview)
            ? unwrap(await serviceCountResult, label: "services-count", fallback: loadedServices.count, warnings: &warnings)
            : loadedServices.count
        let loadedIngressCount = plan.ingressesCount
            ? unwrap(await ingressCountResult, label: "ingresses-count", fallback: loadedIngresses.count, warnings: &warnings)
            : loadedIngresses.count
        let loadedConfigMapCount = plan.configMapsCount
            ? unwrap(await configMapCountResult, label: "configmaps-count", fallback: loadedConfigMaps.count, warnings: &warnings)
            : loadedConfigMaps.count
        let loadedCronJobsCount = plan.cronJobsCount
            ? unwrap(await cronJobsCountResult, label: "cronjobs-count", fallback: loadedCronJobs.count, warnings: &warnings)
            : loadedCronJobs.count
        let loadedNodeCount = plan.nodesCount
            ? unwrap(await nodeCountResult, label: "nodes-count", fallback: loadedNodes.count, warnings: &warnings)
            : loadedNodes.count
        let loadedRBACRoles = unwrap(await rbacRolesResult, label: "roles", fallback: preservedRBACRoles, warnings: &warnings)
        let loadedServiceAccounts = unwrap(
            await serviceAccountResult,
            label: "serviceaccounts",
            fallback: preservedServiceAccounts,
            warnings: &warnings
        )
        let loadedRBACRoleBindings = unwrap(
            await rbacRoleBindingsResult,
            label: "rolebindings",
            fallback: preservedRBACRoleBindings,
            warnings: &warnings
        )
        let loadedRBACClusterRoles = unwrap(
            await rbacClusterRolesResult,
            label: "clusterroles",
            fallback: preservedRBACClusterRoles,
            warnings: &warnings
        )
        let loadedRBACClusterRoleBindings = unwrap(
            await rbacClusterRoleBindingsResult,
            label: "clusterrolebindings",
            fallback: preservedRBACClusterRoleBindings,
            warnings: &warnings
        )

        try Task.checkCancellation()
        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: effectiveNamespace) else {
            markOverviewCooldownBypass(contextName: context.name, namespace: effectiveNamespace)
            diagnostics.log("loadResourceSnapshot discarded stale resource result context=\(context.name) namespace=\(effectiveNamespace)")
            diagnostics.trace(
                "snapshot.stale",
                "discarded after core resource fetch context=<redacted-context> effectiveNamespace=<redacted-namespace> request=\(requestID.uuidString) selectedNamespace=<redacted-namespace>"
            )
            return .discarded
        }

        let shouldApplyLoadedReplicaSets = plan.replicaSets
            && latestReplicaSetListRequestID == requestID
        let replicaSetsForCache = shouldApplyLoadedReplicaSets
            ? loadedReplicaSets
            : store.snapshot(context: context, namespace: effectiveNamespace).replicaSets

        let failedFamilies = Self.resourceListFamilies(forSnapshotWarnings: warnings)
        store.cacheNodes(loadedNodes, context: context)
        store.cachePersistentVolumes(loadedPVs, context: context)
        store.cacheStorageClasses(loadedStorageClasses, context: context)
        store.cacheSnapshot(
            context: context,
            namespace: effectiveNamespace,
            pods: loadedPods,
            deployments: loadedDeployments,
            statefulSets: loadedStatefulSets,
            daemonSets: loadedDaemonSets,
            jobs: loadedJobs,
            cronJobs: loadedCronJobs,
            replicaSets: replicaSetsForCache,
            persistentVolumeClaims: loadedPVCs,
            horizontalPodAutoscalers: loadedHPAs,
            networkPolicies: loadedNetworkPolicies,
            services: loadedServices,
            endpoints: loadedEndpoints,
            ingresses: loadedIngresses,
            configMaps: loadedConfigMaps,
            secrets: loadedSecrets,
            serviceAccounts: loadedServiceAccounts,
            events: loadedEvents,
            loadedPods: (plan.pods || plan.podStatuses) && !failedFamilies.contains(.pods),
            loadedEvents: plan.events && !failedFamilies.contains(.events)
        )

        state.setPods(loadedPods)
        state.setDeployments(loadedDeployments)
        state.setStatefulSets(loadedStatefulSets)
        state.setDaemonSets(loadedDaemonSets)
        state.setJobs(loadedJobs)
        state.setCronJobs(loadedCronJobs)
        state.setReplicaSets(replicaSetsForCache)
        state.setPersistentVolumeClaims(loadedPVCs)
        state.setPersistentVolumes(loadedPVs)
        state.setStorageClasses(loadedStorageClasses)
        state.setHorizontalPodAutoscalers(loadedHPAs)
        state.setNetworkPolicies(loadedNetworkPolicies)
        state.setServices(loadedServices)
        state.setEndpoints(loadedEndpoints)
        state.setIngresses(loadedIngresses)
        state.setConfigMaps(loadedConfigMaps)
        state.setSecrets(loadedSecrets)
        state.setNodes(loadedNodes)
        state.setEvents(loadedEvents)
        if plan.serviceAccounts || plan.rbacRoles || plan.rbacRoleBindings || plan.rbacClusterRoles || plan.rbacClusterRoleBindings {
            state.setRBACData(
                roles: loadedRBACRoles,
                serviceAccounts: loadedServiceAccounts,
                roleBindings: loadedRBACRoleBindings,
                clusterRoles: loadedRBACClusterRoles,
                clusterRoleBindings: loadedRBACClusterRoleBindings
            )
            rbacDataScope = requestedRBACScope
        }

        if warnings.isEmpty {
            let message = RuneLanguage.current.text(.freshnessLiveFor, ["context": context.name, "namespace": effectiveNamespace])
            state.markResourceListsLive(
                plannedFreshnessFamilies,
                message: message
            )
            if isOverviewLoad {
                state.setSnapshotFreshness(
                    RuneSnapshotFreshness(status: .live, updatedAt: Date(), message: message)
                )
            }
            state.clearError()
        } else {
            let warningText = warnings.joined(separator: " | ")
            state.markResourceListsLive(
                plannedFreshnessFamilies.subtracting(failedFamilies),
                message: RuneLanguage.current.text(.freshnessLiveFor, ["context": context.name, "namespace": effectiveNamespace])
            )
            let partialLoadMessage = RuneLanguage.current.text(.freshnessPartialLoad, ["warnings": warningText])
            state.markResourceListsFailed(failedFamilies, message: partialLoadMessage)
            state.setErrorMessage(partialLoadMessage)
            state.setSnapshotFreshness(
                RuneSnapshotFreshness(
                    status: .stale,
                    updatedAt: state.snapshotFreshness.updatedAt,
                    message: partialLoadMessage
                )
            )
            diagnostics.log("loadResourceSnapshot partial warnings: \(warningText)")
            diagnostics.trace(
                "snapshot",
                "partial load warningCount=\(warnings.count) failedFamilyCount=\(failedFamilies.count)"
            )
        }

        if let metricsRead, !loadedPods.isEmpty, !failedFamilies.contains(.pods) {
            handedOffMetrics = true
            schedulePodMetricsRefresh(
                requestID: requestID,
                context: context,
                namespace: effectiveNamespace,
                pods: loadedPods,
                read: metricsRead
            )
        }

        if plan.podStatuses {
            loadOverviewSnapshot(
                context: context,
                namespace: effectiveNamespace,
                requestID: requestID,
                pods: loadedPods,
                deploymentsCount: loadedDeploymentCount,
                servicesCount: loadedServiceCount,
                ingressesCount: loadedIngressCount,
                configMapsCount: loadedConfigMapCount,
                cronJobsCount: loadedCronJobsCount,
                nodesCount: loadedNodeCount,
                clusterCPUPercent: warmOverview?.clusterCPUPercent,
                clusterMemoryPercent: warmOverview?.clusterMemoryPercent,
                events: loadedEvents
            )
            updateOverviewCache(
                contextName: context.name,
                namespace: effectiveNamespace,
                pods: loadedPods,
                deploymentsCount: loadedDeploymentCount,
                servicesCount: loadedServiceCount,
                ingressesCount: loadedIngressCount,
                configMapsCount: loadedConfigMapCount,
                cronJobsCount: loadedCronJobsCount,
                nodesCount: loadedNodeCount,
                clusterCPUPercent: warmOverview?.clusterCPUPercent,
                clusterMemoryPercent: warmOverview?.clusterMemoryPercent,
                events: loadedEvents,
                // A load that reused the last one keeps that one's time, so
                // refreshes arriving close together cannot hold the cooldown open.
                fetchedAt: shouldUseWarmOverviewForHeavyRequests ? warmOverview?.fetchedAt ?? now : Date()
            )
            if allowsBackgroundFollowUpReads, !loadedNamespaces.isEmpty {
                scheduleOverviewPrefetch(
                    context: context,
                    namespaces: loadedNamespaces,
                    currentNamespace: effectiveNamespace
                )
            }
        } else {
            diagnostics.trace(
                "snapshot.overview",
                "skipped overview write section=\(state.selectedSection.rawValue) context=<redacted-context> namespace=<redacted-namespace>"
            )
        }

        if allowsBackgroundFollowUpReads {
            refreshClusterUsageForHeaderIfNeeded(
                context: context,
                namespace: effectiveNamespace,
                requestID: requestID,
                kubeConfigSources: kubeConfigSources,
                forceRefresh: plan.podStatuses && !shouldUseWarmOverviewForHeavyRequests
            )
        }

        // After primary snapshot work, optionally warm a few non-selected contexts so sidebar/context
        // switching can reuse overview cache immediately.
        if allowsBackgroundFollowUpReads, plan.podStatuses || forceNamespaceMetadataRefresh {
            scheduleContextOverviewPrefetch(currentContext: context)
        }

        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: effectiveNamespace) else {
            diagnostics.log("loadResourceSnapshot skipped details for stale context=\(context.name) namespace=\(namespace)")
            diagnostics.trace(
                "snapshot.stale",
                "skipped resource details context=<redacted-context> namespace=<redacted-namespace> request=\(requestID.uuidString)"
            )
            return .discarded
        }

        var handledPendingEventSource = false
        if allowsBackgroundFollowUpReads, let pending = pendingOpenEventSource {
            pendingOpenEventSource = nil
            if pending.matches(contextName: state.selectedContext?.name, namespace: effectiveNamespace) {
                handledPendingEventSource = true
                navigateToEventSource(pending.event, afterListRefresh: true)
            } else {
                navigateFromEventFetchAttempts = 0
            }
        }

        if handledPendingEventSource {
            diagnostics.log("loadResourceSnapshot delegated details to event source selection")
        } else if allowsBackgroundFollowUpReads, shouldLoadResourceDetailsForCurrentSection {
            if hasCurrentResourceSelectionForDetails {
                loadResourceDetailsForCurrentSelection(preservingVisibleDocuments: true)
            } else {
                state.clearResourceDetails()
            }
        } else {
            diagnostics.log("loadResourceSnapshot skipped heavy resource details for section=\(state.selectedSection.rawValue)")
        }

        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: effectiveNamespace) else {
            markOverviewCooldownBypass(contextName: context.name, namespace: effectiveNamespace)
            diagnostics.log("loadResourceSnapshot discarded after scheduling follow-up work context=\(context.name) namespace=\(effectiveNamespace)")
            diagnostics.trace(
                "snapshot.stale",
                "discarded after resource details context=<redacted-context> namespace=<redacted-namespace> request=\(requestID.uuidString)"
            )
            return .discarded
        }

        diagnostics.log("loadResourceSnapshot done context=\(context.name) namespace=\(namespace)")
        diagnostics.trace("snapshot", "loadResourceSnapshot done context=<redacted-context> namespace=<redacted-namespace>")
        return .applied(failedFamilies: failedFamilies)
    }

    /// Overview rows retain previously fetched usage for the same pods.
    nonisolated static func podStatuses(_ statuses: [PodSummary], keepingUsageFrom known: [PodSummary]) -> [PodSummary] {
        guard known.contains(where: { $0.cpuUsage != nil || $0.memoryUsage != nil }) else { return statuses }
        let knownByID = Dictionary(known.map { ($0.id, $0) }, uniquingKeysWith: { first, _ in first })
        return statuses.map { pod in
            guard let usage = knownByID[pod.id], pod.uid == nil || usage.uid == nil || pod.uid == usage.uid,
                  usage.cpuUsage != nil || usage.memoryUsage != nil else { return pod }
            return PodSummary(
                name: pod.name,
                namespace: pod.namespace,
                status: pod.status,
                statusReason: pod.statusReason,
                uid: pod.uid,
                readyCondition: pod.readyCondition,
                totalRestarts: pod.totalRestarts,
                containerRestarts: pod.containerRestarts,
                ageDescription: pod.ageDescription,
                cpuUsage: usage.cpuUsage,
                memoryUsage: usage.memoryUsage,
                podIP: pod.podIP,
                hostIP: pod.hostIP,
                nodeName: pod.nodeName,
                qosClass: pod.qosClass,
                containersReady: pod.containersReady,
                containerNamesLine: pod.containerNamesLine,
                initContainerNamesLine: pod.initContainerNamesLine,
                ephemeralContainerNamesLine: pod.ephemeralContainerNamesLine,
                labels: pod.labels,
                containerImagesLine: pod.containerImagesLine,
                ownerReferencesLine: pod.ownerReferencesLine,
                defaultContainerName: pod.defaultContainerName,
                staticPodUID: pod.staticPodUID,
                containerResources: ContainerResourceUse.merging(pod.containerResources, useFrom: usage.containerResources)
            )
        }
    }

    /// A burst of watch events must not keep cancelling the same slow
    /// metrics request. Only the newest list may consume its result.
    private func startPodMetricsRead(
        needed: Bool, context: KubeContext, namespace: String, sources: [KubeConfigSource]
    ) -> Task<KubernetesClient.PodMetricsSnapshot?, Never>? {
        guard needed, let fingerprint = latestSnapshotRequestScope?.sourceFingerprint else {
            podMetricsRead?.task.cancel()
            podMetricsRead = nil
            return nil
        }
        if let read = podMetricsRead, read.context == context, read.namespace == namespace,
           read.sources == sources, read.fingerprint == fingerprint, !read.task.isCancelled,
           read.started.duration(to: .now) < .seconds(2) {
            return read.task
        }
        podMetricsRead?.task.cancel()
        let task = Task(priority: .userInitiated) { [kubeClient] in
            try? await kubeClient.readPodMetrics(from: sources, context: context, namespace: namespace)
        }
        podMetricsRead = PodMetricsRead(context: context, namespace: namespace, sources: sources,
                                        fingerprint: fingerprint, task: task)
        return task
    }

    private func schedulePodMetricsRefresh(
        requestID: UUID,
        context: KubeContext,
        namespace: String,
        pods: [PodSummary],
        read: Task<KubernetesClient.PodMetricsSnapshot?, Never>
    ) {
        podMetricsRefreshTask = Task(priority: .userInitiated) { [weak self] in
            guard let self else { return }
            defer {
                if self.latestSnapshotRequestID == requestID {
                    self.podMetricsRefreshTask = nil
                    self.podMetricsRead = nil
                }
            }

            let enriched = await Self.mergePodUsage(read, into: pods)
            guard !Task.isCancelled, let enriched,
                  enriched != pods,
                  self.snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace),
                  self.state.pods == pods else { return }

            self.store.updateCachedPods(enriched, context: context, namespace: namespace)
            self.state.setPodsWithMetrics(enriched)
        }
    }

    private nonisolated static func mergePodUsage(
        _ read: Task<KubernetesClient.PodMetricsSnapshot?, Never>, into pods: [PodSummary]
    ) async -> [PodSummary]? {
        guard let snapshot = await read.value, !Task.isCancelled else { return nil }
        return snapshot.merging(pods)
    }

    private func loadOverviewSnapshot(
        context: KubeContext,
        namespace: String,
        requestID: UUID,
        pods: [PodSummary],
        deploymentsCount: Int,
        servicesCount: Int,
        ingressesCount: Int,
        configMapsCount: Int,
        cronJobsCount: Int,
        nodesCount: Int,
        clusterCPUPercent: Int?,
        clusterMemoryPercent: Int?,
        events: [EventSummary]
    ) {
        diagnostics.log("loadOverviewSnapshot start context=\(context.name) namespace=\(namespace)")
        guard snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace) else {
            diagnostics.log("loadOverviewSnapshot discarded stale result context=\(context.name)")
            diagnostics.trace(
                "snapshot.stale",
                "loadOverviewSnapshot discarded context=<redacted-context> namespace=<redacted-namespace> request=\(requestID.uuidString)"
            )
            return
        }

        state.setOverviewSnapshot(
            pods: pods,
            deploymentsCount: deploymentsCount,
            servicesCount: servicesCount,
            ingressesCount: ingressesCount,
            configMapsCount: configMapsCount,
            cronJobsCount: cronJobsCount,
            nodesCount: nodesCount,
            clusterCPUPercent: clusterCPUPercent,
            clusterMemoryPercent: clusterMemoryPercent,
            events: events
        )
        diagnostics.log(
            "loadOverviewSnapshot done context=\(context.name) pods=\(pods.count) deployments=\(deploymentsCount) services=\(servicesCount) cronjobs=\(cronJobsCount)"
        )
        diagnostics.trace(
            "snapshot.overview",
            "applied overview tiles namespace=<redacted-namespace> context=<redacted-context> pods=\(pods.count) deployments=\(deploymentsCount) services=\(servicesCount) ingresses=\(ingressesCount) configmaps=\(configMapsCount) cronjobs=\(cronJobsCount) nodes=\(nodesCount)"
        )
    }

    private func refreshClusterUsageForHeaderIfNeeded(
        context: KubeContext,
        namespace: String,
        requestID: UUID,
        kubeConfigSources: [KubeConfigSource],
        forceRefresh: Bool
    ) {
        guard state.selectedSection != .terminal else { return }

        let reference = Date()
        let cacheKey = Self.overviewCacheKey(contextName: context.name, namespace: namespace)
        if !forceRefresh,
           let warmOverview = overviewSnapshotCache[cacheKey],
           Self.isOverviewCacheFresh(warmOverview, ttl: overviewHeavyRequestCooldownTTL, reference: reference),
           warmOverview.clusterCPUPercent != nil || warmOverview.clusterMemoryPercent != nil {
            state.setOverviewClusterUsage(
                cpuPercent: warmOverview.clusterCPUPercent,
                memoryPercent: warmOverview.clusterMemoryPercent
            )
            return
        }

        clusterUsageRefreshTask = Task(priority: .utility) { [weak self] in
            guard let self else { return }
            defer {
                if self.latestSnapshotRequestID == requestID {
                    self.clusterUsageRefreshTask = nil
                }
            }
            guard !Task.isCancelled else { return }
            let usage = await self.kubeClient.clusterUsagePercent(from: kubeConfigSources, context: context)
            guard !Task.isCancelled,
                  self.snapshotRequestIsCurrent(requestID, context: context, expectedNamespace: namespace) else { return }
            guard self.state.selectedSection != .terminal else { return }
            self.state.setOverviewClusterUsage(
                cpuPercent: usage.cpuPercent,
                memoryPercent: usage.memoryPercent
            )
            self.updateOverviewCacheClusterUsage(
                contextName: context.name,
                namespace: namespace,
                cpuPercent: usage.cpuPercent,
                memoryPercent: usage.memoryPercent
            )
            if usage.cpuPercent == nil, usage.memoryPercent == nil {
                self.diagnostics.log("cluster usage unavailable context=\(context.name)")
            }
        }
    }

    func resolvedKubeConfigSources(fallbackURLs: [URL]) throws -> [KubeConfigSource] {
        let bookmarked: [KubeConfigSource]
        if KubeConfigDiscoverer.isIsolatedKubeconfigActive()
            || ProcessInfo.processInfo.environment["RUNE_DISABLE_BOOKMARKED_KUBECONFIGS"] == "1" {
            bookmarked = []
        } else {
            do {
                let loaded = try bookmarkManager.loadKubeConfigSourcesReportingUnavailable()
                bookmarked = loaded.sources
                if loaded.unavailableCount > 0 {
                    diagnostics.log("kubeconfig bookmarks unavailable (file removed or volume not mounted): \(loaded.unavailableCount)")
                }
            } catch {
                diagnostics.log("bookmark load failed, falling back to direct kubeconfig paths: \(error.runeSupportDescription)")
                bookmarked = []
            }
        }
        let fallback = fallbackURLs.map(KubeConfigSource.init(url:))

        var seen = Set<String>()
        var merged: [KubeConfigSource] = []
        for source in bookmarked + fallback {
            let standardizedPath = source.url.standardizedFileURL.path
            guard seen.insert(standardizedPath).inserted else { continue }
            merged.append(source)
        }

        return merged
    }

    func beginSnapshotRequest(
        context: KubeContext,
        namespace: String,
        source: String,
        kubeConfigSourcesOverride: [KubeConfigSource]? = nil
    ) -> UUID {
        clusterUsageRefreshTask?.cancel()
        clusterUsageRefreshTask = nil
        podMetricsRefreshTask?.cancel()
        podMetricsRefreshTask = nil
        // New list/snapshot work supersedes in-flight inspector fetches (YAML/describe) so stale results cannot apply after refresh.
        latestResourceDetailsRequestID = UUID()
        if state.isLoadingResourceDetails {
            state.finishResourceDetailLoad()
        }

        let requestID = UUID()
        let kubeConfigSources = kubeConfigSourcesOverride ?? state.kubeConfigSources
        removeLoadingOperations { operation in
            if case .snapshot = operation { return true }
            return false
        }
        latestSnapshotRequestID = requestID
        latestSnapshotRequestScope = ResourceSnapshotRequestScope(
            requestID: requestID,
            kubeConfigSources: kubeConfigSources
        )
        beginLoading(.snapshot(requestID))
        state.setSnapshotFreshness(
            RuneSnapshotFreshness(
                status: .refreshing,
                updatedAt: state.snapshotFreshness.updatedAt,
                message: RuneLanguage.current.text(
                    .freshnessRefreshingContext,
                    [
                        "context": context.name,
                        "namespace": namespace.isEmpty ? RuneLanguage.current.text(.freshnessNamespacePlaceholder) : namespace
                    ]
                )
            )
        )
        diagnostics.log("snapshot request=\(requestID.uuidString) source=\(source) context=\(context.name) namespace=\(namespace)")
        return requestID
    }

    func invalidateSnapshotRequest(preservingPodMetrics: Bool = false) {
        if !preservingPodMetrics {
            podMetricsRead?.task.cancel()
            podMetricsRead = nil
        }
        clusterUsageRefreshTask?.cancel()
        clusterUsageRefreshTask = nil
        podMetricsRefreshTask?.cancel()
        podMetricsRefreshTask = nil
        latestSnapshotRequestID = UUID()
        latestSnapshotRequestScope = nil
        removeLoadingOperations { operation in
            if case .snapshot = operation { return true }
            return false
        }
    }

    func beginContextListRequest(
        kubeConfigSources: [KubeConfigSource]
    ) -> ContextListRequestScope {
        removeLoadingOperations { operation in
            if case .contextList = operation { return true }
            return false
        }
        let requestID = UUID()
        latestContextListRequestID = requestID
        return ContextListRequestScope(
            requestID: requestID,
            clusterLoadGeneration: clusterLoadGeneration,
            contextNavigationRevision: contextNavigationRevision,
            kubeConfigSources: kubeConfigSources
        )
    }

    func invalidateContextListRequest() {
        latestContextListRequestID = UUID()
        removeLoadingOperations { operation in
            if case .contextList = operation { return true }
            return false
        }
    }

    func supersedeContextListRequestForNavigation() {
        contextNavigationRevision &+= 1
        invalidateContextListRequest()
    }

    func contextListRequestIsCurrent(_ scope: ContextListRequestScope) -> Bool {
        latestContextListRequestID == scope.requestID
            && clusterLoadGeneration == scope.clusterLoadGeneration
            && contextNavigationRevision == scope.contextNavigationRevision
            && state.kubeConfigSources == scope.kubeConfigSources
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources) == scope.sourceFingerprint
    }

    func beginLoading(_ operation: LoadingOperation) {
        activeLoadingOperations.insert(operation)
        synchronizeLoadingState()
    }

    func endLoading(_ operation: LoadingOperation) {
        activeLoadingOperations.remove(operation)
        synchronizeLoadingState()
    }

    func removeLoadingOperations(
        where shouldRemove: (LoadingOperation) -> Bool
    ) {
        activeLoadingOperations = Set(activeLoadingOperations.filter { !shouldRemove($0) })
        synchronizeLoadingState()
    }

    func clearLoadingOperations() {
        activeLoadingOperations.removeAll()
        synchronizeLoadingState()
    }

    private func synchronizeLoadingState() {
        let isLoading = !activeLoadingOperations.isEmpty
        if state.isLoading != isLoading {
            state.isLoading = isLoading
        }
    }

    /// Ensures the snapshot request is still the latest **and** the user has not switched context or namespace (avoids applying data for the wrong pair).
    func snapshotRequestIsCurrent(
        _ requestID: UUID,
        context: KubeContext,
        expectedNamespace: String?
    ) -> Bool {
        guard latestSnapshotRequestID == requestID else { return false }
        guard let requestScope = latestSnapshotRequestScope,
              requestScope.requestID == requestID,
              state.kubeConfigSources == requestScope.kubeConfigSources,
              kubeConfigSourceFingerprint(for: state.kubeConfigSources) == requestScope.sourceFingerprint
        else {
            return false
        }
        guard state.selectedContext?.name == context.name else { return false }
        guard let expectedRaw = expectedNamespace else { return true }
        let expected = expectedRaw.trimmingCharacters(in: .whitespacesAndNewlines)
        if expected.isEmpty {
            let current = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            return current.isEmpty
        }
        let current = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        return current.caseInsensitiveCompare(expected) == .orderedSame
    }

    func resolvedNamespace(
        contextName: String,
        preferred: String,
        availableNamespaces: [String],
        contextDefaultNamespace: String?,
        preferContextSuffixOverContextDefault: Bool = false
    ) -> String {
        let trimmedPreferred = preferred.trimmingCharacters(in: .whitespacesAndNewlines)
        let trimmedContextDefault = contextDefaultNamespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""

        guard !availableNamespaces.isEmpty else {
            if !trimmedPreferred.isEmpty {
                return trimmedPreferred
            }
            if !trimmedContextDefault.isEmpty {
                return trimmedContextDefault
            }
            return ""
        }

        let namespaceLookup = namespaceResolutionLookup(for: availableNamespaces)
        if !trimmedPreferred.isEmpty,
           let match = namespaceLookup[trimmedPreferred.lowercased()] {
            return match
        }

        if preferContextSuffixOverContextDefault,
           let suffixMatch = namespaceLongestSuffixOfContext(contextName, availableNamespaces: availableNamespaces) {
            return suffixMatch
        }

        if !trimmedContextDefault.isEmpty,
           let match = namespaceLookup[trimmedContextDefault.lowercased()] {
            return match
        }

        if let suffixMatch = namespaceLongestSuffixOfContext(contextName, availableNamespaces: availableNamespaces) {
            return suffixMatch
        }

        if let firstUserNamespace = availableNamespaces.first(where: { namespace in
            let lowered = namespace.lowercased()
            return lowered != "default"
                && lowered != "kube-system"
                && lowered != "kube-public"
                && lowered != "kube-node-lease"
        }) {
            return firstUserNamespace
        }

        if let defaultNamespace = availableNamespaces.first(where: { $0 == "default" }) {
            return defaultNamespace
        }

        return availableNamespaces[0]
    }

    func resolvedNamespace(
        contextName: String,
        preferredCandidates: [String],
        availableNamespaces: [String],
        contextDefaultNamespace: String?,
        preferContextSuffixOverContextDefault: Bool = false
    ) -> String {
        let candidates = preferredCandidates
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
            .reduce(into: [String]()) { result, namespace in
                if !result.contains(where: { $0.caseInsensitiveCompare(namespace) == .orderedSame }) {
                    result.append(namespace)
                }
            }

        guard !availableNamespaces.isEmpty else {
            if let firstCandidate = candidates.first {
                return firstCandidate
            }
            let trimmedContextDefault = contextDefaultNamespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            return trimmedContextDefault
        }

        let namespaceLookup = namespaceResolutionLookup(for: availableNamespaces)
        for candidate in candidates {
            if let match = namespaceLookup[candidate.lowercased()] {
                return match
            }
        }

        return resolvedNamespace(
            contextName: contextName,
            preferred: "",
            availableNamespaces: availableNamespaces,
            contextDefaultNamespace: contextDefaultNamespace,
            preferContextSuffixOverContextDefault: preferContextSuffixOverContextDefault
        )
    }

    private func namespaceResolutionLookup(for availableNamespaces: [String]) -> [String: String] {
        if let cached = namespaceResolutionLookupCache, cached.namespaces == availableNamespaces {
            return cached.lookup
        }

        var lookup: [String: String] = [:]
        lookup.reserveCapacity(availableNamespaces.count)
        for namespace in availableNamespaces {
            let key = namespace.lowercased()
            if lookup[key] == nil {
                lookup[key] = namespace
            }
        }
        namespaceResolutionLookupCache = (availableNamespaces, lookup)
        return lookup
    }

    /// Namespaces whose names are a case-insensitive suffix of `contextName` (e.g. `cluster-example-service` → `example-service`).
    /// Picks the longest match so `example-service` wins over `service` when both exist. Skips known cluster/system namespaces.
    private func namespaceLongestSuffixOfContext(_ contextName: String, availableNamespaces: [String]) -> String? {
        let contextLower = contextName.lowercased()
        let system = Set(["default", "kube-system", "kube-public", "kube-node-lease"])
        let candidates = availableNamespaces.filter { ns in
            let n = ns.lowercased()
            guard !system.contains(n), n.count >= 3 else { return false }
            return contextLower.hasSuffix(n)
        }
        return candidates.max(by: { $0.count < $1.count })
    }

    /// Applies `ResourceStore` and fresh `overviewSnapshotCache` entries to `RuneAppState` synchronously (e.g. after `setContext` / `setNamespace` before network refresh).
    func applyCachedSnapshot(context: KubeContext, namespace: String) {
        let normalizedNamespace = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard state.selectedContext?.name == context.name,
              state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines) == normalizedNamespace
        else {
            diagnostics.trace(
                "cache.scope",
                "discarded cached snapshot for inactive context or namespace"
            )
            return
        }
        let cachedNamespaces = store.namespaces(context: context)
        state.setNamespaces(cachedNamespaces)

        let cachedNodes = store.nodes(context: context)
        state.setNodes(cachedNodes)
        state.setPersistentVolumes(store.persistentVolumes(context: context))
        state.setStorageClasses(store.storageClasses(context: context))

        guard !normalizedNamespace.isEmpty else {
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
            state.setEvents([])
            state.setOverviewSnapshot(
                pods: [],
                deploymentsCount: 0,
                servicesCount: 0,
                ingressesCount: 0,
                configMapsCount: 0,
                cronJobsCount: 0,
                nodesCount: 0,
                clusterCPUPercent: nil,
                clusterMemoryPercent: nil,
                events: []
            )
            return
        }
        let cached = store.snapshot(context: context, namespace: normalizedNamespace)

        state.setPods(cached.pods)
        state.setDeployments(cached.deployments)
        state.setStatefulSets(cached.statefulSets)
        state.setDaemonSets(cached.daemonSets)
        state.setJobs(cached.jobs)
        state.setCronJobs(cached.cronJobs)
        state.setReplicaSets(cached.replicaSets)
        state.setPersistentVolumeClaims(cached.persistentVolumeClaims)
        state.setHorizontalPodAutoscalers(cached.horizontalPodAutoscalers)
        state.setNetworkPolicies(cached.networkPolicies)
        state.setPersistentVolumes(store.persistentVolumes(context: context))
        state.setStorageClasses(store.storageClasses(context: context))
        state.setServices(cached.services)
        state.setEndpoints(cached.endpoints)
        state.setIngresses(cached.ingresses)
        state.setConfigMaps(cached.configMaps)
        state.setSecrets(cached.secrets)
        let cachedRBACScope = RBACDataScope(
            kubeConfigSources: state.kubeConfigSources,
            context: context,
            namespace: normalizedNamespace
        )
        let canReuseScopedRBACData = rbacDataScope == cachedRBACScope
        state.setRBACData(
            roles: canReuseScopedRBACData ? state.rbacRoles : [],
            serviceAccounts: cached.serviceAccounts,
            roleBindings: canReuseScopedRBACData ? state.rbacRoleBindings : [],
            clusterRoles: canReuseScopedRBACData ? state.rbacClusterRoles : [],
            clusterRoleBindings: canReuseScopedRBACData ? state.rbacClusterRoleBindings : []
        )
        rbacDataScope = cachedRBACScope
        state.setEvents(cached.events)

        let reference = Date()
        if let cachedOverview = overviewSnapshotCache[Self.overviewCacheKey(contextName: context.name, namespace: normalizedNamespace)],
           Self.isOverviewCacheFresh(cachedOverview, ttl: overviewSnapshotFreshnessTTL, reference: reference) {
            // Prefer loaded pod and event lists, including empty results, over older overview rows.
            let mergedPods = cached.hasLoadedPods ? cached.pods : cachedOverview.pods
            let mergedDeploymentsCount = cached.deployments.isEmpty ? cachedOverview.deploymentsCount : cached.deployments.count
            let mergedServicesCount = cached.services.isEmpty ? cachedOverview.servicesCount : cached.services.count
            let mergedIngressesCount = cached.ingresses.isEmpty ? cachedOverview.ingressesCount : cached.ingresses.count
            let mergedConfigMapsCount = cached.configMaps.isEmpty ? cachedOverview.configMapsCount : cached.configMaps.count
            let mergedCronJobsCount = cached.cronJobs.isEmpty ? cachedOverview.cronJobsCount : cached.cronJobs.count
            // Node rows are cluster-scoped RAM cache; keep node count tied to live RAM rows while CPU/MEM can use
            // the fresh per-context overview cache.
            let mergedNodesCount = cachedNodes.isEmpty ? cachedOverview.nodesCount : cachedNodes.count
            let mergedEvents = cached.hasLoadedEvents ? cached.events : cachedOverview.events
            state.setOverviewSnapshot(
                pods: mergedPods,
                deploymentsCount: mergedDeploymentsCount,
                servicesCount: mergedServicesCount,
                ingressesCount: mergedIngressesCount,
                configMapsCount: mergedConfigMapsCount,
                cronJobsCount: mergedCronJobsCount,
                nodesCount: mergedNodesCount,
                clusterCPUPercent: cachedOverview.clusterCPUPercent,
                clusterMemoryPercent: cachedOverview.clusterMemoryPercent,
                events: mergedEvents
            )
            return
        }

        state.setOverviewSnapshot(
            pods: cached.pods,
            deploymentsCount: cached.deployments.count,
            servicesCount: cached.services.count,
            ingressesCount: cached.ingresses.count,
            configMapsCount: cached.configMaps.count,
            cronJobsCount: cached.cronJobs.count,
            nodesCount: cachedNodes.count,
            clusterCPUPercent: state.overviewClusterCPUPercent,
            clusterMemoryPercent: state.overviewClusterMemoryPercent,
            events: cached.events
        )

        Task { [weak self] in
            guard let self else { return }
            guard let persisted = await self.overviewSnapshotPersistence.loadSnapshot(
                contextName: context.name,
                namespace: normalizedNamespace,
                maxAge: self.overviewDiskSnapshotFreshnessTTL
            ) else {
                return
            }
            self.applyPersistedOverviewSnapshotIfCurrent(
                contextName: context.name,
                namespace: normalizedNamespace,
                persisted: persisted
            )
        }
    }

    private func applyPersistedOverviewSnapshotIfCurrent(
        contextName: String,
        namespace: String,
        persisted: PersistedOverviewSnapshot
    ) {
        guard state.selectedContext?.name == contextName else { return }
        guard state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines) == namespace else { return }

        let key = Self.overviewCacheKey(contextName: contextName, namespace: namespace)
        if let newer = overviewSnapshotCache[key], persisted.fetchedAt < newer.fetchedAt {
            diagnostics.log(
                "applyPersistedOverviewSnapshotIfCurrent skipped older disk snapshot context=\(contextName) namespace=\(namespace)"
            )
            return
        }

        let now = Date()
        let entry = cachePersistedOverviewSnapshot(persisted, reference: now)
        guard Self.isOverviewCacheFresh(entry, ttl: overviewDiskSnapshotFreshnessTTL, reference: now) else { return }
        guard let context = state.selectedContext else { return }
        let cached = store.snapshot(context: context, namespace: namespace)
        state.setOverviewSnapshot(
            pods: cached.hasLoadedPods ? cached.pods : entry.pods,
            deploymentsCount: entry.deploymentsCount,
            servicesCount: entry.servicesCount,
            ingressesCount: entry.ingressesCount,
            configMapsCount: entry.configMapsCount,
            cronJobsCount: entry.cronJobsCount,
            nodesCount: entry.nodesCount,
            clusterCPUPercent: entry.clusterCPUPercent,
            clusterMemoryPercent: entry.clusterMemoryPercent,
            events: cached.hasLoadedEvents ? cached.events : entry.events
        )
    }

    var shouldLoadResourceDetailsForCurrentSection: Bool {
        switch state.selectedSection {
        case .workloads, .networking, .config, .storage, .rbac:
            return true
        case .overview, .events, .helm, .terminal:
            return false
        }
    }

    private func unwrap<T>(
        _ result: Result<T, Error>,
        label: String,
        fallback: T,
        warnings: inout [String]
    ) -> T {
        switch result {
        case let .success(value):
            return value
        case let .failure(error):
            if Self.isBenignCancellationError(error) {
                diagnostics.log("snapshot \(label) cancelled")
                return fallback
            }
            diagnostics.log("snapshot \(label) failed: \(error.runeSupportDescription)")
            warnings.append("\(label): \(error.runeDisplayDescription)")
            return fallback
        }
    }

    func captureSnapshotRead<T: Sendable>(
        operation: @Sendable @escaping () async throws -> T
    ) async -> Result<T, Error> {
        await Self.capture {
            try await snapshotRefreshConcurrencyLimiter.withPermit(operation)
        }
    }

    nonisolated static func resourceListFamilies(forSnapshotWarnings warnings: [String]) -> Set<RuneResourceListFamily> {
        Set(
            warnings.compactMap { warning in
                guard let label = warning.split(separator: ":", maxSplits: 1, omittingEmptySubsequences: true).first else {
                    return nil
                }
                return RuneResourceListFamily(snapshotWarningLabel: String(label))
            }
        )
    }

    nonisolated static func isBenignCancellationError(_ error: Error) -> Bool {
        if error is CancellationError {
            return true
        }
        let nsError = error as NSError
        if nsError.domain == NSURLErrorDomain, nsError.code == NSURLErrorCancelled {
            return true
        }
        if case RuneError.userCancelled = error {
            return true
        }

        if case let RuneError.commandFailed(_, message) = error {
            return isBenignCancellationText(message)
        }

        return isBenignCancellationText(error.localizedDescription)
    }

    /// Text that is a cancellation and nothing else: Swift's, URLSession's
    /// or Rune's own wording. A server message that only contains the word
    /// (a namespace called `cancelled-orders`, an apiserver "context
    /// canceled") is an error the user must see.
    nonisolated static func isBenignCancellationText(_ text: String) -> Bool {
        let normalized = text.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        guard !normalized.isEmpty else { return false }
        if ["cancelled", "canceled", "the action was cancelled."].contains(normalized) {
            return true
        }
        return normalized.contains("cancellationerror")
            || normalized.hasPrefix("command cancelled")
            || normalized.hasPrefix("command canceled")
    }

    private nonisolated static func capture<T: Sendable>(
        operation: @Sendable () async throws -> T
    ) async -> Result<T, Error> {
        do {
            return .success(try await operation())
        } catch {
            return .failure(error)
        }
    }
}
