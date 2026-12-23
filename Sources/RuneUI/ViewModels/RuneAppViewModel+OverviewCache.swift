import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    static func overviewCacheKey(contextName: String, namespace: String) -> String {
        "\(contextName)::\(namespace)"
    }

    func markOverviewCooldownBypass(contextName: String, namespace: String) {
        let normalized = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalized.isEmpty else { return }
        bypassOverviewCooldownKeys.insert(Self.overviewCacheKey(contextName: contextName, namespace: normalized))
    }

    static func isOverviewCacheFresh(
        _ entry: OverviewSnapshotCacheEntry?,
        ttl: TimeInterval,
        reference: Date
    ) -> Bool {
        guard let entry else { return false }
        return reference.timeIntervalSince(entry.fetchedAt) <= ttl
    }

    func warmOverviewSnapshot(
        contextName: String,
        namespace: String,
        reference: Date,
        allowDiskCache: Bool
    ) async -> OverviewSnapshotCacheEntry? {
        let key = Self.overviewCacheKey(contextName: contextName, namespace: namespace)
        if let cached = overviewSnapshotCache[key],
           Self.isOverviewCacheFresh(cached, ttl: overviewSnapshotFreshnessTTL, reference: reference) {
            diagnostics.log("overview cache hit memory context=\(contextName) namespace=\(namespace)")
            return cached
        }

        guard allowDiskCache else { return nil }

        guard let persisted = await overviewSnapshotPersistence.loadSnapshot(
            contextName: contextName,
            namespace: namespace,
            maxAge: overviewDiskSnapshotFreshnessTTL
        ) else {
            return nil
        }

        diagnostics.log("overview cache hit disk context=\(contextName) namespace=\(namespace)")
        return cachePersistedOverviewSnapshot(persisted, reference: reference)
    }

    func updateOverviewCache(
        contextName: String,
        namespace: String,
        pods: [PodSummary],
        deploymentsCount: Int,
        servicesCount: Int,
        ingressesCount: Int,
        configMapsCount: Int,
        cronJobsCount: Int,
        nodesCount: Int,
        clusterCPUPercent: Int?,
        clusterMemoryPercent: Int?,
        events: [EventSummary],
        fetchedAt: Date = Date()
    ) {
        let cacheKey = Self.overviewCacheKey(contextName: contextName, namespace: namespace)
        let entry = OverviewSnapshotCacheEntry(
            fetchedAt: fetchedAt,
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
        overviewSnapshotCache[cacheKey] = entry
        pruneOverviewCache(reference: Date())

        let persisted = PersistedOverviewSnapshot(
            contextName: contextName,
            namespace: namespace,
            fetchedAt: fetchedAt,
            lastAccessedAt: fetchedAt,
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

        Task(priority: .utility) { [overviewSnapshotPersistence] in
            await overviewSnapshotPersistence.saveSnapshot(persisted)
        }
    }

    func updateOverviewCacheClusterUsage(
        contextName: String,
        namespace: String,
        cpuPercent: Int?,
        memoryPercent: Int?
    ) {
        let cacheKey = Self.overviewCacheKey(contextName: contextName, namespace: namespace)
        let entry = overviewSnapshotCache[cacheKey]
        let now = Date()
        let updated = OverviewSnapshotCacheEntry(
            fetchedAt: entry?.fetchedAt ?? now,
            pods: entry?.pods ?? state.overviewPods,
            deploymentsCount: entry?.deploymentsCount ?? state.overviewDeploymentsCount,
            servicesCount: entry?.servicesCount ?? state.overviewServicesCount,
            ingressesCount: entry?.ingressesCount ?? state.overviewIngressesCount,
            configMapsCount: entry?.configMapsCount ?? state.overviewConfigMapsCount,
            cronJobsCount: entry?.cronJobsCount ?? state.overviewCronJobsCount,
            nodesCount: entry?.nodesCount ?? state.overviewNodesCount,
            clusterCPUPercent: cpuPercent,
            clusterMemoryPercent: memoryPercent,
            events: entry?.events ?? state.overviewEvents
        )
        overviewSnapshotCache[cacheKey] = updated
        pruneOverviewCache(reference: now)
    }

    private func pruneOverviewCache(reference: Date) {
        overviewSnapshotCache = overviewSnapshotCache.filter { _, entry in
            reference.timeIntervalSince(entry.fetchedAt) <= overviewSnapshotRetentionTTL
        }

        guard overviewSnapshotCache.count > maxOverviewSnapshotEntries else { return }
        let keysByOldest = overviewSnapshotCache
            .sorted { lhs, rhs in
                lhs.value.fetchedAt < rhs.value.fetchedAt
            }
            .map(\.key)

        let removeCount = overviewSnapshotCache.count - maxOverviewSnapshotEntries
        for key in keysByOldest.prefix(removeCount) {
            overviewSnapshotCache.removeValue(forKey: key)
        }
    }

    @discardableResult
    func cachePersistedOverviewSnapshot(
        _ persisted: PersistedOverviewSnapshot,
        reference: Date = Date()
    ) -> OverviewSnapshotCacheEntry {
        let key = Self.overviewCacheKey(contextName: persisted.contextName, namespace: persisted.namespace)
        if let current = overviewSnapshotCache[key], current.fetchedAt >= persisted.fetchedAt {
            return current
        }
        let entry = OverviewSnapshotCacheEntry(
            fetchedAt: persisted.fetchedAt,
            pods: persisted.pods,
            deploymentsCount: persisted.deploymentsCount,
            servicesCount: persisted.servicesCount,
            ingressesCount: persisted.ingressesCount,
            configMapsCount: persisted.configMapsCount,
            cronJobsCount: persisted.cronJobsCount ?? 0,
            nodesCount: persisted.nodesCount,
            clusterCPUPercent: persisted.clusterCPUPercent,
            clusterMemoryPercent: persisted.clusterMemoryPercent,
            events: persisted.events
        )
        overviewSnapshotCache[key] = entry
        pruneOverviewCache(reference: reference)
        return entry
    }

    func rememberRecentNamespace(_ namespace: String, for contextName: String) {
        let trimmed = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }

        var updated = recentNamespacesByContext[contextName] ?? []
        updated.removeAll { $0 == trimmed }
        updated.insert(trimmed, at: 0)
        if updated.count > maxRecentNamespacesPerContext {
            updated = Array(updated.prefix(maxRecentNamespacesPerContext))
        }
        recentNamespacesByContext[contextName] = updated
    }

    func rememberManualNamespace(_ namespace: String, for contextName: String) {
        let trimmed = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        let normalizedContext = contextName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty, !normalizedContext.isEmpty else { return }

        var manual = contextPreferences.loadManualNamespaces(for: normalizedContext)
        manual.removeAll { $0.caseInsensitiveCompare(trimmed) == .orderedSame }
        manual.append(trimmed)
        contextPreferences.saveManualNamespaces(manual, for: normalizedContext)
    }

    func reconcileManualNamespaces(
        for contextName: String,
        verifiedNamespaces: [String]
    ) {
        let manual = contextPreferences.loadManualNamespaces(for: contextName)
        guard !manual.isEmpty else { return }
        let verified = Set(verifiedNamespaces.map { $0.lowercased() })
        let retained = manual.filter { verified.contains($0.lowercased()) }
        guard retained != manual else { return }
        contextPreferences.saveManualNamespaces(retained, for: contextName)
    }

    func currentContextManualNamespaces() -> [String] {
        guard let contextName = state.selectedContext?.name else { return [] }
        return contextPreferences.loadManualNamespaces(for: contextName)
    }

    func rememberRecentContext(_ contextName: String) {
        let trimmed = contextName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }

        recentContextNames.removeAll { $0 == trimmed }
        recentContextNames.insert(trimmed, at: 0)
        if recentContextNames.count > maxRecentContexts {
            recentContextNames = Array(recentContextNames.prefix(maxRecentContexts))
        }
    }

    private var isRunningUnderTests: Bool {
        ProcessInfo.processInfo.environment["XCTestConfigurationFilePath"] != nil
            || ProcessInfo.processInfo.environment["SWIFT_TESTING_ENABLED"] != nil
            || NSClassFromString("XCTestCase") != nil
    }

    private func preferredOverviewPrefetchContexts(currentContextName: String) -> [KubeContext] {
        guard maxOverviewPrefetchContexts > 0 else { return [] }

        let recentRank = Dictionary(uniqueKeysWithValues: recentContextNames.enumerated().map { ($1, $0) })
        let favorites = state.favoriteContextNames

        let ranked = state.contexts
            .filter { $0.name != currentContextName }
            .sorted { lhs, rhs in
                let lhsFavorite = favorites.contains(lhs.name)
                let rhsFavorite = favorites.contains(rhs.name)
                if lhsFavorite != rhsFavorite {
                    return lhsFavorite && !rhsFavorite
                }

                let lhsRecent = recentRank[lhs.name] ?? Int.max
                let rhsRecent = recentRank[rhs.name] ?? Int.max
                if lhsRecent != rhsRecent {
                    return lhsRecent < rhsRecent
                }

                return lhs.name.localizedCaseInsensitiveCompare(rhs.name) == .orderedAscending
            }

        return Array(ranked.prefix(maxOverviewPrefetchContexts))
    }

    private func resolveContextPrefetchNamespace(
        context: KubeContext,
        sources: [KubeConfigSource],
        originContextName: String,
        generation: UUID
    ) async -> String {
        guard contextOverviewPrefetchIsCurrent(
            generation: generation,
            sources: sources,
            originContextName: originContextName
        ) else {
            return ""
        }
        let preferred = contextPreferences.loadPreferredNamespace(for: context.name) ?? ""
        let cachedNamespaces = store.namespaces(context: context)
        if !cachedNamespaces.isEmpty {
            return resolvedNamespace(
                contextName: context.name,
                preferred: preferred,
                availableNamespaces: cachedNamespaces,
                contextDefaultNamespace: nil
            )
        }

        if UserDefaults.standard.runePersistNamespaceListCache,
           let disk = namespaceListPersistence.load(
               contextName: context.name,
               scopeIdentity: namespacePersistenceScopeIdentity(for: sources)
           ),
           !disk.isEmpty {
            guard contextOverviewPrefetchIsCurrent(
                generation: generation,
                sources: sources,
                originContextName: originContextName
            ) else {
                return ""
            }
            store.cacheNamespaces(disk, context: context)
            return resolvedNamespace(
                contextName: context.name,
                preferred: preferred,
                availableNamespaces: disk,
                contextDefaultNamespace: nil
            )
        }

        async let namespaceResult: Result<[String], Error> = captureSnapshotRead {
            try await self.kubeClient.listNamespaces(from: sources, context: context)
        }
        async let contextNamespaceResult: Result<String?, Error> = captureSnapshotRead {
            try await self.kubeClient.contextNamespace(from: sources, context: context)
        }

        let resolvedContextNamespaceResult = await contextNamespaceResult
        let resolvedNamespaceResult = await namespaceResult
        guard contextOverviewPrefetchIsCurrent(
            generation: generation,
            sources: sources,
            originContextName: originContextName
        ) else {
            return ""
        }

        let contextDefaultNamespace: String?
        switch resolvedContextNamespaceResult {
        case let .success(value):
            contextDefaultNamespace = value
        case let .failure(error):
            diagnostics.trace(
                "prefetch.context",
                "context-namespace context=<redacted-context> error=\(error.runeSupportDescription)"
            )
            contextDefaultNamespace = nil
        }

        let mergedNamespaces: [String]
        switch resolvedNamespaceResult {
        case let .success(value):
            mergedNamespaces = NamespaceListOrdering.merge(previousOrder: [], apiNames: value)
            guard contextOverviewPrefetchIsCurrent(
                generation: generation,
                sources: sources,
                originContextName: originContextName
            ) else {
                return ""
            }
            store.cacheNamespaces(mergedNamespaces, context: context)
            if UserDefaults.standard.runePersistNamespaceListCache {
                namespaceListPersistence.save(
                    names: mergedNamespaces,
                    contextName: context.name,
                    scopeIdentity: namespacePersistenceScopeIdentity(for: sources)
                )
            }
        case let .failure(error):
            diagnostics.trace(
                "prefetch.context",
                "namespaces context=<redacted-context> error=\(error.runeSupportDescription)"
            )
            mergedNamespaces = []
        }

        return resolvedNamespace(
            contextName: context.name,
            preferred: preferred,
            availableNamespaces: mergedNamespaces,
            contextDefaultNamespace: contextDefaultNamespace
        )
    }

    func invalidateContextOverviewPrefetch() {
        contextOverviewPrefetchGeneration = UUID()
        contextOverviewPrefetchTask?.cancel()
        contextOverviewPrefetchTask = nil
    }

    private func contextOverviewPrefetchIsCurrent(
        generation: UUID,
        sources: [KubeConfigSource],
        originContextName: String
    ) -> Bool {
        !Task.isCancelled
            && contextOverviewPrefetchGeneration == generation
            && state.selectedContext?.name == originContextName
            && state.kubeConfigSources == sources
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources)
                == kubeConfigSourceFingerprint(for: sources)
    }

    /// Background warm-up for non-selected contexts so context switches can reuse overview cache immediately.
    func scheduleContextOverviewPrefetch(
        currentContext: KubeContext,
        allowUnderTests: Bool = false
    ) {
        guard UserDefaults.standard.runeBackgroundPrefetchOtherContexts else {
            invalidateContextOverviewPrefetch()
            return
        }
        invalidateContextOverviewPrefetch()
        guard allowUnderTests || !isRunningUnderTests else { return }

        let targets = preferredOverviewPrefetchContexts(currentContextName: currentContext.name)
        guard !targets.isEmpty else { return }

        let sources = state.kubeConfigSources
        guard !sources.isEmpty else { return }

        let generation = contextOverviewPrefetchGeneration
        contextOverviewPrefetchTask = Task(priority: .utility) { [weak self] in
            guard let self else { return }

            for (index, targetContext) in targets.enumerated() {
                guard self.contextOverviewPrefetchIsCurrent(
                    generation: generation,
                    sources: sources,
                    originContextName: currentContext.name
                ) else {
                    return
                }
                if index > 0 {
                    try? await Task.sleep(nanoseconds: self.contextOverviewPrefetchThrottleNanoseconds)
                }

                guard self.contextOverviewPrefetchIsCurrent(
                    generation: generation,
                    sources: sources,
                    originContextName: currentContext.name
                ) else {
                    return
                }

                let targetNamespace = await self.resolveContextPrefetchNamespace(
                    context: targetContext,
                    sources: sources,
                    originContextName: currentContext.name,
                    generation: generation
                )
                guard self.contextOverviewPrefetchIsCurrent(
                    generation: generation,
                    sources: sources,
                    originContextName: currentContext.name
                ) else {
                    return
                }
                let normalizedNamespace = targetNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
                guard !normalizedNamespace.isEmpty else { continue }

                let reference = Date()
                let cacheKey = Self.overviewCacheKey(
                    contextName: targetContext.name,
                    namespace: normalizedNamespace
                )
                if Self.isOverviewCacheFresh(
                    self.overviewSnapshotCache[cacheKey],
                    ttl: self.overviewSnapshotFreshnessTTL,
                    reference: reference
                ) {
                    continue
                }

                if let persisted = await self.overviewSnapshotPersistence.loadSnapshot(
                    contextName: targetContext.name,
                    namespace: normalizedNamespace,
                    maxAge: self.overviewSnapshotFreshnessTTL
                ) {
                    guard self.contextOverviewPrefetchIsCurrent(
                        generation: generation,
                        sources: sources,
                        originContextName: currentContext.name
                    ) else {
                        return
                    }
                    _ = self.cachePersistedOverviewSnapshot(persisted, reference: reference)
                    continue
                }

                do {
                    async let pods = self.kubeClient.listPodStatuses(
                        from: sources,
                        context: targetContext,
                        namespace: normalizedNamespace
                    )
                    async let deploymentsCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: targetContext,
                        namespace: normalizedNamespace,
                        resource: "deployments"
                    )
                    async let servicesCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: targetContext,
                        namespace: normalizedNamespace,
                        resource: "services"
                    )
                    async let ingressesCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: targetContext,
                        namespace: normalizedNamespace,
                        resource: "ingresses"
                    )
                    async let configMapsCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: targetContext,
                        namespace: normalizedNamespace,
                        resource: "configmaps"
                    )
                    async let cronJobsCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: targetContext,
                        namespace: normalizedNamespace,
                        resource: "cronjobs"
                    )
                    async let nodesCount = self.kubeClient.countClusterResources(
                        from: sources,
                        context: targetContext,
                        resource: "nodes"
                    )

                    let prefetchedPods = try await pods
                    let prefetchedDeploymentsCount = try await deploymentsCount
                    let prefetchedServicesCount = try await servicesCount
                    let prefetchedIngressesCount = try await ingressesCount
                    let prefetchedConfigMapsCount = try await configMapsCount
                    let prefetchedCronJobsCount = try await cronJobsCount
                    let prefetchedNodesCount = try await nodesCount

                    guard self.contextOverviewPrefetchIsCurrent(
                        generation: generation,
                        sources: sources,
                        originContextName: currentContext.name
                    ) else {
                        return
                    }

                    self.updateOverviewCache(
                        contextName: targetContext.name,
                        namespace: normalizedNamespace,
                        pods: prefetchedPods,
                        deploymentsCount: prefetchedDeploymentsCount,
                        servicesCount: prefetchedServicesCount,
                        ingressesCount: prefetchedIngressesCount,
                        configMapsCount: prefetchedConfigMapsCount,
                        cronJobsCount: prefetchedCronJobsCount,
                        nodesCount: prefetchedNodesCount,
                        clusterCPUPercent: nil,
                        clusterMemoryPercent: nil,
                        events: []
                    )
                    self.diagnostics.trace(
                        "prefetch.context",
                        "warmed context=<redacted-context> namespace=<redacted-namespace>"
                    )
                } catch {
                    self.diagnostics.trace(
                        "prefetch.context",
                        "context=<redacted-context> namespace=<redacted-namespace> error=\(error.runeSupportDescription)"
                    )
                }
            }
        }
    }

#if DEBUG
    /// Lets a test refresh again without waiting out the overview cooldown.
    func expireOverviewWarmthForTesting() {
        guard let context = state.selectedContext else { return }
        markOverviewCooldownBypass(contextName: context.name, namespace: state.selectedNamespace)
    }

    func scheduleContextOverviewPrefetchForTesting(currentContext: KubeContext) {
        scheduleContextOverviewPrefetch(currentContext: currentContext, allowUnderTests: true)
    }

    func cancelContextOverviewPrefetchForTesting() {
        invalidateContextOverviewPrefetch()
    }
#endif

    func handleCachesCleared() {
        diagnostics.log("cache clear requested from settings")
        invalidateClusterHealth()
        overviewPrefetchTask?.cancel()
        invalidateContextOverviewPrefetch()
        scheduledRefreshTask?.cancel()
        pendingCurrentViewRefreshID = nil
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()

        store.clearAll()
        state.clearSessionLogCache()
        overviewSnapshotCache.removeAll(keepingCapacity: false)
        // The disk copy is keyed by context name and namespace only, so it
        // must not outlive a cleared cache or a kubeconfig that now points
        // the same name at another cluster.
        Task { [overviewSnapshotPersistence] in
            await overviewSnapshotPersistence.removeAll()
        }
        bypassOverviewCooldownKeys.removeAll(keepingCapacity: false)
        namespaceMetadataRefreshedAt.removeAll(keepingCapacity: false)
        recentNamespacesByContext.removeAll(keepingCapacity: false)
        recentContextNames.removeAll(keepingCapacity: false)

        state.setNamespaces([])

        if let context = state.selectedContext {
            applyCachedSnapshot(context: context, namespace: state.selectedNamespace)
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: true, debounced: false)
        }
    }

    private func preferredOverviewPrefetchNamespaces(
        contextName: String,
        availableNamespaces: [String],
        currentNamespace: String
    ) -> [String] {
        var result: [String] = []

        if let recent = recentNamespacesByContext[contextName] {
            for namespace in recent where namespace != currentNamespace && availableNamespaces.contains(namespace) {
                if !result.contains(namespace) {
                    result.append(namespace)
                }
            }
        }

        if let firstUserNamespace = availableNamespaces.first(where: { namespace in
            let lowered = namespace.lowercased()
            return lowered != "default"
                && lowered != "kube-system"
                && lowered != "kube-public"
                && lowered != "kube-node-lease"
        }), firstUserNamespace != currentNamespace, !result.contains(firstUserNamespace) {
            result.append(firstUserNamespace)
        }

        if let defaultNamespace = availableNamespaces.first(where: { $0 == "default" }),
           defaultNamespace != currentNamespace,
           !result.contains(defaultNamespace) {
            result.append(defaultNamespace)
        }

        if result.count < maxOverviewPrefetchNamespaces {
            let sortedRest = availableNamespaces
                .filter { $0 != currentNamespace && !result.contains($0) }
                .sorted { $0.localizedCaseInsensitiveCompare($1) == .orderedAscending }
            for ns in sortedRest {
                guard result.count < maxOverviewPrefetchNamespaces else { break }
                if Self.isLikelySystemNamespace(ns) { continue }
                result.append(ns)
            }
        }

        if result.count < maxOverviewPrefetchNamespaces {
            let sortedSystem = availableNamespaces
                .filter { $0 != currentNamespace && !result.contains($0) }
                .sorted { $0.localizedCaseInsensitiveCompare($1) == .orderedAscending }
            for ns in sortedSystem {
                guard result.count < maxOverviewPrefetchNamespaces else { break }
                result.append(ns)
            }
        }

        return Array(result.prefix(maxOverviewPrefetchNamespaces))
    }

    private static func isLikelySystemNamespace(_ name: String) -> Bool {
        let l = name.lowercased()
        if l == "default" || l == "kube-public" || l == "kube-node-lease" { return true }
        return l.hasPrefix("kube-")
    }

    /// Background fetch of pod status + resource counts for namespaces in `preferredOverviewPrefetchNamespaces`; writes to `overviewSnapshotCache` and disk. Throttled; aborted when switching context or if tests run.
    func scheduleOverviewPrefetch(
        context: KubeContext,
        namespaces: [String],
        currentNamespace: String
    ) {
        if isRunningUnderTests {
            return
        }

        let targets = preferredOverviewPrefetchNamespaces(
            contextName: context.name,
            availableNamespaces: namespaces,
            currentNamespace: currentNamespace
        )
        let reference = Date()
        let targetsToPrefetch = targets.filter { namespace in
            let key = Self.overviewCacheKey(contextName: context.name, namespace: namespace)
            return !Self.isOverviewCacheFresh(
                overviewSnapshotCache[key],
                ttl: overviewSnapshotFreshnessTTL,
                reference: reference
            )
        }
        guard !targetsToPrefetch.isEmpty else { return }

        let sources = state.kubeConfigSources
        guard !sources.isEmpty else { return }
        let contextName = context.name
        let nodeCountFallback = store.nodes(context: context).count
        var eventFallbackByNamespace: [String: [EventSummary]] = [:]
        for namespace in targetsToPrefetch {
            eventFallbackByNamespace[namespace] = store.snapshot(context: context, namespace: namespace).events
        }

        overviewPrefetchTask?.cancel()
        overviewPrefetchTask = Task(priority: .utility) { [weak self] in
            guard let self else { return }
            for (index, namespace) in targetsToPrefetch.enumerated() {
                if Task.isCancelled { return }
                if index > 0 {
                    try? await Task.sleep(nanoseconds: self.overviewPrefetchThrottleNanoseconds)
                }

                let stillThisContext = await MainActor.run { [weak self] () -> Bool in
                    guard let self else { return false }
                    return self.state.selectedContext?.name == contextName
                }
                guard stillThisContext else { return }

                if let persisted = await self.overviewSnapshotPersistence.loadSnapshot(
                    contextName: contextName,
                    namespace: namespace,
                    maxAge: self.overviewSnapshotFreshnessTTL
                ) {
                    await MainActor.run { [weak self] in
                        _ = self?.cachePersistedOverviewSnapshot(persisted)
                    }
                }

                do {
                    async let pods = self.kubeClient.listPodStatuses(
                        from: sources,
                        context: context,
                        namespace: namespace
                    )
                    async let deploymentsCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        resource: "deployments"
                    )
                    async let servicesCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        resource: "services"
                    )
                    async let ingressesCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        resource: "ingresses"
                    )
                    async let configMapsCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        resource: "configmaps"
                    )
                    async let cronJobsCount = self.kubeClient.countNamespacedResources(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        resource: "cronjobs"
                    )

                    let prefetchedPods = try await pods
                    let prefetchedDeploymentsCount = try await deploymentsCount
                    let prefetchedServicesCount = try await servicesCount
                    let prefetchedIngressesCount = try await ingressesCount
                    let prefetchedConfigMapsCount = try await configMapsCount
                    let prefetchedCronJobsCount = try await cronJobsCount

                    await MainActor.run { [weak self] in
                        guard let self else { return }
                        guard self.state.selectedContext?.name == contextName else { return }
                        self.updateOverviewCache(
                            contextName: contextName,
                            namespace: namespace,
                            pods: prefetchedPods,
                            deploymentsCount: prefetchedDeploymentsCount,
                            servicesCount: prefetchedServicesCount,
                            ingressesCount: prefetchedIngressesCount,
                            configMapsCount: prefetchedConfigMapsCount,
                            cronJobsCount: prefetchedCronJobsCount,
                            nodesCount: nodeCountFallback,
                            clusterCPUPercent: nodeCountFallback > 0 ? self.state.overviewClusterCPUPercent : nil,
                            clusterMemoryPercent: nodeCountFallback > 0 ? self.state.overviewClusterMemoryPercent : nil,
                            events: eventFallbackByNamespace[namespace] ?? []
                        )
                    }
                } catch {
                    await MainActor.run { [weak self] in
                        self?.diagnostics.log(
                            "overview prefetch failed context=\(contextName) namespace=\(namespace): \(error.runeSupportDescription)"
                        )
                        self?.diagnostics.trace(
                            "prefetch.overview",
                            "context=<redacted-context> namespace=<redacted-namespace> error=\(error.runeSupportDescription)"
                        )
                    }
                }
            }
        }
    }
}
