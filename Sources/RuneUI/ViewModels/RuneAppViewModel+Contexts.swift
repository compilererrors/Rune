import CryptoKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func reloadContexts() async throws {
        try await reloadContexts(loadInitialSnapshotSynchronously: true)
    }

    func reloadContexts(
        loadInitialSnapshotSynchronously: Bool,
        showsLoadingIndicator: Bool = true,
        expectedClusterLoadGeneration: UUID? = nil,
        preferredContextName: String? = nil,
        preferredNamespace: String? = nil
    ) async throws {
        if let expectedClusterLoadGeneration,
           !isCurrentClusterLoad(expectedClusterLoadGeneration) {
            throw CancellationError()
        }
        discardKnownUnsafePendingLastAppStateRestore(
            for: state.kubeConfigSources
        )
        let requestScope = beginContextListRequest(kubeConfigSources: state.kubeConfigSources)
        let loadingOperation = LoadingOperation.contextList(requestScope.requestID)
        if showsLoadingIndicator {
            beginLoading(loadingOperation)
        }
        defer {
            if showsLoadingIndicator {
                endLoading(loadingOperation)
            }
        }

        diagnostics.log("reloadContexts start")
        let previousContextName = state.selectedContext?.name
        let previousNamespace = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        let contexts = try await kubeContextList(requestScope.kubeConfigSources)
        guard contextListRequestIsCurrent(requestScope) else {
            throw CancellationError()
        }
        if let expectedClusterLoadGeneration, !isCurrentClusterLoad(expectedClusterLoadGeneration) {
            throw CancellationError()
        }
        let preferredContext = preferredContextName.flatMap { preferredName in
            contexts.first { $0.name == preferredName }
        }
        let restoredNamespace = preferredContext.map { _ in
            preferredNamespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        } ?? ""
        let retainedContext = previousContextName.flatMap { previousName in
            contexts.first { $0.name == previousName }
        }
        let nextContext = preferredContext ?? retainedContext ?? contexts.first
        let isChangingContext = nextContext?.name != previousContextName
        if isChangingContext {
            // Clear the old namespace scope before `setContexts` can auto-select a replacement.
            state.setNamespaces([])
            state.selectedNamespace = ""
            state.selectedContext = nil
        }
        state.setContexts(contexts)
        if state.selectedContext != nextContext {
            state.selectedContext = nextContext
        }
        if isChangingContext {
            clearSpecializedResourceListsForContextChange()
            if let previousContextName {
                stopAndClearTerminalSessions(contextName: previousContextName)
            }
        }
        diagnostics.log("reloadContexts contexts=\(contexts.count)")

        if let selected = state.selectedContext {
            rememberRecentContext(selected.name)
            // Keep current in-memory namespace only when staying on the same context.
            // If selected context changed (startup/new context list), start empty and let
            // `loadResourceSnapshot` resolve from context default + live namespace list.
            let requestedNamespace: String
            if selected.name == previousContextName {
                requestedNamespace = previousNamespace
            } else {
                requestedNamespace = restoredNamespace
            }
            pendingNamespaceRevalidationContextName =
                selected.name == previousContextName || !restoredNamespace.isEmpty
                    ? nil
                    : selected.name
            if state.selectedNamespace != requestedNamespace {
                if selected.name == previousContextName {
                    stopAndClearTerminalSessions(
                        contextName: selected.name,
                        namespace: state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
                    )
                }
                state.selectedNamespace = requestedNamespace
            }

            // Same warm path as `setContext`: hydrate lists from `ResourceStore` / disk immediately, then fetch fresh cluster data.
            // Without this, startup only matched the awaited snapshot path and could feel “cache-only” compared to switching contexts.
            applyCachedSnapshot(context: selected, namespace: state.selectedNamespace)

            let requestID = beginSnapshotRequest(
                context: selected,
                namespace: requestedNamespace,
                source: "reloadContexts"
            )
            if loadInitialSnapshotSynchronously {
                let result = try await loadResourceSnapshot(
                    context: selected,
                    namespace: requestedNamespace,
                    requestID: requestID,
                    forceNamespaceMetadataRefresh: true
                )
                switch result {
                case let .applied(failedFamilies):
                    await completePendingLastAppStateRestoreOrHydrateInitialHelm(
                        failedFamilies: failedFamilies
                    )
                case .discarded:
                    preservePendingLastAppStateRestoreAfterFailure()
                }
            } else {
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    do {
                        let result = try await self.loadResourceSnapshot(
                            context: selected,
                            namespace: requestedNamespace,
                            requestID: requestID,
                            forceNamespaceMetadataRefresh: true
                        )
                        switch result {
                        case let .applied(failedFamilies):
                            await self.completePendingLastAppStateRestoreOrHydrateInitialHelm(
                                failedFamilies: failedFamilies
                            )
                        case .discarded:
                            self.preservePendingLastAppStateRestoreAfterFailure()
                        }
                    } catch {
                        self.preservePendingLastAppStateRestoreAfterFailure()
                        guard !Self.isBenignCancellationError(error) else { return }
                        self.diagnostics.log("bootstrap background snapshot failed: \(error.runeSupportDescription)")
                        self.state.setError(error)
                    }
                }
            }
            if navigationHistory.isEmpty {
                recordNavigationCheckpoint()
            }
        } else {
            state.setNamespaces([])
            preservePendingLastAppStateRestoreAfterFailure()
        }
    }

    func persistDiscoveredKubeConfigsInBackground(_ urls: [URL]) {
        guard !urls.isEmpty else { return }
        Task.detached(priority: .utility) { [bookmarkManager] in
            for url in urls {
                try? bookmarkManager.addKubeConfig(url: url)
            }
        }
    }

    public func refreshKubeConfigSourcesFromDiscovery() {
        Task { @MainActor [weak self] in
            guard let self else { return }
            do {
                _ = try await self.syncKubeConfigSourcesFromDiscovery(reason: "manual")
            } catch {
                guard !Self.isBenignCancellationError(error) else {
                    self.diagnostics.trace("kubeconfig", "manual sync superseded")
                    return
                }
                self.diagnostics.log("manual kubeconfig sync failed: \(error.runeSupportDescription)")
                self.state.setError(error)
            }
        }
    }

    /// `retryingFailedReload` is false for the check that runs every two
    /// seconds: files that could not be loaded are tried again when they
    /// change, not on every check.
    @discardableResult
    public func syncKubeConfigSourcesFromDiscovery(
        reason: String,
        retryingFailedReload: Bool = true
    ) async throws -> Bool {
        let discoveredURLs = kubeConfigDiscoverer.discoverCandidateFiles()
        let resolvedSources = try resolvedKubeConfigSources(fallbackURLs: discoveredURLs)
        let sources = retainingSessionImportedKubeConfigSources(in: resolvedSources)
        let fingerprint = kubeConfigSourceFingerprint(for: sources)
        let sourceSetChanged = state.kubeConfigSources != sources
        let contentChanged = latestKubeConfigSourceFingerprint.map { $0 != fingerprint } ?? sourceSetChanged
        if activeKubeConfigReloadFingerprint == fingerprint {
            return true
        }
        if !retryingFailedReload, !sourceSetChanged, failedKubeConfigReloadFingerprint == fingerprint {
            // The files are as they were when loading them failed. Trying
            // again changes nothing, and each try threw away the cached lists
            // and cancelled the refresh that was waiting.
            return false
        }
        guard sourceSetChanged || contentChanged else {
            if isKubeConfigScopeReloadPending {
                isKubeConfigScopeReloadPending = false
            }
            return false
        }

        // A cancelled client request may still finish in an underlying transport. Retire the
        // prefetch generation immediately so old-source results can never repopulate caches.
        invalidateContextOverviewPrefetch()

        guard !state.resourceYAMLHasUnsavedEdits else {
            if !isKubeConfigScopeReloadPending {
                isKubeConfigScopeReloadPending = true
            }
            diagnostics.log("kubeconfig sync deferred reason=\(reason) because YAML has unsaved edits")
            return true
        }

        if !isKubeConfigScopeReloadPending {
            isKubeConfigScopeReloadPending = true
        }
        retireClusterBoundTerminalStateIfNeeded(
            from: state.kubeConfigSources,
            to: sources
        )
        invalidateClusterCachesForKubeConfigScopeChange()
        if sourceSetChanged {
            state.setSources(sources)
            persistDiscoveredKubeConfigsInBackground(discoveredURLs)
        } else if contentChanged {
            kubernetesRequestMetricsSummary = .empty
            invalidateAuthDoctorRunForScopeChange()
        }

        diagnostics.log("kubeconfig sync detected change reason=\(reason), sources count=\(sources.count)")
        if sources.isEmpty {
            clearClusterDataForEmptyBootstrapIfNeeded()
            state.setContexts([])
            state.setNamespaces([])
            activeKubeConfigReloadFingerprint = nil
            latestKubeConfigSourceFingerprint = fingerprint
            if isKubeConfigScopeReloadPending {
                isKubeConfigScopeReloadPending = false
            }
            return true
        }

        activeKubeConfigReloadFingerprint = fingerprint
        do {
            try await reloadContexts(
                loadInitialSnapshotSynchronously: false,
                showsLoadingIndicator: false
            )
        } catch {
            if activeKubeConfigReloadFingerprint == fingerprint {
                activeKubeConfigReloadFingerprint = nil
            }
            if !Self.isBenignCancellationError(error) {
                failedKubeConfigReloadFingerprint = fingerprint
            }
            throw error
        }
        guard activeKubeConfigReloadFingerprint == fingerprint else {
            return true
        }
        activeKubeConfigReloadFingerprint = nil
        failedKubeConfigReloadFingerprint = nil
        latestKubeConfigSourceFingerprint = fingerprint
        if isKubeConfigScopeReloadPending {
            isKubeConfigScopeReloadPending = false
        }
        return true
    }

    private func invalidateClusterCachesForKubeConfigScopeChange() {
        scaleReplicaDraft = nil
        pendingYAMLVersionChange = nil
        overviewPrefetchTask?.cancel()
        overviewPrefetchTask = nil
        invalidateContextOverviewPrefetch()
        scheduledRefreshTask?.cancel()
        scheduledRefreshTask = nil
        pendingCurrentViewRefreshID = nil
        pendingForcedNamespaceRefresh = false
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()
        resourceDetailsTask = nil
        invalidateSnapshotRequest()
        invalidateHelmReleaseListRequest()
        invalidateOperatorResourceListRequest()
        invalidateReplicaSetListRequest()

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
        state.clearResourceListFreshness()
        state.clearResourceDetails()
        state.setHelmReleases([], selectFallback: false)
        state.setOperatorResources([], selectFallback: false)
        operatorResourcePage = 0

        guard let selectedContext = state.selectedContext else {
            state.setNamespaces([])
            return
        }
        stopAndClearTerminalSessions(contextName: selectedContext.name)
        // Publish a nil context boundary so observers never pair the reused context name with
        // namespace state from the previous kubeconfig source revision.
        state.selectedContext = nil
        state.setNamespaces([])
        state.selectedNamespace = ""
        state.selectedContext = selectedContext
        pendingNamespaceRevalidationContextName = selectedContext.name
        applyCachedSnapshot(context: selectedContext, namespace: "")
    }

    private func retainingSessionImportedKubeConfigSources(
        in resolvedSources: [KubeConfigSource]
    ) -> [KubeConfigSource] {
        guard !sessionImportedKubeConfigSourcePaths.isEmpty else { return resolvedSources }

        let fileManager = FileManager.default
        let resolvedByPath = Dictionary(uniqueKeysWithValues: resolvedSources.map {
            ($0.url.standardizedFileURL.path, $0)
        })
        let missingSessionSources = state.kubeConfigSources.filter { source in
            let path = source.url.standardizedFileURL.path
            return sessionImportedKubeConfigSourcePaths.contains(path)
                && resolvedByPath[path] == nil
                && fileManager.fileExists(atPath: path)
        }
        guard !missingSessionSources.isEmpty else { return resolvedSources }

        let retainedPaths = Set(missingSessionSources.map { $0.url.standardizedFileURL.path })
        var merged: [KubeConfigSource] = []
        var seen = Set<String>()
        merged.reserveCapacity(resolvedSources.count + missingSessionSources.count)

        // Preserve the import placement chosen by the user while allowing discovery to
        // drop ordinary sources that genuinely disappeared.
        for current in state.kubeConfigSources {
            let path = current.url.standardizedFileURL.path
            let source = resolvedByPath[path] ?? (retainedPaths.contains(path) ? current : nil)
            guard let source, seen.insert(path).inserted else { continue }
            merged.append(source)
        }
        for source in resolvedSources {
            let path = source.url.standardizedFileURL.path
            guard seen.insert(path).inserted else { continue }
            merged.append(source)
        }
        return merged
    }

    func startKubeConfigSourceSync() {
        kubeConfigSourceSyncTask?.cancel()
        kubeConfigSourceSyncTask = Task { @MainActor [weak self] in
            guard let self else { return }
            while !Task.isCancelled {
                do {
                    try await Task.sleep(nanoseconds: self.kubeConfigSourceSyncNanoseconds)
                } catch {
                    return
                }
                guard !Task.isCancelled else { return }
                guard self.state.selectedContext?.name != self.demoContextName else { continue }
                do {
                    _ = try await self.syncKubeConfigSourcesFromDiscovery(
                        reason: "watch",
                        retryingFailedReload: false
                    )
                } catch {
                    guard !Self.isBenignCancellationError(error) else { continue }
                    self.diagnostics.log("kubeconfig watch sync failed: \(error.runeSupportDescription)")
                    // Said once for a file as it is now: the same file is not
                    // loaded again until it changes.
                    self.state.setError(error)
                }
            }
        }
    }

    func kubeConfigSourceFingerprint(for sources: [KubeConfigSource]) -> KubeConfigSourceFingerprint {
        KubeConfigSourceFingerprint(sources: sources)
    }

    func lastAppStateSourceScopeIdentity(
        for sources: [KubeConfigSource],
        contextName: String?
    ) -> String? {
        guard !sources.isEmpty,
              let contextName = contextName?.trimmingCharacters(in: .whitespacesAndNewlines),
              !contextName.isEmpty
        else { return nil }
        let fingerprint = kubeConfigSourceFingerprint(for: sources)
        if let cached = lastAppStateSourceScopeIdentityCache,
           cached.fingerprint == fingerprint,
           cached.contextName == contextName {
            return cached.identity
        }

        guard let analysis = try? KubeConfigNativeAuthAnalyzer().analyze(sources: sources),
              let descriptor = analysis.contexts.first(where: { $0.contextName == contextName })
        else { return nil }

        let identity = Self.sourceIdentity(descriptor)
        lastAppStateSourceScopeIdentityCache = (fingerprint, contextName, identity)
        return identity
    }

    /// Match all saved destinations with one kubeconfig read, even across many contexts.
    func navigationSourceIdentities(for names: Set<String>) -> [String: String] {
        let sources = state.kubeConfigSources
        if names.count == 1, let name = names.first {
            guard let identity = lastAppStateSourceScopeIdentity(for: sources, contextName: name) else { return [:] }
            return [name: identity]
        }
        guard !names.isEmpty, let analysis = try? KubeConfigNativeAuthAnalyzer().analyze(sources: sources)
        else { return [:] }
        var result: [String: String] = [:]
        for descriptor in analysis.contexts where names.contains(descriptor.contextName) {
            result[descriptor.contextName] = Self.sourceIdentity(descriptor)
        }
        return result
    }

    private static func sourceIdentity(_ descriptor: KubernetesNativeAuthContextDescriptor) -> String {
        var hasher = SHA256()
        let stableClusterFields = [
            descriptor.contextName,
            descriptor.cluster.server,
            descriptor.cluster.certificateAuthorityData ?? "",
            descriptor.cluster.certificateAuthorityPath ?? "",
            descriptor.cluster.insecureSkipTLSVerify ? "insecure" : "verified",
            descriptor.cluster.tlsServerName ?? ""
        ]
        for field in stableClusterFields {
            hasher.update(data: Data(field.utf8))
            hasher.update(data: Data([0]))
        }
        return hasher.finalize()
            .map { String(format: "%02x", $0) }
            .joined()
    }

    func retireClusterBoundTerminalStateIfNeeded(
        from previousSources: [KubeConfigSource],
        to nextSources: [KubeConfigSource]
    ) {
        var retiredLiveSession = false
        let sessionContextNames = Set(state.terminalSessions.map(\.contextName))
        for contextName in sessionContextNames {
            let previousIdentity = lastAppStateSourceScopeIdentity(
                for: previousSources,
                contextName: contextName
            )
            let nextIdentity = lastAppStateSourceScopeIdentity(
                for: nextSources,
                contextName: contextName
            )
            guard previousIdentity != nextIdentity else { continue }
            stopAndClearTerminalSessions(contextName: contextName)
            retiredLiveSession = true
        }

        var clearedPersistedWorkspace = false
        if let snapshot = terminalWorkspaceStateStore.loadTerminalWorkspaceState() {
            let nextIdentity = lastAppStateSourceScopeIdentity(
                for: nextSources,
                contextName: snapshot.contextName
            )
            if snapshot.sourceScopeID == nil || snapshot.sourceScopeID != nextIdentity {
                terminalWorkspaceStateStore.clearTerminalWorkspaceState()
                clearedPersistedWorkspace = true
            }
        }

        if retiredLiveSession || clearedPersistedWorkspace {
            diagnostics.log("retired terminal workspace state after kubeconfig cluster identity changed")
        }
    }

    func namespacePersistenceScopeIdentity(for sources: [KubeConfigSource]) -> String {
        var hasher = SHA256()
        for (index, source) in sources.enumerated() {
            let url = source.url.standardizedFileURL
            hasher.update(data: Data("\(index)\u{0}\(url.path)\u{0}".utf8))
            if let contents = try? Data(contentsOf: url, options: .mappedIfSafe) {
                hasher.update(data: Data("contents\u{0}".utf8))
                hasher.update(data: contents)
            } else {
                let values = try? url.resourceValues(forKeys: [.contentModificationDateKey, .fileSizeKey])
                let fallback = [
                    "metadata",
                    String(values?.fileSize ?? -1),
                    String(values?.contentModificationDate?.timeIntervalSince1970 ?? -1)
                ].joined(separator: "\u{0}")
                hasher.update(data: Data(fallback.utf8))
            }
            hasher.update(data: Data([0xff]))
        }
        return hasher.finalize()
            .map { String(format: "%02x", $0) }
            .joined()
    }
}
