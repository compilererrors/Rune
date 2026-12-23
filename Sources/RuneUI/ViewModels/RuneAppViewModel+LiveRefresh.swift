import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    /// - Parameter debounced: When `false`, reload runs immediately (⌘R, panel refresh). When `true`, waits briefly to coalesce rapid triggers.
    public func refreshCurrentView(debounced: Bool = true) {
        if !debounced, state.selectedSection == .overview { refreshClusterHealth() }
        scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: false, debounced: debounced)
    }

    /// Watches what is on screen. `refreshingOnConnect` reads the list once
    /// the watch is connected, for a list that was shown from memory and may
    /// have changed while nothing watched it.
    func startLiveStatusUpdates(refreshingOnConnect: Bool = false) {
        stopLiveStatusUpdates()
        guard isLiveStatusUpdatesEnabled,
              let context = state.selectedContext,
              context.name != demoContextName,
              let kind = liveResourceWatchKind else {
            startLiveStatusPollingFallback()
            return
        }
        let scope = LiveResourceWatchScope(
            sources: state.kubeConfigSources,
            context: context,
            namespace: state.selectedNamespace,
            kind: kind,
            family: resourceListFamily(for: kind)
        )
        liveStatusUpdatesGeneration &+= 1
        let generation = liveStatusUpdatesGeneration
        liveStatusUpdatesTask = Task { @MainActor [weak self] in
            guard let self else { return }
            await self.runLiveResourceWatch(scope, refreshingOnConnect: refreshingOnConnect)
            // A watch ends by itself when what it watched is no longer on
            // screen. The finished task used to stay in place and pass for a
            // running watch, so nothing watched what is on screen now.
            guard !Task.isCancelled, self.liveStatusUpdatesGeneration == generation else { return }
            self.liveStatusUpdatesTask = nil
            self.startLiveStatusUpdates(refreshingOnConnect: true)
        }
    }

    func stopLiveStatusUpdates() {
        liveStatusUpdatesTask?.cancel()
        liveStatusUpdatesTask = nil
        liveWatchRefreshInFlight = false
        liveWatchRefreshQueued = false
    }

    private var liveResourceWatchKind: KubeResourceKind? {
        switch state.selectedSection {
        case .overview, .terminal:
            return .pod
        case .events:
            return .event
        case .helm:
            return nil
        case .workloads, .networking, .config, .storage, .rbac:
            return state.selectedWorkloadKind
        }
    }

    private func runLiveResourceWatch(_ scope: LiveResourceWatchScope, refreshingOnConnect: Bool) async {
        var reconnectAttempt = 0
        var resourceVersion: String?
        var needsSnapshot = refreshingOnConnect
        while !Task.isCancelled, liveResourceWatchScopeIsCurrent(scope) {
            do {
                let events = try await kubeClient.watchResourceChanges(
                    from: scope.sources,
                    context: scope.context,
                    namespace: scope.namespace,
                    kind: scope.kind,
                    resourceVersion: resourceVersion,
                    includeConnectionEvent: needsSnapshot
                )
                for try await event in events {
                    guard !Task.isCancelled, liveResourceWatchScopeIsCurrent(scope) else { return }
                    if event.type == .connected {
                        // Start collecting changes before listing so an empty
                        // collection and changes during the list are both covered.
                        scheduleRefreshCurrentView(
                            forceNamespaceMetadataRefresh: false,
                            debounced: false,
                            preservingLiveWatch: true
                        )
                        await scheduledRefreshTask?.value
                        guard !Task.isCancelled, liveResourceWatchScopeIsCurrent(scope) else { return }
                        guard state.freshness(for: scope.family).status == .live else { break }
                        needsSnapshot = false
                        continue
                    }
                    resourceVersion = event.resourceVersion ?? resourceVersion
                    if event.type == .bookmark {
                        reconnectAttempt = 0
                        state.markResourceListsLive(
                            [scope.family],
                            updatedAt: state.freshness(for: scope.family).updatedAt ?? Date(),
                            message: RuneLanguage.current.text(.freshnessLiveWatchConnected)
                        )
                        continue
                    }
                    reconnectAttempt = 0
                    if liveWatchRefreshInFlight {
                        liveWatchRefreshQueued = true
                        continue
                    }
                    liveWatchRefreshInFlight = true
                    await RuneLiveScrollActivity.shared.waitUntilIdle()
                    guard !Task.isCancelled, liveResourceWatchScopeIsCurrent(scope) else { return }
                    scheduleRefreshCurrentView(
                        forceNamespaceMetadataRefresh: false,
                        debounced: true,
                        preservingLiveWatch: true
                    )
                    if scope.kind == .pod || scope.kind == .deployment || scope.kind == .service {
                        reloadLogsAfterResourceChange()
                    }
                }
            } catch {
                guard !Task.isCancelled, liveResourceWatchScopeIsCurrent(scope) else { return }
                if error is KubernetesResourceWatchError {
                    resourceVersion = nil
                }
                state.markResourceListsReconnecting(
                    [scope.family],
                    message: RuneLanguage.current.text(.freshnessLiveWatchReconnecting)
                )
            }
            guard !Task.isCancelled, liveResourceWatchScopeIsCurrent(scope) else { return }
            if resourceVersion == nil { needsSnapshot = true }
            reconnectAttempt += 1
            do {
                try await Task.sleep(nanoseconds: liveWatchReconnectDelayNanoseconds(attempt: reconnectAttempt))
            } catch {
                return
            }
            if reconnectAttempt > Self.liveWatchQuickReconnectAttempts {
                refreshWhileLiveWatchIsDown(scope)
            }
        }
    }

    /// A few quick attempts, then the polling pace: a watch that stays down
    /// (no watch permission, a proxy that cuts streams) must not be retried
    /// every few seconds for as long as the view is open.
    private static let liveWatchQuickReconnectAttempts = 5

    private func liveWatchReconnectDelayNanoseconds(attempt: Int) -> UInt64 {
        attempt > Self.liveWatchQuickReconnectAttempts
            ? liveStatusUpdateNanoseconds
            : UInt64(max(1, attempt)) * 500_000_000
    }

    /// Keeps the list current by polling while the watch cannot. Not after a
    /// refresh that failed: the cluster is then out of reach, and the watch,
    /// once it connects again, brings the current state by itself.
    private func refreshWhileLiveWatchIsDown(_ scope: LiveResourceWatchScope) {
        guard !Task.isCancelled,
              liveResourceWatchScopeIsCurrent(scope),
              !liveWatchRefreshInFlight,
              !state.isLoading,
              state.snapshotFreshness.status != .failed else { return }
        liveWatchRefreshInFlight = true
        scheduleRefreshCurrentView(
            forceNamespaceMetadataRefresh: false,
            debounced: false,
            preservingLiveWatch: true
        )
    }

    private func liveResourceWatchScopeIsCurrent(_ scope: LiveResourceWatchScope) -> Bool {
        isLiveStatusUpdatesEnabled
            && state.selectedContext == scope.context
            && state.selectedNamespace == scope.namespace
            && state.kubeConfigSources == scope.sources
            && KubeConfigSourceFingerprint(sources: state.kubeConfigSources) == scope.sourceFingerprint
            && liveResourceWatchKind == scope.kind
    }

    private func startLiveStatusPollingFallback() {
        guard isLiveStatusUpdatesEnabled else { return }
        liveStatusUpdatesTask = Task { @MainActor [weak self] in
            guard let self else { return }
            while !Task.isCancelled {
                do {
                    try await Task.sleep(nanoseconds: self.liveStatusUpdateNanoseconds)
                } catch {
                    return
                }
                guard !Task.isCancelled,
                      self.isLiveStatusUpdatesEnabled,
                      self.state.selectedContext != nil,
                      !self.state.isLoading,
                      !self.state.isLoadingResourceDetails else { continue }
                self.scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: false, debounced: false)
            }
        }
    }

    /// Refetches only the right-hand inspector (YAML, describe, logs, etc.) for the current selection — **not** the center list or overview tiles.
    /// List data comes from ``refreshCurrentView`` / ``loadResourceSnapshot`` (driven by ``SnapshotLoadPlan`` per section, e.g. workloads → pods loads only pod list).
    public func refreshResourceInspectorOnly() {
        guard state.selectedContext != nil else { return }
        guard shouldLoadResourceDetailsForCurrentSection,
              hasCurrentResourceSelectionForDetails else { return }
        loadResourceDetailsForCurrentSelection(preservingVisibleDocuments: true)
    }

    /// Refetches the selected Helm release payload or read-only operator document
    /// without routing through the generic resource loader, which excludes Helm.
    public func refreshSelectedHelmInspector() {
        guard state.selectedSection == .helm else { return }
        if state.selectedOperatorResource != nil {
            loadOperatorResourceDetailsForCurrentSelection(preservingVisibleDocuments: true)
        } else if state.selectedHelmRelease != nil {
            loadHelmDetailsForCurrentSelection()
        }
    }

    func snapshotLoadPlan(
        section: RuneSection,
        kind: KubeResourceKind,
        simpleMode: Bool
    ) -> SnapshotLoadPlan {
        var plan = SnapshotLoadPlan.forSelection(section: section, kind: kind, simpleMode: simpleMode)
        if let pendingOpenEventSource {
            plan.includeEventSource(kind: pendingOpenEventSource.event.involvedKind)
        }
        return plan
    }

    func scheduleRefreshCurrentView(
        forceNamespaceMetadataRefresh: Bool,
        debounced: Bool,
        preservingLiveWatch: Bool = false
    ) {
        guard let context = state.selectedContext else { return }
        if isLiveStatusUpdatesEnabled, !preservingLiveWatch {
            liveStatusUpdatesTask?.cancel()
            liveStatusUpdatesTask = nil
            liveWatchRefreshInFlight = false
            liveWatchRefreshQueued = false
        }
        invalidateSnapshotRequest(preservingPodMetrics: preservingLiveWatch)
        invalidateSpecializedListRequestsReplacedByScheduledSnapshot()
        if context.name != demoContextName {
            applyCachedSnapshot(context: context, namespace: state.selectedNamespace)
        }
        pendingForcedNamespaceRefresh = pendingForcedNamespaceRefresh || forceNamespaceMetadataRefresh

        scheduledRefreshTask?.cancel()
        let delay = debounced ? refreshDebounceNanoseconds : 0
        let refreshID = UUID()
        pendingCurrentViewRefreshID = refreshID

        scheduledRefreshTask = Task { [weak self] in
            guard let self else { return }
            defer {
                if self.pendingCurrentViewRefreshID == refreshID {
                    self.pendingCurrentViewRefreshID = nil
                }
            }
            if delay > 0 {
                try? await Task.sleep(nanoseconds: delay)
            }
            guard !Task.isCancelled else { return }
            let forceNamespaceMetadataRefresh = self.pendingForcedNamespaceRefresh
            self.pendingForcedNamespaceRefresh = false
            await self.performRefreshCurrentView(forceNamespaceMetadataRefresh: forceNamespaceMetadataRefresh)
        }
    }

    private func invalidateSpecializedListRequestsReplacedByScheduledSnapshot() {
        let simpleMode = UserDefaults.standard.runeSimpleMode
        let plan = snapshotLoadPlan(
            section: state.selectedSection,
            kind: state.selectedWorkloadKind,
            simpleMode: simpleMode
        )
        if plan.replicaSets {
            invalidateReplicaSetListRequest()
        }
        guard state.selectedSection == .helm else { return }
        if simpleMode {
            switch helmBrowserResourceFamily {
            case .operatorResources:
                invalidateOperatorResourceListRequest()
            default:
                invalidateHelmReleaseListRequest()
            }
        } else {
            invalidateHelmReleaseListRequest()
            invalidateOperatorResourceListRequest()
        }
    }

    func clearSpecializedResourceListsForContextChange() {
        clearHelmReleaseList()
        resourceDetailsTask?.cancel()
        resourceDetailsTask = nil
        latestResourceDetailsRequestID = UUID()
        state.setOperatorResources([], selectFallback: false)
        operatorResourcePage = 0
    }

    func clearSpecializedResourceListsForNamespaceChange() {
        resourceDetailsTask?.cancel()
        resourceDetailsTask = nil
        latestResourceDetailsRequestID = UUID()
        state.setOperatorResources([], selectFallback: false)
        operatorResourcePage = 0

        guard !state.isHelmAllNamespaces else { return }
        clearHelmReleaseList()
    }

    func clearHelmReleaseList() {
        helmSelectionTask?.cancel()
        helmSelectionTask = nil
        helmDetailsOwnerKey = nil
        latestHelmDetailsRequestID = UUID()
        state.setHelmReleases([], selectFallback: false)
    }

    private func performRefreshCurrentView(forceNamespaceMetadataRefresh: Bool) async {
        guard let context = state.selectedContext else { return }
        let namespace = state.selectedNamespace
        let simpleMode = UserDefaults.standard.runeSimpleMode
        var cancellationFamilies = snapshotLoadPlan(
            section: state.selectedSection,
            kind: state.selectedWorkloadKind,
            simpleMode: simpleMode
        )
            .resourceListFamilies
        if state.selectedSection == .helm {
            if simpleMode {
                cancellationFamilies.insert(helmBrowserResourceFamily)
            } else {
                cancellationFamilies.formUnion([.helmReleases, .operatorResources])
            }
        }
        if context.name == demoContextName {
            applyDemoClusterSnapshot()
            applyDemoResourceDetailsForCurrentSelection()
            return
        }

        var refreshRequestID: UUID?
        var snapshotApplied = false
        var appliedSnapshotNamespace: String?
        do {
            diagnostics.trace(
                "refresh",
                "performRefreshCurrentView begin context=<redacted-context> namespace=<redacted-namespace> forceNamespaceMeta=\(forceNamespaceMetadataRefresh)"
            )
            diagnostics.log("refreshCurrentView context=\(context.name) namespace=\(namespace)")
            let requestID = beginSnapshotRequest(
                context: context,
                namespace: namespace,
                source: "refreshCurrentView"
            )
            refreshRequestID = requestID
            let snapshotResult = try await loadResourceSnapshot(
                context: context,
                namespace: namespace,
                requestID: requestID,
                forceNamespaceMetadataRefresh: forceNamespaceMetadataRefresh
            )
            guard case let .applied(failedFamilies) = snapshotResult else {
                if latestSnapshotRequestID == requestID {
                    state.markResourceListsReconnecting(
                        cancellationFamilies,
                        message: RuneLanguage.current.text(.freshnessClusterConfigurationChanged)
                    )
                    state.setSnapshotFreshness(
                        RuneSnapshotFreshness(
                            status: .reconnecting,
                            updatedAt: state.snapshotFreshness.updatedAt,
                            message: RuneLanguage.current.text(.freshnessClusterConfigurationChanged)
                        )
                    )
                }
                diagnostics.trace("refresh", "performRefreshCurrentView discarded stale snapshot")
                return
            }
            snapshotApplied = true
            appliedSnapshotNamespace = state.selectedNamespace
            if state.selectedSection == .helm {
                var hydratedHelmFamilies: Set<RuneResourceListFamily> = []
                if simpleMode {
                    let requestedFamily = helmBrowserResourceFamily
                    if try await loadSelectedHelmBrowserResource(
                        family: requestedFamily,
                        context: context,
                        namespace: state.selectedNamespace
                    ) {
                        hydratedHelmFamilies.insert(requestedFamily)
                    }
                } else {
                    do {
                        try await loadHelmReleases(
                            context: context,
                            namespace: state.selectedNamespace
                        )
                        hydratedHelmFamilies.insert(.helmReleases)
                    } catch {
                        if Self.isBenignCancellationError(error) {
                            throw error
                        }
                        // These resource families are independent. Continue so a
                        // release-list failure cannot starve an operator restore.
                    }
                    if await loadOperatorResources(
                        context: context,
                        namespace: state.selectedNamespace
                    ) {
                        hydratedHelmFamilies.insert(.operatorResources)
                    }
                }
                await completePendingLastAppStateRestoreAfterSnapshot(
                    failedFamilies: failedFamilies,
                    hydratedHelmFamilies: hydratedHelmFamilies
                )
            } else {
                await completePendingLastAppStateRestoreAfterSnapshot(
                    failedFamilies: failedFamilies
                )
            }
            guard snapshotRequestIsCurrent(
                requestID,
                context: context,
                expectedNamespace: appliedSnapshotNamespace
            ) else {
                diagnostics.trace("refresh", "performRefreshCurrentView ignored stale follow-up completion")
                return
            }
            finishAppliedSnapshotRefresh(context: context)
            diagnostics.trace("refresh", "performRefreshCurrentView done context=<redacted-context>")
        } catch {
            guard let refreshRequestID,
                  snapshotRequestIsCurrent(
                    refreshRequestID,
                    context: context,
                    expectedNamespace: snapshotApplied ? appliedSnapshotNamespace : nil
                  )
            else {
                diagnostics.trace("refresh", "performRefreshCurrentView ignored stale completion")
                return
            }
            if Self.isBenignCancellationError(error) {
                guard !snapshotApplied else {
                    finishAppliedSnapshotRefresh(context: context)
                    diagnostics.trace("refresh", "performRefreshCurrentView specialized follow-up cancelled")
                    return
                }
                markOverviewCooldownBypass(contextName: context.name, namespace: namespace)
                state.markResourceListsReconnecting(
                    cancellationFamilies,
                    message: RuneLanguage.current.text(.freshnessRefreshCancelled)
                )
                state.setSnapshotFreshness(
                    RuneSnapshotFreshness(
                        status: .reconnecting,
                        updatedAt: state.snapshotFreshness.updatedAt,
                        message: RuneLanguage.current.text(.freshnessRefreshCancelled)
                    )
                )
                diagnostics.trace("refresh", "performRefreshCurrentView cancelled")
                return
            }
            diagnostics.trace("refresh", "performRefreshCurrentView error=\(error.runeSupportDescription)")
            diagnostics.log("refreshCurrentView failed: \(error.runeSupportDescription)")
            state.setSnapshotFreshness(
                RuneSnapshotFreshness(
                    status: .failed,
                    updatedAt: state.snapshotFreshness.updatedAt,
                    message: error.runeDisplayDescription
                )
            )
            state.setError(error)
            resumeLiveStatusUpdatesAfterRefresh()
        }
    }

    private func finishAppliedSnapshotRefresh(context: KubeContext) {
        let currentFreshness = state.snapshotFreshness
        if currentFreshness.status != .live {
            state.setSnapshotFreshness(
                RuneSnapshotFreshness(
                    status: currentFreshness.status == .stale ? .stale : .live,
                    updatedAt: Date(),
                    message: currentFreshness.status == .stale
                        ? currentFreshness.message
                        : RuneLanguage.current.text(
                            .freshnessLiveFor,
                            ["context": context.name, "namespace": state.selectedNamespace]
                        )
                )
            )
        }
        resumeLiveStatusUpdatesAfterRefresh()
    }

    private func resumeLiveStatusUpdatesAfterRefresh() {
        guard isLiveStatusUpdatesEnabled else { return }
        if liveWatchRefreshInFlight {
            if liveWatchRefreshQueued {
                liveWatchRefreshQueued = false
                scheduleRefreshCurrentView(
                    forceNamespaceMetadataRefresh: false,
                    debounced: true,
                    preservingLiveWatch: true
                )
                return
            }
            liveWatchRefreshInFlight = false
        }
        if liveStatusUpdatesTask == nil {
            startLiveStatusUpdates()
        }
    }
}
