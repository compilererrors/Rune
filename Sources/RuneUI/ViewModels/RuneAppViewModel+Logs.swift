import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func reloadLogsForSelection() {
        startLogsReloadForSelection()
    }

    /// Opening a pod's Logs tab joins the fetch that selecting the pod
    /// already started, instead of cancelling it and asking again.
    public func showLogsForSelection() {
        if state.selectedWorkloadKind == .pod, logsReloadTask != nil,
           displayedLogScope?.resource == currentResourceDetailScope() {
            return
        }
        startLogsReloadForSelection()
    }

    func loadLogsForResourceSelection() {
        if logsReloadTask != nil, displayedLogScope?.resource == currentResourceDetailScope() {
            return
        }
        startLogsReloadForSelection(scopingToSelectedPods: false)
    }

    public func toggleLogStreamPause() {
        guard isLogTailModeEnabled else { return }
        isLogStreamPaused.toggle()
    }

    func scheduleLogsReloadForSelection() {
        tailLogsReloadTask?.cancel()
        tailLogsReloadTask = nil
        let requestID = UUID()
        latestLogsReloadRequestID = requestID
        scheduledLogsReloadTask?.cancel()
        logsReloadTask?.cancel()
        logsReloadTask = nil

        let debounce = logsReloadDebounceNanoseconds
        scheduledLogsReloadTask = Task { [weak self] in
            do {
                try await Task.sleep(nanoseconds: debounce)
            } catch {
                return
            }
            guard !Task.isCancelled else { return }
            self?.startLogsReloadForSelection(requestID: requestID)
        }
    }

    private func startLogsReloadForSelection(
        requestID requestedRequestID: UUID? = nil,
        scopingToSelectedPods: Bool = true
    ) {
        tailLogsReloadTask?.cancel()
        tailLogsReloadTask = nil
        logsReloadTask?.cancel()
        logsReloadTask = nil
        scheduledLogsReloadTask?.cancel()
        scheduledLogsReloadTask = nil
        let requestID = requestedRequestID ?? UUID()
        latestLogsReloadRequestID = requestID

        let kind = state.selectedWorkloadKind
        guard let context = state.selectedContext,
              let resource = currentResourceDetailScope(),
              resource.namespace == state.selectedNamespace,
              kind == .pod || kind == .service || kind == .deployment else {
            if state.isLoadingLogs { state.isLoadingLogs = false }
            return
        }

        if context.name == demoContextName {
            applyDemoLogsForCurrentSelection(contextName: context.name, namespace: state.selectedNamespace)
            return
        }

        let sources = state.kubeConfigSources
        let fingerprint = kubeConfigSourceFingerprint(for: sources)
        let namespace = state.selectedNamespace
        let filter = selectedLogPreset.filter
        let previous = includePreviousLogs
        let container = selectedLogContainerName
        let pod = state.selectedPod
        let service = state.selectedService
        let deployment = state.selectedDeployment
        let showTimestamps = UserDefaults.standard.runeLogsShowTimestamps
        let visibleScope = displayedLogScope
        if let visibleScope, visibleScope.sources != fingerprint {
            state.clearSessionLogCache()
        }
        let isSameResource = visibleScope?.resource == resource && visibleScope?.sources == fingerprint
        displayedLogScope = (resource, fingerprint)
        if !isSameResource {
            failedLogTailReadsInARow = 0
        }

        switch kind {
        case .pod:
            if !isSameResource || state.podLogs.isEmpty {
                if !state.unifiedServiceLogs.isEmpty { state.clearUnifiedServiceLogs() }
                state.showCachedPodLogs(contextName: context.name, namespace: namespace, podName: resource.name)
            }
        case .service, .deployment:
            if !isSameResource || state.unifiedServiceLogs.isEmpty {
                if !state.podLogs.isEmpty { state.setPodLogs("") }
                state.showCachedUnifiedLogs(contextName: context.name, namespace: namespace, kind: kind, resourceName: resource.name)
            }
        default:
            return
        }
        // An error from the last read of this log stays until a read works.
        // Clearing it here made it blink with every poll of a followed log.
        if !isSameResource {
            state.setLastLogFetchError(nil)
        }
        if !state.isLoadingLogs { state.isLoadingLogs = true }

        logsReloadTask = Task { [weak self] in
            guard let self else { return }
            defer {
                if self.isCurrentLogsReloadRequest(requestID) {
                    self.state.isLoadingLogs = false
                    self.logsReloadTask = nil
                }
            }
            @MainActor func responseIsCurrent() -> Bool {
                !Task.isCancelled
                    && self.isCurrentLogsReloadRequest(requestID)
                    && self.state.selectedNamespace == namespace
                    && self.currentResourceDetailScope() == resource
                    && self.state.kubeConfigSources == sources
                    && self.kubeConfigSourceFingerprint(for: sources) == fingerprint
            }
            do {
                switch kind {
                case .pod:
                    guard let pod else { return }
                    let logs: String
                    if let container {
                        logs = try await self.kubeClient.podLogs(
                            from: sources,
                            context: context,
                            namespace: namespace,
                            podName: pod.name,
                            container: container,
                            filter: filter,
                            previous: previous,
                            showTimestamps: showTimestamps
                        )
                    } else {
                        logs = try await self.kubeClient.podLogs(
                            from: sources,
                            context: context,
                            namespace: namespace,
                            podName: pod.name,
                            containers: pod.logContainerNames,
                            filter: filter,
                            previous: previous,
                            showTimestamps: showTimestamps
                        )
                    }
                    guard responseIsCurrent() else { return }
                    self.commitPodLogFetch(
                        logs,
                        contextName: context.name,
                        namespace: namespace,
                        podName: pod.name
                    )
                    self.failedLogTailReadsInARow = 0
                    self.scheduleNextTailLogsReload()
                case .service:
                    guard let service else { return }
                    let unified = try await self.kubeClient.unifiedLogsForService(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        service: service,
                        filter: filter,
                        previous: previous,
                        showTimestamps: showTimestamps
                    )
                    guard responseIsCurrent() else { return }
                    let scoped = scopingToSelectedPods ? self.scopedUnifiedLogResult(
                        mergedText: unified.mergedText,
                        podNames: unified.podNames
                    ) : (mergedText: unified.mergedText, podNames: unified.podNames)
                    self.commitUnifiedLogFetch(
                        scoped.mergedText,
                        pods: scoped.podNames,
                        contextName: context.name,
                        namespace: namespace,
                        kind: .service,
                        resourceName: service.name
                    )
                    self.failedLogTailReadsInARow = 0
                    self.scheduleNextTailLogsReload()
                case .deployment:
                    guard let deployment else { return }
                    let unified = try await self.kubeClient.unifiedLogsForDeployment(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        deployment: deployment,
                        filter: filter,
                        previous: previous,
                        showTimestamps: showTimestamps
                    )
                    guard responseIsCurrent() else { return }
                    let scoped = scopingToSelectedPods ? self.scopedUnifiedLogResult(
                        mergedText: unified.mergedText,
                        podNames: unified.podNames
                    ) : (mergedText: unified.mergedText, podNames: unified.podNames)
                    self.commitUnifiedLogFetch(
                        scoped.mergedText,
                        pods: scoped.podNames,
                        contextName: context.name,
                        namespace: namespace,
                        kind: .deployment,
                        resourceName: deployment.name
                    )
                    self.failedLogTailReadsInARow = 0
                    self.scheduleNextTailLogsReload()
                case .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                    return
                }
            } catch {
                if error is CancellationError {
                    return
                }
                guard responseIsCurrent() else { return }
                if Self.isLikelyLogFetchFailure(error) {
                    self.state.setLastLogFetchError(Self.logFetchFailureMessage(for: error))
                } else {
                    self.state.setLastLogFetchError(error.localizedDescription)
                }
                // A followed log goes on being followed. One failed read used
                // to end it while the button still said it was following.
                self.failedLogTailReadsInARow += 1
                self.scheduleNextTailLogsReload()
            }
        }
    }

    func cancelPendingLogReload() {
        scheduledLogsReloadTask?.cancel()
        scheduledLogsReloadTask = nil
        logsReloadTask?.cancel()
        logsReloadTask = nil
        tailLogsReloadTask?.cancel()
        tailLogsReloadTask = nil
        latestLogsReloadRequestID = UUID()
        if state.isLoadingLogs { state.isLoadingLogs = false }
    }

    /// Polling reads return the complete snapshot for the selected Kubernetes log filter.
    /// Replacing prevents identical and overlapping snapshots from multiplying every three seconds.
    func commitPodLogFetch(_ logs: String, contextName: String, namespace: String, podName: String) {
        state.replacePodLogRead(logs, contextName: contextName, namespace: namespace, podName: podName)
    }

    func commitUnifiedLogFetch(
        _ mergedText: String,
        pods: [String],
        contextName: String,
        namespace: String,
        kind: KubeResourceKind,
        resourceName: String
    ) {
        state.replaceUnifiedServiceLogRead(
            mergedText,
            pods: pods,
            contextName: contextName,
            namespace: namespace,
            kind: kind,
            resourceName: resourceName
        )
    }

    func scheduleNextTailLogsReload() {
        guard isLogTailModeEnabled, !isLogStreamPaused else { return }
        tailLogsReloadTask?.cancel()
        // Reads that keep failing are spaced out: 3, 6, 12, then 24 seconds.
        let wait = tailLogsReloadNanoseconds << UInt64(min(failedLogTailReadsInARow, 3))
        tailLogsReloadTask = Task { [weak self] in
            guard let self else { return }
            do {
                try await Task.sleep(nanoseconds: wait)
            } catch {
                return
            }
            guard !Task.isCancelled else { return }
            self.startLogsReloadForSelection()
        }
    }

    private func isCurrentLogsReloadRequest(_ requestID: UUID) -> Bool {
        latestLogsReloadRequestID == requestID
    }
}
