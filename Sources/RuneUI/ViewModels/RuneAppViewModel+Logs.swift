import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    /// The inspector will join this read when it switches to Logs.
    func openPreviousLogs(podID: String, container: String) -> Bool {
        guard state.selectedWorkloadKind == .pod, let pod = state.selectedPod, pod.id == podID,
              pod.logContainerNames.contains(container) else { return false }
        if selectedLogContainer != container { selectedLogContainer = container }
        if !includePreviousLogs { includePreviousLogs = true }
        startLogsReloadForSelection()
        return true
    }

    public func reloadLogsForSelection() {
        startLogsReloadForSelection()
    }

    /// Opening a pod's Logs tab joins the fetch that selecting the pod
    /// already started, instead of cancelling it and asking again, and
    /// leaves a followed pod log open.
    public func showLogsForSelection() {
        if state.selectedWorkloadKind == .pod, logsReloadTask != nil,
           displayedLogScope?.resource == currentResourceDetailScope() {
            return
        }
        if isFollowingSelectedPodLog() { return }
        startLogsReloadForSelection()
    }

    func loadLogsForResourceSelection() {
        if logsReloadTask != nil, displayedLogScope?.resource == currentResourceDetailScope() {
            return
        }
        if isFollowingSelectedPodLog() { return }
        startLogsReloadForSelection(scopingToSelectedPods: false)
    }

    /// After the resource changed on the server. A pod log that is followed
    /// is already up to date, and reading it again would cut it back to its
    /// window.
    func reloadLogsAfterResourceChange() {
        if isFollowingSelectedPodLog() { return }
        reloadLogsForSelection()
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
        followedPodLog = nil
        discardPendingPodLogLines()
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
        // An empty string represents the previous instances of all containers.
        let previousContainer = kind == .pod && previous ? (container ?? "") : nil
        let isSameResource = visibleScope?.resource == resource && visibleScope?.sources == fingerprint
            && visibleScope?.previousContainer == previousContainer
        displayedLogScope = (resource, fingerprint, previousContainer)
        if !isSameResource {
            failedLogTailReadsInARow = 0
        }

        switch kind {
        case .pod:
            if !isSameResource || state.podLogs.isEmpty {
                if !state.unifiedServiceLogs.isEmpty { state.clearUnifiedServiceLogs() }
                state.showCachedPodLogs(contextName: context.name, namespace: namespace, podName: resource.name, previousContainer: previousContainer)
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
        let read = LogRead(
            requestID: requestID,
            namespace: namespace,
            resource: resource,
            sources: sources,
            fingerprint: fingerprint
        )

        logsReloadTask = Task { [weak self] in
            guard let self else { return }
            defer {
                if self.isCurrentLogsReloadRequest(requestID) {
                    self.state.isLoadingLogs = false
                    self.logsReloadTask = nil
                }
            }
            @MainActor func responseIsCurrent() -> Bool {
                self.isCurrentLogRead(read)
            }
            do {
                switch kind {
                case .pod:
                    guard let pod else { return }
                    let containers = container.map { [$0] } ?? pod.logContainerNames
                    // Nothing on screen yet: lines show as they arrive.
                    // Otherwise the read replaces what is shown once it is
                    // whole, and a read with nothing new changes nothing.
                    let window = PodLogWindowRead(showsLinesAsTheyCome: self.state.podLogs.isEmpty)
                    try await self.kubeClient.readPodLogs(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        podName: pod.name,
                        containers: containers,
                        filter: filter,
                        previous: previous,
                        showTimestamps: showTimestamps
                    ) { [weak self] lines in
                        await self?.receivePodLogWindowLines(
                            lines,
                            into: window,
                            read: read,
                            contextName: context.name,
                            podName: pod.name
                        )
                    }
                    guard responseIsCurrent() else { return }
                    if window.hasShownLines {
                        self.flushPodLogLines()
                    } else {
                        self.commitPodLogFetch(
                            window.text,
                            contextName: context.name,
                            namespace: namespace,
                            podName: pod.name
                        )
                    }
                    self.failedLogTailReadsInARow = 0
                    // A terminated container's earlier logs do not grow;
                    // following them reads them again now and then.
                    if !previous {
                        self.followedPodLog = FollowedPodLog(
                            read: read,
                            context: context,
                            podName: pod.name,
                            containers: containers,
                            filter: filter,
                            showTimestamps: showTimestamps,
                            position: window.position
                        )
                    }
                    self.scheduleNextTailLogsReload(followingAtOnce: true)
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
                self.flushPodLogLines()
                self.showLogReadFailure(error)
                // A followed log goes on being followed. One failed read used
                // to end it while the button still said it was following.
                self.failedLogTailReadsInARow += 1
                self.scheduleNextTailLogsReload()
            }
        }
    }

    /// The server's own message stays on screen, whole, until a read works.
    private func showLogReadFailure(_ error: Error) {
        if Self.isLikelyLogFetchFailure(error) {
            state.setLastLogFetchError(Self.logFetchFailureMessage(for: error))
        } else {
            state.setLastLogFetchError(error.localizedDescription)
        }
    }

    private func receivePodLogWindowLines(
        _ lines: PodLogLines,
        into window: PodLogWindowRead,
        read: LogRead,
        contextName: String,
        podName: String
    ) {
        guard isCurrentLogRead(read) else { return }
        window.position.merge(lines.position)
        if window.showsLinesAsTheyCome {
            enqueuePodLogLines(
                lines.text,
                as: window.hasShownLines ? .moreOfARead : .newRead,
                contextName: contextName,
                namespace: read.namespace,
                podName: podName
            )
            window.hasShownLines = true
        } else {
            if !window.text.isEmpty { window.text += "\n" }
            window.text += lines.text
        }
    }

    /// Keeps a read of each container of the followed pod log open and
    /// shows each line they bring. When the server ends a read the client
    /// opens it again after the usual wait; after a failure they are all
    /// opened again here, after a growing wait. Either way they go on from
    /// the last line shown.
    private func startFollowingPodLog() {
        guard let followed = followedPodLog,
              isLogTailModeEnabled,
              !isLogStreamPaused,
              isCurrentLogRead(followed.read)
        else { return }
        tailLogsReloadTask?.cancel()
        tailLogsReloadTask = Task { [weak self] in
            guard let self else { return }
            do {
                try await self.kubeClient.followPodLogs(
                    from: followed.read.sources,
                    context: followed.context,
                    namespace: followed.read.namespace,
                    podName: followed.podName,
                    containers: followed.containers,
                    filter: followed.filter,
                    showTimestamps: followed.showTimestamps,
                    after: followed.position,
                    reopenAfter: .nanoseconds(Int64(clamping: self.tailLogsReloadNanoseconds)),
                    onOpen: { [weak self] in
                        await self?.followedPodLogOpened(followed.read)
                    },
                    onLines: { [weak self] lines in
                        await self?.receiveFollowedPodLogLines(lines, read: followed.read)
                    }
                )
                guard self.isCurrentLogRead(followed.read) else { return }
                self.flushPodLogLines()
                self.scheduleNextTailLogsReload()
            } catch {
                if error is CancellationError { return }
                guard self.isCurrentLogRead(followed.read) else { return }
                self.flushPodLogLines()
                self.showLogReadFailure(error)
                self.failedLogTailReadsInARow += 1
                self.scheduleNextTailLogsReload()
            }
        }
    }

    private func followedPodLogOpened(_ read: LogRead) {
        guard isCurrentLogRead(read) else { return }
        state.setLastLogFetchError(nil)
        failedLogTailReadsInARow = 0
    }

    private func receiveFollowedPodLogLines(_ lines: PodLogLines, read: LogRead) {
        guard isCurrentLogRead(read), var followed = followedPodLog, followed.read.requestID == read.requestID else { return }
        followed.position.merge(lines.position)
        followedPodLog = followed
        enqueuePodLogLines(
            lines.text,
            as: .followed,
            contextName: followed.context.name,
            namespace: read.namespace,
            podName: followed.podName
        )
    }

    /// A pod log too short to follow by one open read is read again whole.
    private func canFollowPodLog() -> Bool {
        guard let followed = followedPodLog else { return false }
        return followed.position.canFollow(containers: followed.containers)
    }

    /// Whether the selected pod's log is followed, as it is now set to be
    /// read, by a read that is open or about to open again.
    func isFollowingSelectedPodLog() -> Bool {
        guard isLogTailModeEnabled,
              !isLogStreamPaused,
              tailLogsReloadTask != nil,
              let followed = followedPodLog,
              isCurrentLogRead(followed.read),
              let pod = state.selectedPod,
              followed.podName == pod.name,
              !includePreviousLogs,
              followed.filter == selectedLogPreset.filter,
              followed.showTimestamps == UserDefaults.standard.runeLogsShowTimestamps
        else { return false }
        let containers = selectedLogContainerName.map { [$0] } ?? pod.logContainerNames
        return followed.containers == containers
    }

    /// Lines wait here at most `podLogLinesFlushNanoseconds` before they are
    /// shown, so a busy log is drawn a few times a second, not per line.
    private func enqueuePodLogLines(
        _ text: String,
        as kind: PendingPodLogLines.Kind,
        contextName: String,
        namespace: String,
        podName: String
    ) {
        if var pending = pendingPodLogLines,
           pending.contextName == contextName, pending.namespace == namespace, pending.podName == podName,
           pending.kind == kind || (pending.kind == .newRead && kind == .moreOfARead) {
            pending.text += "\n"
            pending.text += text
            pendingPodLogLines = pending
        } else {
            flushPodLogLines()
            pendingPodLogLines = PendingPodLogLines(
                contextName: contextName,
                namespace: namespace,
                podName: podName,
                text: text,
                kind: kind
            )
        }
        guard podLogLinesFlushTask == nil else { return }
        let interval = Duration.nanoseconds(Int64(podLogLinesFlushNanoseconds))
        let sinceLast = lastPodLogLinesFlush.map { $0.duration(to: .now) } ?? interval
        guard sinceLast < interval else {
            flushPodLogLines()
            return
        }
        let wait = interval - sinceLast
        podLogLinesFlushTask = Task { [weak self] in
            try? await Task.sleep(for: wait)
            guard !Task.isCancelled, let self else { return }
            self.podLogLinesFlushTask = nil
            self.flushPodLogLines()
        }
    }

    func flushPodLogLines() {
        podLogLinesFlushTask?.cancel()
        podLogLinesFlushTask = nil
        guard let pending = pendingPodLogLines else { return }
        pendingPodLogLines = nil
        lastPodLogLinesFlush = .now
        // Lines of a pod no longer selected are not shown.
        guard state.selectedContext?.name == pending.contextName,
              state.selectedNamespace == pending.namespace,
              state.selectedPod?.name == pending.podName
        else { return }
        if pending.kind == .newRead {
            commitPodLogFetch(
                pending.text,
                contextName: pending.contextName,
                namespace: pending.namespace,
                podName: pending.podName
            )
        } else {
            state.appendPodLogLines(
                pending.text,
                contextName: pending.contextName,
                namespace: pending.namespace,
                podName: pending.podName,
                continuingRead: pending.kind == .moreOfARead,
                previousContainer: displayedLogScope?.previousContainer
            )
        }
    }

    private func discardPendingPodLogLines() {
        podLogLinesFlushTask?.cancel()
        podLogLinesFlushTask = nil
        pendingPodLogLines = nil
    }

    private func isCurrentLogRead(_ read: LogRead) -> Bool {
        !Task.isCancelled
            && isCurrentLogsReloadRequest(read.requestID)
            && state.selectedNamespace == read.namespace
            && currentResourceDetailScope() == read.resource
            && state.kubeConfigSources == read.sources
            && kubeConfigSourceFingerprint(for: read.sources) == read.fingerprint
    }

    func cancelPendingLogReload() {
        discardPendingPodLogLines()
        followedPodLog = nil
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
        state.replacePodLogRead(
            logs, contextName: contextName, namespace: namespace, podName: podName,
            previousContainer: displayedLogScope?.previousContainer
        )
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

    /// The next read of a followed log. A pod's log is followed by one open
    /// read that goes on from its last line; `followingAtOnce` opens it now.
    /// Otherwise it waits: 3 seconds, and after reads that keep failing 6,
    /// 12, then 24. Services, deployments and pod logs too short to follow
    /// that way are then read again whole.
    func scheduleNextTailLogsReload(followingAtOnce: Bool = false) {
        guard isLogTailModeEnabled, !isLogStreamPaused else { return }
        tailLogsReloadTask?.cancel()
        if followingAtOnce, canFollowPodLog() {
            startFollowingPodLog()
            return
        }
        let wait = tailLogsReloadNanoseconds << UInt64(min(failedLogTailReadsInARow, 3))
        tailLogsReloadTask = Task { [weak self] in
            guard let self else { return }
            do {
                try await Task.sleep(nanoseconds: wait)
            } catch {
                return
            }
            guard !Task.isCancelled else { return }
            if self.canFollowPodLog() {
                self.startFollowingPodLog()
            } else {
                self.startLogsReloadForSelection()
            }
        }
    }

    private func isCurrentLogsReloadRequest(_ requestID: UUID) -> Bool {
        latestLogsReloadRequestID == requestID
    }
}

/// Which read of which log a response belongs to.
struct LogRead {
    let requestID: UUID
    let namespace: String
    let resource: ResourceDetailScope
    let sources: [KubeConfigSource]
    let fingerprint: KubeConfigSourceFingerprint
}

/// The pod log that is followed, as it was read, and where it was left.
struct FollowedPodLog {
    let read: LogRead
    let context: KubeContext
    let podName: String
    let containers: [String]
    let filter: LogTimeFilter
    let showTimestamps: Bool
    var position: PodLogStreamPosition
}

/// Lines read and not yet on screen.
struct PendingPodLogLines {
    let contextName: String
    let namespace: String
    let podName: String
    var text: String
    let kind: Kind

    enum Kind {
        /// The first lines of a read shown as they come: they replace the
        /// log shown.
        case newRead
        /// More of that read, all of it kept.
        case moreOfARead
        /// Lines of a followed log.
        case followed
    }
}

@MainActor
final class PodLogWindowRead {
    let showsLinesAsTheyCome: Bool
    /// The whole window, kept when it is shown only once it is whole.
    var text = ""
    var hasShownLines = false
    var position = PodLogStreamPosition()

    init(showsLinesAsTheyCome: Bool) {
        self.showsLinesAsTheyCome = showsLinesAsTheyCome
    }
}
