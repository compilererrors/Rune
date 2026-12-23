import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    private func fetchYAMLAndDescribe(
        context: KubeContext,
        namespace: String,
        kind: KubeResourceKind,
        name: String
    ) async -> (yaml: Result<String, Error>, describe: Result<String, Error>) {
        let sources = state.kubeConfigSources
        if let resourceManifestLoad {
            do {
                let documents = try await resourceManifestLoad(
                    sources,
                    context,
                    namespace,
                    kind,
                    name
                )
                return (.success(documents.yaml), .success(documents.describe))
            } catch {
                return (.failure(error), .failure(error))
            }
        }

        async let yaml = captureResult {
            try await self.kubeClient.resourceYAML(
                from: sources,
                context: context,
                namespace: namespace,
                kind: kind,
                name: name
            )
        }
        async let describe = captureResult {
            try await self.kubeClient.resourceDescribe(
                from: sources,
                context: context,
                namespace: namespace,
                kind: kind,
                name: name
            )
        }
        return (await yaml, await describe)
    }

    func loadResourceDetailsForCurrentSelection(
        preservingVisibleDocuments: Bool = false
    ) {
        resourceDetailsTask?.cancel()
        let requestID = UUID()
        latestResourceDetailsRequestID = requestID
        let scope = currentResourceDetailScope()
        let preservesVisibleDocuments = beginResourceDetailFetch(
            scope: scope,
            preservingVisibleDocuments: preservingVisibleDocuments
        )
        registerResourceYAMLCommitToken(for: requestID)
        resourceDetailsRequestPreservingVisibleDocuments = preservesVisibleDocuments ? requestID : nil
        diagnostics.log("resourceDetails start request=\(requestID.uuidString) section=\(state.selectedSection.rawValue) kind=\(state.selectedWorkloadKind.rawValue) namespace=\(state.selectedNamespace)")

        resourceDetailsTask = Task { [weak self] in
            guard let self else { return }
            await self.loadResourceDetailsForCurrentSelectionAsync(requestID: requestID)
            if self.resourceDetailsRequestPreservingVisibleDocuments == requestID {
                self.resourceDetailsRequestPreservingVisibleDocuments = nil
            }
            if self.isCurrentResourceDetailsRequest(requestID) {
                self.resourceDetailsTask = nil
            }
        }
    }

    func loadResourceDetailsForCurrentSelectionIfNeeded() {
        guard shouldLoadResourceDetailsForCurrentSection else {
            cancelPendingLogReload()
            state.clearResourceDetails()
            return
        }
        guard hasCurrentResourceSelectionForDetails else {
            cancelPendingLogReload()
            state.clearResourceDetails()
            return
        }
        loadResourceDetailsForCurrentSelection()
    }

    var hasCurrentResourceSelectionForDetails: Bool {
        switch state.selectedWorkloadKind {
        case .pod:
            return state.selectedPod != nil
        case .deployment:
            return state.selectedDeployment != nil
        case .service:
            return state.selectedService != nil
        case .statefulSet:
            return state.selectedStatefulSet != nil
        case .daemonSet:
            return state.selectedDaemonSet != nil
        case .job:
            return state.selectedJob != nil
        case .cronJob:
            return state.selectedCronJob != nil
        case .replicaSet:
            return state.selectedReplicaSet != nil
        case .persistentVolumeClaim:
            return state.selectedPersistentVolumeClaim != nil
        case .persistentVolume:
            return state.selectedPersistentVolume != nil
        case .storageClass:
            return state.selectedStorageClass != nil
        case .horizontalPodAutoscaler:
            return state.selectedHorizontalPodAutoscaler != nil
        case .networkPolicy:
            return state.selectedNetworkPolicy != nil
        case .endpoint:
            return state.selectedEndpoint != nil
        case .ingress:
            return state.selectedIngress != nil
        case .configMap:
            return state.selectedConfigMap != nil
        case .secret:
            return state.selectedSecret != nil
        case .node:
            return state.selectedNode != nil
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return state.selectedRBACResource != nil
        case .event:
            return false
        }
    }

    private func captureResult<T>(
        _ operation: @escaping () async throws -> T
    ) async -> Result<T, Error> {
        do {
            return .success(try await operation())
        } catch {
            return .failure(error)
        }
    }

    private func normalizeLoadedResourceText(_ text: String) -> String {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.isEmpty ? "" : text
    }

    private func resourceDetailsFailureMessage(
        action: RuneLocalizedStringKey,
        kind: KubeResourceKind,
        name: String,
        error: Error
    ) -> String {
        resourceDetailsFailureMessage(action: action, kind: kind.singularTypeName, name: name, error: error)
    }

    /// `action` is a sentence with {kind} and {name}; the error text follows unchanged.
    private func resourceDetailsFailureMessage(
        action: RuneLocalizedStringKey,
        kind: String,
        name: String,
        error: Error
    ) -> String {
        let sentence = RuneLanguage.current.text(action, ["kind": kind, "name": name])
        return "\(sentence)\n\n\(error.localizedDescription)"
    }

    private func isCurrentResourceDetailsRequest(_ requestID: UUID) -> Bool {
        latestResourceDetailsRequestID == requestID
    }

    func registerResourceYAMLCommitToken(for requestID: UUID) {
        resourceYAMLCommitTokens[requestID] = ResourceYAMLCommitToken(
            draftRevision: state.resourceYAMLDraftRevision,
            hadUnsavedEdits: state.resourceYAMLHasUnsavedEdits
        )
    }

    private func resourceYAMLResponseCanReplaceDraft(for requestID: UUID) -> Bool {
        guard let token = resourceYAMLCommitTokens[requestID] else { return false }
        return !token.hadUnsavedEdits
            && state.resourceYAMLDraftRevision == token.draftRevision
    }

    private func preserveNewerResourceYAMLDraftAfterRefresh() {
        state.setResourceYAMLRefreshError(
            RuneLanguage.current.text(.yamlDraftKeptAfterRefresh)
        )
    }

    func applyResourceManifestResults(
        _ pair: (yaml: Result<String, Error>, describe: Result<String, Error>),
        kind: KubeResourceKind,
        name: String,
        requestID: UUID
    ) {
        guard !Task.isCancelled, isCurrentResourceDetailsRequest(requestID) else { return }

        switch pair.yaml {
        case let .success(yaml):
            if resourceYAMLResponseCanReplaceDraft(for: requestID) {
                state.setResourceYAML(normalizeLoadedResourceText(yaml))
            } else {
                preserveNewerResourceYAMLDraftAfterRefresh()
            }
        case let .failure(error):
            let message = resourceDetailsFailureMessage(action: .resourceLoadYAMLFailed, kind: kind, name: name, error: error)
            if resourceDetailsRequestPreservingVisibleDocuments == requestID
                || !resourceYAMLResponseCanReplaceDraft(for: requestID) {
                state.setResourceYAMLRefreshError(message)
            } else {
                state.setResourceYAMLError(message)
            }
        }

        switch pair.describe {
        case let .success(describe):
            state.setResourceDescribe(normalizeLoadedResourceText(describe))
        case let .failure(error):
            let message = resourceDetailsFailureMessage(action: .resourceLoadDescribeFailed, kind: kind, name: name, error: error)
            if resourceDetailsRequestPreservingVisibleDocuments == requestID {
                state.setResourceDescribeRefreshError(message)
            } else {
                state.setResourceDescribeError(message)
            }
        }

        let yamlSummary: String = {
            switch pair.yaml {
            case let .success(yaml):
                return "ok chars=\(yaml.count)"
            case let .failure(error):
                return "error=\(error.localizedDescription)"
            }
        }()

        let describeSummary: String = {
            switch pair.describe {
            case let .success(describe):
                return "ok chars=\(describe.count)"
            case let .failure(error):
                return "error=\(error.localizedDescription)"
            }
        }()

        diagnostics.log(
            "resourceDetails manifest request=\(requestID.uuidString) kind=\(kind.rawValue) name=\(name) yaml=\(yamlSummary) describe=\(describeSummary)"
        )
    }

    private func loadPodInspectorSummary(
        _ pod: PodSummary,
        from sources: [KubeConfigSource],
        context: KubeContext,
        namespace: String,
        requestID: UUID
    ) async {
        guard let jsonPod = try? await kubeClient.fetchPodSummaryForInspector(
            from: sources,
            context: context,
            namespace: namespace,
            podName: pod.name
        ), !Task.isCancelled, isCurrentResourceDetailsRequest(requestID),
           let currentPod = state.selectedPod, currentPod.id == pod.id else { return }
        state.setSelectedPod(currentPod.mergingInspectorDetail(jsonPod))
    }

    func loadResourceDetailsForCurrentSelectionAsync(requestID: UUID) async {
        defer {
            resourceYAMLCommitTokens[requestID] = nil
            if isCurrentResourceDetailsRequest(requestID) {
                state.finishResourceDetailLoad()
            }
        }

        guard !Task.isCancelled, isCurrentResourceDetailsRequest(requestID) else { return }

        diagnostics.trace(
            "resourceDetails",
            "async begin request=\(requestID.uuidString) kind=\(state.selectedWorkloadKind.rawValue) section=\(state.selectedSection.rawValue) namespace=<redacted-namespace>"
        )

        guard let context = state.selectedContext else {
            if isCurrentResourceDetailsRequest(requestID) {
                state.clearResourceDetails()
            }
            return
        }

        if context.name == demoContextName {
            applyDemoResourceDetailsForCurrentSelection(requestID: requestID)
            return
        }

        switch state.selectedWorkloadKind {
        case .pod:
                guard let pod = state.selectedPod else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                loadLogsForResourceSelection()
                let sources = state.kubeConfigSources
                let namespace = state.selectedNamespace
                async let inspectorPod: Void = loadPodInspectorSummary(
                    pod,
                    from: sources,
                    context: context,
                    namespace: namespace,
                    requestID: requestID
                )
                async let manifests = fetchYAMLAndDescribe(
                    context: context,
                    namespace: namespace,
                    kind: .pod,
                    name: pod.name
                )

                applyResourceManifestResults(await manifests, kind: .pod, name: pod.name, requestID: requestID)
                await inspectorPod

        case .service:
                guard let service = state.selectedService else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                loadLogsForResourceSelection()
                let manifests = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .service,
                    name: service.name
                )
                applyResourceManifestResults(manifests, kind: .service, name: service.name, requestID: requestID)

        case .deployment:
                guard let deployment = state.selectedDeployment else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                loadLogsForResourceSelection()
                let sources = state.kubeConfigSources
                let namespace = state.selectedNamespace
                async let manifests = fetchYAMLAndDescribe(
                    context: context,
                    namespace: namespace,
                    kind: .deployment,
                    name: deployment.name
                )
                async let historyResult = captureResult {
                    try await self.kubeClient.deploymentRolloutHistory(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        deploymentName: deployment.name
                    )
                }

                applyResourceManifestResults(await manifests, kind: .deployment, name: deployment.name, requestID: requestID)
                let history = await historyResult
                guard !Task.isCancelled, isCurrentResourceDetailsRequest(requestID) else { return }
                switch history {
                case let .success(history):
                    state.setDeploymentRolloutHistory(history)
                case let .failure(error):
                    state.setDeploymentRolloutHistory(
                        resourceDetailsFailureMessage(action: .resourceLoadRolloutHistoryFailed, kind: .deployment, name: deployment.name, error: error)
                    )
                }

        case .statefulSet:
                guard let resource = state.selectedStatefulSet else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .statefulSet,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .statefulSet, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .daemonSet:
                guard let resource = state.selectedDaemonSet else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .daemonSet,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .daemonSet, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .job:
                guard let resource = state.selectedJob else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .job,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .job, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .cronJob:
                guard let resource = state.selectedCronJob else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .cronJob,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .cronJob, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .replicaSet:
                guard let resource = state.selectedReplicaSet else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .replicaSet,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .replicaSet, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .ingress:
                guard let resource = state.selectedIngress else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .ingress,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .ingress, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .configMap:
                guard let resource = state.selectedConfigMap else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .configMap,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .configMap, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .secret:
                guard let resource = state.selectedSecret else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .secret,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .secret, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .node:
                guard let resource = state.selectedNode else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .node,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .node, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .persistentVolumeClaim:
                guard let resource = state.selectedPersistentVolumeClaim else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .persistentVolumeClaim,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .persistentVolumeClaim, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .persistentVolume:
                guard let resource = state.selectedPersistentVolume else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .persistentVolume,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .persistentVolume, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .storageClass:
                guard let resource = state.selectedStorageClass else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .storageClass,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .storageClass, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .horizontalPodAutoscaler:
                guard let resource = state.selectedHorizontalPodAutoscaler else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .horizontalPodAutoscaler,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .horizontalPodAutoscaler, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .networkPolicy:
                guard let resource = state.selectedNetworkPolicy else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .networkPolicy,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .networkPolicy, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .endpoint:
                guard let resource = state.selectedEndpoint else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: .endpoint,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: .endpoint, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                guard let resource = state.selectedRBACResource else {
                    if isCurrentResourceDetailsRequest(requestID) {
                        state.clearResourceDetails()
                    }
                    return
                }

                let pair = await fetchYAMLAndDescribe(
                    context: context,
                    namespace: state.selectedNamespace,
                    kind: resource.kind,
                    name: resource.name
                )

                applyResourceManifestResults(pair, kind: resource.kind, name: resource.name, requestID: requestID)
                guard isCurrentResourceDetailsRequest(requestID) else { return }
                state.setPodLogs("")
                state.clearUnifiedServiceLogs()

        case .event:
                if isCurrentResourceDetailsRequest(requestID) {
                    state.clearResourceDetails()
                }
        }
    }

    func loadHelmDetailsForCurrentSelection() {
        helmSelectionTask?.cancel()
        latestHelmDetailsRequestID = UUID()
        let requestID = latestHelmDetailsRequestID
        helmSelectionTask = Task { [weak self] in
            guard !Task.isCancelled, self?.latestHelmDetailsRequestID == requestID else { return }
            await self?.loadHelmDetailsForCurrentSelectionAsync()
        }
    }

    func loadOperatorResourceDetailsForCurrentSelection(
        preservingVisibleDocuments: Bool = false
    ) {
        resourceDetailsTask?.cancel()
        let requestID = UUID()
        latestResourceDetailsRequestID = requestID
        let scope = currentOperatorResourceDetailScope()
        let preservesVisibleDocuments = beginResourceDetailFetch(
            scope: scope,
            preservingVisibleDocuments: preservingVisibleDocuments
        )
        registerResourceYAMLCommitToken(for: requestID)
        resourceDetailsRequestPreservingVisibleDocuments = preservesVisibleDocuments ? requestID : nil

        resourceDetailsTask = Task { [weak self] in
            guard let self else { return }
            await self.loadOperatorResourceDetailsForCurrentSelectionAsync(requestID: requestID)
            if self.resourceDetailsRequestPreservingVisibleDocuments == requestID {
                self.resourceDetailsRequestPreservingVisibleDocuments = nil
            }
            if self.isCurrentResourceDetailsRequest(requestID) {
                self.resourceDetailsTask = nil
            }
        }
    }

    private func beginResourceDetailFetch(
        scope: ResourceDetailScope?,
        preservingVisibleDocuments: Bool
    ) -> Bool {
        let canPreserveVisibleDocuments = preservingVisibleDocuments
            && (
                !state.resourceYAML.isEmpty
                    || !state.resourceYAMLBaseline.isEmpty
                    || !state.resourceDescribe.isEmpty
            )
            && (state.resourceDetailScope == nil || state.resourceDetailScope == scope)
        if canPreserveVisibleDocuments {
            state.beginResourceDetailRefresh(scope: scope)
        } else {
            state.beginResourceDetailLoad(scope: scope)
        }
        return canPreserveVisibleDocuments
    }

    private func loadOperatorResourceDetailsForCurrentSelectionAsync(requestID: UUID) async {
        defer {
            resourceYAMLCommitTokens[requestID] = nil
            if isCurrentResourceDetailsRequest(requestID) {
                state.finishResourceDetailLoad()
            }
        }

        guard let context = state.selectedContext,
              let resource = state.selectedOperatorResource else {
            if isCurrentResourceDetailsRequest(requestID) {
                state.clearResourceDetails()
            }
            return
        }

        if context.name == demoContextName {
            applyDemoOperatorResourceDetailsForCurrentSelection(requestID: requestID)
            return
        }

        let sources = state.kubeConfigSources
        let manifests: (yaml: Result<String, Error>, describe: Result<String, Error>)
        if let operatorResourceManifestLoad {
            do {
                let documents = try await operatorResourceManifestLoad(
                    sources,
                    context,
                    resource
                )
                manifests = (.success(documents.yaml), .success(documents.describe))
            } catch {
                manifests = (.failure(error), .failure(error))
            }
        } else {
            async let yaml = captureResult {
                try await self.kubeClient.operatorResourceYAML(
                    from: sources,
                    context: context,
                    resource: resource
                )
            }
            async let describe = captureResult {
                try await self.kubeClient.operatorResourceDescribe(
                    from: sources,
                    context: context,
                    resource: resource
                )
            }
            manifests = (await yaml, await describe)
        }

        applyOperatorResourceManifestResults(
            manifests,
            resource: resource,
            requestID: requestID
        )
    }

    func applyOperatorResourceManifestResults(
        _ pair: (yaml: Result<String, Error>, describe: Result<String, Error>),
        resource: OperatorResourceSummary,
        requestID: UUID
    ) {
        guard isCurrentResourceDetailsRequest(requestID),
              state.selectedOperatorResource == resource else { return }

        switch pair.yaml {
        case let .success(yaml):
            if resourceYAMLResponseCanReplaceDraft(for: requestID) {
                state.setResourceYAML(normalizeLoadedResourceText(yaml))
            } else {
                preserveNewerResourceYAMLDraftAfterRefresh()
            }
        case let .failure(error):
            let message = resourceDetailsFailureMessage(action: .resourceLoadYAMLFailed, kind: resource.kind, name: resource.name, error: error)
            if resourceDetailsRequestPreservingVisibleDocuments == requestID
                || !resourceYAMLResponseCanReplaceDraft(for: requestID) {
                state.setResourceYAMLRefreshError(message)
            } else {
                state.setResourceYAMLError(message)
            }
        }

        switch pair.describe {
        case let .success(describe):
            state.setResourceDescribe(normalizeLoadedResourceText(describe))
        case let .failure(error):
            let message = resourceDetailsFailureMessage(action: .resourceLoadDescribeFailed, kind: resource.kind, name: resource.name, error: error)
            if resourceDetailsRequestPreservingVisibleDocuments == requestID {
                state.setResourceDescribeRefreshError(message)
            } else {
                state.setResourceDescribeError(message)
            }
        }
    }

    func loadHelmDetailsForCurrentSelectionAsync() async {
        await loadHelmDetailsForCurrentSelectionAsync { sources, context, release in
            let details = try await kubeClient.releaseDetails(from: sources, context: context, release: release)
            return (details.values, details.manifest, details.history)
        }
    }

    func loadHelmDetailsForCurrentSelectionAsync(
        fetch: ([KubeConfigSource], KubeContext, HelmReleaseSummary) async throws
            -> (values: String, manifest: String, history: [HelmReleaseRevision])
    ) async {
        let requestID = UUID()
        latestHelmDetailsRequestID = requestID
        let sources = state.kubeConfigSources
        let fingerprint = kubeConfigSourceFingerprint(for: sources)
        let selection = state.selectedHelmRelease
        let selectedContext = state.selectedContext

        do {
            guard let context = state.selectedContext, let release = state.selectedHelmRelease else {
                state.setHelmValues("")
                state.setHelmManifest("")
                state.setHelmHistory([])
                helmDetailsOwnerKey = nil
                return
            }

            // Another release's documents never stand under this one while
            // its own load, or after that load fails: the History rows'
            // Rollback acts on the selected release.
            let ownerKey = HelmDetailsOwner(context: context, release: release, fingerprint: fingerprint)
            if helmDetailsOwnerKey != ownerKey {
                state.setHelmValues("")
                state.setHelmManifest("")
                state.setHelmHistory([])
                helmDetailsOwnerKey = ownerKey
            }

            if context.name == demoContextName {
                applyDemoHelmDetailsForCurrentSelection()
                return
            }

            let details = try await fetch(sources, context, release)
            guard !Task.isCancelled,
                  isCurrentHelmDetailsRequest(requestID, context: context, release: release),
                  state.kubeConfigSources == sources, kubeConfigSourceFingerprint(for: sources) == fingerprint else {
                diagnostics.trace("helm", "discarded stale details load")
                return
            }
            state.setHelmValues(details.values)
            state.setHelmManifest(details.manifest)
            state.setHelmHistory(details.history)
        } catch {
            if Self.isBenignCancellationError(error) {
                diagnostics.trace("helm", "details load cancelled")
                return
            }
            guard isCurrentHelmDetailsRequest(requestID), !Task.isCancelled,
                  state.selectedContext == selectedContext, state.selectedHelmRelease == selection,
                  state.kubeConfigSources == sources, kubeConfigSourceFingerprint(for: sources) == fingerprint else {
                diagnostics.trace("helm", "discarded stale details error")
                return
            }
            state.setError(error)
        }
    }

    private func isCurrentHelmDetailsRequest(
        _ requestID: UUID,
        context: KubeContext? = nil,
        release: HelmReleaseSummary? = nil
    ) -> Bool {
        guard latestHelmDetailsRequestID == requestID else { return false }
        guard state.selectedSection == .helm else { return false }
        if let context, state.selectedContext != context { return false }
        if let release, state.selectedHelmRelease != release { return false }
        return true
    }

    /// Short English message for the log pane when streaming logs failed (timeout or error output from the log fetch).
    static func logFetchFailureMessage(for error: Error) -> String {
        if case let RuneError.commandFailed(_, message) = error {
            return message
        }
        return error.localizedDescription
    }

    /// True when the failed command was a pod log fetch (including timeout), as opposed to YAML or describe loads.
    static func isLikelyLogFetchFailure(_ error: Error) -> Bool {
        guard case let RuneError.commandFailed(command, _) = error else { return false }
        return command.split(separator: " ").contains(Substring("logs"))
            || command.contains("/log")
            || command.localizedCaseInsensitiveContains("pod log")
    }
}
