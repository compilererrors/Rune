import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    var clusterHealthIssues: [RuneHealthCheck] {
        clusterHealthChecks.filter { $0.status == .failed || $0.status == .warning }
    }

    func invalidateClusterHealth() {
        clusterHealthTask?.cancel()
        clusterHealthTask = nil
        clusterHealthChecks = []
        clusterHealthScopeID = UUID()
    }

    @discardableResult
    func refreshClusterHealth(fallbackContext: KubeContext? = nil) -> Task<[RuneHealthCheck], Never>? {
        let selection = state.selectedContext
        guard !isKubeConfigScopeReloadPending, let context = selection ?? fallbackContext, context.name != demoContextName,
              !state.kubeConfigSources.isEmpty else { return nil }
        if let clusterHealthTask { return clusterHealthTask }
        let sources = state.kubeConfigSources
        let fingerprint = kubeConfigSourceFingerprint(for: sources)
        let language = RuneLanguage.current
        let task = Task { @MainActor [weak self, kubeClient, nativeAuthConfigurator] () -> [RuneHealthCheck] in
            let checks = await ClusterHealthChecks.run(
                client: kubeClient, sources: sources, context: context,
                native: nativeAuthConfigurator, language: language
            )
            guard !Task.isCancelled, let self else { return [] }
            self.clusterHealthTask = nil
            guard self.state.selectedContext == selection, self.state.kubeConfigSources == sources,
                  self.kubeConfigSourceFingerprint(for: sources) == fingerprint else {
                self.clusterHealthChecks = []
                return []
            }
            if selection != nil { self.clusterHealthChecks = checks }
            return checks
        }
        clusterHealthTask = task
        return task
    }

    public func runAuthDoctor() {
        guard !state.isRunningAuthDoctor else { return }
        let runID = UUID()
        let scope = AuthDoctorScope(
            kubeConfigSources: state.kubeConfigSources,
            selectedContext: state.selectedContext,
            selectedNamespace: state.selectedNamespace
        )
        let language = RuneLanguage.current
        activeAuthDoctorRunID = runID
        state.clearError()
        state.setAuthDoctorRunning(true)
        state.setAuthDoctorChecks([
            RuneHealthCheck(id: "start", title: language.text(.authDoctor), status: .running, message: language.text(.authDoctorRunning))
        ])

        authDoctorTask = Task { @MainActor [weak self] in
            guard let self else { return }
            var checks: [RuneHealthCheck] = []

            @MainActor
            func isActiveRun() -> Bool {
                self.activeAuthDoctorRunID == runID && !Task.isCancelled
            }

            @MainActor
            func record(_ id: String, _ title: String, _ status: RuneHealthCheckStatus, _ message: String, detail: String? = nil) {
                guard isActiveRun() else { return }
                checks.removeAll { $0.id == id }
                checks.append(RuneHealthCheck(id: id, title: title, status: status, message: message, detail: detail))
                self.state.setAuthDoctorChecks(checks)
            }

            @MainActor
            func recordProjectedFailureMessage(_ message: String) {
                for check in AuthDoctorFailureProjector.checks(for: message) {
                    record(check.id, check.title, check.status, check.message, detail: check.detail)
                }
            }

            @MainActor
            func recordProjectedFailure(_ error: Error) {
                recordProjectedFailureMessage(error.localizedDescription)
            }

            @MainActor
            func recordExecAuthCacheDiagnostic(context: KubeContext) async {
                guard isActiveRun() else { return }
                do {
                    guard let diagnostic = try await self.kubeClient.execCredentialCacheDiagnostic(
                        from: scope.kubeConfigSources,
                        context: context
                    ) else { return }
                    guard isActiveRun() else { return }
                    let check = AuthDoctorExecAuthCacheProjector.check(for: diagnostic)
                    record(check.id, check.title, check.status, check.message, detail: check.detail)
                } catch {
                    guard isActiveRun() else { return }
                    recordProjectedFailure(error)
                }
            }

            defer {
                if self.activeAuthDoctorRunID == runID {
                    self.activeAuthDoctorRunID = nil
                    self.authDoctorTask = nil
                    self.state.setAuthDoctorRunning(false)
                    self.refreshKubernetesRequestMetricsSummary()
                }
            }

            guard isActiveRun() else { return }
            if scope.selectedContext?.name == self.demoContextName {
                record("demo", language.text(.authDoctorDemoCluster), .passed, language.text(.authDoctorDemoClusterActive))
                return
            }

            guard !scope.kubeConfigSources.isEmpty else {
                record("kubeconfig", language.text(.authDoctorKubeconfig), .failed, language.text(.authDoctorNoKubeconfigSource))
                return
            }
            record("kubeconfig", language.text(.authDoctorKubeconfig), .passed, language.text(.authDoctorSourcesLoaded, count: scope.kubeConfigSources.count))
            for check in AuthDoctorKubeconfigInspector().inspect(
                sources: scope.kubeConfigSources,
                activeContextName: scope.selectedContext?.name
            ) {
                record(check.id, check.title, check.status, check.message, detail: check.detail)
            }
            let contexts: [KubeContext]
            do {
                contexts = try await self.kubeClient.listContexts(from: scope.kubeConfigSources)
                guard isActiveRun() else { return }
                record("contexts", language.text(.authDoctorContexts), contexts.isEmpty ? .failed : .passed, contexts.isEmpty ? language.text(.authDoctorNoContextsFound) : language.text(.authDoctorContextsReadable, count: contexts.count))
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("contexts", language.text(.authDoctorContexts), .failed, language.text(.authDoctorCouldNotReadContexts), detail: error.localizedDescription)
                return
            }

            guard let context = scope.selectedContext ?? contexts.first else {
                record("selected-context", language.text(.authDoctorSelectedContext), .failed, language.text(.authDoctorNoSelectedContext))
                return
            }
            record("selected-context", language.text(.authDoctorSelectedContext), .passed, context.name)
            // Report the independent reads as they complete, without holding
            // Kubernetes access checks behind an Azure timeout.
            let health = self.refreshClusterHealth(fallbackContext: context)
            let healthResults = Task { @MainActor in
                for check in await health?.value ?? [] {
                    record(check.id, check.title, check.status, check.message, detail: check.detail)
                }
            }
            defer { healthResults.cancel() }
            if let request = try? self.selectedNativeCredentialRequest(expectedProvider: nil) {
                do {
                    let status = try await self.nativeAuthConfigurator.status(for: request)
                    guard isActiveRun() else { return }
                    record(
                        "native-auth-profile",
                        language.text(.authDoctorNativeProviderAuthentication, ["provider": request.provider.displayName]),
                        status.isConnected ? .passed : .warning,
                        status.isConnected
                            ? language.text(.authDoctorNativeProfileConnected)
                            : language.text(.authDoctorNativeLoginNeeded, ["provider": request.provider.displayName])
                    )
                } catch {
                    guard isActiveRun() else { return }
                    record("native-auth-profile", language.text(.authDoctorNativeAuthentication), .warning, language.text(.authDoctorCouldNotCheckNativeProfile), detail: error.localizedDescription)
                }
            }
            let kubeConfigSources = scope.kubeConfigSources
            let authDoctorKubeClient = self.kubeClient

            @MainActor
            func recordCanI(
                _ id: String,
                _ title: String,
                namespace: String?,
                verb: String,
                resource: String,
                apiGroup: String? = nil,
                subresource: String? = nil
            ) async -> AuthDoctorRBACCapability? {
                guard isActiveRun() else { return nil }
                do {
                    let allowed = try await self.kubeClient.canI(
                        from: kubeConfigSources,
                        context: context,
                        namespace: namespace,
                        verb: verb,
                        resource: resource,
                        apiGroup: apiGroup,
                        subresource: subresource
                    )
                    guard isActiveRun() else { return nil }
                    let capability = AuthDoctorRBACCapability(
                        id: id,
                        title: title,
                        verb: verb,
                        resource: resource,
                        apiGroup: apiGroup,
                        subresource: subresource,
                        allowed: allowed
                    )
                    let check = AuthDoctorRBACProjector.check(for: capability, namespace: namespace)
                    record(check.id, check.title, check.status, check.message, detail: check.detail)
                    return capability
                } catch {
                    guard isActiveRun() else { return nil }
                    recordProjectedFailure(error)
                    record(id, title, .warning, language.text(.authDoctorCouldNotVerifyRBAC), detail: error.localizedDescription)
                    return nil
                }
            }

            do {
                let defaultNamespace = try await self.kubeClient.contextNamespace(
                    from: scope.kubeConfigSources,
                    context: context
                )
                guard isActiveRun() else { return }
                record("context-namespace", language.text(.authDoctorContextNamespace), .passed, defaultNamespace?.isEmpty == false ? defaultNamespace! : language.text(.authDoctorNoDefaultNamespace))
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("context-namespace", language.text(.authDoctorContextNamespace), .warning, language.text(.authDoctorCouldNotReadContextNamespace), detail: error.localizedDescription)
            }

            do {
                let namespaces = try await self.kubeClient.listNamespaces(
                    from: scope.kubeConfigSources,
                    context: context
                )
                guard isActiveRun() else { return }
                record("namespace-list", language.text(.authDoctorNamespaceList), .passed, language.text(.authDoctorNamespacesListed, count: namespaces.count))
                record("transport", language.text(.authDoctorAPITransport), .passed, language.text(.authDoctorAPITransportWorked))
                record("exec-auth", language.text(.authDoctorKubernetesAuthentication), .passed, language.text(.authDoctorAuthenticated))
                await recordExecAuthCacheDiagnostic(context: context)
                guard isActiveRun() else { return }
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("namespace-list", language.text(.authDoctorNamespaceList), .warning, language.text(.authDoctorCannotListNamespaces), detail: error.localizedDescription)
            }

            guard isActiveRun() else { return }
            let namespace = scope.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            guard !namespace.isEmpty else {
                record("namespace", language.text(.authDoctorActiveNamespace), .failed, language.text(.authDoctorNoNamespaceSelected))
                await healthResults.value
                return
            }
            record("namespace", language.text(.authDoctorActiveNamespace), .passed, namespace)

            let podRBACCapabilities = [
                await recordCanI("rbac-pods-list", language.text(.authDoctorRBACPodList), namespace: namespace, verb: "list", resource: "pods"),
                await recordCanI("rbac-pod-logs", language.text(.authDoctorRBACPodLogs), namespace: namespace, verb: "get", resource: "pods", subresource: "log"),
                await recordCanI("rbac-pod-exec", language.text(.authDoctorRBACPodExec), namespace: namespace, verb: "create", resource: "pods", subresource: "exec"),
                await recordCanI("rbac-port-forward", language.text(.authDoctorRBACPortForward), namespace: namespace, verb: "create", resource: "pods", subresource: "portforward")
            ].compactMap { $0 }
            if let rbacSummary = AuthDoctorRBACProjector.accessSummary(namespace: namespace, capabilities: podRBACCapabilities) {
                record(rbacSummary.id, rbacSummary.title, rbacSummary.status, rbacSummary.message)
            }
            let preflightResults = await AuthDoctorRBACPreflightRunner.run(
                targets: AuthDoctorRBACPreflightTarget.emptyViewTargets,
                activeNamespace: namespace,
                maxConcurrentChecks: 4
            ) { target, targetNamespace in
                try await authDoctorKubeClient.canI(
                    from: kubeConfigSources,
                    context: context,
                    namespace: targetNamespace,
                    verb: target.verb,
                    resource: target.resource,
                    apiGroup: target.apiGroup,
                    subresource: target.subresource
                )
            }
            guard isActiveRun() else { return }
            for result in preflightResults {
                if let allowed = result.allowed {
                    let capability = AuthDoctorRBACCapability(
                        id: result.target.id,
                        title: result.target.title,
                        verb: result.target.verb,
                        resource: result.target.resource,
                        apiGroup: result.target.apiGroup,
                        subresource: result.target.subresource,
                        allowed: allowed
                    )
                    let check = AuthDoctorRBACProjector.check(for: capability, namespace: result.namespace)
                    record(check.id, check.title, check.status, check.message, detail: check.detail)
                } else if let errorMessage = result.errorMessage {
                    recordProjectedFailureMessage(errorMessage)
                    record(result.target.id, result.target.title, .warning, language.text(.authDoctorCouldNotVerifyRBAC), detail: errorMessage)
                }
            }

            do {
                let pods = try await self.kubeClient.listPodStatuses(
                    from: scope.kubeConfigSources,
                    context: context,
                    namespace: namespace
                )
                guard isActiveRun() else { return }
                record("pod-list", language.text(.authDoctorPodList), .passed, language.text(.authDoctorPodsReadable, count: pods.count, ["namespace": namespace]))
                record("transport", language.text(.authDoctorAPITransport), .passed, language.text(.authDoctorAPITransportWorked))
                record("exec-auth", language.text(.authDoctorExecAuth), .passed, language.text(.authDoctorExecAuthCompleted))
                await recordExecAuthCacheDiagnostic(context: context)
                guard isActiveRun() else { return }
                if let pod = Self.authDoctorLogProbePod(from: pods) {
                    do {
                        _ = try await self.kubeClient.podLogs(
                            from: scope.kubeConfigSources,
                            context: context,
                            namespace: namespace,
                            podName: pod.name,
                            container: pod.containerNames.first,
                            filter: .tailLines(20),
                            previous: false
                        )
                        guard isActiveRun() else { return }
                        record("pod-logs", language.text(.authDoctorPodLogs), .passed, language.text(.authDoctorLogsReachable, ["namespace": namespace]))
                    } catch {
                        guard isActiveRun() else { return }
                        recordProjectedFailure(error)
                        record("pod-logs", language.text(.authDoctorPodLogs), .warning, language.text(.authDoctorCouldNotReadLogs, ["namespace": namespace]), detail: error.localizedDescription)
                    }
                } else {
                    record("pod-logs", language.text(.authDoctorPodLogs), .warning, language.text(.authDoctorNoPodsForLogs))
                }
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("pod-list", language.text(.authDoctorPodList), .failed, language.text(.authDoctorCannotListPods, ["namespace": namespace]), detail: error.localizedDescription)
            }
            await healthResults.value
        }
    }

    func invalidateAuthDoctorRunForScopeChange() {
        let hadActiveRun = activeAuthDoctorRunID != nil
        activeAuthDoctorRunID = nil
        authDoctorTask?.cancel()
        authDoctorTask = nil
        if hadActiveRun {
            state.setAuthDoctorRunning(false)
        }
        state.clearAuthDoctorChecks()
        refreshKubernetesRequestMetricsSummary()
    }

    nonisolated static func authDoctorLogProbePod(from pods: [PodSummary]) -> PodSummary? {
        func normalizedStatus(_ pod: PodSummary) -> String {
            pod.status.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        }

        func hasAllContainersReady(_ pod: PodSummary) -> Bool {
            guard let ready = pod.containersReady?.trimmingCharacters(in: .whitespacesAndNewlines),
                  !ready.isEmpty else {
                return false
            }
            let parts = ready
                .split(separator: "/", maxSplits: 1)
                .compactMap { Int($0.trimmingCharacters(in: .whitespacesAndNewlines)) }
            return parts.count == 2 && parts[0] == parts[1] && parts[1] > 0
        }

        return pods.first { normalizedStatus($0) == "running" && hasAllContainersReady($0) }
            ?? pods.first { normalizedStatus($0) == "running" }
            ?? pods.first { ["succeeded", "completed"].contains(normalizedStatus($0)) }
            ?? pods.first
    }

    public func clearAuthDoctorOutput() {
        guard !state.isRunningAuthDoctor else { return }
        state.clearAuthDoctorChecks()
    }

    public func refreshKubernetesRequestMetricsSummary() {
        guard !isRefreshingKubernetesRequestMetricsSummary else {
            shouldRefreshKubernetesRequestMetricsSummaryAgain = true
            return
        }
        isRefreshingKubernetesRequestMetricsSummary = true

        Task { @MainActor [weak self] in
            guard let self else { return }
            repeat {
                self.shouldRefreshKubernetesRequestMetricsSummaryAgain = false
                let report = await self.stableSelectedContextRequestMetricsReport()
                self.kubernetesRequestMetricsSummary = KubernetesRequestMetricsDebugPresentation(report: report)
            } while self.shouldRefreshKubernetesRequestMetricsSummaryAgain
            self.isRefreshingKubernetesRequestMetricsSummary = false
        }
    }

    public func useSelectedRBACResourceForCanI() {
        guard let resource = state.selectedRBACResource else { return }
        rbacCanIVerb = "list"
        rbacCanIResource = KubernetesRESTPath.resourceName(for: resource.kind)
        rbacCanIApiGroup = resource.kind.rbacAPIGroup ?? ""
        rbacCanISubresource = ""
        rbacCanIScope = resource.kind.isNamespaced ? .namespace : .cluster
        rbacCanIResult = nil
    }

    public func useRBACCanIPreset(
        verb: String,
        resource: String,
        apiGroup: String?,
        subresource: String?,
        scope: RBACCanIScope
    ) {
        rbacCanIVerb = verb.trimmingCharacters(in: .whitespacesAndNewlines)
        rbacCanIResource = resource.trimmingCharacters(in: .whitespacesAndNewlines)
        rbacCanIApiGroup = apiGroup?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        rbacCanISubresource = subresource?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        rbacCanIScope = scope
        rbacCanIResult = nil
    }

    public func runRBACCanISimulator() {
        guard !isRunningRBACCanI else { return }
        let language = RuneLanguage.current
        guard let context = state.selectedContext else {
            rbacCanIResult = RBACCanIResult(
                request: currentRBACCanIRequest(),
                allowed: nil,
                errorMessage: language.text(.rbacCanISelectContext)
            )
            return
        }

        let request = currentRBACCanIRequest()
        guard !request.verb.isEmpty else {
            rbacCanIResult = RBACCanIResult(request: request, allowed: nil, errorMessage: language.text(.rbacCanIEnterVerb))
            return
        }
        guard !request.resource.isEmpty else {
            rbacCanIResult = RBACCanIResult(request: request, allowed: nil, errorMessage: language.text(.rbacCanIEnterResource))
            return
        }
        if request.scope == .namespace, request.reviewNamespace == nil {
            rbacCanIResult = RBACCanIResult(request: request, allowed: nil, errorMessage: language.text(.rbacCanISelectNamespace))
            return
        }

        state.clearError()
        rbacCanIResult = nil
        isRunningRBACCanI = true
        let sources = state.kubeConfigSources
        let requestID = UUID()
        latestRBACCanIRequestID = requestID

        rbacCanITask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer {
                if self.latestRBACCanIRequestID == requestID {
                    self.isRunningRBACCanI = false
                    self.rbacCanITask = nil
                }
            }

            do {
                let allowed = try await self.rbacCanICheck(
                    sources,
                    context,
                    request.reviewNamespace,
                    request.verb,
                    request.resource,
                    request.apiGroup,
                    request.subresource
                )
                guard self.rbacCanIRequestIsCurrent(
                    requestID: requestID,
                    sources: sources,
                    context: context,
                    request: request
                ) else { return }
                self.rbacCanIResult = RBACCanIResult(request: request, allowed: allowed, errorMessage: nil)
            } catch {
                guard self.rbacCanIRequestIsCurrent(
                    requestID: requestID,
                    sources: sources,
                    context: context,
                    request: request
                ) else { return }
                self.rbacCanIResult = RBACCanIResult(
                    request: request,
                    allowed: nil,
                    errorMessage: error.localizedDescription
                )
            }
        }
    }

    func invalidateRBACCanIRun() {
        latestRBACCanIRequestID = UUID()
        rbacCanITask?.cancel()
        rbacCanITask = nil
        isRunningRBACCanI = false
        rbacCanIResult = nil
    }

    private func rbacCanIRequestIsCurrent(
        requestID: UUID,
        sources: [KubeConfigSource],
        context: KubeContext,
        request: RBACCanIRequest
    ) -> Bool {
        let namespace = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        let normalizedNamespace = namespace.isEmpty ? nil : namespace
        return !Task.isCancelled
            && latestRBACCanIRequestID == requestID
            && state.kubeConfigSources == sources
            && state.selectedContext == context
            && normalizedNamespace == request.namespace
            && currentRBACCanIRequest() == request
    }

    private func currentRBACCanIRequest() -> RBACCanIRequest {
        RBACCanIRequest(
            namespace: state.selectedNamespace,
            verb: rbacCanIVerb,
            resource: rbacCanIResource,
            apiGroup: rbacCanIApiGroup,
            subresource: rbacCanISubresource,
            scope: rbacCanIScope
        )
    }
}
