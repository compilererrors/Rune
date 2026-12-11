import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func runAuthDoctor() {
        guard !state.isRunningAuthDoctor else { return }
        let runID = UUID()
        let scope = AuthDoctorScope(
            kubeConfigSources: state.kubeConfigSources,
            selectedContext: state.selectedContext,
            selectedNamespace: state.selectedNamespace
        )
        activeAuthDoctorRunID = runID
        state.clearError()
        state.setAuthDoctorRunning(true)
        state.setAuthDoctorChecks([
            RuneHealthCheck(id: "start", title: "Auth Doctor", status: .running, message: "Checking kubeconfig, context, auth transport, namespace access, logs, exec, and port-forward permissions.")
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
                record("demo", "Demo cluster", .passed, "The in-memory demo cluster is active. Auth Doctor skips real Kubernetes API calls in demo mode.")
                return
            }

            guard !scope.kubeConfigSources.isEmpty else {
                record("kubeconfig", "Kubeconfig", .failed, "No kubeconfig source is loaded. Import a kubeconfig or load the demo cluster.")
                return
            }
            record("kubeconfig", "Kubeconfig", .passed, "\(scope.kubeConfigSources.count) source(s) loaded.")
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
                record("contexts", "Contexts", contexts.isEmpty ? .failed : .passed, contexts.isEmpty ? "No contexts were found." : "\(contexts.count) context(s) are readable.")
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("contexts", "Contexts", .failed, "Could not read the contexts in the kubeconfig.", detail: error.localizedDescription)
                return
            }

            guard let context = scope.selectedContext ?? contexts.first else {
                record("selected-context", "Selected context", .failed, "No selected context.")
                return
            }
            record("selected-context", "Selected context", .passed, context.name)
            if let request = try? self.selectedNativeCredentialRequest(expectedProvider: nil) {
                do {
                    let status = try await self.nativeAuthConfigurator.status(for: request)
                    guard isActiveRun() else { return }
                    record(
                        "native-auth-profile",
                        "Native \(request.provider.displayName) authentication",
                        status.isConnected ? .passed : .warning,
                        status.isConnected
                            ? "A Keychain-backed native authentication profile is connected for the selected context."
                            : "The selected context needs a native \(request.provider.displayName) login in this App Store build."
                    )
                } catch {
                    guard isActiveRun() else { return }
                    record("native-auth-profile", "Native authentication", .warning, "Could not check the native provider profile for this context.", detail: error.localizedDescription)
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
                    record(id, title, .warning, "Could not verify RBAC with SelfSubjectAccessReview.", detail: error.localizedDescription)
                    return nil
                }
            }

            do {
                let defaultNamespace = try await self.kubeClient.contextNamespace(
                    from: scope.kubeConfigSources,
                    context: context
                )
                guard isActiveRun() else { return }
                record("context-namespace", "Context namespace", .passed, defaultNamespace?.isEmpty == false ? defaultNamespace! : "No default namespace in kubeconfig; Rune will resolve one.")
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("context-namespace", "Context namespace", .warning, "Could not read the context's namespace.", detail: error.localizedDescription)
            }

            do {
                let namespaces = try await self.kubeClient.listNamespaces(
                    from: scope.kubeConfigSources,
                    context: context
                )
                guard isActiveRun() else { return }
                record("namespace-list", "Namespace list", .passed, "\(namespaces.count) namespace(s) listed.")
                record("transport", "API transport", .passed, "API server, TLS/CA, proxy settings, and auth credentials worked for a live request.")
                record("exec-auth", "Kubernetes authentication", .passed, "The selected context authenticated successfully through static, native, or exec credentials.")
                await recordExecAuthCacheDiagnostic(context: context)
                guard isActiveRun() else { return }
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("namespace-list", "Namespace list", .warning, "Cannot list namespaces. Manual namespace mode can still work if RBAC allows access to a specific namespace.", detail: error.localizedDescription)
            }

            let namespace = scope.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            guard !namespace.isEmpty else {
                record("namespace", "Active namespace", .failed, "No namespace selected. Enter a namespace manually or select one from the menu.")
                return
            }
            record("namespace", "Active namespace", .passed, namespace)

            let podRBACCapabilities = [
                await recordCanI("rbac-pods-list", "RBAC pod list", namespace: namespace, verb: "list", resource: "pods"),
                await recordCanI("rbac-pod-logs", "RBAC pod logs", namespace: namespace, verb: "get", resource: "pods", subresource: "log"),
                await recordCanI("rbac-pod-exec", "RBAC pod exec", namespace: namespace, verb: "create", resource: "pods", subresource: "exec"),
                await recordCanI("rbac-port-forward", "RBAC port-forward", namespace: namespace, verb: "create", resource: "pods", subresource: "portforward")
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
                    record(result.target.id, result.target.title, .warning, "Could not verify RBAC with SelfSubjectAccessReview.", detail: errorMessage)
                }
            }

            do {
                let pods = try await self.kubeClient.listPods(
                    from: scope.kubeConfigSources,
                    context: context,
                    namespace: namespace
                )
                guard isActiveRun() else { return }
                record("pod-list", "Pod list", .passed, "\(pods.count) pod(s) readable in namespace \(namespace).")
                record("transport", "API transport", .passed, "API server, TLS/CA, proxy settings, and auth credentials worked for a live request.")
                record("exec-auth", "Exec auth", .passed, "Any kubeconfig exec/auth plugin needed for this request completed successfully.")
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
                        record("pod-logs", "Pod logs", .passed, "Logs endpoint is reachable for a pod in \(namespace).")
                    } catch {
                        guard isActiveRun() else { return }
                        recordProjectedFailure(error)
                        record("pod-logs", "Pod logs", .warning, "Could not read logs for a pod in \(namespace).", detail: error.localizedDescription)
                    }
                } else {
                    record("pod-logs", "Pod logs", .warning, "No pods found, so log access could not be verified.")
                }
            } catch {
                guard isActiveRun() else { return }
                recordProjectedFailure(error)
                record("pod-list", "Pod list", .failed, "Cannot list pods in namespace \(namespace).", detail: error.localizedDescription)
            }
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
        guard let context = state.selectedContext else {
            rbacCanIResult = RBACCanIResult(
                request: currentRBACCanIRequest(),
                allowed: nil,
                errorMessage: "Select a Kubernetes context before checking RBAC."
            )
            return
        }

        let request = currentRBACCanIRequest()
        guard !request.verb.isEmpty else {
            rbacCanIResult = RBACCanIResult(request: request, allowed: nil, errorMessage: "Enter a verb to check.")
            return
        }
        guard !request.resource.isEmpty else {
            rbacCanIResult = RBACCanIResult(request: request, allowed: nil, errorMessage: "Enter a resource to check.")
            return
        }
        if request.scope == .namespace, request.reviewNamespace == nil {
            rbacCanIResult = RBACCanIResult(request: request, allowed: nil, errorMessage: "Select or enter a namespace, or switch scope to Cluster.")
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
