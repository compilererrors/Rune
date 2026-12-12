import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func startPortForwardForSelection() {
        let target: (PortForwardTargetKind, String)
        switch state.selectedWorkloadKind {
        case .pod:
            guard let pod = state.selectedPod else { return }
            target = (.pod, pod.name)
        case .service:
            guard let service = state.selectedService else { return }
            target = (.service, service.name)
        case .deployment, .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.portForwardUnsupportedKind)))
            return
        }

        startPortForward(targetKind: target.0, targetName: target.1)
    }

    public func startPortForward(targetKind: PortForwardTargetKind, targetName: String) {
        startPortForward(
            targetKind: targetKind,
            targetName: targetName,
            localPortInput: portForwardLocalPortInput,
            remotePortInput: portForwardRemotePortInput,
            addressInput: portForwardAddressInput
        )
    }

    private func startPortForward(
        targetKind: PortForwardTargetKind,
        targetName: String,
        localPortInput: String,
        remotePortInput: String,
        addressInput: String,
        scope explicitScope: PortForwardStartScope? = nil
    ) {
        guard let scope = explicitScope ?? currentPortForwardStartScope() else {
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.portForwardSelectContextFirst)))
            return
        }
        let navigationGeneration = deferredSelectionRestoreGeneration
        let startingSection = state.selectedSection
        let sourceFingerprint = kubeConfigSourceFingerprint(for: scope.kubeConfigSources)

        Task {
            var portForwardRowsOwnError = false
            do {
                let localPort = try parsePort(localPortInput, fieldName: RuneLanguage.current.text(.portForwardFieldLocalPort))
                let remotePort = try parsePort(remotePortInput, fieldName: RuneLanguage.current.text(.portForwardFieldRemotePort))
                let address = normalizedPortForwardAddress(addressInput)

                if let existing = activePortForwardSession(contextName: scope.context.name, address: address, localPort: localPort) {
                    if existing.targetKind != targetKind || existing.targetName != targetName || existing.namespace != scope.namespace {
                        state.upsertPortForwardSession(
                            PortForwardSession(
                                id: UUID().uuidString,
                                contextName: scope.context.name,
                                namespace: scope.namespace,
                                targetKind: targetKind,
                                targetName: targetName,
                                localPort: localPort,
                                remotePort: remotePort,
                                address: address,
                                status: .failed,
                                lastMessage: RuneLanguage.current.text(.portForwardLocalPortInUse, [
                                    "endpoint": "\(address):\(localPort)",
                                    "resource": existing.resourceLabel
                                ])
                            )
                        )
                    }
                    if portForwardStartIntentIsCurrent(
                        scope: scope,
                        sourceFingerprint: sourceFingerprint,
                        navigationGeneration: navigationGeneration,
                        startingSection: startingSection
                    ) {
                        state.clearError()
                        state.selectedSection = .terminal
                    }
                    return
                }

                let requestID = UUID()
                beginPortForwardStartRequest(id: requestID)
                portForwardRowsOwnError = true
                defer { finishPortForwardStartRequest(id: requestID) }

                let session: PortForwardSession
                if let portForwardStart {
                    session = try await portForwardStart(
                        scope.kubeConfigSources,
                        scope.context,
                        scope.namespace,
                        targetKind,
                        targetName,
                        localPort,
                        remotePort,
                        address
                    )
                } else {
                    session = try await kubeClient.startPortForward(
                        from: scope.kubeConfigSources,
                        context: scope.context,
                        namespace: scope.namespace,
                        targetKind: targetKind,
                        targetName: targetName,
                        localPort: localPort,
                        remotePort: remotePort,
                        address: address
                    ) { [weak self] session in
                        Task { @MainActor in
                            self?.state.upsertPortForwardSession(session)
                        }
                    }
                }

                if !state.portForwardSessions.contains(where: { $0.id == session.id }) {
                    state.upsertPortForwardSession(session)
                }
                if session.status != .stopped,
                   portForwardStartIntentIsCurrent(
                       scope: scope,
                       sourceFingerprint: sourceFingerprint,
                       navigationGeneration: navigationGeneration,
                       startingSection: startingSection
                   ) {
                    state.selectedSection = .terminal
                }
            } catch {
                if portForwardRowsOwnError {
                    if portForwardStartScopeIsCurrent(
                        scope,
                        sourceFingerprint: sourceFingerprint
                    ) {
                        state.clearError()
                    }
                } else if portForwardStartIntentIsCurrent(
                    scope: scope,
                    sourceFingerprint: sourceFingerprint,
                    navigationGeneration: navigationGeneration,
                    startingSection: startingSection
                ) {
                    state.setError(error)
                }
            }
        }
    }

    private func beginPortForwardStartRequest(id: UUID) {
        activePortForwardStartRequestIDs.insert(id)
        updatePortForwardStartingState()
    }

    private func finishPortForwardStartRequest(id: UUID) {
        activePortForwardStartRequestIDs.remove(id)
        updatePortForwardStartingState()
    }

    private func updatePortForwardStartingState() {
        state.isStartingPortForward = !activePortForwardStartRequestIDs.isEmpty
    }

    private func portForwardStartScopeIsCurrent(
        _ scope: PortForwardStartScope,
        sourceFingerprint: KubeConfigSourceFingerprint
    ) -> Bool {
        state.kubeConfigSources == scope.kubeConfigSources
            && kubeConfigSourceFingerprint(for: state.kubeConfigSources) == sourceFingerprint
            && state.selectedContext == scope.context
            && state.selectedNamespace == scope.namespace
    }

    private func portForwardStartIntentIsCurrent(
        scope: PortForwardStartScope,
        sourceFingerprint: KubeConfigSourceFingerprint,
        navigationGeneration: UInt64,
        startingSection: RuneSection
    ) -> Bool {
        deferredSelectionRestoreGeneration == navigationGeneration
            && state.selectedSection == startingSection
            && portForwardStartScopeIsCurrent(
                scope,
                sourceFingerprint: sourceFingerprint
            )
    }

    func currentPortForwardStartScope() -> PortForwardStartScope? {
        guard let context = state.selectedContext else { return nil }
        return PortForwardStartScope(
            kubeConfigSources: state.kubeConfigSources,
            context: context,
            namespace: state.selectedNamespace
        )
    }

    func portForwardRetryScope(for session: PortForwardSession) -> PortForwardStartScope? {
        guard !state.kubeConfigSources.isEmpty,
              !session.namespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
              let context = state.selectedContext,
              context.name == session.contextName,
              state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
                  .caseInsensitiveCompare(session.namespace.trimmingCharacters(in: .whitespacesAndNewlines)) == .orderedSame,
              state.contexts.contains(where: { $0.name == context.name }) else {
            return nil
        }
        return PortForwardStartScope(
            kubeConfigSources: state.kubeConfigSources,
            context: context,
            namespace: session.namespace
        )
    }

    private func normalizedPortForwardAddress(_ rawAddress: String? = nil) -> String {
        let trimmed = (rawAddress ?? portForwardAddressInput).trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.isEmpty ? "127.0.0.1" : trimmed
    }

    private func activePortForwardSession(contextName: String, address: String, localPort: Int) -> PortForwardSession? {
        state.portForwardSessions.first {
            $0.contextName == contextName
                && $0.address == address
                && $0.localPort == localPort
                && $0.isActiveOrStarting
        }
    }

    public func retryPortForward(_ session: PortForwardSession) {
        guard let scope = portForwardRetryScope(for: session) else {
            state.setError(
                RuneError.invalidInput(
                    message: RuneLanguage.current.text(.portForwardRetryOutsideScope)
                )
            )
            return
        }
        clearPortForwardSession(session)
        startPortForward(
            targetKind: session.targetKind,
            targetName: session.targetName,
            localPortInput: String(session.localPort),
            remotePortInput: String(session.remotePort),
            addressInput: session.address,
            scope: scope
        )
    }

    public func stopPortForward(_ session: PortForwardSession) {
        state.upsertPortForwardSession(
            PortForwardSession(
                id: session.id,
                contextName: session.contextName,
                namespace: session.namespace,
                targetKind: session.targetKind,
                targetName: session.targetName,
                localPort: session.localPort,
                remotePort: session.remotePort,
                address: session.address,
                status: .stopped,
                lastMessage: RuneLanguage.current.text(.portForwardStoppedMessage)
            )
        )
        updatePortForwardStartingState()
        Task {
            await kubeClient.stopPortForward(sessionID: session.id)
        }
    }

    public func clearPortForwardSession(_ session: PortForwardSession) {
        guard session.isInactive else { return }
        state.removePortForwardSession(id: session.id)
    }

    public func clearInactivePortForwardSessions() {
        state.removeInactivePortForwardSessions()
    }

    public func clearInactivePortForwardSessions(targetKind: PortForwardTargetKind, targetName: String, namespace: String) {
        state.removeInactivePortForwardSessions(targetKind: targetKind, targetName: targetName, namespace: namespace)
    }

    public func openPortForwardInBrowser(_ session: PortForwardSession) {
        guard let url = session.browserURL else {
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.portForwardNotConnectedYet)))
            return
        }

        portForwardBrowserOpener.open(url)
    }
}
