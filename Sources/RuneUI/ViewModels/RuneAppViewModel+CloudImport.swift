import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func cloudKubeConfigCommandPreview(for request: CloudKubeConfigImportRequest) -> String {
        do {
            return try cloudKubeConfigImporter.commandPreview(for: request).displayCommand
        } catch {
            return error.localizedDescription
        }
    }

    public func runCloudKubeConfigImport(_ request: CloudKubeConfigImportRequest) {
        guard !isRunningCloudKubeConfigImport,
              !isSigningInToAzure,
              !isConnectingNativeKubernetesAuth,
              cloudKubeConfigImportTask == nil else { return }
        guard !isPreparingKubeConfigImport,
              !isCommittingKubeConfigImport,
              !isKubeConfigImportConfirmationPending else {
            return
        }
        isRunningCloudKubeConfigImport = true
        let outputID = UUID()
        cloudKubeConfigOutputID = outputID
        cloudKubeConfigImportDiagnostic = nil
        cloudKubeConfigImportOutput = ""
        if state.lastError != nil {
            state.clearError()
        }
        cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.runningStatus(for: request.provider)
        appendCloudKubeConfigImportOutput("$ \(cloudKubeConfigCommandPreview(for: request))\n")
        cloudKubeConfigImportTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer {
                self.isRunningCloudKubeConfigImport = false
                self.cloudKubeConfigImportTask = nil
            }
            var temporaryDirectory: URL?
            do {
                let isolated = try self.isolatedCloudKubeConfigImportRequest(request)
                temporaryDirectory = isolated.directory
                let result = try await self.cloudKubeConfigImporter.importCluster(
                    isolated.request,
                    onOutput: { [weak self] chunk in
                        Task { @MainActor [weak self] in
                            guard let self, self.cloudKubeConfigOutputID == outputID else { return }
                            self.appendCloudKubeConfigImportOutput(chunk.text)
                        }
                    }
                )
                try Task.checkCancellation()
                if let failure = AddClusterCloudImportWorkflow.blockingFailure(in: result.reviews) {
                    self.discardPendingKubeConfigImport(clearReview: false)
                    self.kubeConfigImportReviews = result.reviews
                    self.kubeConfigImportReviewMode = .report
                    self.syncKubeConfigImportContextMetadataDrafts(from: result.reviews)
                    self.state.setAuthDoctorChecks(failure.checks)
                    self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.failedStatus()
                    self.cloudKubeConfigImportDiagnostic = AddClusterCloudImportWorkflow.blockedReviewDiagnostic(
                        for: request.provider,
                        failure: failure
                    )
                    self.diagnostics.log("cloud kubeconfig import blocked by review")
                    if let temporaryDirectory {
                        try? FileManager.default.removeItem(at: temporaryDirectory)
                    }
                    return
                }

                guard !result.discoveredURLs.isEmpty else {
                    throw CloudKubeConfigImportError.noKubeconfigDiscovered(command: result.command.displayCommand)
                }
                let payloads = try result.discoveredURLs.map { url in
                    (
                        raw: try String(contentsOf: url, encoding: .utf8),
                        sourceName: url.lastPathComponent,
                        sourceURL: Optional(url)
                    )
                }
                try await self.importKubeConfigPayloads(
                    payloads,
                    logLabel: "runCloudKubeConfigImport",
                    origin: .init(source: .guidedCLI, provider: CloudAccountProvider.allCases.first { $0.clusterProvider == request.provider }),
                    temporaryDirectories: temporaryDirectory.map { [$0] } ?? []
                )
                try Task.checkCancellation()
                temporaryDirectory = nil
                self.pendingCloudKubeConfigProvider = request.provider
                self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.readyForReviewStatus(for: request.provider)
                self.cloudKubeConfigImportDiagnostic = nil
            } catch where error is CancellationError || Task.isCancelled {
                self.cloudKubeConfigOutputID = nil
                self.discardPendingKubeConfigImport(clearReview: true)
                if let temporaryDirectory {
                    Task.detached {
                        try? await Task.sleep(nanoseconds: 750_000_000)
                        try? FileManager.default.removeItem(at: temporaryDirectory)
                    }
                }
                self.cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportCancelledStatus)
                self.cloudKubeConfigImportDiagnostic = nil
                self.diagnostics.log("cloud kubeconfig import cancelled")
            } catch {
                if let temporaryDirectory {
                    try? FileManager.default.removeItem(at: temporaryDirectory)
                }
                self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.failedStatus()
                self.cloudKubeConfigImportDiagnostic = AddClusterCloudImportWorkflow.diagnostic(for: error, provider: request.provider)
                self.state.setAuthDoctorChecks(AddClusterCloudImportWorkflow.cloudLoginFailureChecks(for: request.provider))
                self.diagnostics.log("cloud kubeconfig import failed: \(error.runeSupportDescription)")
            }
        }
    }

    public func cancelCloudKubeConfigImport() {
        // Native imports share the cloud busy flag and the sheet's Cancel action.
        if isRunningNativeCloudClusterImport {
            cancelNativeCloudClusterImport()
            return
        }
        guard isRunningCloudKubeConfigImport else { return }
        cloudKubeConfigOutputID = nil
        cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportCancellingStatus)
        cloudKubeConfigImportTask?.cancel()
    }

    public func signInToAzureAndRetry(_ request: CloudKubeConfigImportRequest) {
        guard request.provider == .aks else { return }
        guard !isSigningInToAzure,
              !isRunningCloudKubeConfigImport,
              !isConnectingNativeKubernetesAuth,
              !isPreparingKubeConfigImport,
              !isCommittingKubeConfigImport,
              !isKubeConfigImportConfirmationPending else { return }

        let signInID = UUID()
        let runner = azureCLISignInRunner
        isSigningInToAzure = true
        activeAzureCLISignInID = signInID
        cloudKubeConfigOutputID = nil
        cloudKubeConfigImportDiagnostic = nil
        cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportAzureSignInWaitingStatus)
        cloudKubeConfigImportOutput = "$ az login\n\(RuneLanguage.current.text(.cloudImportAzureSignInBrowserHint))\n"
        state.clearError()

        let task = Task { @MainActor [weak self] in
            guard let self else { return }
            do {
                try await runner.signIn()
                try Task.checkCancellation()
                guard self.activeAzureCLISignInID == signInID else { return }
                self.azureCLISignInTask = nil
                self.activeAzureCLISignInID = nil
                self.isSigningInToAzure = false
                self.cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportAzureSignInCompleteStatus)
                self.runCloudKubeConfigImport(request)
            } catch is CancellationError {
                guard self.activeAzureCLISignInID == signInID else { return }
                self.azureCLISignInTask = nil
                self.activeAzureCLISignInID = nil
                self.isSigningInToAzure = false
                self.cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportAzureSignInCancelledStatus)
            } catch {
                guard self.activeAzureCLISignInID == signInID else { return }
                self.azureCLISignInTask = nil
                self.activeAzureCLISignInID = nil
                self.isSigningInToAzure = false
                self.cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportAzureSignInFailedStatus)
                self.cloudKubeConfigImportDiagnostic = AddClusterCloudImportWorkflow.azureSignInDiagnostic(
                    for: error
                )
                self.diagnostics.log("Azure CLI sign-in failed")
            }
        }
        azureCLISignInTask = task
    }

    public func cancelAzureCLISignIn() {
        guard isSigningInToAzure else { return }
        activeAzureCLISignInID = nil
        let task = azureCLISignInTask
        azureCLISignInTask = nil
        isSigningInToAzure = false
        cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportAzureSignInCancelledStatus)
        task?.cancel()
    }

    public func runNativeEKSClusterImport(
        clusterName: String,
        region: String,
        accessKeyID: String,
        secretAccessKey: String,
        sessionToken: String = ""
    ) {
        guard admitNativeCloudClusterImport(provider: .eks) else { return }
        do {
            let request = AWSEKSClusterImportRequest(
                clusterName: clusterName,
                region: region
            )
            let credentials = try AWSEKSCredentials(
                accessKeyID: accessKeyID,
                secretAccessKey: secretAccessKey,
                sessionToken: sessionToken.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                    ? nil
                    : sessionToken
            )
            let importer = nativeCloudClusterImporter
            beginNativeCloudClusterImport(
                provider: .eks,
                credential: .eks(credentials: credentials)
            ) {
                try await importer.importEKS(request, credentials: credentials)
            }
        } catch {
            failNativeCloudClusterImport(error, provider: .eks)
        }
    }

    public func runNativeAKSClusterImport(
        subscriptionID: String,
        resourceGroup: String,
        clusterName: String,
        tenantID: String,
        clientID: String,
        clientSecret: String
    ) {
        guard admitNativeCloudClusterImport(provider: .aks) else { return }
        do {
            let request = try AKSNativeClusterImportRequest(
                subscriptionID: subscriptionID,
                resourceGroup: resourceGroup,
                clusterName: clusterName,
                tenantID: tenantID,
                clientID: clientID
            )
            let importer = nativeCloudClusterImporter
            beginNativeCloudClusterImport(
                provider: .aks,
                credential: .aks(clientSecret: clientSecret, cluster: request)
            ) {
                try await importer.importAKS(request, clientSecret: clientSecret)
            }
        } catch {
            failNativeCloudClusterImport(error, provider: .aks)
        }
    }

    public func chooseAndRunNativeGKEClusterImport(
        projectID: String,
        location: String,
        clusterName: String
    ) {
        guard admitNativeCloudClusterImport(provider: .gke) else { return }
        let request = GKENativeClusterImportRequest(
            projectID: projectID,
            location: location,
            clusterName: clusterName
        )

        isConnectingNativeKubernetesAuth = true
        isRunningCloudKubeConfigImport = true
        isRunningNativeCloudClusterImport = true
        cloudKubeConfigOutputID = nil
        cloudKubeConfigImportDiagnostic = nil
        cloudKubeConfigImportOutput = ""
        if state.lastError != nil { state.clearError() }
        cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportChooseGoogleServiceAccountStatus)
        nativeKubernetesAuthStatus = RuneLanguage.current.text(.cloudImportChooseGoogleServiceAccountStatus)
        let reservation = UUID()
        nativeGKEImportPickerReservation = reservation
        gkeCredentialFilePicker.beginSelection { [weak self] selection in
            guard let self else { return }
            guard self.releaseNativeGKEImportPickerReservation(reservation) else { return }
            switch selection {
            case .cancelled:
                self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.nativeCancelledStatus(for: .gke)
                self.cloudKubeConfigImportDiagnostic = nil
                self.nativeKubernetesAuthStatus = nil
            case .selected(let data):
                let importer = self.nativeCloudClusterImporter
                self.beginNativeCloudClusterImport(
                    provider: .gke,
                    credential: .gke(serviceAccountJSON: data)
                ) {
                    try await importer.importGKE(request, serviceAccountJSON: data)
                }
            case .failed(let error):
                self.failNativeCloudClusterImport(error, provider: .gke)
            }
        }
    }

    public func cancelNativeCloudClusterImport() {
        if let reservation = nativeGKEImportPickerReservation {
            guard releaseNativeGKEImportPickerReservation(reservation) else { return }
            gkeCredentialFilePicker.cancelSelection()
            cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.nativeCancelledStatus(for: .gke)
            cloudKubeConfigImportDiagnostic = nil
            nativeKubernetesAuthStatus = nil
            return
        }
        guard isRunningNativeCloudClusterImport else { return }
        cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportCancellingNativeStatus)
        nativeKubernetesAuthStatus = nil
        nativeCloudClusterImportTask?.cancel()
    }

    private func admitNativeCloudClusterImport(provider _: CloudKubeConfigProvider) -> Bool {
        guard !isRunningCloudKubeConfigImport,
              !isSigningInToAzure,
              !isRunningNativeCloudClusterImport,
              !isConnectingNativeKubernetesAuth,
              nativeGKEImportPickerReservation == nil else {
            return false
        }
        guard !isPreparingKubeConfigImport,
              !isCommittingKubeConfigImport,
              !isKubeConfigImportConfirmationPending else {
            return false
        }
        return true
    }

    private func releaseNativeGKEImportPickerReservation(_ reservation: UUID) -> Bool {
        guard nativeGKEImportPickerReservation == reservation else { return false }
        nativeGKEImportPickerReservation = nil
        isConnectingNativeKubernetesAuth = false
        isRunningNativeCloudClusterImport = false
        isRunningCloudKubeConfigImport = false
        return true
    }

    private func beginNativeCloudClusterImport(
        provider: CloudKubeConfigProvider,
        credential: PendingNativeCloudCredential,
        operation: @escaping @Sendable () async throws -> NativeCloudClusterImportResult
    ) {
        guard admitNativeCloudClusterImport(provider: provider) else { return }
        isRunningCloudKubeConfigImport = true
        isRunningNativeCloudClusterImport = true
        cloudKubeConfigOutputID = nil
        pendingNativeCloudCredential = nil
        cloudKubeConfigImportDiagnostic = nil
        cloudKubeConfigImportOutput = ""
        if state.lastError != nil { state.clearError() }
        cloudKubeConfigImportStatus = RuneLanguage.current.text(.cloudImportConnectingNativeStatus)

        nativeCloudClusterImportTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer {
                self.nativeCloudClusterImportTask = nil
                self.isRunningNativeCloudClusterImport = false
                self.isRunningCloudKubeConfigImport = false
            }
            do {
                let result = try await operation()
                try Task.checkCancellation()
                guard result.provider == provider else {
                    throw RuneError.invalidInput(message: RuneLanguage.current.text(.cloudImportUnexpectedResultError))
                }
                try await self.importKubeConfigPayloads(
                    [(raw: result.rawKubeConfig, sourceName: result.sourceName, sourceURL: nil)],
                    logLabel: "runNativeCloudClusterImport",
                    origin: .init(source: .advancedStaticCredential, provider: CloudAccountProvider.allCases.first { $0.clusterProvider == provider })
                )
                try Task.checkCancellation()
                self.pendingNativeCloudCredential = credential
                self.pendingCloudKubeConfigProvider = provider
                self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.nativeReadyForReviewStatus(for: provider)
                self.cloudKubeConfigImportDiagnostic = nil
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.cloudImportNativeReadyAuthStatus)
            } catch where error is CancellationError || Task.isCancelled {
                self.discardPendingKubeConfigImport(clearReview: true)
                self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.nativeCancelledStatus(for: provider)
                self.cloudKubeConfigImportDiagnostic = nil
                self.nativeKubernetesAuthStatus = nil
            } catch {
                self.pendingNativeCloudCredential = nil
                self.failNativeCloudClusterImport(error, provider: provider)
            }
        }
    }

    private func failNativeCloudClusterImport(
        _ error: Error,
        provider: CloudKubeConfigProvider
    ) {
        let diagnostic = AddClusterCloudImportWorkflow.nativeDiagnostic(
            for: error,
            provider: provider
        )
        cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.failedStatus()
        cloudKubeConfigImportDiagnostic = diagnostic
        nativeKubernetesAuthStatus = RuneLanguage.current.text(.cloudImportNativeFailedAuthStatus)
        state.setAuthDoctorChecks(
            AddClusterCloudImportWorkflow.nativeImportFailureChecks(
                for: provider,
                diagnostic: diagnostic
            )
        )
        diagnostics.log("native cloud import failed provider=\(provider.rawValue) classification=\(diagnostic.supportFields.classification)")
    }

    private func isolatedCloudKubeConfigImportRequest(
        _ request: CloudKubeConfigImportRequest
    ) throws -> (request: CloudKubeConfigImportRequest, directory: URL) {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("RuneCloudImport.\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(
            at: directory,
            withIntermediateDirectories: false,
            attributes: [.posixPermissions: 0o700]
        )
        try FileManager.default.setAttributes([.posixPermissions: 0o700], ofItemAtPath: directory.path)
        let target = directory.appendingPathComponent("config", isDirectory: false).path
        return (
            CloudKubeConfigImportRequest(
                provider: request.provider,
                clusterName: request.clusterName,
                regionOrLocation: request.regionOrLocation,
                resourceGroup: request.resourceGroup,
                projectID: request.projectID,
                profileOrSubscription: request.profileOrSubscription,
                roleARN: request.roleARN,
                targetKubeconfigPath: target,
                overwriteExisting: request.overwriteExisting
            ),
            directory
        )
    }

    public func clearCloudKubeConfigImportStatus() {
        guard !isRunningCloudKubeConfigImport, !isSigningInToAzure else { return }
        cloudKubeConfigOutputID = nil
        cloudKubeConfigImportStatus = nil
        cloudKubeConfigImportDiagnostic = nil
        cloudKubeConfigImportOutput = ""
    }

    private var canStartNativeCredentialOperation: Bool {
        !isConnectingNativeKubernetesAuth
            && !isPreparingKubeConfigImport
            && !isCommittingKubeConfigImport
            && !isKubeConfigImportConfirmationPending
            && !isRunningCloudKubeConfigImport
            && !isSigningInToAzure
            && !isRunningNativeCloudClusterImport
            && nativeCloudClusterImportTask == nil
            && nativeGKEImportPickerReservation == nil
            && nativeGKECredentialConnectPickerReservation == nil
    }

    /// Binds explicit AWS IAM/session credentials to the selected imported EKS context.
    /// Secret material is written to Keychain by the native auth provider and is never
    /// written back to kubeconfig or diagnostics.
    public func connectSelectedEKSNativeAuth(
        accessKeyID: String,
        secretAccessKey: String,
        sessionToken: String = "",
        expiration: Date? = nil
    ) {
        guard canStartNativeCredentialOperation else { return }
        do {
            let request = try selectedNativeCredentialRequest(expectedProvider: .awsEKS)
            connectEKSNativeAuth(
                request: request,
                accessKeyID: accessKeyID,
                secretAccessKey: secretAccessKey,
                sessionToken: sessionToken,
                expiration: expiration
            )
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "AWS"])
            diagnostics.log("native AWS auth context selection failed: \(error.runeSupportDescription)")
            state.setError(error)
        }
    }

    /// Binds AWS credentials to one explicit EKS context. The provider check happens
    /// before secret values are validated, persisted, or passed to a provider.
    public func connectEKSNativeAuth(
        request: KubernetesNativeCredentialRequest,
        accessKeyID: String,
        secretAccessKey: String,
        sessionToken: String = "",
        expiration: Date? = nil
    ) {
        guard canStartNativeCredentialOperation else { return }
        do {
            try validateNativeCredentialRequest(request, expectedProvider: .awsEKS)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "AWS"])
            diagnostics.log("native AWS auth request validation failed: \(error.runeSupportDescription)")
            state.setError(error)
            return
        }
        let accessKeyID = accessKeyID.trimmingCharacters(in: .whitespacesAndNewlines)
        let secretAccessKey = secretAccessKey.trimmingCharacters(in: .whitespacesAndNewlines)
        let sessionToken = sessionToken.trimmingCharacters(in: .whitespacesAndNewlines)
        isConnectingNativeKubernetesAuth = true
        nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectingAWS)
        if state.lastError != nil { state.clearError() }

        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.isConnectingNativeKubernetesAuth = false }
            var profileWasSaved = false
            do {
                let credentials = try AWSEKSCredentials(
                    accessKeyID: accessKeyID,
                    secretAccessKey: secretAccessKey,
                    sessionToken: sessionToken.isEmpty ? nil : sessionToken,
                    expiration: expiration
                )
                try await self.nativeAuthConfigurator.bindAWSCredentials(
                    to: request,
                    credentials: credentials,
                    displayName: "AWS EKS"
                )
                profileWasSaved = true
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthVerifyingStatus, ["provider": "AWS"])
                try await self.reloadContexts()
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectedStatus, ["provider": "AWS"])
                if !UserDefaults.standard.runeSimpleMode {
                    self.runAuthDoctor()
                }
            } catch {
                guard !Self.isBenignCancellationError(error) else {
                    self.nativeKubernetesAuthStatus = profileWasSaved
                        ? RuneLanguage.current.text(.nativeAuthVerificationSupersededStatus, ["provider": "AWS"])
                        : nil
                    return
                }
                self.nativeKubernetesAuthStatus = profileWasSaved
                    ? RuneLanguage.current.text(.nativeAuthVerificationFailedStatus, ["provider": "AWS"])
                    : RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "AWS"])
                self.diagnostics.log("native AWS auth connection failed: \(error.runeSupportDescription)")
                self.state.setError(error)
            }
        }
    }

    /// Binds an Azure service-principal secret to a selected kubelogin context whose
    /// non-secret tenant, audience, and client identifiers remain in kubeconfig.
    public func connectSelectedAKSNativeAuth(clientSecret: String) {
        guard canStartNativeCredentialOperation else { return }
        do {
            let request = try selectedNativeCredentialRequest(expectedProvider: .azureKubelogin)
            connectAKSNativeAuth(request: request, clientSecret: clientSecret)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Azure"])
            diagnostics.log("native Azure auth context selection failed: \(error.runeSupportDescription)")
            state.setError(error)
        }
    }

    /// Binds an Azure service-principal secret to one explicit kubelogin context.
    public func connectAKSNativeAuth(
        request: KubernetesNativeCredentialRequest,
        clientSecret: String
    ) {
        guard canStartNativeCredentialOperation else { return }
        do {
            try validateNativeCredentialRequest(request, expectedProvider: .azureKubelogin)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Azure"])
            diagnostics.log("native Azure auth request validation failed: \(error.runeSupportDescription)")
            state.setError(error)
            return
        }
        isConnectingNativeKubernetesAuth = true
        nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectingAzure)
        if state.lastError != nil { state.clearError() }

        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.isConnectingNativeKubernetesAuth = false }
            var profileWasSaved = false
            do {
                try await self.nativeAuthConfigurator.bindAKSServicePrincipal(
                    to: request,
                    clientSecret: clientSecret,
                    displayName: "Azure AKS"
                )
                profileWasSaved = true
                self.invalidateChecksAfterCredentialChange(request)
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthVerifyingStatus, ["provider": "Azure"])
                try await self.reloadContexts()
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectedStatus, ["provider": "Azure"])
                if !UserDefaults.standard.runeSimpleMode {
                    self.runAuthDoctor()
                }
            } catch {
                guard !Self.isBenignCancellationError(error) else {
                    self.nativeKubernetesAuthStatus = profileWasSaved
                        ? RuneLanguage.current.text(.nativeAuthVerificationSupersededStatus, ["provider": "Azure"])
                        : nil
                    return
                }
                self.nativeKubernetesAuthStatus = profileWasSaved
                    ? RuneLanguage.current.text(.nativeAuthVerificationFailedStatus, ["provider": "Azure"])
                    : RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Azure"])
                self.diagnostics.log("native Azure auth connection failed: \(error.runeSupportDescription)")
                self.state.setError(error)
            }
        }
    }

    /// Opens a user-mediated App Sandbox file panel, reads one bounded service-account
    /// document, and immediately moves it into Keychain through the native provider.
    public func chooseAndConnectSelectedGKENativeAuth() {
        guard canStartNativeCredentialOperation else { return }
        do {
            let request = try selectedNativeCredentialRequest(expectedProvider: .googleGKE)
            chooseAndConnectGKENativeAuth(request: request)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthSelectCompatibleContext, ["provider": "Google GKE"])
            state.setError(error)
        }
    }

    /// Opens the service-account picker for one explicit GKE request. Provider
    /// validation precedes panel construction so mismatched sheets cannot prompt.
    public func chooseAndConnectGKENativeAuth(request: KubernetesNativeCredentialRequest) {
        guard canStartNativeCredentialOperation else { return }
        do {
            try validateNativeCredentialRequest(request, expectedProvider: .googleGKE)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Google"])
            diagnostics.log("native Google auth picker request validation failed: \(error.runeSupportDescription)")
            state.setError(error)
            return
        }
        isConnectingNativeKubernetesAuth = true
        nativeKubernetesAuthStatus = RuneLanguage.current.text(.cloudImportChooseGoogleServiceAccountStatus)
        let reservation = UUID()
        nativeGKECredentialConnectPickerReservation = reservation
        gkeCredentialFilePicker.beginSelection { [weak self] selection in
            guard let self else { return }
            guard self.releaseNativeGKECredentialConnectPickerReservation(reservation) else {
                return
            }
            switch selection {
            case .cancelled:
                self.nativeKubernetesAuthStatus = nil
            case .selected(let data):
                self.connectGKENativeAuth(request: request, serviceAccountJSON: data)
            case .failed(let error):
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Google"])
                self.state.setError(error)
            }
        }
    }

    private func releaseNativeGKECredentialConnectPickerReservation(
        _ reservation: UUID
    ) -> Bool {
        guard nativeGKECredentialConnectPickerReservation == reservation else { return false }
        nativeGKECredentialConnectPickerReservation = nil
        isConnectingNativeKubernetesAuth = false
        return true
    }

    /// Validates and binds a Google service-account document to the selected imported
    /// GKE context. The document is persisted only as a Keychain secret.
    public func connectSelectedGKENativeAuth(serviceAccountJSON: Data) {
        guard canStartNativeCredentialOperation else { return }
        do {
            let request = try selectedNativeCredentialRequest(expectedProvider: .googleGKE)
            connectGKENativeAuth(request: request, serviceAccountJSON: serviceAccountJSON)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Google"])
            diagnostics.log("native Google auth context selection failed: \(error.runeSupportDescription)")
            state.setError(error)
        }
    }

    /// Binds a Google service-account document to one explicit GKE context.
    public func connectGKENativeAuth(
        request: KubernetesNativeCredentialRequest,
        serviceAccountJSON: Data
    ) {
        guard canStartNativeCredentialOperation else { return }
        do {
            try validateNativeCredentialRequest(request, expectedProvider: .googleGKE)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Google"])
            diagnostics.log("native Google auth request validation failed: \(error.runeSupportDescription)")
            state.setError(error)
            return
        }
        isConnectingNativeKubernetesAuth = true
        nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectingGoogle)
        if state.lastError != nil { state.clearError() }

        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.isConnectingNativeKubernetesAuth = false }
            var profileWasSaved = false
            do {
                try await self.nativeAuthConfigurator.bindGCPServiceAccount(
                    to: request,
                    serviceAccountJSON: serviceAccountJSON,
                    displayName: "Google GKE"
                )
                profileWasSaved = true
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthVerifyingStatus, ["provider": "Google"])
                try await self.reloadContexts()
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthConnectedStatus, ["provider": "Google"])
                if !UserDefaults.standard.runeSimpleMode {
                    self.runAuthDoctor()
                }
            } catch {
                guard !Self.isBenignCancellationError(error) else {
                    self.nativeKubernetesAuthStatus = profileWasSaved
                        ? RuneLanguage.current.text(.nativeAuthVerificationSupersededStatus, ["provider": "Google"])
                        : nil
                    return
                }
                self.nativeKubernetesAuthStatus = profileWasSaved
                    ? RuneLanguage.current.text(.nativeAuthVerificationFailedStatus, ["provider": "Google"])
                    : RuneLanguage.current.text(.nativeAuthConnectFailedStatus, ["provider": "Google"])
                self.diagnostics.log("native Google auth connection failed: \(error.runeSupportDescription)")
                self.state.setError(error)
            }
        }
    }

    public func nativeAuthProfileStatus(
        for request: KubernetesNativeCredentialRequest
    ) async throws -> KubernetesNativeAuthProfileStatus {
        try await nativeAuthConfigurator.status(for: request)
    }

    public func disconnectSelectedNativeAuth() {
        guard canStartNativeCredentialOperation else { return }
        do {
            let request = try selectedNativeCredentialRequest(expectedProvider: nil)
            disconnectNativeAuth(request: request, expectedProvider: request.provider)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthDisconnectFailedStatus)
            state.setError(error)
        }
    }

    /// Removes only a profile whose explicit request matches the provider represented
    /// by the calling UI. This prevents one provider sheet from removing another's binding.
    public func disconnectNativeAuth(
        request: KubernetesNativeCredentialRequest,
        expectedProvider: KubernetesNativeAuthProviderKind
    ) {
        guard canStartNativeCredentialOperation else { return }
        do {
            try validateNativeCredentialRequest(request, expectedProvider: expectedProvider)
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthDisconnectFailedStatus)
            diagnostics.log("native auth disconnect request validation failed: \(error.runeSupportDescription)")
            state.setError(error)
            return
        }
        isConnectingNativeKubernetesAuth = true
        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.isConnectingNativeKubernetesAuth = false }
            do {
                try await self.nativeAuthConfigurator.removeProfile(for: request.bindingID)
                self.invalidateChecksAfterCredentialChange(request)
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthDisconnectedStatus)
            } catch {
                self.nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthDisconnectFailedStatus)
                self.state.setError(error)
            }
        }
    }

    private func invalidateChecksAfterCredentialChange(_ request: KubernetesNativeCredentialRequest) {
        guard state.selectedContext?.name == request.contextName else { return }
        invalidateClusterHealth()
        invalidateAuthDoctorRunForScopeChange()
    }

    public func clearNativeKubernetesAuthStatus() {
        guard !isConnectingNativeKubernetesAuth else { return }
        nativeKubernetesAuthStatus = nil
    }

    public func validateSelectedNativeAuthContext(for provider: KubernetesNativeAuthProviderKind) -> Bool {
        do {
            _ = try selectedNativeCredentialRequest(expectedProvider: provider)
            return true
        } catch {
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.nativeAuthSelectCompatibleContext, ["provider": provider.displayName])
            state.setError(error)
            return false
        }
    }

    func selectedNativeCredentialRequest(
        expectedProvider: KubernetesNativeAuthProviderKind?
    ) throws -> KubernetesNativeCredentialRequest {
        guard let selectedContextName = state.selectedContext?.name else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.nativeAuthSelectImportedContextError))
        }
        let analysis = try KubeConfigNativeAuthAnalyzer().analyze(sources: state.kubeConfigSources)
        if let descriptor = analysis.contexts.first(where: { $0.contextName == selectedContextName }),
           let request = descriptor.credentialRequest {
            if let expectedProvider, request.provider != expectedProvider {
                throw RuneError.invalidInput(
                    message: RuneLanguage.current.text(.nativeAuthSelectedContextProviderMismatch, [
                        "actual": request.provider.displayName,
                        "expected": expectedProvider.displayName
                    ])
                )
            }
            return request
        }
        throw RuneError.invalidInput(
            message: RuneLanguage.current.text(.nativeAuthUnsupportedContextError)
        )
    }

    private func validateNativeCredentialRequest(
        _ request: KubernetesNativeCredentialRequest,
        expectedProvider: KubernetesNativeAuthProviderKind
    ) throws {
        guard request.provider == expectedProvider else {
            throw RuneError.invalidInput(
                message: RuneLanguage.current.text(.nativeAuthRequestedContextProviderMismatch, [
                    "actual": request.provider.displayName,
                    "expected": expectedProvider.displayName
                ])
            )
        }
    }
}
