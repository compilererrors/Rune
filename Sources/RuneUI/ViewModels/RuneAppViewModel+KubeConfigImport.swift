import AppKit
import CryptoKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func importKubeConfig() {
        guard beginKubeConfigImportPreparation() else { return }
        Task {
            defer { isPreparingKubeConfigImport = false }
            do {
                let files = try picker.pickFiles()
                guard !files.isEmpty else { return }
                for file in files {
                    pendingKubeConfigSourceAccess.retainAccess(to: file)
                }

                let payloads = try files.map { file in
                    (
                        raw: try String(contentsOf: file, encoding: .utf8),
                        sourceName: file.lastPathComponent,
                        sourceURL: Optional(file)
                    )
                }
                try await importKubeConfigPayloads(
                    payloads,
                    logLabel: "importKubeConfig",
                    securityScopedURLs: files
                )
            } catch {
                pendingKubeConfigSourceAccess.releaseAll()
                diagnostics.log("importKubeConfig failed: \(error.runeSupportDescription)")
                state.setError(error)
            }
        }
    }

    public func importKubeConfigFromPasteboard() {
        guard let raw = NSPasteboard.general.string(forType: .string),
              !raw.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.kubeConfigImportPasteboardEmpty)))
            return
        }

        importKubeConfig(raw: raw, sourceName: "pasted-kubeconfig.yaml")
    }

    public func importKubeConfigFolder() {
        guard beginKubeConfigImportPreparation() else { return }
        Task {
            defer { isPreparingKubeConfigImport = false }
            do {
                guard let folder = try picker.pickFolder() else { return }
                pendingKubeConfigSourceAccess.retainAccess(to: folder)
                let files = try kubeConfigFiles(in: folder)
                guard !files.isEmpty else {
                    throw RuneError.invalidInput(message: RuneLanguage.current.text(.kubeConfigImportNoFilesInFolder, ["folder": folder.lastPathComponent]))
                }

                let payloads = try files.map { file in
                    (
                        raw: try String(contentsOf: file, encoding: .utf8),
                        sourceName: file.lastPathComponent,
                        sourceURL: Optional(file)
                    )
                }
                try await importKubeConfigPayloads(
                    payloads,
                    logLabel: "importKubeConfigFolder",
                    securityScopedURLs: [folder]
                )
            } catch {
                pendingKubeConfigSourceAccess.releaseAll()
                diagnostics.log("importKubeConfigFolder failed: \(error.runeSupportDescription)")
                state.setError(error)
            }
        }
    }

    public func importKubeConfig(raw: String, sourceName: String = "pasted-kubeconfig.yaml") {
        guard beginKubeConfigImportPreparation() else { return }
        Task {
            defer { isPreparingKubeConfigImport = false }
            do {
                try await importKubeConfigPayloads(
                    [(raw: raw, sourceName: sourceName, sourceURL: nil)],
                    logLabel: "importKubeConfigPaste"
                )
            } catch {
                pendingKubeConfigSourceAccess.releaseAll()
                diagnostics.log("importKubeConfigPaste failed: \(error.runeSupportDescription)")
                state.setError(error)
            }
        }
    }

    public func importManualTokenKubeConfig() {
        guard beginKubeConfigImportPreparation() else { return }
        let request = ManualTokenKubeConfigRequest(
            name: manualKubeConfigName,
            server: manualKubeConfigServer,
            namespace: manualKubeConfigNamespace,
            token: manualKubeConfigToken
        )
        clearManualKubeConfigSecret()
        Task {
            defer { isPreparingKubeConfigImport = false }
            do {
                let raw = try ManualTokenKubeConfigBuilder.buildYAML(for: request)
                try await importKubeConfigPayloads(
                    [(raw: raw, sourceName: "manual-token-kubeconfig.yaml", sourceURL: nil)],
                    logLabel: "importManualTokenKubeConfig",
                    origin: .init(source: .advancedStaticCredential)
                )
            } catch {
                pendingKubeConfigSourceAccess.releaseAll()
                diagnostics.log("importManualTokenKubeConfig failed: \(error.runeSupportDescription)")
                state.setError(error)
            }
        }
    }

    public func clearManualKubeConfigSecret() {
        manualKubeConfigToken = ""
    }

    private func beginKubeConfigImportPreparation() -> Bool {
        guard !isPreparingKubeConfigImport,
              !isCommittingKubeConfigImport,
              !isSigningInToAzure,
              !isConnectingNativeKubernetesAuth,
              !isRunningCloudKubeConfigImport else {
            state.setError(RuneError.invalidInput(
                message: RuneLanguage.current.text(.kubeConfigImportBusy)
            ))
            return false
        }
        isPreparingKubeConfigImport = true
        return true
    }

    func appendCloudKubeConfigImportOutput(_ text: String) {
        guard !text.isEmpty else { return }
        cloudKubeConfigImportOutput.append(text)
        if cloudKubeConfigImportOutput.count > Self.maximumCloudKubeConfigImportOutputCharacters {
            cloudKubeConfigImportOutput = "...\n" + cloudKubeConfigImportOutput.suffix(Self.maximumCloudKubeConfigImportOutputCharacters)
        }
    }

    private func kubeConfigFiles(in folder: URL) throws -> [URL] {
        let urls = try FileManager.default.contentsOfDirectory(
            at: folder,
            includingPropertiesForKeys: [.isRegularFileKey],
            options: [.skipsHiddenFiles]
        )

        return urls
            .filter { url in
                guard ((try? url.resourceValues(forKeys: [.isRegularFileKey]).isRegularFile) ?? false) else {
                    return false
                }

                let filename = url.lastPathComponent.lowercased()
                let ext = url.pathExtension.lowercased()
                return filename == "config" || ext == "yaml" || ext == "yml"
            }
            .sorted { $0.lastPathComponent.localizedStandardCompare($1.lastPathComponent) == .orderedAscending }
    }

    func importKubeConfigPayloads(
        _ payloads: [(raw: String, sourceName: String, sourceURL: URL?)],
        logLabel: String,
        origin: KubeConfigImportOrigin = .init(),
        securityScopedURLs: [URL] = [],
        temporaryDirectories: [URL] = []
    ) async throws {
        try Task.checkCancellation()
        guard !isCommittingKubeConfigImport else {
            throw RuneError.invalidInput(message: RuneLanguage.current.text(.kubeConfigImportBusy))
        }
        discardPendingKubeConfigImport(clearReview: false)
        for url in securityScopedURLs {
            pendingKubeConfigSourceAccess.retainAccess(to: url)
        }
        pendingKubeConfigTemporaryDirectories = temporaryDirectories
        let registrySnapshot = try loadedKubeConfigRegistrySnapshot()
        let transaction = KubeConfigImportTransaction(
            payloads: payloads.map {
                KubeConfigImportTransaction.Payload(
                    raw: $0.raw,
                    sourceName: $0.sourceName,
                    sourceURL: $0.sourceURL,
                    origin: origin
                )
            },
            logLabel: logLabel,
            existingNames: registrySnapshot.names,
            validator: kubeConfigImportValidator,
            resolver: kubeConfigDuplicateResolver
        )
        kubeConfigImportReviews = transaction.reviews
        kubeConfigImportReviewMode = .preflight
        syncKubeConfigImportContextMetadataDrafts(from: transaction.reviews)

        let resolution = try transaction.resolvingDuplicates(
            choice: kubeConfigDuplicateHandlingChoice,
            resolver: kubeConfigDuplicateResolver,
            validator: kubeConfigImportValidator
        )
        kubeConfigImportReviews = resolution.reviews
        syncKubeConfigImportContextMetadataDrafts(from: resolution.reviews)
        if let failure = AddClusterCloudImportWorkflow.blockingFailure(in: resolution.reviews) {
            state.setAuthDoctorChecks(failure.checks)
            kubeConfigImportReviewMode = .report
            throw RuneError.invalidInput(message: failure.message)
        }

        pendingKubeConfigImport = transaction
        pendingKubeConfigImportRegistrySnapshot = registrySnapshot
        isKubeConfigImportConfirmationPending = true
        canConfirmKubeConfigImport = true
        if state.lastError != nil {
            state.clearError()
        }
        diagnostics.log("\(logLabel) preflight ready payloads count=\(payloads.count)")
    }

    func refreshPendingKubeConfigImportResolution() {
        guard let transaction = pendingKubeConfigImport, !isCommittingKubeConfigImport else { return }
        do {
            let resolution = try transaction.resolvingDuplicates(
                choice: kubeConfigDuplicateHandlingChoice,
                resolver: kubeConfigDuplicateResolver,
                validator: kubeConfigImportValidator
            )
            kubeConfigImportReviews = resolution.reviews
            syncKubeConfigImportContextMetadataDrafts(from: resolution.reviews)
            canConfirmKubeConfigImport = AddClusterCloudImportWorkflow.blockingFailure(in: resolution.reviews) == nil
        } catch {
            canConfirmKubeConfigImport = false
            diagnostics.log("kubeconfig import duplicate resolution failed: \(error.runeSupportDescription)")
        }
    }

    private func loadedKubeConfigRegistrySnapshot() throws -> KubeConfigImportRegistrySnapshot {
        var names = KubeConfigNameRegistry()
        var sourceEntries: [KubeConfigImportRegistrySnapshot.SourceEntry] = []
        sourceEntries.reserveCapacity(state.kubeConfigSources.count)
        for source in state.kubeConfigSources {
            let raw = try String(contentsOf: source.url, encoding: .utf8)
            names.formUnion(try kubeConfigDuplicateResolver.names(in: raw))
            sourceEntries.append(KubeConfigImportRegistrySnapshot.SourceEntry(
                path: source.url.standardizedFileURL.path,
                contentDigest: Data(SHA256.hash(data: Data(raw.utf8)))
            ))
        }
        sourceEntries.sort { lhs, rhs in
            if lhs.path != rhs.path { return lhs.path < rhs.path }
            return lhs.contentDigest.lexicographicallyPrecedes(rhs.contentDigest)
        }
        return KubeConfigImportRegistrySnapshot(names: names, sources: sourceEntries)
    }

    public func confirmKubeConfigImport() {
        guard let transaction = pendingKubeConfigImport,
              canConfirmKubeConfigImport,
              !isCommittingKubeConfigImport else { return }
        canConfirmKubeConfigImport = false
        isCommittingKubeConfigImport = true
        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.isCommittingKubeConfigImport = false }
            do {
                let currentRegistrySnapshot = try self.loadedKubeConfigRegistrySnapshot()
                if try self.requireFreshKubeConfigImportConfirmationIfNeeded(
                    transaction: transaction,
                    currentRegistrySnapshot: currentRegistrySnapshot
                ) {
                    return
                }
                let resolution = try transaction.resolvingDuplicates(
                    choice: self.kubeConfigDuplicateHandlingChoice,
                    resolver: self.kubeConfigDuplicateResolver,
                    validator: self.kubeConfigImportValidator
                )
                if let failure = AddClusterCloudImportWorkflow.blockingFailure(in: resolution.reviews) {
                    self.state.setAuthDoctorChecks(failure.checks)
                    throw RuneError.invalidInput(message: failure.message)
                }
                let registrySnapshotAfterResolution = try self.loadedKubeConfigRegistrySnapshot()
                if registrySnapshotAfterResolution != currentRegistrySnapshot,
                   try self.requireFreshKubeConfigImportConfirmationIfNeeded(
                       transaction: transaction,
                       currentRegistrySnapshot: registrySnapshotAfterResolution
                   ) {
                    return
                }
                let publication = try self.publishKubeConfigImport(
                    resolution,
                    logLabel: transaction.logLabel
                )
                let sources = publication.sources
                guard self.pendingKubeConfigImport?.id == transaction.id else { return }
                let pendingNativeCredential = self.pendingNativeCloudCredential
                self.pendingKubeConfigImport = nil
                self.pendingKubeConfigImportRegistrySnapshot = nil
                self.pendingNativeCloudCredential = nil
                self.isKubeConfigImportConfirmationPending = false
                self.canConfirmKubeConfigImport = false
                self.kubeConfigImportReviewMode = .report
                if let provider = self.pendingCloudKubeConfigProvider {
                    self.cloudKubeConfigImportStatus = AddClusterCloudImportWorkflow.importedStatus(for: provider)
                    self.cloudKubeConfigImportDiagnostic = nil
                    self.pendingCloudKubeConfigProvider = nil
                }
                var finalNativeCredentialStatus: String?
                var nativeCredentialBindingError: Error?
                if let pendingNativeCredential {
                    do {
                        if try await self.bindPendingNativeCloudCredential(
                            pendingNativeCredential,
                            resolution: resolution
                        ) != nil {
                            finalNativeCredentialStatus = RuneLanguage.current.text(.kubeConfigImportNativeCredentialsConnected)
                        } else {
                            finalNativeCredentialStatus = RuneLanguage.current.text(.kubeConfigImportNoContextAdded)
                        }
                    } catch {
                        finalNativeCredentialStatus = RuneLanguage.current.text(.kubeConfigImportKeychainFailed)
                        nativeCredentialBindingError = error
                        self.diagnostics.log("native credential bind after import failed: \(error.runeSupportDescription)")
                        self.state.setError(error)
                    }
                }
                do {
                    if !resolution.contextNamesForPreferences.isEmpty {
                        try await self.activateCommittedKubeConfigImport(
                            sources: sources,
                            preferredContextName: resolution.preferredContextName
                        )
                    }
                } catch {
                    if Self.isBenignCancellationError(error) {
                        self.diagnostics.trace("kubeconfig.import", "activation superseded by a newer cluster reload")
                    } else {
                        self.diagnostics.log("activateCommittedKubeConfigImport failed: \(error.runeSupportDescription)")
                        self.state.setError(error)
                    }
                }
                if let finalNativeCredentialStatus {
                    self.nativeKubernetesAuthStatus = finalNativeCredentialStatus
                }
                if let nativeCredentialBindingError {
                    self.state.setError(nativeCredentialBindingError)
                }
                if publication.reusedCount > 0 {
                    self.state.setInfoNotice(
                        title: RuneLanguage.current.text(.kubeConfigImportConnectionsReused),
                        message: publication.reusedCount == 1
                            ? RuneLanguage.current.text(.kubeConfigImportReusedOne)
                            : RuneLanguage.current.text(.kubeConfigImportReusedCount, count: publication.reusedCount)
                    )
                }
            } catch {
                guard self.pendingKubeConfigImport?.id == transaction.id else { return }
                self.canConfirmKubeConfigImport = true
                self.diagnostics.log("confirmKubeConfigImport failed: \(error.runeSupportDescription)")
                self.state.setError(error)
            }
        }
    }

    private func requireFreshKubeConfigImportConfirmationIfNeeded(
        transaction: KubeConfigImportTransaction,
        currentRegistrySnapshot: KubeConfigImportRegistrySnapshot
    ) throws -> Bool {
        guard pendingKubeConfigImportRegistrySnapshot != currentRegistrySnapshot else {
            return false
        }

        let refreshedTransaction = KubeConfigImportTransaction(
            payloads: transaction.payloads,
            logLabel: transaction.logLabel,
            existingNames: currentRegistrySnapshot.names,
            validator: kubeConfigImportValidator,
            resolver: kubeConfigDuplicateResolver
        )
        let resolution = try refreshedTransaction.resolvingDuplicates(
            choice: kubeConfigDuplicateHandlingChoice,
            resolver: kubeConfigDuplicateResolver,
            validator: kubeConfigImportValidator
        )
        let confirmationIssue = KubeConfigImportIssue(
            id: "loaded-registry-changed-reconfirmation-required",
            severity: .warning,
            message: RuneLanguage.current.text(.kubeConfigImportReconfirmationRequired)
        )
        let refreshedReviews = resolution.reviews.map { review in
            KubeConfigImportReview(
                contexts: review.contexts,
                issues: review.issues + [confirmationIssue],
                redactedPreview: review.redactedPreview,
                sourceName: review.sourceName,
                hasDuplicateConflicts: review.hasDuplicateConflicts
            )
        }

        pendingKubeConfigImport = refreshedTransaction
        pendingKubeConfigImportRegistrySnapshot = currentRegistrySnapshot
        kubeConfigImportReviews = refreshedReviews
        kubeConfigImportReviewMode = .preflight
        syncKubeConfigImportContextMetadataDrafts(from: refreshedReviews)
        canConfirmKubeConfigImport = AddClusterCloudImportWorkflow.blockingFailure(in: refreshedReviews) == nil
        isCommittingKubeConfigImport = false
        diagnostics.log("kubeconfig import registry changed after preflight; explicit reconfirmation required")
        return true
    }

    private func bindPendingNativeCloudCredential(
        _ credential: PendingNativeCloudCredential,
        resolution: KubeConfigImportTransaction.Resolution
    ) async throws -> KubernetesNativeCredentialRequest? {
        guard !resolution.contextNamesForPreferences.isEmpty else { return nil }
        var candidates: [KubernetesNativeCredentialRequest] = []
        for payload in resolution.payloads {
            let analysis = try KubeConfigNativeAuthAnalyzer().analyze(raw: payload.raw)
            candidates.append(contentsOf: analysis.contexts.compactMap { descriptor in
                guard resolution.contextNamesForPreferences.contains(descriptor.contextName),
                      descriptor.provider == credential.provider else {
                    return nil
                }
                return descriptor.credentialRequest
            })
        }
        let request: KubernetesNativeCredentialRequest?
        if let preferredContextName = resolution.preferredContextName {
            request = candidates.first { $0.contextName == preferredContextName }
        } else if candidates.count == 1 {
            request = candidates[0]
        } else {
            request = nil
        }
        guard let request else {
            throw RuneError.invalidInput(
                message: RuneLanguage.current.text(.kubeConfigImportNativeProfileMismatch)
            )
        }

        switch credential {
        case let .aks(clientSecret, cluster):
            if let native = nativeAuthConfigurator as? any AKSNativeHealthProviding {
                try await native.bindImportedAKS(to: request, clientSecret: clientSecret, cluster: cluster)
            } else {
                try await nativeAuthConfigurator.bindAKSServicePrincipal(
                    to: request, clientSecret: clientSecret, displayName: "Azure AKS"
                )
            }
        case let .eks(credentials):
            try await nativeAuthConfigurator.bindAWSCredentials(
                to: request,
                credentials: credentials,
                displayName: "AWS EKS"
            )
        case let .gke(serviceAccountJSON):
            try await nativeAuthConfigurator.bindGCPServiceAccount(
                to: request,
                serviceAccountJSON: serviceAccountJSON,
                displayName: "Google GKE"
            )
        }
        return request
    }

    public func cancelKubeConfigImport() {
        guard !isCommittingKubeConfigImport else { return }
        let wasNativeImport = pendingNativeCloudCredential != nil
        discardPendingKubeConfigImport(clearReview: true)
        if wasNativeImport {
            cloudKubeConfigImportStatus = nil
            cloudKubeConfigImportDiagnostic = nil
            nativeKubernetesAuthStatus = RuneLanguage.current.text(.kubeConfigImportCancelledNoCredentials)
        }
    }

    func discardPendingKubeConfigImport(clearReview: Bool) {
        pendingKubeConfigSourceAccess.releaseAll()
        removePendingKubeConfigTemporaryDirectories()
        pendingKubeConfigImport = nil
        pendingKubeConfigImportRegistrySnapshot = nil
        pendingCloudKubeConfigProvider = nil
        pendingNativeCloudCredential = nil
        isKubeConfigImportConfirmationPending = false
        canConfirmKubeConfigImport = false
        if clearReview {
            kubeConfigImportReviews = []
            kubeConfigImportContextMetadataDrafts = [:]
            kubeConfigImportReviewMode = nil
        }
    }

    private func publishKubeConfigImport(
        _ resolution: KubeConfigImportTransaction.Resolution,
        logLabel: String
    ) throws -> (sources: [KubeConfigSource], reusedCount: Int) {
        defer {
            pendingKubeConfigSourceAccess.releaseAll()
            removePendingKubeConfigTemporaryDirectories()
        }
        let payloads = resolution.payloads
        let reviews = resolution.reviews

        let includedPayloads = zip(payloads, reviews).compactMap { payload, review in
            review.contexts.isEmpty ? nil : payload
        }
        let publication = try kubeConfigImportStore.publishImportedKubeConfigs(includedPayloads.map { payload in
            KubeConfigImportStorePayload(
                raw: payload.raw,
                sourceName: payload.sourceName,
                sourceURL: payload.sourceURL,
                origin: payload.origin
            )
        }, reusing: state.kubeConfigSources.map(\.url))
        let importedFiles = publication.urls
        let bookmarkPlacement: KubeConfigBookmarkPlacement = resolution.sourcePlacement == .prependNewestFirst
            ? .prependNewestFirst
            : .append
        do {
            if !importedFiles.isEmpty {
                try bookmarkManager.addKubeConfigs(urls: importedFiles, placement: bookmarkPlacement)
            }
        } catch {
            try? kubeConfigImportStore.removeImportedKubeConfigs(at: publication.createdURLs)
            throw error
        }

        kubeConfigImportReviews = reviews
        syncKubeConfigImportContextMetadataDrafts(from: reviews)
        persistKubeConfigImportContextPreferences(
            from: reviews,
            contextNames: resolution.contextNamesForPreferences
        )

        guard !importedFiles.isEmpty else { return (state.kubeConfigSources, 0) }

        let importedSources = importedFiles.map(KubeConfigSource.init(url:))
        sessionImportedKubeConfigSourcePaths.formUnion(
            importedFiles.map { $0.standardizedFileURL.path }
        )
        let orderedSources: [KubeConfigSource]
        switch resolution.sourcePlacement {
        case .append:
            orderedSources = state.kubeConfigSources + importedSources
        case .prependNewestFirst:
            orderedSources = Array(importedSources.reversed()) + state.kubeConfigSources
        }
        var seenSourcePaths = Set<String>()
        let sources = orderedSources.filter { source in
            seenSourcePaths.insert(source.url.standardizedFileURL.path).inserted
        }
        retireClusterBoundTerminalStateIfNeeded(
            from: state.kubeConfigSources,
            to: sources
        )
        state.setSources(sources)
        latestKubeConfigSourceFingerprint = kubeConfigSourceFingerprint(for: sources)
        startKubeConfigSourceSync()
        diagnostics.log("\(logLabel) loaded payloads count=\(importedFiles.count), sources count=\(sources.count)")
        return (sources, publication.reusedCount)
    }

    private func removePendingKubeConfigTemporaryDirectories() {
        let directories = pendingKubeConfigTemporaryDirectories
        pendingKubeConfigTemporaryDirectories = []
        for directory in directories {
            try? FileManager.default.removeItem(at: directory)
        }
    }

    private func activateCommittedKubeConfigImport(
        sources: [KubeConfigSource],
        preferredContextName: String?
    ) async throws {
        if !RuneExternalCommandPolicy.allowsExternalCommands {
            let nativeAnalysis = try KubeConfigNativeAuthAnalyzer().analyze(sources: sources)
            if nativeAnalysis.contexts.contains(where: { $0.exec != nil }) {
                try await reloadContextDefinitionsOnly(
                    preferredContextName: preferredContextName ?? nativeAnalysis.currentContext
                )
                if let selectedName = state.selectedContext?.name,
                   let descriptor = nativeAnalysis.contexts.first(where: { $0.contextName == selectedName }),
                   descriptor.exec != nil {
                    if let request = descriptor.credentialRequest {
                        let status = try await nativeAuthConfigurator.status(for: request)
                        if status.isConnected {
                            try await reloadContexts()
                        } else {
                            nativeKubernetesAuthStatus = RuneLanguage.current.text(.kubeConfigImportConnectProviderCredentials, ["provider": request.provider.displayName])
                        }
                    } else {
                        nativeKubernetesAuthStatus = RuneLanguage.current.text(.kubeConfigImportExecPluginUnavailable)
                    }
                    return
                }
            }
        }
        try await reloadContexts(
            loadInitialSnapshotSynchronously: true,
            preferredContextName: preferredContextName
        )
    }

    private func reloadContextDefinitionsOnly(preferredContextName: String?) async throws {
        let requestScope = beginContextListRequest(kubeConfigSources: state.kubeConfigSources)
        let loadingOperation = LoadingOperation.contextList(requestScope.requestID)
        beginLoading(loadingOperation)
        defer { endLoading(loadingOperation) }
        let previousContextName = state.selectedContext?.name
        let contexts = try await kubeContextList(requestScope.kubeConfigSources)
        guard contextListRequestIsCurrent(requestScope) else {
            throw CancellationError()
        }
        let preferredContext = preferredContextName.flatMap { preferredName in
            contexts.first { $0.name == preferredName }
        }
        let retainedContext = previousContextName.flatMap { previousName in
            contexts.first { $0.name == previousName }
        }
        let nextContext = preferredContext ?? retainedContext ?? contexts.first
        let isChangingContext = nextContext?.name != previousContextName
        if isChangingContext {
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
            pendingNamespaceRevalidationContextName = nextContext?.name
        }
        if let selected = state.selectedContext {
            rememberRecentContext(selected.name)
        }
    }

    private func persistKubeConfigImportContextPreferences(
        from reviews: [KubeConfigImportReview],
        contextNames: Set<String>? = nil
    ) {
        let contexts = reviews.flatMap(\.contexts).filter { context in
            contextNames?.contains(context.name) ?? true
        }
        var preferredNamespaces: [String: String] = [:]
        var displayMetadata: [String: ContextDisplayMetadata] = [:]
        for context in contexts {
            if let namespace = context.namespace?.trimmingCharacters(in: .whitespacesAndNewlines),
               !namespace.isEmpty {
                preferredNamespaces[context.name] = namespace
            }
            displayMetadata[context.name] = kubeConfigImportContextMetadataDrafts[context.name]
                ?? suggestedContextDisplayMetadata(for: context)
        }
        var favorites = state.favoriteContextNames
        if favoriteImportedKubeConfigContexts {
            favorites.formUnion(contexts.map(\.name))
        }
        contextPreferences.applyKubeConfigImportPreferenceBatch(KubeConfigImportPreferenceBatch(
            preferredNamespaces: preferredNamespaces,
            contextDisplayMetadata: displayMetadata,
            favoriteContextNames: favoriteImportedKubeConfigContexts ? favorites : nil
        ))
        commandPaletteContextMetadataCache.removeAll(keepingCapacity: true)
        commandPaletteContextsWithoutMetadata.removeAll(keepingCapacity: true)
        invalidateCommandPaletteResultCache()
        if favoriteImportedKubeConfigContexts {
            state.setFavoriteContextNames(favorites)
        }
    }

    func syncKubeConfigImportContextMetadataDrafts(from reviews: [KubeConfigImportReview]) {
        let contexts = reviews.flatMap(\.contexts)
        let contextNames = Set(contexts.map(\.name))
        var drafts = kubeConfigImportContextMetadataDrafts.filter { contextNames.contains($0.key) }
        for context in contexts where drafts[context.name] == nil {
            drafts[context.name] = suggestedContextDisplayMetadata(for: context)
        }
        kubeConfigImportContextMetadataDrafts = drafts
    }

    private func suggestedContextDisplayMetadata(for context: KubeConfigImportContextPreview) -> ContextDisplayMetadata {
        let provider = context.providerHint?.trimmingCharacters(in: .whitespacesAndNewlines)
        let authType = context.authType.trimmingCharacters(in: .whitespacesAndNewlines)
        var tags: [String] = []
        if let provider, !provider.isEmpty {
            tags.append(provider)
        }
        if !authType.isEmpty, authType.localizedCaseInsensitiveCompare("Unknown") != .orderedSame {
            tags.append(authType)
        }

        let providerKey = provider.map(Self.normalizedContextMetadataKey)
        let isLocalCluster = provider.map(Self.isLocalClusterProvider) ?? false
        return ContextDisplayMetadata(
            colorKey: providerKey,
            iconName: isLocalCluster ? "desktopcomputer" : (provider == nil ? nil : "cloud"),
            tags: tags,
            group: isLocalCluster ? "Local clusters" : (provider == nil ? nil : "Provider clusters")
        )
    }

    private static func normalizedContextMetadataKey(_ value: String) -> String {
        value
            .lowercased()
            .map { character -> Character in
                character.isLetter || character.isNumber ? character : "-"
            }
            .reduce(into: "") { result, character in
                if character == "-", result.last == "-" {
                    return
                }
                result.append(character)
            }
            .trimmingCharacters(in: CharacterSet(charactersIn: "-"))
    }

    private static func isLocalClusterProvider(_ provider: String) -> Bool {
        ["minikube", "kind", "k3d", "docker desktop", "orbstack"]
            .contains { $0.localizedCaseInsensitiveCompare(provider) == .orderedSame }
    }

    public func addDefaultKubeConfig() {
        Task {
            do {
                let url = Self.standardKubeConfigURL()
                let selectedURL: URL
                if Self.isAppSandboxed {
                    guard let pickedURL = try picker.pickDefaultKubeConfig(at: url) else {
                        return
                    }
                    selectedURL = pickedURL
                } else {
                    guard FileManager.default.fileExists(atPath: url.path) else {
                        throw RuneError.invalidInput(message: RuneLanguage.current.text(.kubeConfigImportDefaultNotFound, ["path": url.path]))
                    }
                    selectedURL = url
                }

                try? bookmarkManager.addKubeConfig(url: selectedURL)
                let sources = try resolvedKubeConfigSources(fallbackURLs: [selectedURL])
                retireClusterBoundTerminalStateIfNeeded(
                    from: state.kubeConfigSources,
                    to: sources
                )
                state.setSources(sources)
                latestKubeConfigSourceFingerprint = kubeConfigSourceFingerprint(for: sources)
                startKubeConfigSourceSync()
                diagnostics.log("addDefaultKubeConfig loaded \(selectedURL.path), sources count=\(sources.count)")
                try await reloadContexts()
            } catch {
                guard !Self.isBenignCancellationError(error) else {
                    diagnostics.trace("kubeconfig", "default kubeconfig reload superseded")
                    return
                }
                diagnostics.log("addDefaultKubeConfig failed: \(error.runeSupportDescription)")
                state.setError(error)
            }
        }
    }

    private static var isAppSandboxed: Bool {
        ProcessInfo.processInfo.environment["APP_SANDBOX_CONTAINER_ID"] != nil
    }

    private static func standardKubeConfigURL() -> URL {
        if let home = getpwuid(getuid())?.pointee.pw_dir {
            return URL(fileURLWithPath: String(cString: home))
                .appendingPathComponent(".kube", isDirectory: true)
                .appendingPathComponent("config", isDirectory: false)
        }

        return FileManager.default.homeDirectoryForCurrentUser
            .appendingPathComponent(".kube", isDirectory: true)
            .appendingPathComponent("config", isDirectory: false)
    }

    @discardableResult
    public func reviewKubeConfigImport(raw: String, sourceName: String? = nil) -> KubeConfigImportReview {
        discardPendingKubeConfigImport(clearReview: false)
        let review = kubeConfigImportValidator.validate(raw: raw, sourceName: sourceName)
        kubeConfigImportReviews = [review]
        kubeConfigImportReviewMode = .report
        syncKubeConfigImportContextMetadataDrafts(from: [review])
        return review
    }

    @discardableResult
    public func reviewLoadedKubeConfigSources() -> [KubeConfigImportReview] {
        discardPendingKubeConfigImport(clearReview: false)
        guard !state.kubeConfigSources.isEmpty else {
            let review = KubeConfigImportReview(
                contexts: [],
                issues: [
                    .init(
                        id: "kubeconfig-source-missing",
                        severity: .error,
                        message: RuneLanguage.current.text(.kubeConfigImportNoSourcesLoaded)
                    )
                ],
                redactedPreview: ""
            )
            kubeConfigImportReviews = [review]
            kubeConfigImportReviewMode = .report
            syncKubeConfigImportContextMetadataDrafts(from: [review])
            return [review]
        }

        let reviews = state.kubeConfigSources.map { source -> KubeConfigImportReview in
            do {
                let raw = try String(contentsOf: source.url, encoding: .utf8)
                return kubeConfigImportValidator.validate(raw: raw, sourceName: source.displayName)
            } catch {
                return KubeConfigImportReview(
                    contexts: [],
                    issues: [
                        .init(
                            id: "kubeconfig-source-unreadable",
                            severity: .error,
                            message: RuneLanguage.current.text(.kubeConfigImportSourceUnreadable, ["source": source.displayName])
                    )
                ],
                redactedPreview: "",
                sourceName: source.displayName
            )
            }
        }
        kubeConfigImportReviews = reviews
        kubeConfigImportReviewMode = .report
        syncKubeConfigImportContextMetadataDrafts(from: reviews)
        return reviews
    }

    public func clearKubeConfigImportReviews() {
        discardPendingKubeConfigImport(clearReview: true)
    }

    public func setKubeConfigImportContextMetadata(
        contextName: String,
        alias: String? = nil,
        colorKey: String? = nil,
        iconName: String? = nil,
        tags: [String] = [],
        group: String? = nil
    ) {
        let context = contextName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !context.isEmpty else { return }
        kubeConfigImportContextMetadataDrafts[context] = ContextDisplayMetadata(
            alias: alias,
            colorKey: colorKey,
            iconName: iconName,
            tags: tags,
            group: group
        )
    }

    public func contextDisplayMetadata(for contextName: String) -> ContextDisplayMetadata? {
        contextPreferences.loadContextDisplayMetadata(for: contextName)
    }
}
