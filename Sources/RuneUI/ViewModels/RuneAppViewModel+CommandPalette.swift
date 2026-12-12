import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func commandPaletteItems(query: String) -> [CommandPaletteItem] {
        let trimmedQuery = query.trimmingCharacters(in: .whitespacesAndNewlines)
        let language = RuneLanguage.current
        // Titles are built in the interface language, so a language change
        // must not reuse items cached in another one.
        let cacheKey = "\(language.rawValue):\(trimmedQuery)"
        if let cached = commandPaletteResultCache[cacheKey] {
            return cached
        }

        let items: [CommandPaletteItem]
        if let commandItems = commandPaletteCommandItems(query: trimmedQuery, language: language) {
            items = commandItems
        } else if trimmedQuery.isEmpty {
            items = commandPaletteGlobalItems(query: nil, language: language)
        } else {
            items = commandPaletteGlobalItems(query: trimmedQuery, language: language)
        }

        cacheCommandPaletteItems(items, for: cacheKey)
        return items
    }

    private func cacheCommandPaletteItems(_ items: [CommandPaletteItem], for query: String) {
        if commandPaletteResultCache[query] == nil {
            commandPaletteResultCacheOrder.append(query)
        }
        commandPaletteResultCache[query] = items

        while commandPaletteResultCacheOrder.count > Self.commandPaletteResultCacheLimit {
            let evictedQuery = commandPaletteResultCacheOrder.removeFirst()
            commandPaletteResultCache.removeValue(forKey: evictedQuery)
        }
    }

    func invalidateCommandPaletteResultCache() {
        commandPaletteResultCache.removeAll(keepingCapacity: true)
        commandPaletteResultCacheOrder.removeAll(keepingCapacity: true)
    }

    public func executeCommandPaletteItem(_ item: CommandPaletteItem) {
        guard let item = commandPaletteItemResolvedForCurrentState(item) else {
            dismissCommandPalette()
            return
        }
        if item.action.recordsCompositeNavigationCheckpoint {
            prepareNavigationMutation(trackHistory: true)
        }

        switch item.action {
        case let .section(section):
            setSection(section)
        case let .context(context):
            setContext(context)
        case let .namespace(namespace):
            diagnostics.log(
                "commandPalette namespace action context=\(state.selectedContext?.name ?? "none") from=\(state.selectedNamespace) to=\(namespace)"
            )
            setNamespace(namespace)
        case .importKubeConfig:
            importKubeConfig()
        case .reload:
            refreshCurrentView()
        case let .workspaceCommand(command):
            workspaceCommandRequest = WorkspaceCommandRequest(command: command)
        case let .logExport(action):
            switch action {
            case .saveAs:
                saveCurrentLogs()
            case .saveToExportFolder:
                saveCurrentLogsToExportFolder(openAfterSave: false)
            case .saveAndOpen:
                saveCurrentLogsToExportFolder(openAfterSave: true)
            }
        case .deleteSelectedResource:
            guard UserDefaults.standard.runeWriteSafetyShowDestructiveCommandsInCommandPalette else { return }
            requestDeleteSelectedResource()
        case let .savedWorkspace(workspace):
            openSavedWorkspace(workspace)
        case let .saveWorkspace(name):
            saveCurrentWorkspace(named: name)
        case let .toggleSavedWorkspaceFavorite(workspace):
            toggleSavedWorkspaceFavorite(workspace)
        case let .readOnly(enabled):
            setReadOnlyMode(enabled)
        case let .pod(pod):
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.pod, trackHistory: false, triggerReload: false)
            selectPod(pod, trackHistory: false)
            refreshCurrentView()
            recordNavigationCheckpoint()
        case let .deployment(deployment):
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.deployment, trackHistory: false, triggerReload: false)
            selectDeployment(deployment, trackHistory: false)
            refreshCurrentView()
            recordNavigationCheckpoint()
        case let .service(service):
            setSection(.networking, trackHistory: false, triggerReload: false)
            setWorkloadKind(.service, trackHistory: false, triggerReload: false)
            selectService(service, trackHistory: false)
            refreshCurrentView()
            recordNavigationCheckpoint()
        case let .event(event):
            setSection(.events, trackHistory: false, triggerReload: false)
            selectEvent(event, trackHistory: false)
            refreshCurrentView()
            recordNavigationCheckpoint()
        case let .helmRelease(release):
            setSection(.helm, trackHistory: false, triggerReload: true)
            selectHelmRelease(release, trackHistory: false)
            recordNavigationCheckpoint()
        case let .resourceKind(section, kind):
            setSection(section, trackHistory: false, triggerReload: false)
            setWorkloadKind(kind, trackHistory: false, triggerReload: false)
            refreshCurrentView()
            recordNavigationCheckpoint()
        case let .clusterResource(resource):
            switch resource.kind {
            case .statefulSet:
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.statefulSet, trackHistory: false, triggerReload: false)
                selectStatefulSet(resource, trackHistory: false)
            case .daemonSet:
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.daemonSet, trackHistory: false, triggerReload: false)
                selectDaemonSet(resource, trackHistory: false)
            case .job:
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.job, trackHistory: false, triggerReload: false)
                selectJob(resource, trackHistory: false)
            case .cronJob:
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.cronJob, trackHistory: false, triggerReload: false)
                selectCronJob(resource, trackHistory: false)
            case .replicaSet:
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.replicaSet, trackHistory: false, triggerReload: false)
                selectReplicaSet(resource, trackHistory: false)
            case .ingress:
                setSection(.networking, trackHistory: false, triggerReload: false)
                setWorkloadKind(.ingress, trackHistory: false, triggerReload: false)
                selectIngress(resource, trackHistory: false)
            case .endpoint:
                setSection(.networking, trackHistory: false, triggerReload: false)
                setWorkloadKind(.endpoint, trackHistory: false, triggerReload: false)
                selectEndpoint(resource, trackHistory: false)
            case .configMap:
                setSection(.config, trackHistory: false, triggerReload: false)
                setWorkloadKind(.configMap, trackHistory: false, triggerReload: false)
                selectConfigMap(resource, trackHistory: false)
            case .secret:
                setSection(.config, trackHistory: false, triggerReload: false)
                setWorkloadKind(.secret, trackHistory: false, triggerReload: false)
                selectSecret(resource, trackHistory: false)
            case .node:
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.node, trackHistory: false, triggerReload: false)
                selectNode(resource, trackHistory: false)
            case .persistentVolumeClaim:
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.persistentVolumeClaim, trackHistory: false, triggerReload: false)
                selectPersistentVolumeClaim(resource, trackHistory: false)
            case .persistentVolume:
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.persistentVolume, trackHistory: false, triggerReload: false)
                selectPersistentVolume(resource, trackHistory: false)
            case .storageClass:
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.storageClass, trackHistory: false, triggerReload: false)
                selectStorageClass(resource, trackHistory: false)
            case .horizontalPodAutoscaler:
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.horizontalPodAutoscaler, trackHistory: false, triggerReload: false)
                selectHorizontalPodAutoscaler(resource, trackHistory: false)
            case .networkPolicy:
                setSection(.networking, trackHistory: false, triggerReload: false)
                setWorkloadKind(.networkPolicy, trackHistory: false, triggerReload: false)
                selectNetworkPolicy(resource, trackHistory: false)
            case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                setSection(.rbac, trackHistory: false, triggerReload: false)
                setWorkloadKind(resource.kind, trackHistory: false, triggerReload: false)
                selectRBACResource(resource, trackHistory: false)
            default:
                break
            }
            refreshCurrentView()
            recordNavigationCheckpoint()
        }

        dismissCommandPalette()
    }

    private func commandPaletteItemResolvedForCurrentState(
        _ item: CommandPaletteItem
    ) -> CommandPaletteItem? {
        let action: CommandPaletteItem.Action
        switch item.action {
        case let .namespace(namespace):
            guard state.namespaces.contains(namespace) else {
                return nil
            }
            action = .namespace(namespace)
        case let .context(context):
            guard let current = state.contexts.first(where: { $0.name == context.name }) else {
                return nil
            }
            action = .context(current)
        case let .savedWorkspace(workspace):
            guard let current = savedWorkspaces.first(where: { $0.id == workspace.id }) else {
                return nil
            }
            action = .savedWorkspace(current)
        case let .toggleSavedWorkspaceFavorite(workspace):
            guard let current = savedWorkspaces.first(where: { $0.id == workspace.id }) else {
                return nil
            }
            action = .toggleSavedWorkspaceFavorite(current)
        case let .pod(pod):
            guard let current = state.pods.first(where: { $0.id == pod.id }) else {
                return nil
            }
            action = .pod(current)
        case let .deployment(deployment):
            guard let current = state.deployments.first(where: { $0.id == deployment.id }) else {
                return nil
            }
            action = .deployment(current)
        case let .service(service):
            guard let current = state.services.first(where: { $0.id == service.id }) else {
                return nil
            }
            action = .service(current)
        case let .event(event):
            guard let current = state.events.first(where: { $0.id == event.id }) else {
                return nil
            }
            action = .event(current)
        case let .helmRelease(release):
            guard let current = state.helmReleases.first(where: { $0.id == release.id }) else {
                return nil
            }
            action = .helmRelease(current)
        case let .clusterResource(resource):
            guard let current = currentClusterResource(matching: resource) else {
                return nil
            }
            action = .clusterResource(current)
        default:
            action = item.action
        }

        return CommandPaletteItem(
            id: item.id,
            title: item.title,
            subtitle: item.subtitle,
            symbolName: item.symbolName,
            action: action
        )
    }

    private func currentClusterResource(
        matching resource: ClusterResourceSummary
    ) -> ClusterResourceSummary? {
        let resources: [ClusterResourceSummary]
        switch resource.kind {
        case .statefulSet:
            resources = state.statefulSets
        case .daemonSet:
            resources = state.daemonSets
        case .job:
            resources = state.jobs
        case .cronJob:
            resources = state.cronJobs
        case .replicaSet:
            resources = state.replicaSets
        case .persistentVolumeClaim:
            resources = state.persistentVolumeClaims
        case .persistentVolume:
            resources = state.persistentVolumes
        case .storageClass:
            resources = state.storageClasses
        case .horizontalPodAutoscaler:
            resources = state.horizontalPodAutoscalers
        case .networkPolicy:
            resources = state.networkPolicies
        case .endpoint:
            resources = state.endpoints
        case .ingress:
            resources = state.ingresses
        case .configMap:
            resources = state.configMaps
        case .secret:
            resources = state.secrets
        case .node:
            resources = state.nodes
        case .serviceAccount:
            resources = state.serviceAccounts
        case .role:
            resources = state.rbacRoles
        case .roleBinding:
            resources = state.rbacRoleBindings
        case .clusterRole:
            resources = state.rbacClusterRoles
        case .clusterRoleBinding:
            resources = state.rbacClusterRoleBindings
        case .pod, .deployment, .service, .event:
            return nil
        }
        return resources.first(where: { $0.id == resource.id })
    }

    public func executeCommandPaletteQuery(_ query: String) {
        let normalized = query.trimmingCharacters(in: .whitespacesAndNewlines)

        if let parsedCommand = commandPaletteCommandQuery(query: normalized), !parsedCommand.remainder.isEmpty {
            switch parsedCommand.command {
            case "ns", "namespace", "namespaces":
                if let exactNamespace = namespaceOptions.first(where: {
                    $0.compare(parsedCommand.remainder, options: [.caseInsensitive, .diacriticInsensitive]) == .orderedSame
                }) {
                    diagnostics.log(
                        "commandPalette query direct namespace context=\(state.selectedContext?.name ?? "none") from=\(state.selectedNamespace) query=\(parsedCommand.remainder) matched=\(exactNamespace)"
                    )
                    setNamespace(exactNamespace)
                    dismissCommandPalette()
                    return
                }
                diagnostics.log(
                    "commandPalette query manual namespace context=\(state.selectedContext?.name ?? "none") from=\(state.selectedNamespace) query=\(parsedCommand.remainder)"
                )
                setNamespace(parsedCommand.remainder)
                dismissCommandPalette()
                return
            case "ctx", "context", "contexts":
                if let exactContext = visibleContexts.first(where: {
                    $0.name.compare(parsedCommand.remainder, options: [.caseInsensitive, .diacriticInsensitive]) == .orderedSame
                }) {
                    diagnostics.log(
                        "commandPalette query direct context from=\(state.selectedContext?.name ?? "none") query=\(parsedCommand.remainder) matched=\(exactContext.name)"
                    )
                    setContext(exactContext)
                    dismissCommandPalette()
                    return
                }
            default:
                break
            }
        }

        guard let first = commandPaletteItems(query: normalized).first else { return }
        executeCommandPaletteItem(first)
    }

    func matches(_ text: String, query: String) -> Bool {
        matches(text, tokens: commandPaletteMatchTokens(for: query))
    }

    struct CommandPaletteMatchToken {
        let normalized: String
        let asciiBytes: [UInt8]?

        init(_ value: Substring) {
            normalized = String(value)
            let bytes = Array(value.utf8)
            asciiBytes = bytes.allSatisfy { $0 < 0x80 } ? bytes : nil
        }
    }

    private func commandPaletteMatchTokens(for query: String) -> [CommandPaletteMatchToken] {
        query.lowercased().split(whereSeparator: \.isWhitespace).map(CommandPaletteMatchToken.init)
    }

    func matches(_ text: String, tokens: [CommandPaletteMatchToken]) -> Bool {
        guard !tokens.isEmpty else { return true }
        var normalizedText: String?
        return tokens.allSatisfy { token in
            if let asciiMatch = Self.asciiCaseInsensitiveContains(text, token: token) {
                return asciiMatch
            }
            if normalizedText == nil {
                normalizedText = text.lowercased()
            }
            return normalizedText?.contains(token.normalized) == true
        }
    }

    /// Returns `nil` when Unicode case folding is required. Kubernetes identifiers and
    /// aliases are overwhelmingly ASCII, so their hot search path can compare UTF-8 bytes
    /// without allocating a lowercased copy for every candidate row.
    private static func asciiCaseInsensitiveContains(_ text: String, token: CommandPaletteMatchToken) -> Bool? {
        guard let needle = token.asciiBytes else { return nil }
        guard !needle.isEmpty else { return true }

        if let contiguousResult = text.utf8.withContiguousStorageIfAvailable({ haystack in
            asciiCaseInsensitiveContains(haystack, needle: needle)
        }) {
            return contiguousResult
        }

        let haystack = Array(text.utf8)
        return haystack.withUnsafeBufferPointer {
            asciiCaseInsensitiveContains($0, needle: needle)
        }
    }

    private static func asciiCaseInsensitiveContains(
        _ haystack: UnsafeBufferPointer<UInt8>,
        needle: [UInt8]
    ) -> Bool? {
        guard haystack.allSatisfy({ $0 < 0x80 }) else { return nil }
        guard needle.count <= haystack.count else { return false }
        let finalStart = haystack.count - needle.count
        for start in 0...finalStart {
            var offset = 0
            while offset < needle.count {
                let haystackByte = lowercasedASCIIByte(haystack[start + offset])
                let needleByte = lowercasedASCIIByte(needle[offset])
                guard haystackByte == needleByte else { break }
                offset += 1
            }
            if offset == needle.count {
                return true
            }
        }
        return false
    }

    @inline(__always)
    private static func lowercasedASCIIByte(_ byte: UInt8) -> UInt8 {
        (0x41...0x5A).contains(byte) ? byte + 0x20 : byte
    }

    private func commandPaletteBaseCommandItems(language: RuneLanguage) -> [CommandPaletteItem] {
        var items = [
            CommandPaletteItem(
                id: "command:import",
                title: language.text(.paletteImportKubeconfig),
                subtitle: language.text(.paletteImportKubeconfigSubtitle),
                symbolName: "square.and.arrow.down",
                action: .importKubeConfig
            ),
            CommandPaletteItem(
                id: "command:reload",
                title: language.text(.paletteReloadClusterData),
                subtitle: language.text(.paletteReloadClusterDataSubtitle),
                symbolName: "arrow.clockwise",
                action: .reload
            ),
            commandPaletteWorkspaceCommandItem(.openLogs, alias: ":logs", language: language),
            commandPaletteWorkspaceCommandItem(.saveCurrentDetail, alias: ":save-view", language: language),
            commandPaletteWorkspaceCommandItem(.saveCurrentDetailToExportFolder, alias: ":save-folder", language: language),
            commandPaletteWorkspaceCommandItem(.saveAndOpenCurrentDetail, alias: ":save-open", language: language),
            commandPaletteLogExportItem(.saveAs, alias: ":save-logs", language: language),
            commandPaletteLogExportItem(.saveToExportFolder, alias: ":export-logs", language: language),
            commandPaletteLogExportItem(.saveAndOpen, alias: ":save-and-open-logs", language: language),
            CommandPaletteItem(
                id: "command:readonly:on",
                title: language.text(.paletteEnableReadOnly),
                subtitle: language.text(.paletteEnableReadOnlySubtitle),
                symbolName: "lock",
                action: .readOnly(true)
            ),
            CommandPaletteItem(
                id: "command:readonly:off",
                title: language.text(.paletteDisableReadOnly),
                subtitle: language.text(.paletteDisableReadOnlySubtitle),
                symbolName: "lock.open",
                action: .readOnly(false)
            )
        ]
        if let deleteItem = commandPaletteDeleteSelectedItem(alias: ":delete", language: language) {
            items.append(deleteItem)
        }
        return items
    }

    private func commandPaletteGlobalItems(query: String?, language: RuneLanguage) -> [CommandPaletteItem] {
        let limit = 160
        let queryTokens = query.map(commandPaletteMatchTokens(for:))
        var items: [CommandPaletteItem] = []
        items.reserveCapacity(limit)
        // In another language the English titles stay searchable too.
        let english: RuneLanguage? = language == .english ? nil : .english

        func append(_ item: CommandPaletteItem, englishKeywords: @autoclosure () -> String? = nil) {
            guard items.count < limit else { return }
            if let queryTokens {
                let searchText: String
                if let englishKeywords = englishKeywords() {
                    searchText = "\(item.title) \(item.subtitle) \(englishKeywords)"
                } else {
                    searchText = "\(item.title) \(item.subtitle)"
                }
                guard matches(searchText, tokens: queryTokens) else { return }
            }
            items.append(item)
        }

        func append(contentsOf candidates: [CommandPaletteItem], englishCandidates: [CommandPaletteItem]?) {
            for (index, item) in candidates.enumerated() {
                guard items.count < limit else { return }
                append(item, englishKeywords: englishCandidates.map { "\($0[index].title) \($0[index].subtitle)" })
            }
        }

        func englishText(_ key: RuneLocalizedStringKey) -> String? {
            english?.text(key)
        }

        append(
            contentsOf: commandPaletteBaseCommandItems(language: language),
            englishCandidates: english.map { commandPaletteBaseCommandItems(language: $0) }
        )
        append(
            contentsOf: savedWorkspaceCommandItems(query: "", language: language),
            englishCandidates: english.map { savedWorkspaceCommandItems(query: "", language: $0) }
        )

        for section in RuneSection.allCases {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "section:\(section.rawValue)",
                    title: section.displayTitle(in: language),
                    subtitle: language.text(.paletteSwitchSection),
                    symbolName: section.symbolName,
                    action: .section(section)
                ),
                englishKeywords: englishText(.paletteSwitchSection).map { "\(section.title) \($0)" }
            )
        }

        let switchContext = language.text(.paletteSwitchContext)
        for context in contextsIncludingEnabledDemo(state.contexts) {
            guard items.count < limit else { return items }
            append(
                commandPaletteContextItem(context, idPrefix: "context", subtitlePrefix: switchContext),
                englishKeywords: englishText(.paletteSwitchContext)
            )
        }

        let switchNamespace = language.text(.paletteSwitchNamespace)
        for namespace in state.namespaces {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "namespace:\(namespace)",
                    title: namespace,
                    subtitle: switchNamespace,
                    symbolName: "square.3.layers.3d",
                    action: .namespace(namespace)
                ),
                englishKeywords: englishText(.paletteSwitchNamespace)
            )
        }

        let openPod = language.text(.paletteOpenPod)
        for pod in state.pods.prefix(40) {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "pod:\(pod.id)",
                    title: pod.name,
                    subtitle: openPod,
                    symbolName: "cube.box",
                    action: .pod(pod)
                ),
                englishKeywords: englishText(.paletteOpenPod)
            )
        }

        let openDeployment = language.text(.paletteOpenDeployment)
        for deployment in state.deployments.prefix(40) {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "deployment:\(deployment.id)",
                    title: deployment.name,
                    subtitle: openDeployment,
                    symbolName: "shippingbox",
                    action: .deployment(deployment)
                ),
                englishKeywords: englishText(.paletteOpenDeployment)
            )
        }

        let openService = language.text(.paletteOpenService)
        for service in state.services.prefix(40) {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "service:\(service.id)",
                    title: service.name,
                    subtitle: openService,
                    symbolName: "point.3.connected.trianglepath.dotted",
                    action: .service(service)
                ),
                englishKeywords: englishText(.paletteOpenService)
            )
        }

        let openEndpoints = language.text(.paletteOpenEndpoints)
        for endpoint in state.endpoints.prefix(40) {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "endpoint:\(endpoint.id)",
                    title: endpoint.name,
                    subtitle: openEndpoints,
                    symbolName: "point.3.connected.trianglepath.dotted",
                    action: .clusterResource(endpoint)
                ),
                englishKeywords: englishText(.paletteOpenEndpoints)
            )
        }

        let openServiceAccount = language.text(.paletteOpenServiceAccount)
        for serviceAccount in state.serviceAccounts.prefix(40) {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "serviceaccount:\(serviceAccount.id)",
                    title: serviceAccount.name,
                    subtitle: openServiceAccount,
                    symbolName: "person.crop.circle.badge.checkmark",
                    action: .clusterResource(serviceAccount)
                ),
                englishKeywords: englishText(.paletteOpenServiceAccount)
            )
        }

        for release in state.helmReleases.prefix(40) {
            guard items.count < limit else { return items }
            append(
                CommandPaletteItem(
                    id: "helm:\(release.id)",
                    title: release.name,
                    subtitle: language.text(.paletteOpenHelmRelease, ["namespace": release.namespace]),
                    symbolName: "ferry",
                    action: .helmRelease(release)
                ),
                englishKeywords: english?.text(.paletteOpenHelmRelease, ["namespace": release.namespace])
            )
        }

        for event in state.events.prefix(40) {
            guard items.count < limit else { return items }
            append(CommandPaletteItem(
                id: "event:\(event.id)",
                title: "\(event.reason) (\(event.type))",
                subtitle: event.objectName,
                symbolName: "bolt.badge.clock",
                action: .event(event)
            ))
        }

        return items
    }

    func summaryText(for resource: ClusterResourceSummary) -> String {
        "\(resource.name) \(resource.namespace ?? "") \(resource.primaryText) \(resource.secondaryText)"
    }

    /// When a resource search returns no rows, still show a navigation row so the user can open the target section from the command palette.
    private func commandPaletteResourceRowsOrNavigate(rows: [CommandPaletteItem], navigate: CommandPaletteItem) -> [CommandPaletteItem] {
        if rows.isEmpty {
            [navigate]
        } else {
            rows
        }
    }

    private func commandPaletteContextItem(
        _ context: KubeContext,
        idPrefix: String,
        subtitlePrefix: String
    ) -> CommandPaletteItem {
        let metadata = cachedCommandPaletteContextMetadata(for: context.name)
        let displayName = metadata?.alias ?? context.name
        let secondaryParts = [
            metadata?.group,
            metadata?.tags.isEmpty == false ? metadata?.tags.joined(separator: ", ") : nil
        ].compactMap { $0 }
        let secondary = secondaryParts.isEmpty ? nil : secondaryParts.joined(separator: " • ")
        let subtitleParts = [
            subtitlePrefix,
            displayName == context.name ? nil : context.name,
            secondary
        ].compactMap { $0 }
        return CommandPaletteItem(
            id: "\(idPrefix):\(context.id)",
            title: displayName,
            subtitle: subtitleParts.joined(separator: " • "),
            symbolName: state.isFavorite(context) ? "star.fill" : (metadata?.iconName ?? "network"),
            action: .context(context)
        )
    }

    private func cachedCommandPaletteContextMetadata(for contextName: String) -> ContextDisplayMetadata? {
        if let metadata = commandPaletteContextMetadataCache[contextName] {
            return metadata
        }
        guard !commandPaletteContextsWithoutMetadata.contains(contextName) else { return nil }

        if let metadata = contextPreferences.loadContextDisplayMetadata(for: contextName) {
            commandPaletteContextMetadataCache[contextName] = metadata
            return metadata
        }
        commandPaletteContextsWithoutMetadata.insert(contextName)
        return nil
    }

    private func savedWorkspaceCommandItems(query: String, language: RuneLanguage = .current) -> [CommandPaletteItem] {
        let trimmed = query.trimmingCharacters(in: .whitespacesAndNewlines)
        return Array(
            savedWorkspaces
                .filter { workspace in
                    trimmed.isEmpty || matches(savedWorkspaceSearchText(workspace), query: trimmed)
                }
                .sorted { lhs, rhs in
                    if lhs.isFavorite != rhs.isFavorite {
                        return lhs.isFavorite && !rhs.isFavorite
                    }
                    return lhs.name.localizedCaseInsensitiveCompare(rhs.name) == .orderedAscending
                }
                .prefix(40)
                .map { workspace in
                    CommandPaletteItem(
                        id: "workspace:\(workspace.id)",
                        title: workspace.name,
                        subtitle: savedWorkspaceSubtitle(workspace, language: language),
                        symbolName: workspace.isFavorite ? "star.fill" : "rectangle.stack.badge.play",
                        action: .savedWorkspace(workspace)
                    )
                }
        )
    }

    private func savedWorkspaceFavoriteCommandItems(query: String, language: RuneLanguage) -> [CommandPaletteItem] {
        let trimmed = query.trimmingCharacters(in: .whitespacesAndNewlines)
        return Array(
            savedWorkspaces
                .filter { workspace in
                    trimmed.isEmpty || matches(savedWorkspaceSearchText(workspace), query: trimmed)
                }
                .sorted { lhs, rhs in
                    if lhs.isFavorite != rhs.isFavorite {
                        return !lhs.isFavorite && rhs.isFavorite
                    }
                    return lhs.name.localizedCaseInsensitiveCompare(rhs.name) == .orderedAscending
                }
                .prefix(40)
                .map { workspace in
                    CommandPaletteItem(
                        id: "workspace-favorite:\(workspace.id)",
                        title: language.text(
                            workspace.isFavorite ? .paletteUnfavoriteWorkspaceNamed : .paletteFavoriteWorkspaceNamed,
                            ["name": workspace.name]
                        ),
                        subtitle: savedWorkspaceSubtitle(workspace, language: language),
                        symbolName: workspace.isFavorite ? "star.slash" : "star",
                        action: .toggleSavedWorkspaceFavorite(workspace)
                    )
                }
        )
    }

    private func savedWorkspaceSubtitle(_ workspace: SavedWorkspaceSnapshot, language: RuneLanguage) -> String {
        var parts = [language.text(workspace.isFavorite ? .paletteFavoriteWorkspaceTag : .paletteWorkspaceTag)]
        if let contextName = workspace.contextName, !contextName.isEmpty {
            let context = KubeContext(name: contextName)
            let displayName = contextDisplayName(for: context)
            if displayName == contextName {
                parts.append(contextName)
            } else {
                parts.append("\(displayName) (\(contextName))")
            }
            if let secondary = contextSecondaryDisplayText(for: context) {
                parts.append(secondary)
            }
        }
        parts.append(workspace.namespace)
        parts.append(workspace.section.displayTitle(in: language))
        if let resourceName = workspace.resourceName {
            parts.append(resourceName)
        } else {
            parts.append(workspace.workloadKind.displayTitle(in: language))
        }
        return parts.joined(separator: " • ")
    }

    private func savedWorkspaceSearchText(_ workspace: SavedWorkspaceSnapshot) -> String {
        let language = RuneLanguage.current
        var parts = [workspace.name, savedWorkspaceSubtitle(workspace, language: language)]
        if language != .english {
            parts.append(savedWorkspaceSubtitle(workspace, language: .english))
        }
        if let contextName = workspace.contextName, !contextName.isEmpty {
            parts.append(contentsOf: contextSearchTokens(for: KubeContext(name: contextName)))
        }
        return parts.joined(separator: " ")
    }

    private func saveWorkspaceCommandItem(name rawName: String, alias: String, language: RuneLanguage) -> CommandPaletteItem {
        let trimmedName = rawName.trimmingCharacters(in: .whitespacesAndNewlines)
        let name = trimmedName.isEmpty ? suggestedSavedWorkspaceName() : trimmedName
        return CommandPaletteItem(
            id: "cmd:save-workspace:\(name)",
            title: language.text(.paletteSaveWorkspaceNamed, ["name": name]),
            subtitle: language.text(.paletteSaveWorkspaceSubtitle, ["alias": alias]),
            symbolName: "rectangle.stack.badge.plus",
            action: .saveWorkspace(name)
        )
    }

    private func suggestedSavedWorkspaceName() -> String {
        var parts: [String] = []
        if let contextName = state.selectedContext?.name, !contextName.isEmpty {
            parts.append(contextName)
        }
        if !state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            parts.append(state.selectedNamespace)
        }
        parts.append(state.selectedSection.title)
        if let resourceName = selectedResourceName() {
            parts.append(resourceName)
        } else {
            parts.append(state.selectedWorkloadKind.title)
        }
        return parts.joined(separator: " / ")
    }

    private func commandPaletteWorkspaceCommandItem(
        _ command: WorkspaceCommand,
        alias: String,
        language: RuneLanguage
    ) -> CommandPaletteItem {
        switch command {
        case .openLogs:
            return CommandPaletteItem(
                id: "cmd:workspace:open-logs",
                title: language.text(.paletteOpenLogs),
                subtitle: language.text(.paletteOpenLogsSubtitle, ["alias": alias]),
                symbolName: "doc.text.magnifyingglass",
                action: .workspaceCommand(command)
            )
        case .saveCurrentDetail:
            return CommandPaletteItem(
                id: "cmd:workspace:save-current-detail",
                title: language.text(.paletteSaveCurrentViewAs),
                subtitle: language.text(.paletteSaveCurrentViewAsSubtitle, ["alias": alias]),
                symbolName: "square.and.arrow.down",
                action: .workspaceCommand(command)
            )
        case .saveCurrentDetailToExportFolder:
            return CommandPaletteItem(
                id: "cmd:workspace:save-current-detail-to-export-folder",
                title: language.text(.paletteSaveCurrentViewToExportFolder),
                subtitle: language.text(.paletteUseDefaultExportFolderSubtitle, ["alias": alias]),
                symbolName: "folder.badge.plus",
                action: .workspaceCommand(command)
            )
        case .saveAndOpenCurrentDetail:
            return CommandPaletteItem(
                id: "cmd:workspace:save-and-open-current-detail",
                title: language.text(.paletteSaveAndOpenCurrentView),
                subtitle: language.text(.paletteSaveAndOpenCurrentViewSubtitle, ["alias": alias]),
                symbolName: "arrow.up.right.square",
                action: .workspaceCommand(command)
            )
        }
    }

    private func commandPaletteLogExportItem(
        _ action: LogExportAction,
        alias: String,
        language: RuneLanguage
    ) -> CommandPaletteItem {
        switch action {
        case .saveAs:
            return CommandPaletteItem(
                id: "cmd:logs:save-as",
                title: language.text(.paletteSaveLogsAs),
                subtitle: language.text(.paletteSaveLogsAsSubtitle, ["alias": alias]),
                symbolName: "square.and.arrow.down",
                action: .logExport(action)
            )
        case .saveToExportFolder:
            return CommandPaletteItem(
                id: "cmd:logs:save-to-export-folder",
                title: language.text(.paletteSaveLogsToExportFolder),
                subtitle: language.text(.paletteUseDefaultExportFolderSubtitle, ["alias": alias]),
                symbolName: "folder.badge.plus",
                action: .logExport(action)
            )
        case .saveAndOpen:
            return CommandPaletteItem(
                id: "cmd:logs:save-and-open",
                title: language.text(.paletteSaveAndOpenLogs),
                subtitle: language.text(.paletteSaveAndOpenLogsSubtitle, ["alias": alias]),
                symbolName: "arrow.up.right.square",
                action: .logExport(action)
            )
        }
    }

    private func commandPaletteDeleteSelectedItem(alias: String, language: RuneLanguage) -> CommandPaletteItem? {
        guard UserDefaults.standard.runeWriteSafetyShowDestructiveCommandsInCommandPalette else { return nil }
        guard let (kind, name) = currentDeletableResource() else { return nil }
        return CommandPaletteItem(
            id: "cmd:delete-selected:\(kind.rawValue):\(name)",
            title: language.text(.paletteDeleteResource, ["kind": kind.singularTypeName, "name": name]),
            subtitle: language.text(.paletteDeleteResourceSubtitle, ["alias": alias]),
            symbolName: "trash",
            action: .deleteSelectedResource
        )
    }

    struct CommandPaletteCommandQuery {
        let command: String
        let remainder: String
        let alias: String
    }

    private func commandPaletteCommandQuery(query: String) -> CommandPaletteCommandQuery? {
        let normalized = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalized.isEmpty else { return nil }

        let hasColonPrefix = normalized.hasPrefix(":")
        let commandText = hasColonPrefix ? String(normalized.dropFirst()) : normalized
        let tokens = commandText.split(whereSeparator: \.isWhitespace).map(String.init)
        guard let rawCommand = tokens.first else {
            return hasColonPrefix ? CommandPaletteCommandQuery(command: "", remainder: "", alias: ":") : nil
        }

        let command = rawCommand.lowercased()
        guard hasColonPrefix || isCommandPaletteBareCommandAlias(command) else { return nil }

        let remainder = tokens.dropFirst().joined(separator: " ").trimmingCharacters(in: .whitespacesAndNewlines)
        let alias = hasColonPrefix ? ":\(command)" : command
        return CommandPaletteCommandQuery(command: command, remainder: remainder, alias: alias)
    }

    private func isCommandPaletteBareCommandAlias(_ command: String) -> Bool {
        switch command {
        case "ws", "workspace", "workspaces",
             "savews", "save-workspace", "saveworkspace",
             "favws", "favoritews", "favorite-workspace", "unfavws", "unfavoritews", "unfavorite-workspace",
             "logs",
             "save-view",
             "save-folder",
             "save-open", "save-and-open",
             "sl", "save-log", "save-logs", "savelog", "savelogs",
             "export-logs", "save-and-open-logs",
             "delete", "del", "rm",
             "po", "pod", "pods",
             "dp", "deploy", "deployment", "deployments",
             "svc", "service", "services",
             "ep", "endpoint", "endpoints",
             "ctx", "context", "contexts",
             "ns", "namespace", "namespaces",
             "ov", "overview", "home",
             "ev", "event", "events",
             "helm", "hr",
             "workloads", "wl",
             "network", "net",
             "config", "cfg",
             "storage", "sto",
             "sts", "statefulset", "statefulsets",
             "ds", "daemonset", "daemonsets",
             "rs", "replicaset", "replicasets",
             "ing", "ingress", "ingresses",
             "pvc", "pvcs", "persistentvolumeclaim", "persistentvolumeclaims",
             "pv", "pvs", "persistentvolume", "persistentvolumes",
             "sc", "storageclass", "storageclasses",
             "hpa", "horizontalpodautoscaler", "horizontalpodautoscalers",
             "np", "netpol", "networkpolicy", "networkpolicies",
             "cm", "configmap", "configmaps",
             "sec", "secret", "secrets",
             "rbac",
             "sa", "serviceaccount", "serviceaccounts",
             "role", "roles",
             "rb", "rolebinding", "rolebindings",
             "cr", "clusterrole", "clusterroles",
             "crb", "clusterrolebinding", "clusterrolebindings",
             "no", "node", "nodes",
             "cronjob", "cronjobs", "cj",
             "job", "jobs", "jo",
             "reload",
             "import",
             "ro", "readonly":
            return true
        default:
            return false
        }
    }

    private func commandPaletteCommandItems(query: String, language: RuneLanguage) -> [CommandPaletteItem]? {
        guard let parsedCommand = commandPaletteCommandQuery(query: query) else { return nil }
        guard !parsedCommand.command.isEmpty else {
            return commandPaletteCheatSheet(language: language)
        }

        func kindTitle(_ kind: KubeResourceKind) -> String {
            kind.displayTitle(in: language)
        }

        func openSectionKind(_ section: RuneSection, _ kind: String) -> String {
            language.text(.paletteOpenSectionKind, ["section": section.displayTitle(in: language), "kind": kind])
        }

        let command = parsedCommand.command
        let remainder = parsedCommand.remainder
        let remainderTokens = commandPaletteMatchTokens(for: remainder)

        switch command {
        case "ws", "workspace", "workspaces":
            return savedWorkspaceCommandItems(query: remainder, language: language)
        case "savews", "save-workspace", "saveworkspace":
            return [saveWorkspaceCommandItem(name: remainder, alias: parsedCommand.alias, language: language)]
        case "favws", "favoritews", "favorite-workspace", "unfavws", "unfavoritews", "unfavorite-workspace":
            return savedWorkspaceFavoriteCommandItems(query: remainder, language: language)
        case "logs", "log", "l":
            return [commandPaletteWorkspaceCommandItem(.openLogs, alias: parsedCommand.alias, language: language)]
        case "save-view", "sv":
            return [commandPaletteWorkspaceCommandItem(.saveCurrentDetail, alias: parsedCommand.alias, language: language)]
        case "save-folder", "sf":
            return [commandPaletteWorkspaceCommandItem(.saveCurrentDetailToExportFolder, alias: parsedCommand.alias, language: language)]
        case "save-open", "save-and-open", "so":
            return [commandPaletteWorkspaceCommandItem(.saveAndOpenCurrentDetail, alias: parsedCommand.alias, language: language)]
        case "sl", "save-log", "save-logs", "savelog", "savelogs":
            return [commandPaletteLogExportItem(.saveAs, alias: parsedCommand.alias, language: language)]
        case "el", "export-logs":
            return [commandPaletteLogExportItem(.saveToExportFolder, alias: parsedCommand.alias, language: language)]
        case "sol", "save-and-open-logs":
            return [commandPaletteLogExportItem(.saveAndOpen, alias: parsedCommand.alias, language: language)]
        case "delete", "del", "rm":
            guard let item = commandPaletteDeleteSelectedItem(alias: parsedCommand.alias, language: language) else { return [] }
            return [item]
        case "po", "pod", "pods":
            let rows = Array(
                state.pods
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { pod in
                        CommandPaletteItem(
                            id: "cmd:pod:\(pod.id)",
                            title: pod.name,
                            subtitle: "\(kindTitle(.pod)) • `:po`",
                            symbolName: "cube.box",
                            action: .pod(pod)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:pod",
                title: kindTitle(.pod),
                subtitle: openSectionKind(.workloads, kindTitle(.pod)),
                symbolName: "cube.box",
                action: .resourceKind(section: .workloads, kind: .pod)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "dp", "deploy", "deployment", "deployments":
            let rows = Array(
                state.deployments
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { deployment in
                        CommandPaletteItem(
                            id: "cmd:deployment:\(deployment.id)",
                            title: deployment.name,
                            subtitle: "\(kindTitle(.deployment)) • `:deploy`",
                            symbolName: "shippingbox",
                            action: .deployment(deployment)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:deploy",
                title: kindTitle(.deployment),
                subtitle: openSectionKind(.workloads, kindTitle(.deployment)),
                symbolName: "shippingbox",
                action: .resourceKind(section: .workloads, kind: .deployment)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "svc", "service", "services":
            let rows = Array(
                state.services
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { service in
                        CommandPaletteItem(
                            id: "cmd:service:\(service.id)",
                            title: service.name,
                            subtitle: "\(kindTitle(.service)) • `:svc`",
                            symbolName: "point.3.connected.trianglepath.dotted",
                            action: .service(service)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:svc",
                title: kindTitle(.service),
                subtitle: openSectionKind(.networking, kindTitle(.service)),
                symbolName: "point.3.connected.trianglepath.dotted",
                action: .resourceKind(section: .networking, kind: .service)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "ep", "endpoint", "endpoints":
            let rows = Array(
                state.endpoints
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:ep:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.endpoint)) • `:ep`",
                            symbolName: "point.3.connected.trianglepath.dotted",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:ep",
                title: kindTitle(.endpoint),
                subtitle: openSectionKind(.networking, kindTitle(.endpoint)),
                symbolName: "point.3.connected.trianglepath.dotted",
                action: .resourceKind(section: .networking, kind: .endpoint)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "ctx", "context", "contexts":
            let rows = visibleContexts
                .filter { context in
                    remainderTokens.isEmpty || contextSearchTokens(for: context).contains { matches($0, tokens: remainderTokens) }
                }
                .map { context in
                    commandPaletteContextItem(context, idPrefix: "cmd:context", subtitlePrefix: "\(language.text(.contexts)) • `:ctx`")
                }
            let navigate = CommandPaletteItem(
                id: "nav:ctx",
                title: language.text(.contexts),
                subtitle: language.text(.paletteOpenSection, ["section": RuneSection.overview.displayTitle(in: language)]),
                symbolName: "network",
                action: .section(.overview)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "ns", "namespace", "namespaces":
            let rows = namespaceOptions
                .filter { remainderTokens.isEmpty || matches($0, tokens: remainderTokens) }
                .map { namespace in
                    CommandPaletteItem(
                        id: "cmd:namespace:\(namespace)",
                        title: namespace,
                        subtitle: "\(language.text(.namespaces)) • `:ns`",
                        symbolName: isFavoriteNamespace(namespace) ? "star.fill" : "square.3.layers.3d",
                        action: .namespace(namespace)
                    )
                }
            let navigate = CommandPaletteItem(
                id: "nav:ns",
                title: language.text(.namespaces),
                subtitle: language.text(.paletteOpenSection, ["section": RuneSection.overview.displayTitle(in: language)]),
                symbolName: "square.3.layers.3d",
                action: .section(.overview)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "ov", "overview", "home":
            return [
                CommandPaletteItem(
                    id: "cmd:overview",
                    title: RuneSection.overview.displayTitle(in: language),
                    subtitle: language.text(.paletteOpenSectionSection, ["section": RuneSection.overview.displayTitle(in: language)]),
                    symbolName: RuneSection.overview.symbolName,
                    action: .section(.overview)
                )
            ]
        case "ev", "event", "events":
            let rows = Array(
                state.events
                    .filter { remainderTokens.isEmpty || matches("\($0.reason) \($0.objectName) \($0.message)", tokens: remainderTokens) }
                    .prefix(40)
                    .map { event in
                        CommandPaletteItem(
                            id: "cmd:event:\(event.id)",
                            title: "\(event.reason) (\(event.type))",
                            subtitle: "\(RuneSection.events.displayTitle(in: language)) • \(event.objectName)",
                            symbolName: "bolt.badge.clock",
                            action: .event(event)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:events",
                title: RuneSection.events.displayTitle(in: language),
                subtitle: language.text(.paletteOpenSection, ["section": RuneSection.events.displayTitle(in: language)]),
                symbolName: "bolt.badge.clock",
                action: .section(.events)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "helm", "hr":
            let rows = Array(
                state.helmReleases
                    .filter { remainderTokens.isEmpty || matches("\($0.name) \($0.namespace) \($0.chart)", tokens: remainderTokens) }
                    .prefix(40)
                    .map { release in
                        CommandPaletteItem(
                            id: "cmd:helm:\(release.id)",
                            title: release.name,
                            subtitle: "\(RuneSection.helm.displayTitle(in: language)) • \(release.namespace)",
                            symbolName: "ferry",
                            action: .helmRelease(release)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:helm",
                title: language.text(.paletteHelmReleases),
                subtitle: language.text(.paletteOpenSection, ["section": RuneSection.helm.displayTitle(in: language)]),
                symbolName: "ferry",
                action: .section(.helm)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "workloads", "wl":
            return workloadKinds.map { kind in
                CommandPaletteItem(
                    id: "cmd:workloads:\(kind.rawValue)",
                    title: kind.displayTitle(in: language),
                    subtitle: language.text(.paletteSwitchWorkloadKind),
                    symbolName: kind == .pod ? "cube.box" : "shippingbox",
                    action: .resourceKind(section: .workloads, kind: kind)
                )
            }
        case "network", "net":
            return networkingKinds.map { kind in
                CommandPaletteItem(
                    id: "cmd:network:\(kind.rawValue)",
                    title: kind.displayTitle(in: language),
                    subtitle: language.text(.paletteSwitchNetworkingKind),
                    symbolName: "point.3.connected.trianglepath.dotted",
                    action: .resourceKind(section: .networking, kind: kind)
                )
            }
        case "config", "cfg":
            return configKinds.map { kind in
                CommandPaletteItem(
                    id: "cmd:config:\(kind.rawValue)",
                    title: kind.displayTitle(in: language),
                    subtitle: language.text(.paletteSwitchConfigKind),
                    symbolName: "slider.horizontal.3",
                    action: .resourceKind(section: .config, kind: kind)
                )
            }
        case "storage", "sto":
            return storageKinds.map { kind in
                CommandPaletteItem(
                    id: "cmd:storage:\(kind.rawValue)",
                    title: kind.displayTitle(in: language),
                    subtitle: language.text(.paletteSwitchStorageKind),
                    symbolName: "internaldrive",
                    action: .resourceKind(section: .storage, kind: kind)
                )
            }
        case "sts", "statefulset", "statefulsets":
            let rows = Array(
                state.statefulSets
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:sts:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.statefulSet)) • `:sts`",
                            symbolName: "shippingbox",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:sts",
                title: kindTitle(.statefulSet),
                subtitle: openSectionKind(.workloads, kindTitle(.statefulSet)),
                symbolName: "shippingbox",
                action: .resourceKind(section: .workloads, kind: .statefulSet)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "ds", "daemonset", "daemonsets":
            let rows = Array(
                state.daemonSets
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:ds:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.daemonSet)) • `:ds`",
                            symbolName: "shippingbox",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:ds",
                title: kindTitle(.daemonSet),
                subtitle: openSectionKind(.workloads, kindTitle(.daemonSet)),
                symbolName: "shippingbox",
                action: .resourceKind(section: .workloads, kind: .daemonSet)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "rs", "replicaset", "replicasets":
            let rows = Array(
                state.replicaSets
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:rs:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.replicaSet)) • `:rs`",
                            symbolName: "square.stack.3d.up",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:rs",
                title: kindTitle(.replicaSet),
                subtitle: openSectionKind(.workloads, kindTitle(.replicaSet)),
                symbolName: "square.stack.3d.up",
                action: .resourceKind(section: .workloads, kind: .replicaSet)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "ing", "ingress", "ingresses":
            let rows = Array(
                state.ingresses
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:ing:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.ingress)) • `:ing`",
                            symbolName: "network",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:ing",
                title: kindTitle(.ingress),
                subtitle: openSectionKind(.networking, kindTitle(.ingress)),
                symbolName: "network",
                action: .resourceKind(section: .networking, kind: .ingress)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "pvc", "pvcs", "persistentvolumeclaim", "persistentvolumeclaims":
            let rows = Array(
                state.persistentVolumeClaims
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:pvc:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.persistentVolumeClaim)) • `:pvc`",
                            symbolName: "externaldrive",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:pvc",
                title: kindTitle(.persistentVolumeClaim),
                subtitle: openSectionKind(.storage, kindTitle(.persistentVolumeClaim)),
                symbolName: "externaldrive",
                action: .resourceKind(section: .storage, kind: .persistentVolumeClaim)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "pv", "pvs", "persistentvolume", "persistentvolumes":
            let rows = Array(
                state.persistentVolumes
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:pv:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(language.text(.palettePersistentVolumesShort)) • `:pv`",
                            symbolName: "externaldrive.fill",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:pv",
                title: kindTitle(.persistentVolume),
                subtitle: openSectionKind(.storage, language.text(.palettePersistentVolumesShort)),
                symbolName: "externaldrive.fill",
                action: .resourceKind(section: .storage, kind: .persistentVolume)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "sc", "storageclass", "storageclasses":
            let rows = Array(
                state.storageClasses
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:sc:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.storageClass)) • `:sc`",
                            symbolName: "internaldrive",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:sc",
                title: kindTitle(.storageClass),
                subtitle: openSectionKind(.storage, kindTitle(.storageClass)),
                symbolName: "internaldrive",
                action: .resourceKind(section: .storage, kind: .storageClass)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "hpa", "horizontalpodautoscaler", "horizontalpodautoscalers":
            let rows = Array(
                state.horizontalPodAutoscalers
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:hpa:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.horizontalPodAutoscaler)) • `:hpa`",
                            symbolName: "gauge.with.dots.needle.67percent",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:hpa",
                title: kindTitle(.horizontalPodAutoscaler),
                subtitle: openSectionKind(.workloads, kindTitle(.horizontalPodAutoscaler)),
                symbolName: "gauge.with.dots.needle.67percent",
                action: .resourceKind(section: .workloads, kind: .horizontalPodAutoscaler)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "np", "netpol", "networkpolicy", "networkpolicies":
            let rows = Array(
                state.networkPolicies
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:np:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.networkPolicy)) • `:np`",
                            symbolName: "shield.lefthalf.filled",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:np",
                title: kindTitle(.networkPolicy),
                subtitle: openSectionKind(.networking, kindTitle(.networkPolicy)),
                symbolName: "shield.lefthalf.filled",
                action: .resourceKind(section: .networking, kind: .networkPolicy)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "cm", "configmap", "configmaps":
            let rows = Array(
                state.configMaps
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:cm:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.configMap)) • `:cm`",
                            symbolName: "doc.text",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:cm",
                title: kindTitle(.configMap),
                subtitle: openSectionKind(.config, kindTitle(.configMap)),
                symbolName: "doc.text",
                action: .resourceKind(section: .config, kind: .configMap)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "sec", "secret", "secrets":
            let rows = Array(
                state.secrets
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:sec:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.secret)) • `:sec`",
                            symbolName: "key",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:sec",
                title: kindTitle(.secret),
                subtitle: openSectionKind(.config, kindTitle(.secret)),
                symbolName: "key",
                action: .resourceKind(section: .config, kind: .secret)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "rbac":
            return rbacKinds.map { kind in
                CommandPaletteItem(
                    id: "cmd:rbac:\(kind.rawValue)",
                    title: kind.displayTitle(in: language),
                    subtitle: language.text(.paletteRBACResourceKind),
                    symbolName: "person.2.badge.gearshape",
                    action: .resourceKind(section: .rbac, kind: kind)
                )
            }
        case "sa", "serviceaccount", "serviceaccounts":
            let rows = Array(
                state.serviceAccounts
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:sa:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.serviceAccount)) • `:sa`",
                            symbolName: "person.crop.circle.badge.checkmark",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:sa",
                title: kindTitle(.serviceAccount),
                subtitle: openSectionKind(.rbac, kindTitle(.serviceAccount)),
                symbolName: "person.crop.circle.badge.checkmark",
                action: .resourceKind(section: .rbac, kind: .serviceAccount)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "role", "roles":
            let rows = Array(
                state.rbacRoles
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:role:\(resource.id)",
                            title: resource.name,
                            subtitle: language.text(.paletteKindInNamespace, ["kind": kindTitle(.role), "namespace": state.selectedNamespace]),
                            symbolName: "gearshape",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:role",
                title: kindTitle(.role),
                subtitle: openSectionKind(.rbac, kindTitle(.role)),
                symbolName: "gearshape",
                action: .resourceKind(section: .rbac, kind: .role)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "rb", "rolebinding", "rolebindings":
            let rows = Array(
                state.rbacRoleBindings
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:rb:\(resource.id)",
                            title: resource.name,
                            subtitle: language.text(.paletteKindInNamespace, ["kind": kindTitle(.roleBinding), "namespace": state.selectedNamespace]),
                            symbolName: "link",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:rb",
                title: kindTitle(.roleBinding),
                subtitle: openSectionKind(.rbac, kindTitle(.roleBinding)),
                symbolName: "link",
                action: .resourceKind(section: .rbac, kind: .roleBinding)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "cr", "clusterrole", "clusterroles":
            let rows = Array(
                state.rbacClusterRoles
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:cr:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.clusterRole)) • `:cr`",
                            symbolName: "gearshape.2",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:cr",
                title: kindTitle(.clusterRole),
                subtitle: openSectionKind(.rbac, kindTitle(.clusterRole)),
                symbolName: "gearshape.2",
                action: .resourceKind(section: .rbac, kind: .clusterRole)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "crb", "clusterrolebinding", "clusterrolebindings":
            let rows = Array(
                state.rbacClusterRoleBindings
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:crb:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.clusterRoleBinding)) • `:crb`",
                            symbolName: "person.2.badge.gearshape",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:crb",
                title: kindTitle(.clusterRoleBinding),
                subtitle: openSectionKind(.rbac, kindTitle(.clusterRoleBinding)),
                symbolName: "person.2.badge.gearshape",
                action: .resourceKind(section: .rbac, kind: .clusterRoleBinding)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "no", "node", "nodes":
            let rows = Array(
                state.nodes
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:node:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.node)) • `:no`",
                            symbolName: "server.rack",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:node",
                title: kindTitle(.node),
                subtitle: openSectionKind(.storage, kindTitle(.node)),
                symbolName: "server.rack",
                action: .resourceKind(section: .storage, kind: .node)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "cronjob", "cronjobs", "cj":
            let rows = Array(
                state.cronJobs
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:cronjob:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.cronJob)) • `:cj`",
                            symbolName: "calendar.badge.clock",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:cronjob",
                title: kindTitle(.cronJob),
                subtitle: openSectionKind(.workloads, kindTitle(.cronJob)),
                symbolName: "calendar.badge.clock",
                action: .resourceKind(section: .workloads, kind: .cronJob)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "job", "jobs", "jo":
            let rows = Array(
                state.jobs
                    .filter { remainderTokens.isEmpty || matches($0.name, tokens: remainderTokens) }
                    .prefix(40)
                    .map { resource in
                        CommandPaletteItem(
                            id: "cmd:job:\(resource.id)",
                            title: resource.name,
                            subtitle: "\(kindTitle(.job)) • `:job`",
                            symbolName: "briefcase",
                            action: .clusterResource(resource)
                        )
                    }
            )
            let navigate = CommandPaletteItem(
                id: "nav:job",
                title: kindTitle(.job),
                subtitle: openSectionKind(.workloads, kindTitle(.job)),
                symbolName: "briefcase",
                action: .resourceKind(section: .workloads, kind: .job)
            )
            return commandPaletteResourceRowsOrNavigate(rows: rows, navigate: navigate)
        case "reload":
            return [
                CommandPaletteItem(
                    id: "cmd:reload",
                    title: language.text(.paletteReloadClusterData),
                    subtitle: language.text(.paletteReloadClusterDataShortSubtitle),
                    symbolName: "arrow.clockwise",
                    action: .reload
                )
            ]
        case "import":
            return [
                CommandPaletteItem(
                    id: "cmd:import",
                    title: language.text(.paletteImportKubeconfig),
                    subtitle: language.text(.paletteImportKubeconfigShortSubtitle),
                    symbolName: "square.and.arrow.down",
                    action: .importKubeConfig
                )
            ]
        case "ro", "readonly":
            return [
                CommandPaletteItem(
                    id: "cmd:readonly:on",
                    title: language.text(.paletteEnableReadOnly),
                    subtitle: language.text(.paletteEnableReadOnlyShortSubtitle),
                    symbolName: "lock",
                    action: .readOnly(true)
                ),
                CommandPaletteItem(
                    id: "cmd:readonly:off",
                    title: language.text(.paletteDisableReadOnly),
                    subtitle: language.text(.paletteDisableReadOnlyShortSubtitle),
                    symbolName: "lock.open",
                    action: .readOnly(false)
                )
            ]
        default:
            return commandPaletteCheatSheet(language: language)
        }
    }

    /// The titles are typed command syntax and stay as they are; the
    /// subtitles explain them in the interface language.
    private func commandPaletteCheatSheet(language: RuneLanguage) -> [CommandPaletteItem] {
        func kindTitle(_ kind: KubeResourceKind) -> String {
            kind.displayTitle(in: language)
        }

        return [
            CommandPaletteItem(id: "help:po", title: ":po <name>", subtitle: kindTitle(.pod), symbolName: "cube.box", action: .resourceKind(section: .workloads, kind: .pod)),
            CommandPaletteItem(id: "help:deploy", title: ":deploy <name>", subtitle: kindTitle(.deployment), symbolName: "shippingbox", action: .resourceKind(section: .workloads, kind: .deployment)),
            CommandPaletteItem(id: "help:sts", title: ":sts <name>", subtitle: kindTitle(.statefulSet), symbolName: "shippingbox", action: .resourceKind(section: .workloads, kind: .statefulSet)),
            CommandPaletteItem(id: "help:ds", title: ":ds <name>", subtitle: kindTitle(.daemonSet), symbolName: "shippingbox", action: .resourceKind(section: .workloads, kind: .daemonSet)),
            CommandPaletteItem(id: "help:svc", title: ":svc / :service <name>", subtitle: kindTitle(.service), symbolName: "point.3.connected.trianglepath.dotted", action: .resourceKind(section: .networking, kind: .service)),
            CommandPaletteItem(id: "help:ep", title: ":ep <name>", subtitle: kindTitle(.endpoint), symbolName: "point.3.connected.trianglepath.dotted", action: .resourceKind(section: .networking, kind: .endpoint)),
            CommandPaletteItem(id: "help:ing", title: ":ing <name>", subtitle: kindTitle(.ingress), symbolName: "network", action: .resourceKind(section: .networking, kind: .ingress)),
            CommandPaletteItem(id: "help:cm", title: ":cm <name>", subtitle: kindTitle(.configMap), symbolName: "doc.text", action: .resourceKind(section: .config, kind: .configMap)),
            CommandPaletteItem(id: "help:sec", title: ":sec <name>", subtitle: kindTitle(.secret), symbolName: "key", action: .resourceKind(section: .config, kind: .secret)),
            CommandPaletteItem(id: "help:logs", title: ":logs / :log / :l", subtitle: language.text(.paletteHelpOpenLogs), symbolName: "doc.text.magnifyingglass", action: .workspaceCommand(.openLogs)),
            CommandPaletteItem(id: "help:save-view", title: ":save-view / :sv", subtitle: language.text(.paletteHelpSaveView), symbolName: "square.and.arrow.down", action: .workspaceCommand(.saveCurrentDetail)),
            CommandPaletteItem(id: "help:save-folder", title: ":save-folder / :sf", subtitle: language.text(.paletteHelpSaveFolder), symbolName: "folder.badge.plus", action: .workspaceCommand(.saveCurrentDetailToExportFolder)),
            CommandPaletteItem(id: "help:save-open", title: ":save-open / :save-and-open / :so", subtitle: language.text(.paletteHelpSaveOpen), symbolName: "arrow.up.right.square", action: .workspaceCommand(.saveAndOpenCurrentDetail)),
            CommandPaletteItem(id: "help:save-logs", title: ":save-logs / :sl", subtitle: language.text(.paletteHelpSaveLogs), symbolName: "square.and.arrow.down", action: .logExport(.saveAs)),
            CommandPaletteItem(id: "help:export-logs", title: ":export-logs / :el", subtitle: language.text(.paletteHelpExportLogs), symbolName: "folder.badge.plus", action: .logExport(.saveToExportFolder)),
            CommandPaletteItem(id: "help:save-and-open-logs", title: ":save-and-open-logs / :sol", subtitle: language.text(.paletteHelpSaveAndOpenLogs), symbolName: "arrow.up.right.square", action: .logExport(.saveAndOpen)),
            CommandPaletteItem(id: "help:no", title: ":no <name>", subtitle: language.text(.paletteHelpNodes), symbolName: "server.rack", action: .resourceKind(section: .storage, kind: .node)),
            CommandPaletteItem(id: "help:ns", title: ":ns <namespace>", subtitle: language.text(.paletteSwitchNamespace), symbolName: "square.3.layers.3d", action: .section(.overview)),
            CommandPaletteItem(id: "help:ov", title: ":ov / :overview", subtitle: language.text(.paletteOpenSection, ["section": RuneSection.overview.displayTitle(in: language)]), symbolName: RuneSection.overview.symbolName, action: .section(.overview)),
            CommandPaletteItem(id: "help:ctx", title: ":ctx <context>", subtitle: language.text(.paletteSwitchContext), symbolName: "network", action: .section(.overview)),
            CommandPaletteItem(id: "help:ws", title: ":ws <workspace>", subtitle: language.text(.paletteHelpOpenWorkspace), symbolName: "rectangle.stack.badge.play", action: .section(.overview)),
            CommandPaletteItem(id: "help:savews", title: ":savews <name>", subtitle: language.text(.paletteHelpSaveWorkspace), symbolName: "rectangle.stack.badge.plus", action: .section(.overview)),
            CommandPaletteItem(id: "help:favws", title: ":favws <workspace>", subtitle: language.text(.paletteHelpToggleWorkspaceFavorite), symbolName: "star", action: .section(.overview)),
            CommandPaletteItem(id: "help:sa", title: ":sa <name>", subtitle: kindTitle(.serviceAccount), symbolName: "person.crop.circle.badge.checkmark", action: .resourceKind(section: .rbac, kind: .serviceAccount)),
            CommandPaletteItem(id: "help:rbac", title: ":rbac", subtitle: language.text(.paletteHelpRBACKinds), symbolName: "person.2.badge.gearshape", action: .resourceKind(section: .rbac, kind: .role)),
            CommandPaletteItem(id: "help:helm", title: ":helm <release>", subtitle: language.text(.paletteHelmReleases), symbolName: "ferry", action: .section(.helm)),
            CommandPaletteItem(id: "help:cj", title: ":cj <name>", subtitle: kindTitle(.cronJob), symbolName: "calendar.badge.clock", action: .resourceKind(section: .workloads, kind: .cronJob)),
            CommandPaletteItem(id: "help:job", title: ":job <name>", subtitle: kindTitle(.job), symbolName: "briefcase", action: .resourceKind(section: .workloads, kind: .job)),
            CommandPaletteItem(id: "help:rs", title: ":rs <name>", subtitle: kindTitle(.replicaSet), symbolName: "square.stack.3d.up", action: .resourceKind(section: .workloads, kind: .replicaSet)),
            CommandPaletteItem(id: "help:storage", title: ":pvc :pv :sc :hpa :np", subtitle: language.text(.paletteHelpStorageJumps), symbolName: "externaldrive", action: .resourceKind(section: .storage, kind: .persistentVolumeClaim))
        ]
    }

    func resourceCounts() -> [String: Int] {
        [
            "pods": state.pods.count,
            "deployments": state.deployments.count,
            "statefulsets": state.statefulSets.count,
            "daemonsets": state.daemonSets.count,
            "jobs": state.jobs.count,
            "cronjobs": state.cronJobs.count,
            "replicasets": state.replicaSets.count,
            "services": state.services.count,
            "endpoints": state.endpoints.count,
            "ingresses": state.ingresses.count,
            "configmaps": state.configMaps.count,
            "secrets": state.secrets.count,
            "nodes": state.nodes.count,
            "events": state.events.count,
            "serviceAccounts": state.serviceAccounts.count,
            "roles": state.rbacRoles.count,
            "roleBindings": state.rbacRoleBindings.count,
            "clusterRoles": state.rbacClusterRoles.count,
            "clusterRoleBindings": state.rbacClusterRoleBindings.count,
            "persistentVolumeClaims": state.persistentVolumeClaims.count,
            "persistentVolumes": state.persistentVolumes.count,
            "storageClasses": state.storageClasses.count,
            "horizontalPodAutoscalers": state.horizontalPodAutoscalers.count,
            "networkPolicies": state.networkPolicies.count
        ]
    }

    func selectedResourceKindLabel() -> String? {
        switch state.selectedSection {
        case .workloads, .networking, .config, .storage, .rbac:
            return currentWritableResource()?.0.kubernetesResourceName
        case .events:
            return state.selectedEvent == nil ? nil : "event"
        case .helm:
            if let release = state.selectedHelmRelease {
                return release.savedWorkspaceKindLabel
            }
            return state.selectedOperatorResource?.apiPath
        default:
            return nil
        }
    }

    func selectedResourceID() -> String? {
        switch state.selectedSection {
        case .events:
            return state.selectedEvent?.id
        default:
            return nil
        }
    }

    func selectedResourceName() -> String? {
        switch state.selectedSection {
        case .workloads, .networking, .config, .storage, .rbac:
            return currentWritableResource()?.1
        case .events:
            return state.selectedEvent?.objectName
        case .helm:
            return state.selectedHelmRelease?.name ?? state.selectedOperatorResource?.name
        default:
            return nil
        }
    }

    func selectedResourceNamespace() -> String? {
        switch state.selectedSection {
        case .workloads:
            switch state.selectedWorkloadKind {
            case .pod: return state.selectedPod?.namespace
            case .deployment: return state.selectedDeployment?.namespace
            case .statefulSet: return state.selectedStatefulSet?.namespace
            case .daemonSet: return state.selectedDaemonSet?.namespace
            case .job: return state.selectedJob?.namespace
            case .cronJob: return state.selectedCronJob?.namespace
            case .replicaSet: return state.selectedReplicaSet?.namespace
            case .horizontalPodAutoscaler: return state.selectedHorizontalPodAutoscaler?.namespace
            default: return nil
            }
        case .networking:
            switch state.selectedWorkloadKind {
            case .service: return state.selectedService?.namespace
            case .endpoint: return state.selectedEndpoint?.namespace
            case .ingress: return state.selectedIngress?.namespace
            case .networkPolicy: return state.selectedNetworkPolicy?.namespace
            default: return nil
            }
        case .config:
            switch state.selectedWorkloadKind {
            case .configMap: return state.selectedConfigMap?.namespace
            case .secret: return state.selectedSecret?.namespace
            default: return nil
            }
        case .storage:
            switch state.selectedWorkloadKind {
            case .persistentVolumeClaim: return state.selectedPersistentVolumeClaim?.namespace
            case .persistentVolume: return state.selectedPersistentVolume?.namespace
            case .storageClass: return state.selectedStorageClass?.namespace
            case .node: return state.selectedNode?.namespace
            default: return nil
            }
        case .rbac:
            return state.selectedRBACResource?.namespace
        case .events:
            return state.selectedEvent?.involvedNamespace
        case .helm:
            return state.selectedHelmRelease?.namespace ?? state.selectedOperatorResource?.namespace
        default:
            return nil
        }
    }
}
