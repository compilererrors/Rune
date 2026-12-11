import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    var selectedLogContainerName: String? {
        let trimmed = selectedLogContainer.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return nil }
        guard podLogContainerOptions.contains(trimmed) else { return nil }
        return trimmed
    }

    func sortedNamespaceOptions(_ rawOptions: [String]) -> [String] {
        var seen = Set<String>()
        let normalized = rawOptions
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty && seen.insert($0.lowercased()).inserted }

        guard !normalized.isEmpty else { return [] }

        return normalized.sorted { lhs, rhs in
            return lhs.localizedCaseInsensitiveCompare(rhs) == .orderedAscending
        }
    }

    func favoriteSortedNamespaces(_ namespaces: [String]) -> [String] {
        namespaces
            .map { namespace in
                (namespace: namespace, isFavorite: isFavoriteNamespace(namespace))
            }
            .sorted { lhs, rhs in
                if lhs.isFavorite != rhs.isFavorite {
                    return lhs.isFavorite && !rhs.isFavorite
                }
                return lhs.namespace.localizedCaseInsensitiveCompare(rhs.namespace) == .orderedAscending
            }
            .map(\.namespace)
    }

    func contextsIncludingEnabledDemo(_ contexts: [KubeContext]) -> [KubeContext] {
        guard UserDefaults.standard.runeEnableDemoCluster else {
            return contexts.filter { $0.name != demoContextName }
        }
        guard !contexts.contains(where: { $0.name == demoContextName }) else { return contexts }
        return contexts + [demoContext]
    }

    public var visibleContexts: [KubeContext] {
        let query = state.contextSearchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        let filtered = contextsIncludingEnabledDemo(state.contexts).filter { context in
            guard !query.isEmpty else { return true }
            return contextSearchTokens(for: context).contains { matches($0, query: query) }
        }

        return filtered.sorted { lhs, rhs in
            let leftFavorite = state.isFavorite(lhs)
            let rightFavorite = state.isFavorite(rhs)

            if leftFavorite != rightFavorite {
                return leftFavorite && !rightFavorite
            }

            return lhs.name.localizedCaseInsensitiveCompare(rhs.name) == .orderedAscending
        }
    }

    /// Whether there is any context to offer. Asked several times in one
    /// update of the root view, so it does not build or sort the menu.
    public var hasContextMenuOptions: Bool {
        UserDefaults.standard.runeEnableDemoCluster
            || state.contexts.contains { $0.name != demoContextName }
    }

    /// The ids of the listed pods, kept until the list changes. The terminal
    /// compares them on every update to notice pods that come and go.
    var podIDs: [String] {
        let pods = state.pods
        if let kept = podIDsMemo?.value(for: pods, key: 0) {
            return kept
        }
        let ids = pods.map(\.id)
        podIDsMemo = RuneDerivedMemo(source: pods, key: 0, value: ids)
        return ids
    }

    /// The listed pod with this id. The index is built once for a pod list;
    /// the views looked pods up by scanning the list on every update.
    func pod(withID id: String) -> PodSummary? {
        guard !id.isEmpty else { return nil }
        return podsByID[id]
    }

    var podsByID: [String: PodSummary] {
        let pods = state.pods
        if let kept = podsByIDMemo?.value(for: pods, key: 0) {
            return kept
        }
        let index = Dictionary(pods.map { ($0.id, $0) }, uniquingKeysWith: { first, _ in first })
        podsByIDMemo = RuneDerivedMemo(source: pods, key: 0, value: index)
        return index
    }

    /// The pods the terminal's log picker offers: favourites first, then by
    /// namespace and name, across every listed namespace. Kept until the pods
    /// or the favourites change; the root view sorted them again on every
    /// update (44 ms for 5,000 pods).
    var terminalLogPodOptions: [PodSummary] {
        let pods = state.pods
        let key = FavoriteFirstPodsKey(
            favorites: state.favoriteResourceIDs,
            contextName: state.selectedContext?.name
        )
        if let kept = terminalLogPodOptionsMemo?.result(for: pods, key: key) {
            return kept
        }
        // The order rests on names and favourites alone. A refresh that
        // brings the same pods back with new statuses reuses it.
        let ids = podIDs
        let order: [Int]
        if let kept = terminalLogPodOrderMemo?.order(for: ids, key: key) {
            order = kept
        } else {
            let isFavorite = podFavoriteMatcher()
            order = pods.indices
                .map { (index: $0, isFavorite: isFavorite(pods[$0])) }
                .sorted { lhs, rhs in
                    if lhs.isFavorite != rhs.isFavorite {
                        return lhs.isFavorite && !rhs.isFavorite
                    }
                    let left = pods[lhs.index]
                    let right = pods[rhs.index]
                    // Most pods share a namespace; equal text needs no collation.
                    if left.namespace != right.namespace {
                        let namespaceOrder = left.namespace.localizedCaseInsensitiveCompare(right.namespace)
                        if namespaceOrder != .orderedSame {
                            return namespaceOrder == .orderedAscending
                        }
                    }
                    return left.name.localizedCaseInsensitiveCompare(right.name) == .orderedAscending
                }
                .map(\.index)
            terminalLogPodOrderMemo = RuneSortOrderMemo(ids: ids, key: key, order: order)
        }
        let result = order.map { pods[$0] }
        terminalLogPodOptionsMemo = RuneListMemo(source: pods, key: key, result: result)
        return result
    }

    public var contextMenuOptions: [KubeContext] {
        contextsIncludingEnabledDemo(state.contexts).sorted { lhs, rhs in
            let leftFavorite = state.isFavorite(lhs)
            let rightFavorite = state.isFavorite(rhs)

            if leftFavorite != rightFavorite {
                return leftFavorite && !rightFavorite
            }

            return lhs.name.localizedCaseInsensitiveCompare(rhs.name) == .orderedAscending
        }
    }

    public func contextDisplayName(for context: KubeContext) -> String {
        contextPreferences.loadContextDisplayMetadata(for: context.name)?.alias ?? context.name
    }

    public func contextSecondaryDisplayText(for context: KubeContext) -> String? {
        guard let metadata = contextPreferences.loadContextDisplayMetadata(for: context.name) else { return nil }
        let parts = [
            metadata.group,
            metadata.tags.isEmpty ? nil : metadata.tags.joined(separator: ", ")
        ].compactMap { $0 }
        return parts.isEmpty ? nil : parts.joined(separator: " • ")
    }

    public func contextDisplayIconName(for context: KubeContext) -> String? {
        contextPreferences.loadContextDisplayMetadata(for: context.name)?.iconName
    }

    func contextSearchTokens(for context: KubeContext) -> [String] {
        guard let metadata = contextPreferences.loadContextDisplayMetadata(for: context.name) else {
            return [context.name]
        }
        return [
            context.name,
            metadata.alias,
            metadata.colorKey,
            metadata.iconName,
            metadata.group
        ].compactMap { $0 } + metadata.tags
    }

    public var visiblePods: [PodSummary] {
        if let visiblePodsCache {
            return visiblePodsCache
        }
        let values = filtered(state.pods) { pod in
            "\(pod.name) \(pod.displayStatus) \(pod.status) \(pod.namespace) \(pod.ageDescription) \(pod.cpuDisplay) \(pod.memoryDisplay) \(pod.totalRestarts)"
        }
        let result = sortedPods(values)
        visiblePodsCache = result
        return result
    }

    public var visibleDeployments: [DeploymentSummary] {
        if let visibleDeploymentsCache {
            return visibleDeploymentsCache
        }
        let result = stablySorted(filtered(state.deployments) { deployment in
            "\(deployment.name) \(deployment.namespace) \(deployment.replicaText)"
        }, by: deploymentComparator)
        visibleDeploymentsCache = result
        return result
    }

    public var visibleServices: [ServiceSummary] {
        if let visibleServicesCache {
            return visibleServicesCache
        }
        let result = stablySorted(filtered(state.services) { service in
            "\(service.name) \(service.namespace) \(service.type) \(service.clusterIP)"
        }, by: serviceComparator)
        visibleServicesCache = result
        return result
    }

    public var visibleStatefulSets: [ClusterResourceSummary] {
        visibleGenericResources(state.statefulSets, kind: .statefulSet)
    }

    public var visibleDaemonSets: [ClusterResourceSummary] {
        visibleGenericResources(state.daemonSets, kind: .daemonSet)
    }

    public var visibleJobs: [ClusterResourceSummary] {
        visibleGenericResources(state.jobs, kind: .job)
    }

    public var visibleCronJobs: [ClusterResourceSummary] {
        visibleGenericResources(state.cronJobs, kind: .cronJob)
    }

    public var visibleReplicaSets: [ClusterResourceSummary] {
        visibleGenericResources(state.replicaSets, kind: .replicaSet)
    }

    public var visiblePersistentVolumeClaims: [ClusterResourceSummary] {
        visibleGenericResources(state.persistentVolumeClaims, kind: .persistentVolumeClaim)
    }

    public var visiblePersistentVolumes: [ClusterResourceSummary] {
        visibleGenericResources(state.persistentVolumes, kind: .persistentVolume)
    }

    public var visibleStorageClasses: [ClusterResourceSummary] {
        visibleGenericResources(state.storageClasses, kind: .storageClass)
    }

    public var visibleHorizontalPodAutoscalers: [ClusterResourceSummary] {
        visibleGenericResources(state.horizontalPodAutoscalers, kind: .horizontalPodAutoscaler)
    }

    public var visibleNetworkPolicies: [ClusterResourceSummary] {
        visibleGenericResources(state.networkPolicies, kind: .networkPolicy)
    }

    public var visibleEndpoints: [ClusterResourceSummary] {
        visibleGenericResources(state.endpoints, kind: .endpoint)
    }

    public var visibleIngresses: [ClusterResourceSummary] {
        visibleGenericResources(state.ingresses, kind: .ingress)
    }

    public var visibleConfigMaps: [ClusterResourceSummary] {
        visibleGenericResources(state.configMaps, kind: .configMap)
    }

    public var visibleSecrets: [ClusterResourceSummary] {
        visibleGenericResources(state.secrets, kind: .secret)
    }

    public var visibleNodes: [ClusterResourceSummary] {
        visibleGenericResources(state.nodes, kind: .node)
    }

    public var visibleEvents: [EventSummary] {
        let key = VisibleEventsKey(
            query: state.resourceSearchQuery,
            column: eventSortColumn,
            ascending: eventSortAscending
        )
        if let kept = visibleEventsMemo?.result(for: state.events, key: key) {
            return kept
        }
        let result = sortedEvents(filtered(state.events) { event in
            "\(event.type) \(event.reason) \(event.objectName) \(event.message)"
        })
        visibleEventsMemo = RuneListMemo(source: state.events, key: key, result: result)
        return result
    }

    public var visibleHelmReleases: [HelmReleaseSummary] {
        let key = VisibleHelmReleasesKey(
            query: state.resourceSearchQuery,
            column: helmReleaseSortColumn,
            ascending: helmReleaseSortAscending
        )
        if let kept = visibleHelmReleasesMemo?.result(for: state.helmReleases, key: key) {
            return kept
        }
        let result = stablySorted(filtered(state.helmReleases) { release in
            "\(release.name) \(release.namespace) \(release.status) \(release.chart) \(release.appVersion)"
        }, by: helmReleaseComparator)
        visibleHelmReleasesMemo = RuneListMemo(source: state.helmReleases, key: key, result: result)
        return result
    }

    public var visibleOperatorResources: [OperatorResourceSummary] {
        let key = VisibleOperatorResourcesKey(
            query: state.resourceSearchQuery,
            column: operatorResourceSortColumn,
            ascending: operatorResourceSortAscending,
            focus: operatorResourceFocus,
            favorites: state.favoriteResourceIDs,
            contextName: state.selectedContext?.name
        )
        if let kept = visibleOperatorResourcesMemo?.result(for: state.operatorResources, key: key) {
            return kept
        }
        let result = operatorResourceSorted(filtered(focusedOperatorResources) { resource in
            let printerColumnText = resource.printerColumns
                .map { "\($0.title) \($0.value)" }
                .joined(separator: " ")
            return "\(resource.family) \(resource.kind) \(resource.name) \(resource.namespace ?? "") \(resource.status) \(resource.message) \(printerColumnText)"
        })
        visibleOperatorResourcesMemo = RuneListMemo(source: state.operatorResources, key: key, result: result)
        return result
    }

    public var focusedOperatorResources: [OperatorResourceSummary] {
        switch operatorResourceFocus {
        case .all:
            return state.operatorResources
        case .gitOps:
            return state.operatorResources.filter(Self.isGitOpsOperatorResource)
        case .flux:
            return state.operatorResources.filter(Self.isFluxOperatorResource)
        case .argoCD:
            return state.operatorResources.filter(Self.isArgoCDOperatorResource)
        case .unhealthy:
            return state.operatorResources.filter(Self.isUnhealthyGitOpsOperatorResource)
        }
    }

    public var gitOpsOperatorResourceCount: Int {
        state.operatorResources.filter(Self.isGitOpsOperatorResource).count
    }

    public var fluxOperatorResourceCount: Int {
        state.operatorResources.filter(Self.isFluxOperatorResource).count
    }

    public var argoCDOperatorResourceCount: Int {
        state.operatorResources.filter(Self.isArgoCDOperatorResource).count
    }

    public var unhealthyGitOpsOperatorResourceCount: Int {
        state.operatorResources.filter(Self.isUnhealthyGitOpsOperatorResource).count
    }

    public var operatorResourceFocusSummary: String {
        switch operatorResourceFocus {
        case .all:
            return "\(state.operatorResources.count) operator resource\(state.operatorResources.count == 1 ? "" : "s")"
        case .gitOps:
            return "\(gitOpsOperatorResourceCount) GitOps resource\(gitOpsOperatorResourceCount == 1 ? "" : "s") • Flux \(fluxOperatorResourceCount) • ArgoCD \(argoCDOperatorResourceCount) • Unhealthy \(unhealthyGitOpsOperatorResourceCount)"
        case .flux:
            return "\(fluxOperatorResourceCount) Flux resource\(fluxOperatorResourceCount == 1 ? "" : "s") • Unhealthy \(state.operatorResources.filter { Self.isFluxOperatorResource($0) && Self.isUnhealthyGitOpsOperatorResource($0) }.count)"
        case .argoCD:
            return "\(argoCDOperatorResourceCount) ArgoCD resource\(argoCDOperatorResourceCount == 1 ? "" : "s") • Unhealthy \(state.operatorResources.filter { Self.isArgoCDOperatorResource($0) && Self.isUnhealthyGitOpsOperatorResource($0) }.count)"
        case .unhealthy:
            return "\(unhealthyGitOpsOperatorResourceCount) unhealthy GitOps resource\(unhealthyGitOpsOperatorResourceCount == 1 ? "" : "s")"
        }
    }

    public var pagedOperatorResources: [OperatorResourceSummary] {
        let resources = visibleOperatorResources
        guard !resources.isEmpty else { return [] }
        let page = clampedOperatorResourcePage(forResourceCount: resources.count)
        if let kept = pagedOperatorResourcesMemo?.result(for: resources, key: page) {
            return kept
        }
        let start = page * Self.operatorResourcePageSize
        let result = Array(resources.dropFirst(start).prefix(Self.operatorResourcePageSize))
        pagedOperatorResourcesMemo = RuneListMemo(source: resources, key: page, result: result)
        return result
    }

    public var operatorResourcePageSummary: String {
        let count = visibleOperatorResources.count
        guard count > 0 else { return "0 resources" }
        let start = clampedOperatorResourcePage(forResourceCount: count) * Self.operatorResourcePageSize + 1
        let end = min(start + Self.operatorResourcePageSize - 1, count)
        return "\(start)-\(end) of \(count)"
    }

    public var canPageOperatorResourcesBackward: Bool {
        clampedOperatorResourcePage(forResourceCount: visibleOperatorResources.count) > 0
    }

    public var canPageOperatorResourcesForward: Bool {
        let count = visibleOperatorResources.count
        return (clampedOperatorResourcePage(forResourceCount: count) + 1) * Self.operatorResourcePageSize < count
    }
}
