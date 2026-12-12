import AppKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public var selectedPodCount: Int {
        state.selectedPodIDs.count
    }

    public var areAllVisiblePodsSelectedForBulkActions: Bool {
        let selectedIDs = state.selectedPodIDs
        guard !selectedIDs.isEmpty else { return false }
        let visible = visiblePods
        // Stops at the first pod that is not selected, so a few selected
        // among thousands costs a few lookups instead of a set of every id.
        guard !visible.isEmpty else { return false }
        return visible.allSatisfy { selectedIDs.contains($0.id) }
    }

    public var selectedPodsForBulkActions: [PodSummary] {
        let selectedIDs = state.selectedPodIDs
        guard !selectedIDs.isEmpty else { return [] }
        return sortedPods(state.pods.filter { selectedIDs.contains($0.id) })
    }

    public var visibleGenericResourcesForBulkActions: [ClusterResourceSummary] {
        switch state.selectedWorkloadKind {
        case .statefulSet: return visibleStatefulSets
        case .daemonSet: return visibleDaemonSets
        case .job: return visibleJobs
        case .cronJob: return visibleCronJobs
        case .replicaSet: return visibleReplicaSets
        case .horizontalPodAutoscaler: return visibleHorizontalPodAutoscalers
        case .ingress: return visibleIngresses
        case .networkPolicy: return visibleNetworkPolicies
        case .endpoint: return visibleEndpoints
        case .configMap: return visibleConfigMaps
        case .secret: return visibleSecrets
        case .persistentVolumeClaim: return visiblePersistentVolumeClaims
        case .persistentVolume: return visiblePersistentVolumes
        case .storageClass: return visibleStorageClasses
        case .node: return visibleNodes
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding: return visibleRBACResources
        case .pod, .deployment, .service, .event:
            return []
        }
    }

    private var genericResourcesForBulkActions: [ClusterResourceSummary] {
        switch state.selectedWorkloadKind {
        case .statefulSet: return state.statefulSets
        case .daemonSet: return state.daemonSets
        case .job: return state.jobs
        case .cronJob: return state.cronJobs
        case .replicaSet: return state.replicaSets
        case .horizontalPodAutoscaler: return state.horizontalPodAutoscalers
        case .ingress: return state.ingresses
        case .networkPolicy: return state.networkPolicies
        case .endpoint: return state.endpoints
        case .configMap: return state.configMaps
        case .secret: return state.secrets
        case .persistentVolumeClaim: return state.persistentVolumeClaims
        case .persistentVolume: return state.persistentVolumes
        case .storageClass: return state.storageClasses
        case .node: return state.nodes
        case .serviceAccount: return state.serviceAccounts
        case .role: return state.rbacRoles
        case .roleBinding: return state.rbacRoleBindings
        case .clusterRole: return state.rbacClusterRoles
        case .clusterRoleBinding: return state.rbacClusterRoleBindings
        case .pod, .deployment, .service, .event: return []
        }
    }

    public var selectedGenericResourceCount: Int {
        selectedGenericResourcesForBulkActions.count
    }

    public var areAllVisibleGenericResourcesSelectedForBulkActions: Bool {
        // Asked on every update of the root view. With nothing selected, or
        // fewer selected than shown, the answer needs no ids at all.
        let selectedIDs = state.selectedGenericResourceIDs
        guard !selectedIDs.isEmpty else { return false }
        let visible = visibleGenericResourcesForBulkActions
        guard !visible.isEmpty else { return false }
        return visible.allSatisfy { selectedIDs.contains($0.id) }
    }

    public var selectedGenericResourcesForBulkActions: [ClusterResourceSummary] {
        let selectedIDs = state.selectedGenericResourceIDs
        guard !selectedIDs.isEmpty else { return [] }
        return genericResourceSorted(genericResourcesForBulkActions.filter { selectedIDs.contains($0.id) })
    }

    public var canCopySelectedGenericResourceComparison: Bool {
        selectedGenericResourcesForBulkActions.count >= 2
    }

    public var selectedGenericResourceComparisonText: String {
        let resources = selectedGenericResourcesForBulkActions
        guard !resources.isEmpty else { return "" }

        let language = RuneLanguage.current
        var comparison = ""
        comparison.reserveCapacity(160 + resources.count * 120)
        comparison += language.text(.compareSummaryTitle, ["kind": state.selectedWorkloadKind.title])
        comparison += "\n"
        comparison += language.text(
            .compareSummaryContext,
            ["context": state.selectedContext?.name ?? language.text(.compareSummaryNoContext)]
        )
        comparison += "\n"
        comparison += language.text(
            .compareSummaryNamespace,
            ["namespace": state.selectedNamespace.isEmpty ? language.text(.compareSummaryCluster) : state.selectedNamespace]
        )
        comparison += "\n"
        comparison += language.text(.compareSummaryCount, ["count": "\(resources.count)"])
        comparison += "\n\n"

        for resource in resources {
            comparison += "- "
            if let namespace = resource.namespace {
                comparison += namespace
                comparison += "/"
            }
            comparison += resource.name
            comparison += "\n  "
            comparison += language.text(.compareSummaryKind, ["kind": resource.kind.title])
            comparison += "\n  "
            comparison += language.text(.compareSummaryPrimary, ["value": resource.primaryText])
            comparison += "\n  "
            comparison += language.text(.compareSummarySecondary, ["value": resource.secondaryText])
            comparison += "\n\n"
        }

        comparison.removeLast(2)
        return comparison
    }

    public func isPodSelectedForBulkAction(_ pod: PodSummary) -> Bool {
        state.selectedPodIDs.contains(pod.id)
    }

    public func togglePodBulkSelection(_ pod: PodSummary) {
        state.toggleSelectedPodID(pod.id)
    }

    public func selectAllVisiblePodsForBulkActions() {
        state.setSelectedPodIDs(state.selectedPodIDs.union(visiblePods.map(\.id)))
    }

    public func toggleAllVisiblePodsForBulkActions() {
        let visibleIDs = Set(visiblePods.map(\.id))
        if areAllVisiblePodsSelectedForBulkActions {
            state.setSelectedPodIDs(state.selectedPodIDs.subtracting(visibleIDs))
        } else {
            selectAllVisiblePodsForBulkActions()
        }
    }

    public func clearPodBulkSelection() {
        state.clearSelectedPodIDs()
    }

    public func isGenericResourceSelectedForBulkAction(_ resource: ClusterResourceSummary) -> Bool {
        state.selectedGenericResourceIDs.contains(resource.id)
    }

    public func toggleGenericResourceBulkSelection(_ resource: ClusterResourceSummary) {
        state.toggleSelectedGenericResourceID(
            resource.id,
            validIDs: Set(genericResourcesForBulkActions.map(\.id))
        )
    }

    public func toggleAllVisibleGenericResourcesForBulkActions() {
        let visibleIDs = Set(visibleGenericResourcesForBulkActions.map(\.id))
        let validIDs = Set(genericResourcesForBulkActions.map(\.id))
        if areAllVisibleGenericResourcesSelectedForBulkActions {
            state.setSelectedGenericResourceIDs(
                state.selectedGenericResourceIDs.subtracting(visibleIDs),
                validIDs: validIDs
            )
        } else {
            state.setSelectedGenericResourceIDs(
                state.selectedGenericResourceIDs.union(visibleIDs),
                validIDs: validIDs
            )
        }
    }

    public func clearGenericResourceBulkSelection() {
        state.clearSelectedGenericResourceIDs()
    }

    func clearResourceBulkSelections() {
        state.clearSelectedPodIDs()
        state.clearSelectedGenericResourceIDs()
    }

    public func copySelectedGenericResourceComparisonToClipboard(
        to pasteboard: NSPasteboard = .general
    ) {
        guard canCopySelectedGenericResourceComparison else { return }
        let comparison = selectedGenericResourceComparisonText
        guard !comparison.isEmpty else { return }
        pasteboard.clearContents()
        pasteboard.setString(comparison, forType: .string)
    }
}
