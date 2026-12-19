import Foundation
import RuneCore

/// A replica count someone has dialled in, and the workload it is for.
struct ScaleReplicaDraft: Equatable {
    struct Workload: Equatable {
        let sources: [KubeConfigSource]
        let contextName: String
        let kind: KubeResourceKind
        let namespace: String
        let name: String
        let selectionRevision: UInt64
    }

    let workload: Workload
    let sourceIdentity: ReviewedKubeConfigSourceIdentity?
    var replicas: Int
}

extension RuneAppViewModel {
    /// The replica field of the workload on screen: the number dialled in
    /// for that very workload, or the count the cluster has. One field once
    /// served Deployments and StatefulSets alike and every refresh wrote the
    /// selected Deployment's count into it, also under a StatefulSet.
    public var scaleReplicaInput: Int {
        get {
            guard let shown = scalableWorkloadOnScreen else { return 1 }
            return replicaInput(for: shown.workload, desired: shown.desired)
        }
        set {
            guard let shown = scalableWorkloadOnScreen else { return }
            let replicas = max(0, newValue)
            if replicas == shown.desired {
                if scaleReplicaDraft != nil { scaleReplicaDraft = nil }
            } else if var draft = scaleReplicaDraft, draft.workload == shown.workload {
                guard draft.replicas != replicas else { return }
                draft.replicas = replicas
                scaleReplicaDraft = draft
            } else {
                // Capture once per edit, never on a view redraw.
                scaleReplicaDraft = ScaleReplicaDraft(
                    workload: shown.workload,
                    sourceIdentity: try? ReviewedKubeConfigSourceIdentity(sources: shown.workload.sources),
                    replicas: replicas
                )
            }
        }
    }

    func replicaInput(for workload: ScaleReplicaDraft.Workload, desired: Int) -> Int {
        guard let draft = scaleReplicaDraft, draft.workload == workload else { return max(0, desired) }
        return draft.replicas
    }

    /// The selected Deployment with its replica count in the cluster.
    var selectedDeploymentScale: (workload: ScaleReplicaDraft.Workload, desired: Int)? {
        guard let context = state.selectedContext, let deployment = state.selectedDeployment else { return nil }
        return (
            .init(
                sources: state.kubeConfigSources, contextName: context.name, kind: .deployment,
                namespace: deployment.namespace, name: deployment.name,
                selectionRevision: state.resourceSelectionRevision(for: .resource(.deployment))
            ),
            deployment.desiredReplicas
        )
    }

    /// The selected StatefulSet with its replica count in the cluster.
    var selectedStatefulSetScale: (workload: ScaleReplicaDraft.Workload, desired: Int)? {
        guard let context = state.selectedContext,
              let statefulSet = state.selectedStatefulSet,
              let replicas = Self.replicaCounts(from: statefulSet.primaryText) else { return nil }
        return (
            .init(
                sources: state.kubeConfigSources,
                contextName: context.name,
                kind: .statefulSet,
                namespace: statefulSet.namespace ?? state.selectedNamespace,
                name: statefulSet.name,
                selectionRevision: state.resourceSelectionRevision(for: .resource(.statefulSet))
            ),
            replicas.desired
        )
    }

    private var scalableWorkloadOnScreen: (workload: ScaleReplicaDraft.Workload, desired: Int)? {
        switch state.selectedWorkloadKind {
        case .deployment: selectedDeploymentScale
        case .statefulSet: selectedStatefulSetScale
        default: nil
        }
    }
}
