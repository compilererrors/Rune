import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public var selectedDeploymentRelatedPods: [PodSummary] {
        guard let deployment = state.selectedDeployment else { return [] }
        return relatedPods(for: deployment)
    }

    public var selectedDeploymentRelatedReplicaSets: [ClusterResourceSummary] {
        guard let deployment = state.selectedDeployment else { return [] }
        return relatedReplicaSets(for: deployment)
    }

    public var selectedDeploymentRelatedEvents: [EventSummary] {
        guard let deployment = state.selectedDeployment else { return [] }
        return relatedEvents(kind: .deployment, name: deployment.name, namespace: deployment.namespace)
    }

    public var selectedServiceRelatedPods: [PodSummary] {
        guard let service = state.selectedService else { return [] }
        return relatedPods(for: service)
    }

    public var selectedServiceRelatedEvents: [EventSummary] {
        guard let service = state.selectedService else { return [] }
        return relatedEvents(kind: .service, name: service.name, namespace: service.namespace)
    }

    public var selectedPodRelatedNode: ClusterResourceSummary? {
        guard let pod = state.selectedPod,
              let nodeName = pod.nodeName?.trimmingCharacters(in: .whitespacesAndNewlines),
              !nodeName.isEmpty else {
            return nil
        }
        return state.nodes.first { $0.name == nodeName }
    }

    public var selectedPodRelatedEvents: [EventSummary] {
        guard let pod = state.selectedPod else { return [] }
        return relatedEvents(kind: .pod, name: pod.name, namespace: pod.namespace).filter { event in
            event.involvedUID.map(pod.isObject(withUID:)) ?? true
        }
    }

    public var selectedServiceRelatedIngresses: [ClusterResourceSummary] {
        guard let service = state.selectedService else { return [] }
        return state.ingresses.filter { ingress in
            ingress.namespace == service.namespace
                && Self.serviceNames(fromIngressSecondaryText: ingress.secondaryText).contains(service.name)
        }
    }

    public var selectedStatefulSetRelatedPods: [PodSummary] {
        guard let statefulSet = state.selectedStatefulSet else { return [] }
        return relatedPods(forWorkloadResource: statefulSet)
    }

    public var selectedStatefulSetReplicaCounts: (ready: Int, desired: Int)? {
        Self.replicaCounts(from: state.selectedStatefulSet?.primaryText)
    }

    public var selectedDaemonSetRelatedPods: [PodSummary] {
        guard let daemonSet = state.selectedDaemonSet else { return [] }
        return relatedPods(forWorkloadResource: daemonSet)
    }

    public var selectedJobRelatedPods: [PodSummary] {
        guard let job = state.selectedJob else { return [] }
        return relatedPods(forWorkloadResource: job)
    }

    public var selectedCronJobRelatedJobs: [ClusterResourceSummary] {
        guard let cronJob = state.selectedCronJob else { return [] }
        return state.jobs.filter { job in
            job.namespace == cronJob.namespace
                && (job.name == cronJob.name || job.name.hasPrefix(cronJob.name + "-"))
        }
    }

    public var selectedHorizontalPodAutoscalerScaleTarget: HPAScaleTargetReference? {
        guard let hpa = state.selectedHorizontalPodAutoscaler,
              let target = Self.hpaScaleTarget(fromSecondaryText: hpa.secondaryText, namespace: hpa.namespace) else {
            return nil
        }

        switch target.kind {
        case .deployment:
            let namespace = target.namespace ?? state.selectedNamespace
            guard let deployment = state.deployments.first(where: { $0.name == target.name && $0.namespace == namespace }) else { return nil }
            return HPAScaleTargetReference(
                kind: .deployment,
                namespace: deployment.namespace,
                name: deployment.name,
                subtitle: RuneLanguage.current.text(.hpaTargetDeploymentSubtitle, ["namespace": deployment.namespace, "replicas": deployment.replicaText]),
                symbol: "square.stack.3d.up"
            )
        case .statefulSet:
            return statefulWorkloadTarget(target, symbol: "externaldrive.connected.to.line.below")
        case .daemonSet:
            return statefulWorkloadTarget(target, symbol: "server.rack")
        case .replicaSet:
            return statefulWorkloadTarget(target, symbol: "rectangle.stack")
        default:
            return nil
        }
    }

    public var selectedNodeRelatedPods: [PodSummary] {
        guard let node = state.selectedNode else { return [] }
        return state.pods.filter { pod in
            pod.nodeName == node.name
        }
    }

    public var selectedIngressRelatedServices: [ServiceSummary] {
        guard let ingress = state.selectedIngress else { return [] }
        let names = Set(Self.serviceNames(fromIngressSecondaryText: ingress.secondaryText))
        guard !names.isEmpty else { return [] }
        return state.services.filter { service in
            service.namespace == ingress.namespace && names.contains(service.name)
        }
    }

    public var selectedReplicaSetRelatedPods: [PodSummary] {
        guard let replicaSet = state.selectedReplicaSet else { return [] }
        return relatedPods(for: replicaSet)
    }

    public var selectedPersistentVolumeClaimRelatedPersistentVolume: ClusterResourceSummary? {
        guard let pvc = state.selectedPersistentVolumeClaim,
              let volumeName = Self.persistentVolumeName(fromPVCSecondaryText: pvc.secondaryText) else {
            return nil
        }
        return state.persistentVolumes.first { $0.name == volumeName }
    }

    public var selectedPersistentVolumeRelatedPersistentVolumeClaims: [ClusterResourceSummary] {
        guard let persistentVolume = state.selectedPersistentVolume else { return [] }
        return state.persistentVolumeClaims.filter { pvc in
            Self.persistentVolumeName(fromPVCSecondaryText: pvc.secondaryText) == persistentVolume.name
        }
    }

    public var selectedRBACBindingReferencedRole: ClusterResourceSummary? {
        guard let binding = state.selectedRBACResource,
              let reference = Self.rbacRoleReference(fromPrimaryText: binding.primaryText, bindingKind: binding.kind) else {
            return nil
        }

        switch reference.kind {
        case .role:
            return state.rbacRoles.first { role in
                role.name == reference.name && role.namespace == binding.namespace
            }
        case .clusterRole:
            return state.rbacClusterRoles.first { role in
                role.name == reference.name
            }
        default:
            return nil
        }
    }

    public var selectedRBACRoleRelatedBindings: [ClusterResourceSummary] {
        guard let role = state.selectedRBACResource,
              role.kind == .role || role.kind == .clusterRole else {
            return []
        }
        let bindings = state.rbacRoleBindings + state.rbacClusterRoleBindings
        return bindings.filter { binding in
            guard let reference = Self.rbacRoleReference(fromPrimaryText: binding.primaryText, bindingKind: binding.kind),
                  reference.kind == role.kind,
                  reference.name == role.name else {
                return false
            }
            if role.kind == .role {
                return binding.namespace == role.namespace
            }
            return true
        }
    }

    public func relatedEvents(for resource: ClusterResourceSummary) -> [EventSummary] {
        relatedEvents(kind: resource.kind, name: resource.name, namespace: resource.namespace)
    }

    /// The inspectors ask for this on every update of the root view. Events
    /// are matched first and duplicates dropped after: an event's id is put
    /// together from several of its fields, and building one for every event
    /// of a long list cost far more than the matching (37 ms against 0.2 ms
    /// for 20,000 events).
    public func relatedEvents(kind: KubeResourceKind, name: String, namespace: String?) -> [EventSummary] {
        let kindName = kind.singularTypeName
        func isRelated(_ event: EventSummary) -> Bool {
            guard event.objectName == name else { return false }
            if let eventKind = event.involvedKind?.trimmingCharacters(in: .whitespacesAndNewlines), !eventKind.isEmpty {
                guard eventKind.caseInsensitiveCompare(kindName) == .orderedSame else { return false }
            }
            guard kind.isNamespaced, let namespace, !namespace.isEmpty else { return true }
            guard let eventNamespace = event.involvedNamespace?.trimmingCharacters(in: .whitespacesAndNewlines), !eventNamespace.isEmpty else {
                return true
            }
            return eventNamespace == namespace
        }

        var seen = Set<String>()
        var related: [EventSummary] = []
        func appendMatches(_ events: [EventSummary]) {
            for event in events where isRelated(event) && seen.insert(event.id).inserted {
                related.append(event)
            }
        }
        let current = state.events
        let overview = state.overviewEvents
        appendMatches(current)
        if !runeArraysShareStorage(current, overview) { appendMatches(overview) }
        return related
    }

    public func openSelectedDeploymentPods() {
        guard let pod = selectedDeploymentRelatedPods.first else { return }
        openDeploymentRelatedPod(pod)
    }

    public func openDeploymentRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openPodRelatedNode(_ node: ClusterResourceSummary) {
        setSection(.storage, trackHistory: false, triggerReload: false)
        setWorkloadKind(.node, trackHistory: false, triggerReload: false)
        selectNode(node, trackHistory: true)
    }

    public func openRelatedEvent(_ event: EventSummary) {
        setSection(.events, trackHistory: false, triggerReload: false)
        selectEvent(event, trackHistory: true)
    }

    public func openDeploymentRelatedReplicaSet(_ replicaSet: ClusterResourceSummary) {
        setSection(.workloads, trackHistory: false, triggerReload: false)
        setWorkloadKind(.replicaSet, trackHistory: false, triggerReload: false)
        selectReplicaSet(replicaSet, trackHistory: true)
    }

    public func openSelectedServicePods() {
        guard let pod = selectedServiceRelatedPods.first else { return }
        openServiceRelatedPod(pod)
    }

    public func openServiceRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openServiceRelatedIngress(_ ingress: ClusterResourceSummary) {
        setSection(.networking, trackHistory: false, triggerReload: false)
        setWorkloadKind(.ingress, trackHistory: false, triggerReload: false)
        selectIngress(ingress, trackHistory: true)
    }

    public func openStatefulSetRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openDaemonSetRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openJobRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openCronJobRelatedJob(_ job: ClusterResourceSummary) {
        setSection(.workloads, trackHistory: false, triggerReload: false)
        setWorkloadKind(.job, trackHistory: false, triggerReload: false)
        selectJob(job, trackHistory: true)
    }

    public func openHorizontalPodAutoscalerScaleTarget(_ target: HPAScaleTargetReference) {
        setSection(.workloads, trackHistory: false, triggerReload: false)
        setWorkloadKind(target.kind, trackHistory: false, triggerReload: false)
        switch target.kind {
        case .deployment:
            let namespace = target.namespace ?? state.selectedNamespace
            selectDeployment(
                state.deployments.first { $0.name == target.name && $0.namespace == namespace },
                trackHistory: true
            )
        case .statefulSet:
            selectStatefulSet(matchingTarget: target)
        case .daemonSet:
            selectDaemonSet(matchingTarget: target)
        case .replicaSet:
            selectReplicaSet(matchingTarget: target)
        default:
            recordNavigationCheckpoint()
        }
    }

    public func openNodeRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openIngressRelatedService(_ service: ServiceSummary) {
        setSection(.networking, trackHistory: false, triggerReload: false)
        setWorkloadKind(.service, trackHistory: false, triggerReload: false)
        selectService(service, trackHistory: true)
    }

    public func openReplicaSetRelatedPod(_ pod: PodSummary) {
        openPodRelationship(pod)
    }

    public func openPersistentVolumeClaimRelatedPersistentVolume(_ persistentVolume: ClusterResourceSummary) {
        setSection(.storage, trackHistory: false, triggerReload: false)
        setWorkloadKind(.persistentVolume, trackHistory: false, triggerReload: false)
        selectPersistentVolume(persistentVolume, trackHistory: true)
    }

    public func openPersistentVolumeRelatedPersistentVolumeClaim(_ persistentVolumeClaim: ClusterResourceSummary) {
        setSection(.storage, trackHistory: false, triggerReload: false)
        setWorkloadKind(.persistentVolumeClaim, trackHistory: false, triggerReload: false)
        selectPersistentVolumeClaim(persistentVolumeClaim, trackHistory: true)
    }

    public func openRBACBindingReferencedRole(_ role: ClusterResourceSummary) {
        setSection(.rbac, trackHistory: false, triggerReload: false)
        setWorkloadKind(role.kind, trackHistory: false, triggerReload: false)
        selectRBACResource(role, trackHistory: true)
    }

    public func openRBACRoleRelatedBinding(_ binding: ClusterResourceSummary) {
        setSection(.rbac, trackHistory: false, triggerReload: false)
        setWorkloadKind(binding.kind, trackHistory: false, triggerReload: false)
        selectRBACResource(binding, trackHistory: true)
    }

    private func openPodRelationship(_ pod: PodSummary) {
        setSection(.workloads, trackHistory: false, triggerReload: false)
        setWorkloadKind(.pod, trackHistory: false, triggerReload: false)
        selectPod(pod, trackHistory: true)
    }

    private func relatedPods(for deployment: DeploymentSummary) -> [PodSummary] {
        let replicaSetPods = relatedReplicaSets(for: deployment).flatMap(relatedPods(for:))
        let prefixPods = state.pods.filter { pod in
            pod.namespace == deployment.namespace
                && (pod.name == deployment.name || pod.name.hasPrefix(deployment.name + "-"))
        }
        return uniquePods(replicaSetPods + prefixPods)
    }

    private func relatedReplicaSets(for deployment: DeploymentSummary) -> [ClusterResourceSummary] {
        state.replicaSets.filter { replicaSet in
            replicaSet.namespace == deployment.namespace
                && (
                    replicaSet.name == deployment.name
                    || replicaSet.name.hasPrefix(deployment.name + "-")
                    || replicaSet.secondaryText.localizedCaseInsensitiveContains("Deployment/\(deployment.name)")
                    || Self.ownerReferencesContain(replicaSet.ownerReferencesLine, kind: .deployment, name: deployment.name)
                )
        }
    }

    private func relatedPods(for replicaSet: ClusterResourceSummary) -> [PodSummary] {
        relatedPods(forWorkloadResource: replicaSet)
    }

    private func relatedPods(forWorkloadResource resource: ClusterResourceSummary) -> [PodSummary] {
        state.pods.filter { pod in
            pod.namespace == resource.namespace
                && (
                    pod.name == resource.name
                    || pod.name.hasPrefix(resource.name + "-")
                    || Self.ownerReferencesContain(pod.ownerReferencesLine, kind: resource.kind, name: resource.name)
                )
        }
    }

    private func relatedPods(for service: ServiceSummary) -> [PodSummary] {
        let deploymentMatches = state.deployments.filter { deployment in
            deployment.namespace == service.namespace
                && (deployment.name == service.name || Self.selectorsOverlap(service.selector, deployment.selector))
        }
        let deploymentPods = deploymentMatches.flatMap(relatedPods(for:))
        if !deploymentPods.isEmpty {
            return uniquePods(deploymentPods)
        }
        let prefixPods = state.pods.filter { pod in
            pod.namespace == service.namespace
                && (pod.name == service.name || pod.name.hasPrefix(service.name + "-"))
        }
        return uniquePods(prefixPods)
    }

    private func statefulWorkloadTarget(_ target: (kind: KubeResourceKind, namespace: String?, name: String), symbol: String) -> HPAScaleTargetReference? {
        let resources: [ClusterResourceSummary]
        switch target.kind {
        case .statefulSet:
            resources = state.statefulSets
        case .daemonSet:
            resources = state.daemonSets
        case .replicaSet:
            resources = state.replicaSets
        default:
            return nil
        }
        guard let resource = resources.first(where: { $0.name == target.name && $0.namespace == target.namespace }) else { return nil }
        return HPAScaleTargetReference(
            kind: resource.kind,
            namespace: resource.namespace,
            name: resource.name,
            subtitle: "\(resource.namespace ?? state.selectedNamespace) · \(resource.primaryText)",
            symbol: symbol
        )
    }

    func selectStatefulSet(matchingTarget target: HPAScaleTargetReference) {
        selectStatefulSet(
            state.statefulSets.first { $0.name == target.name && $0.namespace == target.namespace },
            trackHistory: true
        )
    }

    func selectDaemonSet(matchingTarget target: HPAScaleTargetReference) {
        selectDaemonSet(
            state.daemonSets.first { $0.name == target.name && $0.namespace == target.namespace },
            trackHistory: true
        )
    }

    func selectReplicaSet(matchingTarget target: HPAScaleTargetReference) {
        selectReplicaSet(
            state.replicaSets.first { $0.name == target.name && $0.namespace == target.namespace },
            trackHistory: true
        )
    }

    private func uniquePods(_ pods: [PodSummary]) -> [PodSummary] {
        var seen = Set<String>()
        return pods.filter { pod in
            seen.insert(pod.id).inserted
        }
    }

    private static func selectorsOverlap(_ lhs: [String: String]?, _ rhs: [String: String]?) -> Bool {
        guard let lhs, let rhs, !lhs.isEmpty, !rhs.isEmpty else { return false }
        return lhs.contains { key, value in
            rhs[key]?.caseInsensitiveCompare(value) == .orderedSame
        }
    }

    private static func ownerReferencesContain(_ line: String?, kind: KubeResourceKind, name: String) -> Bool {
        guard let line else { return false }
        let expected = "\(kind.singularTypeName)/\(name)"
        return line
            .split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .contains { $0.caseInsensitiveCompare(expected) == .orderedSame }
    }

    private static func serviceNames(fromIngressSecondaryText text: String) -> [String] {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        let lowercased = trimmed.lowercased()
        guard lowercased.hasPrefix("service ") || lowercased.hasPrefix("services ") else { return [] }

        let prefixLength = lowercased.hasPrefix("services ") ? "services ".count : "service ".count
        let start = trimmed.index(trimmed.startIndex, offsetBy: prefixLength)
        return trimmed[start...]
            .split(separator: ",")
            .map { raw in
                raw
                    .split(separator: ":")
                    .first
                    .map(String.init)?
                    .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            }
            .filter { !$0.isEmpty }
    }

    private static func persistentVolumeName(fromPVCSecondaryText text: String) -> String? {
        let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
        guard trimmed.lowercased().hasPrefix("pv ") else { return nil }
        let start = trimmed.index(trimmed.startIndex, offsetBy: "PV ".count)
        let name = trimmed[start...]
            .split(separator: "·")
            .first
            .map(String.init)?
            .trimmingCharacters(in: .whitespacesAndNewlines)
        guard let name, !name.isEmpty else { return nil }
        return name
    }

    private static func hpaScaleTarget(fromSecondaryText text: String, namespace: String?) -> (kind: KubeResourceKind, namespace: String?, name: String)? {
        let parts = text
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .split(separator: "/", maxSplits: 1)
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
        guard parts.count == 2, !parts[1].isEmpty else { return nil }

        let kind: KubeResourceKind?
        switch parts[0].lowercased() {
        case "deployment", "deployments":
            kind = .deployment
        case "statefulset", "statefulsets":
            kind = .statefulSet
        case "daemonset", "daemonsets":
            kind = .daemonSet
        case "replicaset", "replicasets":
            kind = .replicaSet
        default:
            kind = nil
        }
        guard let kind else { return nil }
        return (kind, namespace, parts[1])
    }

    static func replicaCounts(from text: String?) -> (ready: Int, desired: Int)? {
        guard let text else { return nil }
        let firstToken = text
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .split(whereSeparator: \.isWhitespace)
            .first
        guard let firstToken,
              let slash = firstToken.firstIndex(of: "/"),
              let ready = Int(firstToken[..<slash]),
              let desired = Int(firstToken[firstToken.index(after: slash)...])
        else {
            return nil
        }
        return (ready, desired)
    }

    private static func rbacRoleReference(fromPrimaryText text: String, bindingKind: KubeResourceKind) -> (kind: KubeResourceKind, name: String)? {
        guard bindingKind == .roleBinding || bindingKind == .clusterRoleBinding else { return nil }
        let normalized = text
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .replacingOccurrences(of: "→", with: "")
            .trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalized.isEmpty else { return nil }

        let parts = normalized
            .split(separator: "/", maxSplits: 1)
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
        if parts.count == 2 {
            switch parts[0].lowercased() {
            case "role":
                return (.role, parts[1])
            case "clusterrole":
                return (.clusterRole, parts[1])
            default:
                return nil
            }
        }

        if bindingKind == .clusterRoleBinding {
            return (.clusterRole, normalized)
        }
        return (.role, normalized)
    }

    func openOverviewReference(_ reference: OverviewResourceReference) {
        prepareNavigationMutation(trackHistory: true)
        let namespace = reference.namespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        if !namespace.isEmpty,
           namespace.caseInsensitiveCompare(state.selectedNamespace) != .orderedSame {
            setNamespace(namespace, trackHistory: false, triggerReload: false)
        }

        switch reference.kind {
        case .pod:
            let current = state.selectedSection == .overview ? state.overviewPods : state.pods
            guard let pod = current.first(where: { $0.name == reference.name && (namespace.isEmpty || $0.namespace == namespace) }) else {
                refreshCurrentView(debounced: false)
                return
            }
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.pod, trackHistory: false, triggerReload: false)
            selectPod(pod, trackHistory: true)
        case .deployment:
            setSection(.workloads, trackHistory: false, triggerReload: false)
            setWorkloadKind(.deployment, trackHistory: false, triggerReload: false)
            if let deployment = state.deployments.first(where: { $0.name == reference.name && (namespace.isEmpty || $0.namespace == namespace) }) {
                selectDeployment(deployment, trackHistory: true)
            } else {
                refreshCurrentView()
                recordNavigationCheckpoint()
            }
        case .service:
            setSection(.networking, trackHistory: false, triggerReload: false)
            setWorkloadKind(.service, trackHistory: false, triggerReload: false)
            if let service = state.services.first(where: { $0.name == reference.name && (namespace.isEmpty || $0.namespace == namespace) }) {
                selectService(service, trackHistory: true)
            } else {
                refreshCurrentView()
                recordNavigationCheckpoint()
            }
        case .event:
            if let event = state.overviewEvents.first(where: { $0.id == reference.name })
                ?? state.events.first(where: { $0.id == reference.name }) {
                openEventSource(event)
            } else {
                openOverviewModule(.events)
            }
        case .persistentVolumeClaim:
            setSection(.storage, trackHistory: false, triggerReload: false)
            setWorkloadKind(.persistentVolumeClaim, trackHistory: false, triggerReload: false)
            if let persistentVolumeClaim = state.persistentVolumeClaims.first(where: { $0.name == reference.name && (namespace.isEmpty || $0.namespace == namespace) }) {
                selectPersistentVolumeClaim(persistentVolumeClaim, trackHistory: true)
            } else {
                refreshCurrentView()
                recordNavigationCheckpoint()
            }
        case .persistentVolume:
            setSection(.storage, trackHistory: false, triggerReload: false)
            setWorkloadKind(.persistentVolume, trackHistory: false, triggerReload: false)
            if let persistentVolume = state.persistentVolumes.first(where: { $0.name == reference.name }) {
                selectPersistentVolume(persistentVolume, trackHistory: true)
            } else {
                refreshCurrentView()
                recordNavigationCheckpoint()
            }
        default:
            openOverviewModule(.pods)
        }
    }

    /// Sets section, namespace, and selection from an event `involvedObject` (workload or namespaced resource).
    public func openEventSource(_ event: EventSummary) {
        prepareNavigationMutation(trackHistory: true)
        let targetNs = event.involvedNamespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        if !targetNs.isEmpty && targetNs != state.selectedNamespace {
            stageEventSourceNavigation(event)
            setNamespace(targetNs, trackHistory: false, triggerReload: true)
            return
        }
        navigateToEventSource(event)
    }

    private func stageEventSourceNavigation(_ event: EventSummary) {
        let eventNamespace = event.involvedNamespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        pendingOpenEventSource = PendingEventSourceNavigation(
            event: event,
            contextName: state.selectedContext?.name,
            namespace: eventNamespace.isEmpty ? state.selectedNamespace : eventNamespace
        )
    }

    func cancelPendingEventSourceNavigation() {
        pendingOpenEventSource = nil
        navigateFromEventFetchAttempts = 0
    }

    private func deferFetchOrShowEventDetail(event: EventSummary, showEventDetail: () -> Void) {
        if navigateFromEventFetchAttempts < 2 {
            navigateFromEventFetchAttempts += 1
            stageEventSourceNavigation(event)
            scheduleRefreshCurrentView(forceNamespaceMetadataRefresh: false, debounced: false)
        } else {
            cancelPendingEventSourceNavigation()
            showEventDetail()
        }
    }

    func navigateToEventSource(_ event: EventSummary, afterListRefresh: Bool = false) {
        let startedFromEvents = state.selectedSection == .events
        let kind = event.involvedKind?.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() ?? ""
        let name = event.objectName.trimmingCharacters(in: .whitespacesAndNewlines)
        let namespace = event.involvedNamespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        defer {
            if startedFromEvents, state.selectedSection != .events {
                state.resourceSearchQuery = ""
            }
        }

        func matchesEventObject(candidateName: String, candidateNamespace: String?, requireNamespace: Bool = true) -> Bool {
            guard candidateName == name else { return false }
            guard requireNamespace, !namespace.isEmpty else { return true }
            return candidateNamespace == namespace
        }

        func showEventDetail() {
            setSection(.events, trackHistory: false, triggerReload: false)
            selectEvent(event, trackHistory: true)
        }

        switch kind {
        case "pod", "":
            // An event may outlive its pod, and the same name can now point
            // to a different object. Never open logs for that replacement.
            let fromOverview = state.selectedSection == .overview && !afterListRefresh
            let rows = fromOverview ? state.overviewPods : state.pods
            let candidate = rows.first { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }
            let freshness = state.freshness(for: .pods)
            if let candidate, let uid = event.involvedUID, !candidate.isObject(withUID: uid) {
                cancelPendingEventSourceNavigation()
                showEventDetail()
                return
            }
            // Events can stay open while only their list is being watched.
            // Verify an old pod list once before requesting details or logs.
            let recent = freshness.status == .live && freshness.updatedAt.map {
                Date().timeIntervalSince($0) <= overviewHeavyRequestCooldownTTL
            } == true
            if !afterListRefresh, state.selectedContext != nil,
               state.selectedContext?.name != demoContextName, !recent, candidate != nil {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
                return
            }
            if let pod = candidate, freshness.status != .stale && freshness.status != .failed {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.pod, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectPod(pod, trackHistory: true)
            } else if afterListRefresh || fromOverview || candidate != nil {
                cancelPendingEventSourceNavigation()
                showEventDetail()
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "deployment":
            if let deployment = state.deployments.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.deployment, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectDeployment(deployment, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "statefulset":
            if let resource = state.statefulSets.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.statefulSet, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectStatefulSet(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "daemonset":
            if let resource = state.daemonSets.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.daemonSet, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectDaemonSet(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "job":
            if let resource = state.jobs.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.job, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectJob(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "cronjob":
            if let resource = state.cronJobs.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.cronJob, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectCronJob(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "replicaset":
            if let resource = state.replicaSets.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.replicaSet, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectReplicaSet(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "service":
            if let service = state.services.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.networking, trackHistory: false, triggerReload: false)
                setWorkloadKind(.service, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectService(service, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "ingress":
            if let resource = state.ingresses.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.networking, trackHistory: false, triggerReload: false)
                setWorkloadKind(.ingress, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectIngress(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "configmap":
            if let resource = state.configMaps.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.config, trackHistory: false, triggerReload: false)
                setWorkloadKind(.configMap, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectConfigMap(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "secret":
            if let resource = state.secrets.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.config, trackHistory: false, triggerReload: false)
                setWorkloadKind(.secret, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectSecret(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "node":
            if let resource = state.nodes.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace, requireNamespace: false) }) {
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.node, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectNode(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "persistentvolumeclaim":
            if let resource = state.persistentVolumeClaims.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.persistentVolumeClaim, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectPersistentVolumeClaim(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "persistentvolume":
            if let resource = state.persistentVolumes.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace, requireNamespace: false) }) {
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.persistentVolume, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectPersistentVolume(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "storageclass":
            if let resource = state.storageClasses.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace, requireNamespace: false) }) {
                setSection(.storage, trackHistory: false, triggerReload: false)
                setWorkloadKind(.storageClass, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectStorageClass(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "horizontalpodautoscaler":
            if let resource = state.horizontalPodAutoscalers.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.workloads, trackHistory: false, triggerReload: false)
                setWorkloadKind(.horizontalPodAutoscaler, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectHorizontalPodAutoscaler(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        case "networkpolicy":
            if let resource = state.networkPolicies.first(where: { matchesEventObject(candidateName: $0.name, candidateNamespace: $0.namespace) }) {
                setSection(.networking, trackHistory: false, triggerReload: false)
                setWorkloadKind(.networkPolicy, trackHistory: false, triggerReload: false)
                navigateFromEventFetchAttempts = 0
                selectNetworkPolicy(resource, trackHistory: true)
            } else {
                deferFetchOrShowEventDetail(event: event, showEventDetail: showEventDetail)
            }
        default:
            navigateFromEventFetchAttempts = 0
            showEventDetail()
        }
    }
}
