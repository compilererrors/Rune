import Foundation

public struct KubeConfigSource: Identifiable, Hashable, Codable, Sendable {
    public let id: String
    public let path: String
    public let displayName: String

    public init(url: URL) {
        self.id = url.path
        self.path = url.path
        self.displayName = url.lastPathComponent
    }

    public var url: URL {
        URL(fileURLWithPath: path)
    }
}

public struct KubeContext: Identifiable, Hashable, Codable, Sendable {
    public let name: String

    public init(name: String) {
        self.name = name
    }

    public var id: String { name }
}

public enum RuneHealthCheckStatus: String, Codable, Sendable {
    case running
    case passed
    case warning
    case failed
}

public struct RuneHealthCheck: Identifiable, Hashable, Codable, Sendable {
    public let id: String
    public let title: String
    public let status: RuneHealthCheckStatus
    /// Rune's own line about the check.
    public let message: String
    /// The error the server or client returned, word for word, shown under `message`.
    public let detail: String?

    public init(id: String, title: String, status: RuneHealthCheckStatus, message: String, detail: String? = nil) {
        self.id = id
        self.title = title
        self.status = status
        self.message = message
        let trimmed = detail?.trimmingCharacters(in: .whitespacesAndNewlines)
        self.detail = trimmed?.isEmpty == false ? trimmed : nil
    }

    /// The same check with the error it came from.
    public func withDetail(_ detail: String) -> RuneHealthCheck {
        RuneHealthCheck(id: id, title: title, status: status, message: message, detail: detail)
    }
}

public enum RuneSnapshotFreshnessStatus: String, Codable, Sendable {
    case idle
    case refreshing
    case reconnecting
    case live
    case stale
    case failed
}

public struct RuneSnapshotFreshness: Hashable, Codable, Sendable {
    public let status: RuneSnapshotFreshnessStatus
    public let updatedAt: Date?
    public let message: String

    public init(status: RuneSnapshotFreshnessStatus = .idle, updatedAt: Date? = nil, message: String = "No data loaded") {
        self.status = status
        self.updatedAt = updatedAt
        self.message = message
    }
}

public enum RuneResourceListFamily: String, CaseIterable, Hashable, Codable, Sendable {
    case pods
    case deployments
    case statefulSets
    case daemonSets
    case jobs
    case cronJobs
    case replicaSets
    case persistentVolumeClaims
    case persistentVolumes
    case storageClasses
    case horizontalPodAutoscalers
    case networkPolicies
    case services
    case endpoints
    case ingresses
    case configMaps
    case secrets
    case nodes
    case events
    case helmReleases
    case operatorResources
    case rbacRoles
    case serviceAccounts
    case rbacRoleBindings
    case rbacClusterRoles
    case rbacClusterRoleBindings

    public init?(snapshotWarningLabel: String) {
        switch snapshotWarningLabel.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() {
        case "pods", "podstatuses":
            self = .pods
        case "deployments", "deployments-count":
            self = .deployments
        case "statefulsets":
            self = .statefulSets
        case "daemonsets":
            self = .daemonSets
        case "jobs":
            self = .jobs
        case "cronjobs", "cronjobs-count":
            self = .cronJobs
        case "replicasets":
            self = .replicaSets
        case "pvcs":
            self = .persistentVolumeClaims
        case "pvs":
            self = .persistentVolumes
        case "storageclasses":
            self = .storageClasses
        case "hpas":
            self = .horizontalPodAutoscalers
        case "networkpolicies":
            self = .networkPolicies
        case "services", "services-count":
            self = .services
        case "endpoints":
            self = .endpoints
        case "ingresses", "ingresses-count":
            self = .ingresses
        case "configmaps", "configmaps-count":
            self = .configMaps
        case "secrets":
            self = .secrets
        case "nodes", "nodes-count":
            self = .nodes
        case "events":
            self = .events
        case "helmreleases":
            self = .helmReleases
        case "operatorresources":
            self = .operatorResources
        case "roles":
            self = .rbacRoles
        case "serviceaccounts":
            self = .serviceAccounts
        case "rolebindings":
            self = .rbacRoleBindings
        case "clusterroles":
            self = .rbacClusterRoles
        case "clusterrolebindings":
            self = .rbacClusterRoleBindings
        default:
            return nil
        }
    }
}

public struct RuneResourceListFreshness: Hashable, Codable, Sendable {
    public let status: RuneSnapshotFreshnessStatus
    public let updatedAt: Date?
    public let message: String

    public init(status: RuneSnapshotFreshnessStatus = .idle, updatedAt: Date? = nil, message: String = "No data loaded") {
        self.status = status
        self.updatedAt = updatedAt
        self.message = message
    }
}

public enum RuneUserNoticeSeverity: String, Codable, Sendable {
    case info
    case warning
    case error
}

public struct RuneUserNotice: Identifiable, Hashable, Codable, Sendable {
    public let id: UUID
    public let severity: RuneUserNoticeSeverity
    public let title: String
    public let message: String
    public let savedFileURL: URL?

    public init(
        id: UUID = UUID(),
        severity: RuneUserNoticeSeverity,
        title: String,
        message: String,
        savedFileURL: URL? = nil
    ) {
        self.id = id
        self.severity = severity
        self.title = title
        self.message = message
        self.savedFileURL = savedFileURL
    }
}

public enum KubeResourceKind: String, CaseIterable, Codable, Sendable, Identifiable {
    case pod
    case deployment
    case statefulSet
    case daemonSet
    case job
    case cronJob
    case replicaSet
    case service
    case endpoint
    case ingress
    case configMap
    case secret
    case node
    case event
    case serviceAccount
    case role
    case roleBinding
    case clusterRole
    case clusterRoleBinding
    case persistentVolumeClaim
    case persistentVolume
    case storageClass
    case horizontalPodAutoscaler
    case networkPolicy

    public var id: String { rawValue }

    public var title: String {
        switch self {
        case .pod: return "Pods"
        case .deployment: return "Deployments"
        case .statefulSet: return "StatefulSets"
        case .daemonSet: return "DaemonSets"
        case .job: return "Jobs"
        case .cronJob: return "CronJobs"
        case .replicaSet: return "ReplicaSets"
        case .service: return "Services"
        case .endpoint: return "Endpoints"
        case .ingress: return "Ingresses"
        case .configMap: return "ConfigMaps"
        case .secret: return "Secrets"
        case .node: return "Nodes"
        case .event: return "Events"
        case .serviceAccount: return "ServiceAccounts"
        case .role: return "Roles"
        case .roleBinding: return "RoleBindings"
        case .clusterRole: return "ClusterRoles"
        case .clusterRoleBinding: return "ClusterRoleBindings"
        case .persistentVolumeClaim: return "PVCs"
        case .persistentVolume: return "PersistentVolumes"
        case .storageClass: return "StorageClasses"
        case .horizontalPodAutoscaler: return "HPAs"
        case .networkPolicy: return "NetworkPolicies"
        }
    }

    /// Singular label for confirmations and copy (e.g. "Pod", "StatefulSet").
    public var singularTypeName: String {
        switch self {
        case .pod: return "Pod"
        case .deployment: return "Deployment"
        case .statefulSet: return "StatefulSet"
        case .daemonSet: return "DaemonSet"
        case .job: return "Job"
        case .cronJob: return "CronJob"
        case .replicaSet: return "ReplicaSet"
        case .service: return "Service"
        case .endpoint: return "Endpoints"
        case .ingress: return "Ingress"
        case .configMap: return "ConfigMap"
        case .secret: return "Secret"
        case .node: return "Node"
        case .event: return "Event"
        case .serviceAccount: return "ServiceAccount"
        case .role: return "Role"
        case .roleBinding: return "RoleBinding"
        case .clusterRole: return "ClusterRole"
        case .clusterRoleBinding: return "ClusterRoleBinding"
        case .persistentVolumeClaim: return "PersistentVolumeClaim"
        case .persistentVolume: return "PersistentVolume"
        case .storageClass: return "StorageClass"
        case .horizontalPodAutoscaler: return "HorizontalPodAutoscaler"
        case .networkPolicy: return "NetworkPolicy"
        }
    }

    public var kubernetesResourceName: String {
        switch self {
        case .pod: return "pod"
        case .deployment: return "deployment"
        case .statefulSet: return "statefulset"
        case .daemonSet: return "daemonset"
        case .job: return "job"
        case .cronJob: return "cronjob"
        case .replicaSet: return "replicaset"
        case .service: return "service"
        case .endpoint: return "endpoints"
        case .ingress: return "ingress"
        case .configMap: return "configmap"
        case .secret: return "secret"
        case .node: return "node"
        case .event: return "event"
        case .serviceAccount: return "serviceaccount"
        case .role: return "role"
        case .roleBinding: return "rolebinding"
        case .clusterRole: return "clusterrole"
        case .clusterRoleBinding: return "clusterrolebinding"
        case .persistentVolumeClaim: return "pvc"
        case .persistentVolume: return "pv"
        case .storageClass: return "storageclass"
        case .horizontalPodAutoscaler: return "hpa"
        case .networkPolicy: return "networkpolicy"
        }
    }

    public var isNamespaced: Bool {
        switch self {
        case .node, .clusterRole, .clusterRoleBinding, .persistentVolume, .storageClass:
            return false
        default:
            return true
        }
    }

    public var rbacAPIGroup: String? {
        switch self {
        case .deployment, .statefulSet, .daemonSet, .replicaSet:
            return "apps"
        case .job, .cronJob:
            return "batch"
        case .ingress, .networkPolicy:
            return "networking.k8s.io"
        case .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return "rbac.authorization.k8s.io"
        case .storageClass:
            return "storage.k8s.io"
        case .horizontalPodAutoscaler:
            return "autoscaling"
        case .pod, .service, .endpoint, .configMap, .secret, .node, .event, .serviceAccount, .persistentVolumeClaim, .persistentVolume:
            return nil
        }
    }
}

/// Kubernetes reports a cumulative count and at most one previous termination per container.
public struct ContainerRestart: Hashable, Codable, Sendable {
    public let container: String
    public let count: Int
    public let reason: String?
    public let exitCode: Int?
    public let signal: Int?
    public let finishedAt: String?

    public init(container: String, count: Int, reason: String?, exitCode: Int?, signal: Int? = nil, finishedAt: String? = nil) {
        self.container = container
        self.count = count
        self.reason = reason
        self.exitCode = exitCode
        self.signal = signal
        self.finishedAt = finishedAt
    }
}

public struct PodSummary: Identifiable, Hashable, Codable, Sendable {
    public let name: String
    public let namespace: String
    /// `status.phase`; health counts use this.
    public let status: String
    /// kubectl-style STATUS when it differs from the phase (e.g. `CrashLoopBackOff`, `Init:0/2`).
    public let statusReason: String?
    public let uid: String?
    public let readyCondition: Bool?
    /// Total restarts Rune shows in the workloads table (sum of container restart counts).
    public let totalRestarts: Int
    public let containerRestarts: [ContainerRestart]?
    /// Human-readable age from `metadata.creationTimestamp` (e.g. `5d`, `3h`).
    public let ageDescription: String
    /// Live CPU/memory strings when metrics are available for this row; otherwise nil and the UI shows an em dash.
    public let cpuUsage: String?
    public let memoryUsage: String?
    /// `status.podIP` when present (JSON list).
    public let podIP: String?
    /// `status.hostIP` (node IP) when present.
    public let hostIP: String?
    /// `spec.nodeName` when scheduled.
    public let nodeName: String?
    /// `status.qosClass` (e.g. Burstable, Guaranteed).
    public let qosClass: String?
    /// Ready count vs total containers as kubectl shows it, e.g. `2/2` (native sidecars included).
    public let containersReady: String?
    /// Comma-separated `spec.containers[].name` for quick reference.
    public let containerNamesLine: String?
    /// Comma-separated `spec.initContainers[].name`; optional for backward-compatible decoded snapshots.
    public let initContainerNamesLine: String?
    /// Comma-separated `spec.ephemeralContainers[].name`; optional for backward-compatible decoded snapshots.
    public let ephemeralContainerNamesLine: String?
    /// Sorted pod metadata labels for quick-copy and relationship hints.
    public let labels: [String: String]
    /// Comma-separated `spec.containers[].image` values for quick reference.
    public let containerImagesLine: String?
    /// Comma-separated owner references as `Kind/name`, when Kubernetes metadata includes them.
    public let ownerReferencesLine: String?
    /// The pod's `kubectl.kubernetes.io/default-container` annotation; optional for backward-compatible decoded snapshots.
    public let defaultContainerName: String?
    /// For a static pod, the UID its kubelet knows it by
    /// (`kubernetes.io/config.mirror`). The API server gives the pod another.
    public let staticPodUID: String?
    /// Requests, limits and use of each container that runs with the pod.
    public let containerResources: [ContainerResourceUse]?

    public init(
        name: String,
        namespace: String,
        status: String,
        statusReason: String? = nil,
        uid: String? = nil,
        readyCondition: Bool? = nil,
        totalRestarts: Int = 0,
        containerRestarts: [ContainerRestart]? = nil,
        ageDescription: String = "—",
        cpuUsage: String? = nil,
        memoryUsage: String? = nil,
        podIP: String? = nil,
        hostIP: String? = nil,
        nodeName: String? = nil,
        qosClass: String? = nil,
        containersReady: String? = nil,
        containerNamesLine: String? = nil,
        initContainerNamesLine: String? = nil,
        ephemeralContainerNamesLine: String? = nil,
        labels: [String: String] = [:],
        containerImagesLine: String? = nil,
        ownerReferencesLine: String? = nil,
        defaultContainerName: String? = nil,
        staticPodUID: String? = nil,
        containerResources: [ContainerResourceUse]? = nil
    ) {
        self.name = name
        self.namespace = namespace
        self.status = status
        self.statusReason = statusReason
        self.uid = uid
        self.readyCondition = readyCondition
        self.totalRestarts = totalRestarts
        self.containerRestarts = containerRestarts
        self.ageDescription = ageDescription
        self.cpuUsage = cpuUsage
        self.memoryUsage = memoryUsage
        self.podIP = podIP
        self.hostIP = hostIP
        self.nodeName = nodeName
        self.qosClass = qosClass
        self.containersReady = containersReady
        self.containerNamesLine = containerNamesLine
        self.initContainerNamesLine = initContainerNamesLine
        self.ephemeralContainerNamesLine = ephemeralContainerNamesLine
        self.labels = labels
        self.containerImagesLine = containerImagesLine
        self.ownerReferencesLine = ownerReferencesLine
        self.defaultContainerName = defaultContainerName
        self.staticPodUID = staticPodUID
        self.containerResources = containerResources
    }

    /// Whether an event about `involvedUID` is about this pod. The kubelet
    /// reports a static pod's events under its own UID for it.
    public func isObject(withUID involvedUID: String) -> Bool {
        involvedUID == uid || involvedUID == staticPodUID
    }

    public var id: String { "\(namespace)/\(name)" }

    /// Whether `candidate` is this pod's id. Finding a pod in a long list asks
    /// this of every pod, so it is answered in place instead of building each
    /// pod's id first. Ids are compared byte for byte.
    public func hasID(_ candidate: String) -> Bool {
        let candidate = candidate.utf8
        let namespace = namespace.utf8
        let name = name.utf8
        guard candidate.count == namespace.count + name.count + 1 else { return false }
        let separator = candidate.index(candidate.startIndex, offsetBy: namespace.count)
        return candidate[separator] == UInt8(ascii: "/")
            && candidate[..<separator].elementsEqual(namespace)
            && candidate[candidate.index(after: separator)...].elementsEqual(name)
    }

    public var displayStatus: String { statusReason ?? status }

    /// The container a shell opens in when none is chosen, as kubectl
    /// picks it: the one the pod's default-container annotation names, else
    /// the first.
    public var defaultExecContainerName: String? {
        let names = containerNames
        if let defaultContainerName, names.contains(defaultContainerName) { return defaultContainerName }
        return names.first
    }

    /// The container whose logs show first, picked the same way, so a pod's
    /// shell and logs open on the same container.
    public var defaultLogContainerName: String? {
        let names = logContainerNames
        if let defaultContainerName, names.contains(defaultContainerName) { return defaultContainerName }
        return names.first
    }

    public var cpuDisplay: String { cpuUsage ?? "—" }
    public var memoryDisplay: String { memoryUsage ?? "—" }
    public var containerNames: [String] {
        Self.names(from: containerNamesLine)
    }
    public var initContainerNames: [String] {
        Self.names(from: initContainerNamesLine)
    }
    public var ephemeralContainerNames: [String] {
        Self.names(from: ephemeralContainerNamesLine)
    }
    /// Containers whose logs Kubernetes can expose. Main containers stay first so
    /// existing default log selection remains stable; terminal/exec uses `containerNames`.
    public var logContainerNames: [String] {
        var seen = Set<String>()
        return (containerNames + initContainerNames + ephemeralContainerNames).filter {
            seen.insert($0).inserted
        }
    }
    private static func names(from line: String?) -> [String] {
        line?
            .split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty } ?? []
    }
    public var containerImages: [String] {
        containerImagesLine?
            .split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty } ?? []
    }

    /// Merge a detail fetch into the table row: keep list metrics and age, fill IP, node, QoS, and readiness from the richer snapshot.
    public func mergingInspectorDetail(_ detail: PodSummary) -> PodSummary {
        if let uid, let incoming = detail.uid, uid != incoming { return detail }
        return PodSummary(
            name: detail.name,
            namespace: detail.namespace,
            status: status,
            statusReason: statusReason,
            uid: detail.uid ?? uid,
            readyCondition: detail.readyCondition ?? readyCondition,
            totalRestarts: detail.containerRestarts == nil ? totalRestarts : detail.totalRestarts,
            containerRestarts: detail.containerRestarts ?? containerRestarts,
            ageDescription: ageDescription,
            cpuUsage: cpuUsage ?? detail.cpuUsage,
            memoryUsage: memoryUsage ?? detail.memoryUsage,
            podIP: detail.podIP ?? podIP,
            hostIP: detail.hostIP ?? hostIP,
            nodeName: detail.nodeName ?? nodeName,
            qosClass: detail.qosClass ?? qosClass,
            containersReady: detail.containersReady ?? containersReady,
            containerNamesLine: detail.containerNamesLine ?? containerNamesLine,
            initContainerNamesLine: detail.initContainerNamesLine ?? initContainerNamesLine,
            ephemeralContainerNamesLine: detail.ephemeralContainerNamesLine ?? ephemeralContainerNamesLine,
            labels: detail.labels.isEmpty ? labels : detail.labels,
            containerImagesLine: detail.containerImagesLine ?? containerImagesLine,
            ownerReferencesLine: detail.ownerReferencesLine ?? ownerReferencesLine,
            defaultContainerName: detail.defaultContainerName ?? defaultContainerName,
            staticPodUID: detail.staticPodUID ?? staticPodUID,
            containerResources: ContainerResourceUse.merging(detail.containerResources, useFrom: containerResources)
        )
    }
}

public enum KubernetesAgeFormatting: Sendable {
    /// Compact age string (`30s`, `5m`, `2h`, `4d`, `1y`), matching common Kubernetes CLI conventions.
    public static func describe(creationISO8601: String?, reference: Date = Date()) -> String {
        guard let raw = creationISO8601?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty else {
            return "—"
        }
        guard let created = parseRFC3339(raw) else { return "—" }
        let seconds = max(0, Int(reference.timeIntervalSince(created)))
        if seconds < 60 { return "\(seconds)s" }
        let minutes = seconds / 60
        if minutes < 60 { return "\(minutes)m" }
        let hours = seconds / 3600
        if hours < 24 { return "\(hours)h" }
        let days = seconds / 86400
        if days < 365 { return "\(days)d" }
        let years = days / 365
        return "\(max(1, years))y"
    }

    private static func parseRFC3339(_ string: String) -> Date? {
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let d = iso.date(from: string) { return d }
        iso.formatOptions = [.withInternetDateTime]
        return iso.date(from: string)
    }
}

/// How many of a workload's wanted replicas are ready, as lists and
/// inspectors colour it.
public enum WorkloadReadiness: Hashable, Sendable {
    case scaledToZero
    case ready
    case partial
    case unavailable

    public init(ready: Int, desired: Int) {
        if desired <= 0 {
            self = .scaledToZero
        } else if ready >= desired {
            self = .ready
        } else if ready > 0 {
            self = .partial
        } else {
            self = .unavailable
        }
    }
}

public struct DeploymentSummary: Identifiable, Hashable, Codable, Sendable {
    public let name: String
    public let namespace: String
    public let readyReplicas: Int
    public let desiredReplicas: Int
    /// `spec.selector.matchLabels` only.
    public let selector: [String: String]?
    /// The whole selector, `matchExpressions` included, in the form a
    /// `labelSelector` query takes (`app=web,tier in (a,b),!canary`).
    public let labelSelector: String?

    public init(
        name: String,
        namespace: String,
        readyReplicas: Int,
        desiredReplicas: Int,
        selector: [String: String]? = nil,
        labelSelector: String? = nil
    ) {
        self.name = name
        self.namespace = namespace
        self.readyReplicas = readyReplicas
        self.desiredReplicas = desiredReplicas
        self.selector = selector
        self.labelSelector = labelSelector
    }

    public var id: String { "\(namespace)/\(name)" }

    public var replicaText: String {
        "\(readyReplicas)/\(desiredReplicas)"
    }

    public var readiness: WorkloadReadiness {
        WorkloadReadiness(ready: readyReplicas, desired: desiredReplicas)
    }
}

public struct ServiceSummary: Identifiable, Hashable, Codable, Sendable {
    public let name: String
    public let namespace: String
    public let type: String
    public let clusterIP: String
    public let selector: [String: String]?

    public init(
        name: String,
        namespace: String,
        type: String,
        clusterIP: String,
        selector: [String: String]? = nil
    ) {
        self.name = name
        self.namespace = namespace
        self.type = type
        self.clusterIP = clusterIP
        self.selector = selector
    }

    public var id: String { "\(namespace)/\(name)" }
}

public struct EventSummary: Identifiable, Hashable, Codable, Sendable {
    /// Stable Kubernetes metadata identity (`metadata.uid`, falling back to
    /// `metadata.name`) when the event came from the API.
    public let eventIdentifier: String?
    /// Namespace that scopes a metadata-name fallback. This can differ from
    /// `involvedNamespace` for events about cluster-scoped objects.
    public let eventNamespace: String?
    public let type: String
    public let reason: String
    public let objectName: String
    public let message: String
    /// RFC3339 from `lastTimestamp` / `firstTimestamp` when present.
    public let lastTimestamp: String?
    /// Kubernetes `involvedObject.kind` (e.g. Pod, Deployment), when present.
    public let involvedKind: String?
    /// Namespace of the involved object, when namespaced.
    public let involvedNamespace: String?
    /// The object identity is distinct from the event's own metadata UID.
    public let involvedUID: String?

    public init(
        eventIdentifier: String? = nil,
        eventNamespace: String? = nil,
        type: String,
        reason: String,
        objectName: String,
        message: String,
        lastTimestamp: String? = nil,
        involvedKind: String? = nil,
        involvedNamespace: String? = nil,
        involvedUID: String? = nil
    ) {
        self.eventIdentifier = eventIdentifier
        self.eventNamespace = eventNamespace
        self.type = type
        self.reason = reason
        self.objectName = objectName
        self.message = message
        self.lastTimestamp = lastTimestamp
        self.involvedKind = involvedKind
        self.involvedNamespace = involvedNamespace
        self.involvedUID = involvedUID
    }

    public var id: String {
        if let eventIdentifier = eventIdentifier?
            .trimmingCharacters(in: .whitespacesAndNewlines),
           !eventIdentifier.isEmpty {
            return [
                "event",
                Self.identityComponent(eventNamespace ?? involvedNamespace),
                Self.identityComponent(eventIdentifier)
            ].joined(separator: "|")
        }

        // Synthetic and legacy inputs may not carry Kubernetes metadata.
        // Length-prefixed components keep the fallback deterministic and
        // collision-safe without relying on Swift's per-process `hashValue`.
        return [
            "event-fallback",
            Self.identityComponent(type),
            Self.identityComponent(reason),
            Self.identityComponent(objectName),
            Self.identityComponent(involvedKind),
            Self.identityComponent(involvedNamespace),
            Self.identityComponent(lastTimestamp),
            Self.identityComponent(message)
        ].joined(separator: "|")
    }

    private static func identityComponent(_ value: String?) -> String {
        guard let value else { return "-:" }
        return "\(value.utf8.count):\(value)"
    }
}

public struct UnifiedServiceLogs: Sendable {
    public let service: ServiceSummary
    public let podNames: [String]
    public let mergedText: String

    public init(service: ServiceSummary, podNames: [String], mergedText: String) {
        self.service = service
        self.podNames = podNames
        self.mergedText = mergedText
    }
}

public struct UnifiedDeploymentLogs: Sendable {
    public let deployment: DeploymentSummary
    public let podNames: [String]
    public let mergedText: String

    public init(deployment: DeploymentSummary, podNames: [String], mergedText: String) {
        self.deployment = deployment
        self.podNames = podNames
        self.mergedText = mergedText
    }
}

public struct ClusterResourceSummary: Identifiable, Hashable, Codable, Sendable {
    public let kind: KubeResourceKind
    public let name: String
    public let namespace: String?
    public let primaryText: String
    public let secondaryText: String
    public let ownerReferencesLine: String?

    public init(
        kind: KubeResourceKind,
        name: String,
        namespace: String?,
        primaryText: String,
        secondaryText: String,
        ownerReferencesLine: String? = nil
    ) {
        self.kind = kind
        self.name = name
        self.namespace = namespace
        self.primaryText = primaryText
        self.secondaryText = secondaryText
        self.ownerReferencesLine = ownerReferencesLine
    }

    public var id: String {
        "\(kind.rawValue)|\(namespace ?? "_cluster")|\(name)"
    }
}

public struct HelmReleaseSummary: Identifiable, Hashable, Codable, Sendable {
    public let name: String
    public let namespace: String
    public let revision: Int
    public let updated: String
    public let status: String
    public let chart: String
    public let appVersion: String
    public let firstDeployed: String?
    public let chartType: String?
    public let chartAPIVersion: String?
    public let hookCount: Int?

    public init(
        name: String,
        namespace: String,
        revision: Int,
        updated: String,
        status: String,
        chart: String,
        appVersion: String,
        firstDeployed: String? = nil,
        chartType: String? = nil,
        chartAPIVersion: String? = nil,
        hookCount: Int? = nil
    ) {
        self.firstDeployed = firstDeployed
        self.chartType = chartType
        self.chartAPIVersion = chartAPIVersion
        self.hookCount = hookCount
        self.name = name
        self.namespace = namespace
        self.revision = revision
        self.updated = updated
        self.status = status
        self.chart = chart
        self.appVersion = appVersion
    }

    public var id: String { "\(namespace)/\(name)" }
}

public struct HelmReleaseRevision: Identifiable, Hashable, Codable, Sendable {
    public let revision: Int
    public let updated: String
    public let status: String
    public let chart: String
    public let appVersion: String
    public let description: String

    public init(
        revision: Int,
        updated: String,
        status: String,
        chart: String,
        appVersion: String,
        description: String
    ) {
        self.revision = revision
        self.updated = updated
        self.status = status
        self.chart = chart
        self.appVersion = appVersion
        self.description = description
    }

    public var id: String { String(revision) }
}

public struct PodExecResult: Codable, Sendable, Equatable {
    public let podName: String
    public let namespace: String
    public let command: [String]
    public let stdout: String
    public let stderr: String
    public let exitCode: Int32

    public init(
        podName: String,
        namespace: String,
        command: [String],
        stdout: String,
        stderr: String,
        exitCode: Int32
    ) {
        self.podName = podName
        self.namespace = namespace
        self.command = command
        self.stdout = stdout
        self.stderr = stderr
        self.exitCode = exitCode
    }
}

public struct WriteAuditEntry: Identifiable, Hashable, Codable, Sendable {
    public let id: UUID
    public let timestamp: Date
    public let action: String
    public let contextName: String
    public let namespace: String
    public let resource: String
    public let status: String
    public let message: String

    public init(
        id: UUID = UUID(),
        timestamp: Date = Date(),
        action: String,
        contextName: String,
        namespace: String,
        resource: String,
        status: String,
        message: String
    ) {
        self.id = id
        self.timestamp = timestamp
        self.action = action
        self.contextName = contextName
        self.namespace = namespace
        self.resource = resource
        self.status = status
        self.message = message
    }
}

public struct OperatorResourceSummary: Identifiable, Hashable, Codable, Sendable {
    public struct PrinterColumn: Hashable, Codable, Sendable {
        public let title: String
        public let value: String

        public init(title: String, value: String) {
            self.title = title
            self.value = value
        }
    }

    public let family: String
    public let kind: String
    public let apiPath: String
    public let name: String
    public let namespace: String?
    public let status: String
    public let message: String
    public let printerColumns: [PrinterColumn]

    public init(
        family: String,
        kind: String,
        apiPath: String,
        name: String,
        namespace: String?,
        status: String,
        message: String,
        printerColumns: [PrinterColumn] = []
    ) {
        self.family = family
        self.kind = kind
        self.apiPath = apiPath
        self.name = name
        self.namespace = namespace
        self.status = status
        self.message = message
        self.printerColumns = Array(printerColumns.prefix(3))
    }

    public var id: String {
        "\(family)|\(kind)|\(namespace ?? "_cluster")|\(name)"
    }
}

public enum PodTerminalSessionStatus: String, Codable, Sendable {
    case connecting
    case connected
    case disconnected
    case failed
}

public enum PodTerminalSessionFailureCategory: String, Codable, Sendable {
    case rbacDenied
    case missingShell
    case podRestarted
    case podOrContainerUnavailable
    case transportDisconnected
    case unknown
}

public struct PodTerminalSessionDiagnostic: Hashable, Codable, Sendable {
    public let category: PodTerminalSessionFailureCategory
    public let summary: String
    public let recoveryHint: String

    public init(category: PodTerminalSessionFailureCategory, summary: String, recoveryHint: String) {
        self.category = category
        self.summary = summary
        self.recoveryHint = recoveryHint
    }

    public var transcriptMessage: String {
        "[rune] \(summary) \(recoveryHint)"
    }

    public static func classify(
        errorMessage: String,
        podName: String,
        containerName: String?,
        shell: String
    ) -> PodTerminalSessionDiagnostic {
        let message = errorMessage.trimmingCharacters(in: .whitespacesAndNewlines)
        let lower = message.lowercased()
        let containerLabel = containerName.map { " container `\($0)`" } ?? ""

        if lower.contains("forbidden")
            || lower.contains("unauthorized")
            || lower.contains("cannot create resource")
            || lower.contains("pods/exec")
            || lower.contains("rbac")
            || lower.contains(" 401")
            || lower.contains(" 403") {
            return PodTerminalSessionDiagnostic(
                category: .rbacDenied,
                summary: "RBAC denied terminal exec for pod `\(podName)`\(containerLabel).",
                recoveryHint: "Verify create access on `pods/exec` for the selected namespace."
            )
        }

        if lower.contains("executable file not found")
            || lower.contains("command not found")
            || lower.contains("no such file or directory")
            || lower.contains("stat /bin/")
            || lower.contains("stat /usr/bin/") {
            return PodTerminalSessionDiagnostic(
                category: .missingShell,
                summary: "Shell not found in pod `\(podName)`\(containerLabel).",
                recoveryHint: "Try `sh`, `ash`, or another shell that exists in the image instead of `\(shell)`."
            )
        }

        if lower.contains("restarted")
            || lower.contains("container restart")
            || lower.contains("pod restart")
            || lower.contains("container was killed")
            || lower.contains("pod was terminated")
            || lower.contains("pod terminated while") {
            return PodTerminalSessionDiagnostic(
                category: .podRestarted,
                summary: "Pod restarted during terminal exec for `\(podName)`\(containerLabel).",
                recoveryHint: "Refresh the workload, wait for the new pod to become Ready, then reconnect."
            )
        }

        if lower.contains("container not found")
            || lower.contains("container ") && lower.contains(" not found")
            || lower.contains("pod ") && lower.contains(" not found")
            || lower.contains("pod does not exist")
            || lower.contains("containercreating")
            || lower.contains("crashloopbackoff")
            || lower.contains("terminated") {
            return PodTerminalSessionDiagnostic(
                category: .podOrContainerUnavailable,
                summary: "Pod or container unavailable for `\(podName)`\(containerLabel).",
                recoveryHint: "Refresh the workload and reconnect after the pod is running."
            )
        }

        if lower.contains("network connection was lost")
            || lower.contains("socket")
            || lower.contains("websocket")
            || lower.contains("connection")
            || lower.contains("timed out")
            || lower.contains("timeout")
            || lower.contains("transport")
            || lower.contains("eof")
            || lower.contains("cancelled") {
            return PodTerminalSessionDiagnostic(
                category: .transportDisconnected,
                summary: "Terminal stream disconnected for pod `\(podName)`\(containerLabel).",
                recoveryHint: "Reconnect when the cluster connection is healthy."
            )
        }

        return PodTerminalSessionDiagnostic(
            category: .unknown,
            summary: "Terminal session failed for pod `\(podName)`\(containerLabel).",
            recoveryHint: "Open Auth Doctor or retry after refreshing the resource."
        )
    }
}

public struct PodTerminalSession: Identifiable, Hashable, Codable, Sendable {
    public let id: String
    public let contextName: String
    public let namespace: String
    public let podName: String
    public let containerName: String?
    public let shell: String
    public let transcript: String
    public let status: PodTerminalSessionStatus
    public let lastExitCode: Int32?
    public let lastDiagnostic: PodTerminalSessionDiagnostic?

    public init(
        id: String,
        contextName: String,
        namespace: String,
        podName: String,
        containerName: String? = nil,
        shell: String,
        transcript: String = "",
        status: PodTerminalSessionStatus,
        lastExitCode: Int32? = nil,
        lastDiagnostic: PodTerminalSessionDiagnostic? = nil
    ) {
        self.id = id
        self.contextName = contextName
        self.namespace = namespace
        self.podName = podName
        self.containerName = containerName
        self.shell = shell
        self.transcript = transcript
        self.status = status
        self.lastExitCode = lastExitCode
        self.lastDiagnostic = lastDiagnostic
    }

    /// Whether the transcript holds anything but white space. Asked on every
    /// update while a shell prints, so it stops at the first such character
    /// instead of trimming a copy of the whole transcript.
    public var hasTranscriptText: Bool {
        transcript.unicodeScalars.contains { !CharacterSet.whitespacesAndNewlines.contains($0) }
    }

    public func targets(
        contextName: String,
        namespace: String,
        podName: String,
        containerName: String?
    ) -> Bool {
        self.contextName == contextName
            && self.namespace == namespace
            && self.podName == podName
            && self.containerName == containerName
    }
}

public enum PortForwardTargetKind: String, Codable, Sendable, Identifiable {
    case pod
    case service

    public var id: String { rawValue }

    public var kubernetesResourcePathName: String {
        switch self {
        case .pod: return "pod"
        case .service: return "service"
        }
    }

    public var title: String {
        switch self {
        case .pod: return "Pod"
        case .service: return "Service"
        }
    }
}

public enum PortForwardStatus: String, Codable, Sendable {
    case starting
    case active
    case stopped
    case failed
}

public struct PortForwardSession: Identifiable, Hashable, Codable, Sendable {
    public let id: String
    public let contextName: String
    public let namespace: String
    public let targetKind: PortForwardTargetKind
    public let targetName: String
    public let localPort: Int
    public let remotePort: Int
    public let address: String
    public let status: PortForwardStatus
    public let lastMessage: String

    public init(
        id: String,
        contextName: String,
        namespace: String,
        targetKind: PortForwardTargetKind,
        targetName: String,
        localPort: Int,
        remotePort: Int,
        address: String,
        status: PortForwardStatus,
        lastMessage: String = ""
    ) {
        self.id = id
        self.contextName = contextName
        self.namespace = namespace
        self.targetKind = targetKind
        self.targetName = targetName
        self.localPort = localPort
        self.remotePort = remotePort
        self.address = address
        self.status = status
        self.lastMessage = lastMessage
    }

    public var resourceLabel: String {
        "\(targetKind.kubernetesResourcePathName)/\(targetName)"
    }

    public var isActiveOrStarting: Bool {
        status == .active || status == .starting
    }

    public var isInactive: Bool {
        !isActiveOrStarting
    }

    public var browserURL: URL? {
        guard status == .active, (1...65535).contains(localPort) else { return nil }

        var host = address
            .split(separator: ",", maxSplits: 1, omittingEmptySubsequences: true)
            .first
            .map(String.init)?
            .trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        if host.hasPrefix("["), host.hasSuffix("]") {
            host.removeFirst()
            host.removeLast()
        }
        if host.isEmpty || host == "*" || host == "0.0.0.0" || host == "::" {
            host = "127.0.0.1"
        }
        // An IPv6 address goes in brackets in a URL; without them there is
        // no URL to open.
        if host.contains(":") {
            host = "[\(host)]"
        }

        var components = URLComponents()
        components.scheme = "http"
        components.host = host
        components.port = localPort
        components.path = "/"
        return components.url
    }
}
