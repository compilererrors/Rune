import CryptoKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

struct PortForwardStartScope: Equatable, Sendable {
    let kubeConfigSources: [KubeConfigSource]
    let context: KubeContext
    let namespace: String
}

struct KubeConfigSourceFingerprint: Hashable {
    private struct Entry: Hashable {
        let path: String
        let exists: Bool
        let fileSize: Int64
        let modifiedAt: TimeInterval
    }

    private let entries: [Entry]

    init(sources: [KubeConfigSource]) {
        entries = sources
            .map { source in
                let url = source.url.standardizedFileURL
                let values = try? url.resourceValues(forKeys: [.contentModificationDateKey, .fileSizeKey])
                return Entry(
                    path: url.path,
                    exists: FileManager.default.fileExists(atPath: url.path),
                    fileSize: Int64(values?.fileSize ?? -1),
                    modifiedAt: values?.contentModificationDate?.timeIntervalSince1970 ?? -1
                )
            }
    }
}

/// Content identity is reserved for explicit reviews and writes, outside frequent refresh paths.
struct ReviewedKubeConfigSourceIdentity: Equatable, Sendable {
    private struct Entry: Equatable, Sendable {
        let path: String
        let digest: Data
    }

    private let entries: [Entry]

    init(sources: [KubeConfigSource]) throws {
        let maximumBytes = 16 * 1_024 * 1_024
        entries = try sources.map { source in
            let url = source.url.standardizedFileURL
            let resolvedURL = url.resolvingSymlinksInPath()
            let values = try resolvedURL.resourceValues(forKeys: [.isRegularFileKey, .fileSizeKey])
            guard values.isRegularFile == true, (values.fileSize ?? 0) <= maximumBytes else {
                throw RuneError.invalidInput(message: "Kubeconfig review requires regular files no larger than 16 MiB each.")
            }
            let handle = try FileHandle(forReadingFrom: resolvedURL)
            defer { try? handle.close() }
            var hasher = SHA256()
            var bytesRead = 0
            while let chunk = try handle.read(upToCount: 64 * 1_024), !chunk.isEmpty {
                bytesRead += chunk.count
                guard bytesRead <= maximumBytes else {
                    throw RuneError.invalidInput(message: "The kubeconfig grew beyond the 16 MiB review limit. Review a smaller file.")
                }
                hasher.update(data: chunk)
            }
            return Entry(path: url.path, digest: Data(hasher.finalize()))
        }
    }
}

struct ResourceSnapshotRequestScope {
    let requestID: UUID
    let kubeConfigSources: [KubeConfigSource]
    let sourceFingerprint: KubeConfigSourceFingerprint

    init(requestID: UUID, kubeConfigSources: [KubeConfigSource]) {
        self.requestID = requestID
        self.kubeConfigSources = kubeConfigSources
        sourceFingerprint = KubeConfigSourceFingerprint(sources: kubeConfigSources)
    }
}

struct ContextListRequestScope {
    let requestID: UUID
    let clusterLoadGeneration: UUID
    let contextNavigationRevision: UInt64
    let kubeConfigSources: [KubeConfigSource]
    let sourceFingerprint: KubeConfigSourceFingerprint

    init(
        requestID: UUID,
        clusterLoadGeneration: UUID,
        contextNavigationRevision: UInt64,
        kubeConfigSources: [KubeConfigSource]
    ) {
        self.requestID = requestID
        self.clusterLoadGeneration = clusterLoadGeneration
        self.contextNavigationRevision = contextNavigationRevision
        self.kubeConfigSources = kubeConfigSources
        sourceFingerprint = KubeConfigSourceFingerprint(sources: kubeConfigSources)
    }
}

enum ResourceSnapshotLoadResult: Equatable {
    case applied(failedFamilies: Set<RuneResourceListFamily>)
    case discarded
}

enum LoadingOperation: Hashable {
    case contextList(UUID)
    case snapshot(UUID)
    case helmReleaseList(UUID)
}

struct KubernetesRequestMetricsSelection: Equatable {
    let sources: [KubeConfigSource]
    let context: KubeContext
    let sourceFingerprint: KubeConfigSourceFingerprint

    init(sources: [KubeConfigSource], context: KubeContext) {
        self.sources = sources
        self.context = context
        sourceFingerprint = KubeConfigSourceFingerprint(sources: sources)
    }
}

struct LiveResourceWatchScope: Equatable {
    let sources: [KubeConfigSource]
    let sourceFingerprint: KubeConfigSourceFingerprint
    let context: KubeContext
    let namespace: String
    let kind: KubeResourceKind
    let family: RuneResourceListFamily

    init(
        sources: [KubeConfigSource],
        context: KubeContext,
        namespace: String,
        kind: KubeResourceKind,
        family: RuneResourceListFamily
    ) {
        self.sources = sources
        sourceFingerprint = KubeConfigSourceFingerprint(sources: sources)
        self.context = context
        self.namespace = namespace
        self.kind = kind
        self.family = family
    }
}

struct KubeConfigImportRegistrySnapshot: Equatable {
    struct SourceEntry: Equatable {
        let path: String
        let contentDigest: Data
    }

    let names: KubeConfigNameRegistry
    let sources: [SourceEntry]
}

enum PendingNativeCloudCredential: Sendable {
    case aks(clientSecret: String)
    case eks(credentials: AWSEKSCredentials)
    case gke(serviceAccountJSON: Data)

    var provider: KubernetesNativeAuthProviderKind {
        switch self {
        case .aks: return .azureKubelogin
        case .eks: return .awsEKS
        case .gke: return .googleGKE
        }
    }
}

extension CommandPaletteItem.Action {
    var recordsCompositeNavigationCheckpoint: Bool {
        switch self {
        case .pod, .deployment, .service, .event, .helmRelease, .resourceKind, .clusterResource:
            return true
        case .section, .context, .namespace, .importKubeConfig, .reload, .readOnly, .workspaceCommand, .logExport, .deleteSelectedResource, .savedWorkspace, .saveWorkspace, .toggleSavedWorkspaceFavorite:
            return false
        }
    }
}

struct NavigationCheckpoint: Equatable, Sendable {
    let contextName: String?
    let namespace: String
    let section: RuneSection
    let workloadKind: KubeResourceKind
    let selectedPodName: String?
    let selectedDeploymentName: String?
    let selectedServiceName: String?
    let selectedEventID: String?
    let selectedStatefulSetName: String?
    let selectedDaemonSetName: String?
    let selectedJobName: String?
    let selectedCronJobName: String?
    let selectedReplicaSetName: String?
    let selectedPersistentVolumeClaimName: String?
    let selectedPersistentVolumeName: String?
    let selectedStorageClassName: String?
    let selectedHorizontalPodAutoscalerName: String?
    let selectedNetworkPolicyName: String?
    let selectedEndpointName: String?
    let selectedIngressName: String?
    let selectedConfigMapName: String?
    let selectedSecretName: String?
    let selectedNodeName: String?
    let selectedRBACResourceID: String?
}

/// Which cluster lists Rune loads for the current section and resource kind. Drives parallel work in `loadResourceSnapshot`.
actor SnapshotRefreshConcurrencyLimiter {
    private struct Waiter {
        let id: UUID
        /// Resumed with true when a permit was handed over, false when the wait was cancelled.
        let continuation: CheckedContinuation<Bool, Never>
    }

    let limit: Int
    private var activeCount = 0
    private var waiters: [Waiter] = []

    init(limit: Int = 6) {
        self.limit = max(1, limit)
    }

    func withPermit<T: Sendable>(_ operation: @Sendable () async throws -> T) async throws -> T {
        try await acquire()
        defer { release() }
        try Task.checkCancellation()
        return try await operation()
    }

    private func acquire() async throws {
        try Task.checkCancellation()
        guard activeCount >= limit else {
            activeCount += 1
            return
        }

        let id = UUID()
        let granted = await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                waiters.append(Waiter(id: id, continuation: continuation))
            }
        } onCancel: {
            Task { await self.cancelWaiter(id: id) }
        }
        // A waiter that was handed a permit holds it, cancelled or not:
        // `withPermit` gives it back. Throwing here on cancellation alone
        // would drop a permit that `release()` had already passed on.
        if !granted {
            throw CancellationError()
        }
    }

    func release() {
        guard waiters.isEmpty else {
            waiters.removeFirst().continuation.resume(returning: true)
            return
        }
        activeCount = max(0, activeCount - 1)
    }

    private func cancelWaiter(id: UUID) {
        guard let index = waiters.firstIndex(where: { $0.id == id }) else { return }
        waiters.remove(at: index).continuation.resume(returning: false)
    }
}

struct SnapshotLoadPlan: Sendable {
    var podStatuses = false
    var pods = false
    var deployments = false
    var deploymentCount = false
    var statefulSets = false
    var daemonSets = false
    var jobs = false
    var cronJobs = false
    var replicaSets = false
    var persistentVolumeClaims = false
    var persistentVolumes = false
    var storageClasses = false
    var horizontalPodAutoscalers = false
    var networkPolicies = false
    var services = false
    var servicesCount = false
    var endpoints = false
    var ingresses = false
    var ingressesCount = false
    var configMaps = false
    var configMapsCount = false
    var cronJobsCount = false
    var secrets = false
    var nodes = false
    var nodesCount = false
    var events = false
    var rbacRoles = false
    var serviceAccounts = false
    var rbacRoleBindings = false
    var rbacClusterRoles = false
    var rbacClusterRoleBindings = false

    mutating func includeEventSource(kind rawKind: String?) {
        let kind = rawKind?.trimmingCharacters(in: .whitespacesAndNewlines).lowercased() ?? ""
        switch kind {
        case "", "pod":
            pods = true
        case "deployment":
            deployments = true
        case "statefulset":
            statefulSets = true
        case "daemonset":
            daemonSets = true
        case "job":
            jobs = true
        case "cronjob":
            cronJobs = true
        case "replicaset":
            replicaSets = true
        case "horizontalpodautoscaler":
            horizontalPodAutoscalers = true
        case "service":
            services = true
        case "ingress":
            ingresses = true
        case "networkpolicy":
            networkPolicies = true
        case "configmap":
            configMaps = true
        case "secret":
            secrets = true
        case "node":
            nodes = true
        case "persistentvolumeclaim":
            persistentVolumeClaims = true
        case "persistentvolume":
            persistentVolumes = true
        case "storageclass":
            storageClasses = true
        default:
            break
        }
    }

    var resourceListFamilies: Set<RuneResourceListFamily> {
        var families: Set<RuneResourceListFamily> = []
        if podStatuses || pods { families.insert(.pods) }
        if deployments || deploymentCount { families.insert(.deployments) }
        if statefulSets { families.insert(.statefulSets) }
        if daemonSets { families.insert(.daemonSets) }
        if jobs { families.insert(.jobs) }
        if cronJobs || cronJobsCount { families.insert(.cronJobs) }
        if replicaSets { families.insert(.replicaSets) }
        if persistentVolumeClaims { families.insert(.persistentVolumeClaims) }
        if persistentVolumes { families.insert(.persistentVolumes) }
        if storageClasses { families.insert(.storageClasses) }
        if horizontalPodAutoscalers { families.insert(.horizontalPodAutoscalers) }
        if networkPolicies { families.insert(.networkPolicies) }
        if services || servicesCount { families.insert(.services) }
        if endpoints { families.insert(.endpoints) }
        if ingresses || ingressesCount { families.insert(.ingresses) }
        if configMaps || configMapsCount { families.insert(.configMaps) }
        if secrets { families.insert(.secrets) }
        if nodes || nodesCount { families.insert(.nodes) }
        if events { families.insert(.events) }
        if rbacRoles { families.insert(.rbacRoles) }
        if serviceAccounts { families.insert(.serviceAccounts) }
        if rbacRoleBindings { families.insert(.rbacRoleBindings) }
        if rbacClusterRoles { families.insert(.rbacClusterRoles) }
        if rbacClusterRoleBindings { families.insert(.rbacClusterRoleBindings) }
        return families
    }

    static func forSelection(section: RuneSection, kind: KubeResourceKind, simpleMode: Bool = false) -> SnapshotLoadPlan {
        var plan = SnapshotLoadPlan()
        switch section {
        case .overview:
            plan.podStatuses = true
            plan.deploymentCount = true
            plan.servicesCount = true
            plan.ingressesCount = true
            plan.configMapsCount = true
            plan.cronJobsCount = true
            plan.nodesCount = true
            if !simpleMode {
                plan.events = true
            }
        case .workloads:
            switch kind {
            case .pod:
                plan.pods = true
            case .deployment:
                plan.podStatuses = true
                plan.deployments = true
                if !simpleMode {
                    plan.replicaSets = true
                }
            case .statefulSet:
                plan.statefulSets = true
            case .daemonSet:
                plan.daemonSets = true
            case .job:
                plan.jobs = true
            case .cronJob:
                plan.cronJobs = true
            case .replicaSet:
                plan.replicaSets = true
            case .horizontalPodAutoscaler:
                plan.horizontalPodAutoscalers = true
            default:
                plan.pods = true
            }
        case .networking:
            switch kind {
            case .ingress:
                plan.ingresses = true
            case .networkPolicy:
                plan.networkPolicies = true
            case .endpoint:
                plan.endpoints = true
            default:
                plan.services = true
            }
        case .config:
            switch kind {
            case .secret:
                plan.secrets = true
            default:
                plan.configMaps = true
            }
        case .storage:
            switch kind {
            case .persistentVolumeClaim:
                plan.persistentVolumeClaims = true
            case .persistentVolume:
                plan.persistentVolumes = true
            case .storageClass:
                plan.storageClasses = true
            case .node:
                plan.nodes = true
            default:
                plan.persistentVolumeClaims = true
            }
        case .events:
            plan.events = true
        case .rbac:
            if simpleMode {
                switch kind {
                case .serviceAccount:
                    plan.serviceAccounts = true
                case .role:
                    plan.rbacRoles = true
                case .roleBinding:
                    plan.rbacRoleBindings = true
                case .clusterRole:
                    plan.rbacClusterRoles = true
                case .clusterRoleBinding:
                    plan.rbacClusterRoleBindings = true
                default:
                    plan.rbacRoles = true
                }
            } else {
                plan.serviceAccounts = true
                plan.rbacRoles = true
                plan.rbacRoleBindings = true
                plan.rbacClusterRoles = true
                plan.rbacClusterRoleBindings = true
            }
        case .terminal:
            plan.pods = true
        case .helm:
            break
        }
        return plan
    }
}

struct PendingEventSourceNavigation {
    let event: EventSummary
    let contextName: String?
    let namespace: String

    func matches(contextName: String?, namespace: String) -> Bool {
        guard self.contextName == contextName else { return false }
        return self.namespace.isEmpty
            || self.namespace.caseInsensitiveCompare(namespace) == .orderedSame
    }
}

struct OverviewSnapshotCacheEntry: Sendable {
    let fetchedAt: Date
    let pods: [PodSummary]
    let deploymentsCount: Int
    let servicesCount: Int
    let ingressesCount: Int
    let configMapsCount: Int
    let cronJobsCount: Int
    let nodesCount: Int
    let clusterCPUPercent: Int?
    let clusterMemoryPercent: Int?
    let events: [EventSummary]

    var hasCoreData: Bool {
        !pods.isEmpty
            || deploymentsCount > 0
            || servicesCount > 0
            || ingressesCount > 0
            || configMapsCount > 0
            || cronJobsCount > 0
            || nodesCount > 0
    }
}

extension HelmReleaseSummary {
    static let savedWorkspaceKindLabel = "helmrelease"

    var savedWorkspaceKindLabel: String {
        Self.savedWorkspaceKindLabel
    }
}
