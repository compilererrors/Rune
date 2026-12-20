import AppKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

public protocol PortForwardBrowserOpening {
    @MainActor
    func open(_ url: URL)
}

public struct WorkspacePortForwardBrowserOpener: PortForwardBrowserOpening {
    public init() {}

    @MainActor
    public func open(_ url: URL) {
        NSWorkspace.shared.open(url)
    }
}

// Cluster data caching: `ResourceStore` holds full lists per (context, namespace) in RAM; `overviewSnapshotCache`
// holds lightweight overview rows with TTL; `overviewSnapshotPersistence` writes the same shape to disk
// (Application Support) for cold start and background prefetch. `namespaceListPersistence` stores the last
// namespace menu per context under `…/Rune/namespace-lists/` and hydrates before `listNamespaces` when RAM is empty.

public enum PodLogPreset: String, CaseIterable, Identifiable, Sendable {
    /// Default log preset in Rune: tail only (no time window), keeping responses small and avoiding huge transfers on busy pods.
    case recentLines
    case last5Minutes
    case last15Minutes
    case lastHour
    case last6Hours
    case last24Hours
    case last7Days
    /// Equivalent to plain Kubernetes pod logs: no tail or time filter.
    case largeTail
    case customOne
    case customTwo

    public var id: String { rawValue }

    public var title: String {
        switch self {
        case .recentLines: return "Recent (200 lines)"
        case .last5Minutes: return "Last 5m"
        case .last15Minutes: return "Last 15m"
        case .lastHour: return "Last 1h"
        case .last6Hours: return "Last 6h"
        case .last24Hours: return "Last 24h"
        case .last7Days: return "Last 7d"
        case .largeTail: return "All logs"
        case .customOne:
            return UserDefaults.standard.runeCustomLogPresetConfig(slot: .one).title(slot: .one)
        case .customTwo:
            return UserDefaults.standard.runeCustomLogPresetConfig(slot: .two).title(slot: .two)
        }
    }

    public var filter: LogTimeFilter {
        switch self {
        case .recentLines: return .tailLines(200)
        case .last5Minutes: return .lastMinutes(5)
        case .last15Minutes: return .lastMinutes(15)
        case .lastHour: return .lastHours(1)
        case .last6Hours: return .lastHours(6)
        case .last24Hours: return .lastHours(24)
        case .last7Days: return .lastDays(7)
        case .largeTail: return .all
        case .customOne:
            return UserDefaults.standard.runeCustomLogPresetConfig(slot: .one).filter
        case .customTwo:
            return UserDefaults.standard.runeCustomLogPresetConfig(slot: .two).filter
        }
    }
}

public enum PendingWriteAction: Equatable, Sendable {
    public struct BulkDeleteResource: Equatable, Sendable {
        public let kind: KubeResourceKind
        public let name: String
        public let namespace: String
    }

    case delete(kind: KubeResourceKind, name: String)
    case deleteMany([BulkDeleteResource])
    case apply(kind: KubeResourceKind, name: String, yaml: String, baseline: String)
    case scale(deploymentName: String, replicas: Int)
    case scaleStatefulSet(name: String, replicas: Int)
    case rolloutRestart(deploymentName: String)
    case rolloutRestartStatefulSet(name: String)
    case rolloutUndo(deploymentName: String, revision: Int?)
    case controllerRolloutUndo(kind: KubeResourceKind, name: String, revision: Int?)
    case helmRollback(releaseName: String, namespace: String, revision: Int, wait: Bool, timeout: String, cleanupOnFail: Bool)
    case exec(podName: String, command: [String])
    case createJobFromCronJob(cronJobName: String, jobName: String)

    var title: String {
        let language = RuneLanguage.current
        switch self {
        case let .delete(kind, _):
            return language.text(.writeTitleDelete, ["kind": kind.singularTypeName])
        case let .deleteMany(resources):
            return language.text(.writeTitleDeleteMany, count: resources.count)
        case let .apply(kind, name, _, _):
            return language.text(.writeTitleApply, ["kind": kind.kubernetesResourceName, "name": name])
        case let .scale(deploymentName, replicas):
            return language.text(.writeTitleScaleDeployment, ["name": deploymentName, "replicas": "\(replicas)"])
        case let .scaleStatefulSet(name, replicas):
            return language.text(.writeTitleScaleStatefulSet, ["name": name, "replicas": "\(replicas)"])
        case let .rolloutRestart(deploymentName):
            return language.text(.writeTitleRestartDeployment, ["name": deploymentName])
        case let .rolloutRestartStatefulSet(name):
            return language.text(.writeTitleRestartStatefulSet, ["name": name])
        case let .rolloutUndo(deploymentName, revision):
            if let revision {
                return language.text(.writeTitleRollbackDeploymentToRevision, ["name": deploymentName, "revision": "\(revision)"])
            }
            return language.text(.writeTitleRollbackDeploymentToPrevious, ["name": deploymentName])
        case let .controllerRolloutUndo(kind, name, revision):
            if let revision {
                return language.text(
                    .writeTitleCopyRollbackCommandToRevision,
                    ["kind": kind.kubernetesResourceName, "name": name, "revision": "\(revision)"]
                )
            }
            return language.text(.writeTitleCopyRollbackCommandToPrevious, ["kind": kind.kubernetesResourceName, "name": name])
        case let .helmRollback(releaseName, namespace, revision, _, _, _):
            return language.text(.writeTitleHelmRollback, ["release": "\(namespace)/\(releaseName)", "revision": "\(revision)"])
        case let .exec(podName, command):
            return language.text(.writeTitleExec, ["name": podName, "command": command.joined(separator: " ")])
        case let .createJobFromCronJob(cronJobName, _):
            return language.text(.writeTitleCreateJob, ["name": cronJobName])
        }
    }

    struct ApplyPreview {
        let isLiveObject: Bool
        let diff: String
    }

    var applyPreview: ApplyPreview? {
        guard case let .apply(_, _, yaml, baseline) = self else { return nil }
        return ApplyPreview(
            isLiveObject: KubernetesManifestIdentity.isLiveObject(yaml: yaml),
            diff: Self.diffPreview(from: baseline, to: yaml)
        )
    }

    var message: String { message(preview: nil) }

    func message(preview: ApplyPreview?) -> String {
        let language = RuneLanguage.current
        switch self {
        case let .delete(_, name):
            return language.text(.writeMessageDelete, ["name": name])
        case let .deleteMany(resources):
            let scope = Set(resources.map { "\($0.namespace)/\($0.kind.kubernetesResourceName)" }).sorted().joined(separator: ", ")
            let visibleTargets = resources.prefix(8).map {
                "\($0.kind.kubernetesResourceName)/\($0.name)"
            }
            let hiddenTargetCount = max(0, resources.count - visibleTargets.count)
            let visibleTargetText = visibleTargets.joined(separator: ", ")
            let targetSummary = hiddenTargetCount > 0
                ? language.text(.writeBulkDeleteTargetsAndMore, count: hiddenTargetCount, ["targets": visibleTargetText])
                : visibleTargetText
            return language.text(
                .writeMessageDeleteMany,
                count: resources.count,
                ["scope": scope, "targets": targetSummary]
            )
        case .apply:
            guard let preview = preview ?? applyPreview else { return language.text(.writeMessageApply) }
            let diff = preview.diff
            let message = diff.isEmpty
                ? language.text(.writeMessageApply)
                : language.text(.writeMessageApplyWithDiff, ["diff": diff])
            // A line the diff shows as gone is gone only for the object as
            // it was loaded; a manifest from elsewhere changes what it names.
            guard !preview.isLiveObject else { return message }
            return language.text(.writeApplyManifestKeepsOtherFields) + "\n\n" + message
        case .scale, .scaleStatefulSet:
            return language.text(.writeMessageScale)
        case .rolloutRestart:
            return language.text(.writeMessageRestartDeployment)
        case .rolloutRestartStatefulSet:
            return language.text(.writeMessageRestartStatefulSet)
        case .rolloutUndo:
            return language.text(.writeMessageRollbackDeployment)
        case .controllerRolloutUndo:
            return language.text(.writeMessageControllerRollback)
        case let .helmRollback(_, _, revision, wait, timeout, cleanupOnFail):
            let waitText = language.text(wait ? .writeHelmRollbackOptionWait : .writeHelmRollbackOptionNoWait)
            let cleanupText = language.text(
                cleanupOnFail ? .writeHelmRollbackOptionCleanupOnFailEnabled : .writeHelmRollbackOptionCleanupOnFailDisabled
            )
            return language.text(
                .writeMessageHelmRollback,
                ["revision": "\(revision)", "wait": waitText, "timeout": timeout, "cleanup": cleanupText]
            )
        case .exec:
            return language.text(.writeMessageExec)
        case let .createJobFromCronJob(_, jobName):
            return language.text(.writeMessageCreateJob, ["name": jobName])
        }
    }

    var confirmLabel: String {
        let language = RuneLanguage.current
        switch self {
        case .delete: return language.text(.delete)
        case let .deleteMany(resources): return language.text(.writeConfirmDeleteCount, count: resources.count)
        case .apply: return language.text(.apply)
        case .scale, .scaleStatefulSet: return language.text(.writeConfirmScale)
        case .rolloutRestart, .rolloutRestartStatefulSet: return language.text(.writeConfirmRestart)
        case .rolloutUndo: return language.text(.writeConfirmRollback)
        case .controllerRolloutUndo: return language.text(.writeConfirmCopyCommand)
        case .helmRollback: return language.text(.writeConfirmRollback)
        case .exec: return language.text(.writeConfirmRun)
        case .createJobFromCronJob: return language.text(.writeConfirmCreateJob)
        }
    }

    var isScale: Bool {
        switch self {
        case .scale, .scaleStatefulSet: true
        default: false
        }
    }

    var isDestructive: Bool {
        switch self {
        case .delete, .deleteMany, .rolloutUndo, .controllerRolloutUndo, .helmRollback: return true
        case .apply, .scale, .scaleStatefulSet, .rolloutRestart, .rolloutRestartStatefulSet, .exec, .createJobFromCronJob: return false
        }
    }

    func kubectlCommand(contextName: String, namespace: String, preview: ApplyPreview? = nil) -> String {
        let base = ["kubectl", "--context", contextName]
        let namespaced = namespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            ? base
            : base + ["--namespace", namespace]

        switch self {
        case let .delete(kind, name):
            return Self.shellCommand(namespaced + ["delete", kind.kubernetesResourceName, name])
        case let .deleteMany(resources):
            return resources.map { resource in
                Self.shellCommand(base + [
                    "--namespace",
                    resource.namespace,
                    "delete",
                    resource.kind.kubernetesResourceName,
                    resource.name
                ])
            }.joined(separator: "\n")
        case let .apply(kind, name, yaml, _):
            let write = (preview?.isLiveObject ?? KubernetesManifestIdentity.isLiveObject(yaml: yaml))
                ? ["replace", "--field-manager=rune", "--validate=strict"]
                : ["apply", "--server-side", "--field-manager=rune", "--force-conflicts"]
            return Self.shellCommand(namespaced + write + [
                "--dry-run=server",
                "-f",
                "\(kind.kubernetesResourceName)-\(name).yaml"
            ])
        case let .scale(deploymentName, replicas):
            return Self.shellCommand(namespaced + ["scale", "deployment", deploymentName, "--replicas", "\(replicas)"])
        case let .scaleStatefulSet(name, replicas):
            return Self.shellCommand(namespaced + ["scale", "statefulset", name, "--replicas", "\(replicas)"])
        case let .rolloutRestart(deploymentName):
            return Self.shellCommand(namespaced + ["rollout", "restart", "deployment", deploymentName])
        case let .rolloutRestartStatefulSet(name):
            return Self.shellCommand(namespaced + ["rollout", "restart", "statefulset", name])
        case let .rolloutUndo(deploymentName, revision):
            var parts = namespaced + ["rollout", "undo", "deployment", deploymentName]
            if let revision {
                parts.append("--to-revision=\(revision)")
            }
            return Self.shellCommand(parts)
        case let .controllerRolloutUndo(kind, name, revision):
            var parts = namespaced + ["rollout", "undo", kind.kubernetesResourceName, name]
            if let revision {
                parts.append("--to-revision=\(revision)")
            }
            return Self.shellCommand(parts)
        case let .helmRollback(releaseName, namespace, revision, wait, timeout, cleanupOnFail):
            var parts = ["helm", "--kube-context", contextName, "--namespace", namespace, "rollback", releaseName, "\(revision)"]
            if wait {
                parts.append("--wait")
            }
            if !timeout.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                parts.append("--timeout")
                parts.append(timeout)
            }
            if cleanupOnFail {
                parts.append("--cleanup-on-fail")
            }
            return Self.shellCommand(parts)
        case let .exec(podName, command):
            return Self.shellCommand(namespaced + ["exec", podName, "--"] + command)
        case let .createJobFromCronJob(cronJobName, jobName):
            return Self.shellCommand(namespaced + ["create", "job", jobName, "--from=cronjob/\(cronJobName)"])
        }
    }

    private static func diffPreview(from baseline: String, to edited: String) -> String {
        let oldLines = baseline.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
        let newLines = edited.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
        let maxLines = max(oldLines.count, newLines.count)
        var output: [String] = []

        for index in 0..<maxLines {
            let oldLine = index < oldLines.count ? oldLines[index] : nil
            let newLine = index < newLines.count ? newLines[index] : nil
            guard oldLine != newLine else { continue }
            if let oldLine {
                output.append("- \(oldLine)")
            }
            if let newLine {
                output.append("+ \(newLine)")
            }
            if output.count >= 24 {
                output.append(RuneLanguage.current.text(.writeDiffTruncated))
                break
            }
        }

        return output.joined(separator: "\n")
    }

    static func shellCommand(_ parts: [String]) -> String {
        ShellCommandFormatting.shellCommand(parts)
    }
}

public enum WorkspaceCommand: Equatable, Sendable {
    case openLogs
    case saveCurrentDetail
    case saveCurrentDetailToExportFolder
    case saveAndOpenCurrentDetail
}

public struct WorkspaceCommandRequest: Identifiable, Equatable, Sendable {
    public let id: UUID
    public let command: WorkspaceCommand

    public init(id: UUID = UUID(), command: WorkspaceCommand) {
        self.id = id
        self.command = command
    }
}

public enum LogExportAction: Equatable, Sendable {
    case saveAs
    case saveToExportFolder
    case saveAndOpen
}

public struct CommandPaletteItem: Identifiable {
    public enum Action {
        case section(RuneSection)
        case context(KubeContext)
        case namespace(String)
        case importKubeConfig
        case reload
        case readOnly(Bool)
        case workspaceCommand(WorkspaceCommand)
        case logExport(LogExportAction)
        case deleteSelectedResource
        case savedWorkspace(SavedWorkspaceSnapshot)
        case saveWorkspace(String)
        case toggleSavedWorkspaceFavorite(SavedWorkspaceSnapshot)
        case pod(PodSummary)
        case deployment(DeploymentSummary)
        case service(ServiceSummary)
        case event(EventSummary)
        case helmRelease(HelmReleaseSummary)
        case resourceKind(section: RuneSection, kind: KubeResourceKind)
        case clusterResource(ClusterResourceSummary)
    }

    public let id: String
    public let title: String
    public let subtitle: String
    public let symbolName: String
    public let action: Action
}

public enum OverviewModule: Sendable {
    case pods
    case deployments
    case services
    case ingresses
    case configMaps
    case cronJobs
    case nodes
    case events
}

public enum PodListSortColumn: String, Sendable {
    case name
    case cpu
    case memory
    case cpuPercent
    case memoryPercent
    case restarts
    case age
    case status
}

public enum DeploymentListSortColumn: String, Sendable {
    case name
    case replicas
}

public enum ServiceListSortColumn: String, Sendable {
    case name
    case type
    case clusterIP
}

public enum GenericResourceListSortColumn: String, Sendable {
    case name
    case primary
    case secondary
    case namespace
}

public enum HelmReleaseListSortColumn: String, Sendable {
    case name
    case status
    case namespace
    case revision
    case chart
    case appVersion
}

public enum EventListSortColumn: String, Sendable {
    case reason
    case type
    case object
    case namespace
    case lastSeen
}

public enum OperatorResourceListSortColumn: String, Sendable {
    case family
    case kind
    case name
    case namespace
    case status
    case apiPath
}

public enum OperatorResourceFocus: String, CaseIterable, Identifiable, Sendable {
    case all
    case gitOps
    case flux
    case argoCD
    case unhealthy

    public var id: String { rawValue }

    public var title: String {
        switch self {
        case .all: return RuneLanguage.current.text(.operatorFocusAll)
        case .gitOps: return "GitOps"
        case .flux: return "Flux"
        case .argoCD: return "ArgoCD"
        case .unhealthy: return RuneLanguage.current.text(.operatorFocusUnhealthy)
        }
    }
}

public struct SavedWorkspaceInspectorRestoreRequest: Identifiable, Equatable, Sendable {
    public let id: UUID
    public let inspectorState: SavedWorkspaceInspectorState

    public init(id: UUID = UUID(), inspectorState: SavedWorkspaceInspectorState) {
        self.id = id
        self.inspectorState = inspectorState
    }
}

public enum RBACCanIScope: String, CaseIterable, Identifiable, Sendable {
    case namespace
    case cluster

    public var id: String { rawValue }

    public var title: String {
        switch self {
        case .namespace: return RuneLanguage.current.text(.rbacCanIScopeNamespace)
        case .cluster: return RuneLanguage.current.text(.clusterScope)
        }
    }
}

public struct RBACCanIRequest: Equatable, Sendable {
    public let namespace: String?
    public let verb: String
    public let resource: String
    public let apiGroup: String?
    public let subresource: String?
    public let scope: RBACCanIScope

    public init(
        namespace: String?,
        verb: String,
        resource: String,
        apiGroup: String?,
        subresource: String?,
        scope: RBACCanIScope
    ) {
        self.namespace = Self.nilIfEmpty(namespace?.trimmingCharacters(in: .whitespacesAndNewlines))
        self.verb = verb.trimmingCharacters(in: .whitespacesAndNewlines)
        self.resource = resource.trimmingCharacters(in: .whitespacesAndNewlines)
        self.apiGroup = Self.nilIfEmpty(apiGroup?.trimmingCharacters(in: .whitespacesAndNewlines))
        self.subresource = Self.nilIfEmpty(subresource?.trimmingCharacters(in: .whitespacesAndNewlines))
        self.scope = scope
    }

    private static func nilIfEmpty(_ value: String?) -> String? {
        guard let value, !value.isEmpty else { return nil }
        return value
    }

    public var reviewNamespace: String? {
        scope == .namespace ? namespace : nil
    }

    public var summary: String {
        let group = apiGroup.map { " apiGroup=\($0)" } ?? ""
        let sub = subresource.map { "/\($0)" } ?? ""
        let request = "\(verb) \(resource)\(sub)\(group)"
        return scope == .namespace
            ? RuneLanguage.current.text(.rbacCanISummaryInNamespace, ["request": request, "namespace": namespace ?? "-"])
            : RuneLanguage.current.text(.rbacCanISummaryInClusterScope, ["request": request])
    }
}

public struct RBACCanIResult: Equatable, Sendable {
    public let request: RBACCanIRequest
    public let allowed: Bool?
    public let errorMessage: String?
    public let checkedAt: Date

    public init(request: RBACCanIRequest, allowed: Bool?, errorMessage: String?, checkedAt: Date = Date()) {
        self.request = request
        self.allowed = allowed
        self.errorMessage = errorMessage
        self.checkedAt = checkedAt
    }

    public var statusText: String {
        if let allowed {
            return RuneLanguage.current.text(allowed ? .rbacCanIAllowed : .rbacCanIDenied)
        }
        return RuneLanguage.current.text(.rbacCanICouldNotVerify)
    }
}

public typealias RBACCanIChecking = @MainActor (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String?,
    _ verb: String,
    _ resource: String,
    _ apiGroup: String?,
    _ subresource: String?
) async throws -> Bool

public typealias HelmReleaseListing = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String?,
    _ allNamespaces: Bool
) async throws -> [HelmReleaseSummary]

public typealias OperatorResourceListing = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String
) async throws -> [OperatorResourceSummary]

public typealias ReplicaSetListing = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String
) async throws -> [ClusterResourceSummary]

public typealias KubeContextListing = @MainActor @Sendable (
    _ sources: [KubeConfigSource]
) async throws -> [KubeContext]

public typealias PortForwardStarting = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String,
    _ targetKind: PortForwardTargetKind,
    _ targetName: String,
    _ localPort: Int,
    _ remotePort: Int,
    _ address: String
) async throws -> PortForwardSession

public typealias CronJobSuspendPatching = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String,
    _ name: String,
    _ suspend: Bool
) async throws -> Void

public typealias ResourceManifestLoading = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ namespace: String,
    _ kind: KubeResourceKind,
    _ name: String
) async throws -> (yaml: String, describe: String)

public typealias OperatorResourceManifestLoading = @MainActor @Sendable (
    _ sources: [KubeConfigSource],
    _ context: KubeContext,
    _ resource: OperatorResourceSummary
) async throws -> (yaml: String, describe: String)

public struct HPAScaleTargetReference: Identifiable, Equatable, Sendable {
    public let kind: KubeResourceKind
    public let namespace: String?
    public let name: String
    public let subtitle: String
    public let symbol: String

    public init(kind: KubeResourceKind, namespace: String?, name: String, subtitle: String, symbol: String) {
        self.kind = kind
        self.namespace = namespace
        self.name = name
        self.subtitle = subtitle
        self.symbol = symbol
    }

    public var id: String {
        "\(kind.rawValue)|\(namespace ?? "_cluster")|\(name)"
    }
}
