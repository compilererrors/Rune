import Foundation
import RuneCore

public struct KubernetesOutputParser {
    public init() {}

    public func parseContexts(from raw: String) -> [KubeContext] {
        raw
            .split(whereSeparator: \.isNewline)
            .map { String($0).trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
            .map(KubeContext.init(name:))
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseNamespaces(from raw: String) -> [String] {
        Array(
            Set(
                raw
                    .split(whereSeparator: \.isNewline)
                    .map { String($0).trimmingCharacters(in: .whitespacesAndNewlines) }
                    .filter { !$0.isEmpty }
            )
        )
        .sorted()
    }

    public func parsePods(namespace: String, from raw: String) -> [PodSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }

                let parts = trimmed.split(maxSplits: 1, omittingEmptySubsequences: true, whereSeparator: \.isWhitespace)
                guard !parts.isEmpty else { return nil }

                let name = String(parts[0])
                let status = (parts.count > 1 ? String(parts[1]) : "Unknown")
                    .trimmingCharacters(in: .whitespacesAndNewlines)
                return PodSummary(name: name, namespace: namespace, status: status)
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parsePodsAllNamespaces(from raw: String) -> [PodSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }

                let parts = trimmed.split(whereSeparator: \.isWhitespace)
                guard parts.count >= 3 else { return nil }

                return PodSummary(
                    name: String(parts[1]),
                    namespace: String(parts[0]),
                    status: String(parts[2]).trimmingCharacters(in: .whitespacesAndNewlines)
                )
            }
            .sorted {
                if $0.namespace != $1.namespace {
                    return $0.namespace.localizedCaseInsensitiveCompare($1.namespace) == .orderedAscending
                }
                return $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending
            }
    }

    /// Fallback parser for legacy pod table output.
    public func parsePodsTable(namespace: String, from raw: String) -> [PodSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }

                let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
                guard parts.count >= 2 else { return nil }

                let restartToken = parts.count >= 3 ? parts[2] : "0"
                let createdToken = parts.count >= 4 ? parts[3] : nil

                return PodSummary(
                    name: parts[0],
                    namespace: namespace,
                    status: parts[1],
                    totalRestarts: parseRestartCount(restartToken),
                    ageDescription: KubernetesAgeFormatting.describe(creationISO8601: createdToken),
                    cpuUsage: nil,
                    memoryUsage: nil
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    /// Fallback parser for legacy all-namespace pod table output.
    public func parsePodsAllNamespacesTable(from raw: String) -> [PodSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }

                let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
                guard parts.count >= 3 else { return nil }

                let restartToken = parts.count >= 4 ? parts[3] : "0"
                let createdToken = parts.count >= 5 ? parts[4] : nil

                return PodSummary(
                    name: parts[1],
                    namespace: parts[0],
                    status: parts[2],
                    totalRestarts: parseRestartCount(restartToken),
                    ageDescription: KubernetesAgeFormatting.describe(creationISO8601: createdToken),
                    cpuUsage: nil,
                    memoryUsage: nil
                )
            }
            .sorted {
                if $0.namespace != $1.namespace {
                    return $0.namespace.localizedCaseInsensitiveCompare($1.namespace) == .orderedAscending
                }
                return $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending
            }
    }

    /// Single Kubernetes Pod JSON document (same shape as a list item).
    public func parseSinglePodJSON(namespace: String, from raw: String) throws -> PodSummary {
        let item = try JSONDecoder().decode(KubePodItem.self, from: Data(raw.utf8))
        let ns = item.metadata.namespace ?? namespace
        return podSummaryFromJSONItem(item, namespace: ns)
    }

    public func parsePodsListJSON(namespace: String, from raw: String) throws -> [PodSummary] {
        try parsePodListJSONObject(namespace: namespace, from: raw, allNamespaces: false)
    }

    public func parsePodsListJSONAllNamespaces(from raw: String) throws -> [PodSummary] {
        try parsePodListJSONObject(namespace: "", from: raw, allNamespaces: true)
    }

    /// metrics.k8s.io pod output: `NAME  CPU  MEM`.
    public func parsePodTopByName(from raw: String) -> [String: (cpu: String, memory: String)] {
        var result: [String: (cpu: String, memory: String)] = [:]
        for line in raw.split(whereSeparator: \.isNewline) {
            let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
            guard !trimmed.isEmpty else { continue }
            let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
            guard parts.count >= 3 else { continue }
            result[parts[0]] = (cpu: parts[1], memory: parts[2])
        }
        return result
    }

    /// metrics.k8s.io all-namespace pod output: `NAMESPACE  NAME  CPU  MEM`.
    public func parsePodTopByNamespaceAndName(from raw: String) -> [String: (cpu: String, memory: String)] {
        var result: [String: (cpu: String, memory: String)] = [:]
        for line in raw.split(whereSeparator: \.isNewline) {
            let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
            guard !trimmed.isEmpty else { continue }
            let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
            guard parts.count >= 4 else { continue }
            let key = "\(parts[0])/\(parts[1])"
            result[key] = (cpu: parts[2], memory: parts[3])
        }
        return result
    }

    /// metrics.k8s.io node output: `NAME CPU(cores) CPU% MEMORY(bytes) MEMORY%`.
    /// Returns average CPU% and MEM% over all parsed nodes.
    public func parseNodeTopUsagePercent(from raw: String) -> (cpuPercent: Int?, memoryPercent: Int?) {
        var cpuValues: [Int] = []
        var memoryValues: [Int] = []

        for line in raw.split(whereSeparator: \.isNewline) {
            let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
            guard !trimmed.isEmpty else { continue }

            let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
            guard parts.count >= 5 else { continue }

            if let cpu = parsePercent(parts[2]) {
                cpuValues.append(cpu)
            }
            if let memory = parsePercent(parts[4]) {
                memoryValues.append(memory)
            }
        }

        let cpuAverage = cpuValues.isEmpty ? nil : Int(round(Double(cpuValues.reduce(0, +)) / Double(cpuValues.count)))
        let memoryAverage = memoryValues.isEmpty ? nil : Int(round(Double(memoryValues.reduce(0, +)) / Double(memoryValues.count)))
        return (cpuAverage, memoryAverage)
    }

    private func parsePercent(_ token: String) -> Int? {
        let cleaned = token.replacingOccurrences(of: "%", with: "")
            .trimmingCharacters(in: .whitespacesAndNewlines)
        return Int(cleaned)
    }

    private func parseRestartCount(_ token: String?) -> Int {
        guard let token else { return 0 }
        return token
            .split(separator: ",")
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .compactMap(Int.init)
            .reduce(0, +)
    }

    private func parseOptionalInt(_ token: String?) -> Int? {
        guard let token else { return nil }
        let cleaned = token.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !cleaned.isEmpty, cleaned != "<none>" else { return nil }
        return Int(cleaned)
    }

    private func podSummaryFromJSONItem(_ item: KubePodItem, namespace: String) -> PodSummary {
        let phase = (item.status?.phase ?? "Unknown").trimmingCharacters(in: .whitespacesAndNewlines)
        var restarts = RestartSummary()
        for statuses in [item.status?.containerStatuses, item.status?.initContainerStatuses, item.status?.ephemeralContainerStatuses] {
            for status in statuses ?? [] where (status.restartCount ?? 0) > 0 {
                let last = status.lastState?.terminated
                restarts.record(status.restartCount ?? 0, name: nonEmpty(status.name), reason: nonEmpty(last?.reason),
                                exitCode: last?.exitCode, signal: last?.signal, finishedAt: nonEmpty(last?.finishedAt))
            }
        }
        let age = KubernetesAgeFormatting.describe(creationISO8601: item.metadata.creationTimestamp)
        let spec = item.spec
        let st = item.status
        func nonEmpty(_ s: String?) -> String? {
            let t = s?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            return t.isEmpty ? nil : t
        }
        let display = podDisplayStatus(item)
        let names = spec?.containers?.map(\.name).filter { !$0.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty }
        let containerNamesLine = names.map { $0.joined(separator: ", ") }
        let initNames = spec?.initContainers?.map(\.name).filter { !$0.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty }
        let initContainerNamesLine = initNames.map { $0.joined(separator: ", ") }
        let ephemeralNames = spec?.ephemeralContainers?.map(\.name).filter { !$0.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty }
        let ephemeralContainerNamesLine = ephemeralNames.map { $0.joined(separator: ", ") }
        let images = spec?.containers?.compactMap { nonEmpty($0.image) }
        let containerImagesLine = images.map { $0.joined(separator: ", ") }
        return PodSummary(
            name: item.metadata.name,
            namespace: namespace,
            status: phase,
            statusReason: display.status == phase ? nil : display.status,
            uid: nonEmpty(item.metadata.uid),
            readyCondition: readyCondition(st?.conditions?.first { $0.type == "Ready" }?.status),
            totalRestarts: restarts.total,
            containerRestarts: restarts.containers,
            ageDescription: age,
            cpuUsage: nil,
            memoryUsage: nil,
            podIP: nonEmpty(st?.podIP),
            hostIP: nonEmpty(st?.hostIP),
            nodeName: nonEmpty(spec?.nodeName),
            qosClass: nonEmpty(st?.qosClass),
            containersReady: display.readyLine,
            containerNamesLine: nonEmpty(containerNamesLine),
            initContainerNamesLine: nonEmpty(initContainerNamesLine),
            ephemeralContainerNamesLine: nonEmpty(ephemeralContainerNamesLine),
            labels: item.metadata.labels ?? [:],
            containerImagesLine: nonEmpty(containerImagesLine),
            ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences),
            defaultContainerName: nonEmpty(item.metadata.annotations?.defaultContainer),
            staticPodUID: nonEmpty(item.metadata.annotations?.mirror),
            containerResources: Self.containerResources(
                (spec?.containers ?? []) + (spec?.initContainers ?? []).filter { $0.restartPolicy == "Always" },
                name: \.name, request: { $0.resources?.requests?[$1] }, limit: { $0.resources?.limits?[$1] }
            )
        )
    }

    private func readyCondition(_ status: String?) -> Bool? {
        switch status {
        case "True": return true
        case "False": return false
        default: return nil
        }
    }

    private struct RestartSummary {
        var total = 0
        var containers: [ContainerRestart]?

        mutating func record(_ count: Int, name: String?, reason: String?, exitCode: Int?, signal: Int?, finishedAt: String?) {
            guard count > 0 else { return }
            total += min(Int.max - total, count)
            guard let name, !name.isEmpty else { return }
            if containers == nil { containers = [] }
            containers?.append(ContainerRestart(
                container: name, count: count, reason: reason, exitCode: exitCode,
                signal: signal.flatMap { $0 > 0 ? $0 : nil }, finishedAt: finishedAt
            ))
        }
    }

    private func parsePodListJSONObject(namespace: String, from raw: String, allNamespaces: Bool) throws -> [PodSummary] {
        let data = Data(raw.utf8)
        guard let root = try JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            throw RuneError.parseError(message: "Kubernetes pod list JSON could not be parsed")
        }
        let rawItems = root["items"] as? [[String: Any]] ?? []
        var ageCache: [String: String] = [:]
        var pods: [PodSummary] = []
        pods.reserveCapacity(rawItems.count)

        for item in rawItems {
            guard let pod = podSummaryFromJSONObject(
                item,
                defaultNamespace: namespace,
                allNamespaces: allNamespaces,
                ageCache: &ageCache
            ) else {
                continue
            }
            pods.append(pod)
        }

        if allNamespaces {
            return pods.sorted {
                if $0.namespace != $1.namespace {
                    return $0.namespace.localizedCaseInsensitiveCompare($1.namespace) == .orderedAscending
                }
                return $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending
            }
        }

        return pods.sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    private func podSummaryFromJSONObject(
        _ item: [String: Any],
        defaultNamespace: String,
        allNamespaces: Bool,
        ageCache: inout [String: String]
    ) -> PodSummary? {
        guard let metadata = item["metadata"] as? [String: Any],
              let name = nonEmpty(metadata["name"] as? String) else {
            return nil
        }

        let namespace = nonEmpty(metadata["namespace"] as? String) ?? (allNamespaces ? "" : defaultNamespace)
        let status = item["status"] as? [String: Any]
        let spec = item["spec"] as? [String: Any]
        let containers = spec?["containers"] as? [[String: Any]]
        let initContainers = spec?["initContainers"] as? [[String: Any]]
        let ephemeralContainers = spec?["ephemeralContainers"] as? [[String: Any]]
        let containerStatuses = status?["containerStatuses"] as? [[String: Any]]
        let initContainerStatuses = status?["initContainerStatuses"] as? [[String: Any]]
        let ephemeralContainerStatuses = status?["ephemeralContainerStatuses"] as? [[String: Any]]
        var restarts = RestartSummary()
        for statuses in [containerStatuses, initContainerStatuses, ephemeralContainerStatuses] {
            for status in statuses ?? [] {
                guard let count = status["restartCount"] as? Int, count > 0 else { continue }
                let last = (status["lastState"] as? [String: Any])?["terminated"] as? [String: Any]
                restarts.record(count, name: nonEmpty(status["name"] as? String), reason: nonEmpty(last?["reason"] as? String),
                                exitCode: last?["exitCode"] as? Int, signal: last?["signal"] as? Int,
                                finishedAt: nonEmpty(last?["finishedAt"] as? String))
            }
        }
        let creationTimestamp = metadata["creationTimestamp"] as? String
        let labels = (metadata["labels"] as? [String: Any])?.compactMapValues { value in
            nonEmpty(value as? String)
        } ?? [:]
        let ownerReferences = (metadata["ownerReferences"] as? [[String: Any]])?
            .compactMap { ownerReferenceLine(kind: $0["kind"] as? String, name: $0["name"] as? String) }
            .joined(separator: ", ")

        let ageDescription: String = {
            guard let creationTimestamp else { return "—" }
            if let cached = ageCache[creationTimestamp] { return cached }
            let age = KubernetesAgeFormatting.describe(creationISO8601: creationTimestamp)
            ageCache[creationTimestamp] = age
            return age
        }()

        let containerNames = containers?
            .compactMap { nonEmpty($0["name"] as? String) }
            .joined(separator: ", ")
        let initContainerNames = initContainers?
            .compactMap { nonEmpty($0["name"] as? String) }
            .joined(separator: ", ")
        let ephemeralContainerNames = ephemeralContainers?
            .compactMap { nonEmpty($0["name"] as? String) }
            .joined(separator: ", ")
        let containerImages = containers?
            .compactMap { nonEmpty($0["image"] as? String) }
            .joined(separator: ", ")
        let display = KubernetesPodDisplayStatus.compute(
            KubernetesPodDisplayStatus.input(metadata: metadata, spec: spec, status: status)
        )
        let phase = nonEmpty(status?["phase"] as? String) ?? "Unknown"

        return PodSummary(
            name: name,
            namespace: namespace,
            status: phase,
            statusReason: display.status == phase ? nil : display.status,
            uid: nonEmpty(metadata["uid"] as? String),
            readyCondition: readyCondition((status?["conditions"] as? [[String: Any]])?.first { $0["type"] as? String == "Ready" }?["status"] as? String),
            totalRestarts: restarts.total,
            containerRestarts: restarts.containers,
            ageDescription: ageDescription,
            cpuUsage: nil,
            memoryUsage: nil,
            podIP: nonEmpty(status?["podIP"] as? String),
            hostIP: nonEmpty(status?["hostIP"] as? String),
            nodeName: nonEmpty(spec?["nodeName"] as? String),
            qosClass: nonEmpty(status?["qosClass"] as? String),
            containersReady: display.readyLine,
            containerNamesLine: nonEmpty(containerNames),
            initContainerNamesLine: nonEmpty(initContainerNames),
            ephemeralContainerNamesLine: nonEmpty(ephemeralContainerNames),
            labels: labels,
            containerImagesLine: nonEmpty(containerImages),
            ownerReferencesLine: nonEmpty(ownerReferences),
            defaultContainerName: nonEmpty(
                (metadata["annotations"] as? [String: Any])?[Self.defaultContainerAnnotation] as? String
            ),
            staticPodUID: nonEmpty((metadata["annotations"] as? [String: Any])?[Self.mirrorAnnotation] as? String),
            containerResources: Self.containerResources(
                (containers ?? []) + (initContainers ?? []).filter { $0["restartPolicy"] as? String == "Always" },
                name: { $0["name"] as? String ?? "" },
                request: { Self.quantity($1, in: "requests", of: $0) }, limit: { Self.quantity($1, in: "limits", of: $0) }
            )
        )
    }

    private func ownerReferencesLine(from references: [KubeOwnerReference]?) -> String? {
        let line = references?
            .compactMap { ownerReferenceLine(kind: $0.kind, name: $0.name) }
            .joined(separator: ", ")
        return nonEmpty(line)
    }

    private func ownerReferenceLine(kind: String?, name: String?) -> String? {
        guard let kind = nonEmpty(kind), let name = nonEmpty(name) else { return nil }
        return "\(kind)/\(name)"
    }

    private func nonEmpty(_ value: String?) -> String? {
        let trimmed = value?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        return trimmed.isEmpty ? nil : trimmed
    }

    public func parseDeployments(namespace: String, from raw: String) throws -> [DeploymentSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeDeploymentItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                DeploymentSummary(
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    readyReplicas: item.status.readyReplicas ?? 0,
                    desiredReplicas: item.spec.replicas ?? 0,
                    selector: item.spec.selector?.matchLabels,
                    labelSelector: Self.labelSelectorQuery(item.spec.selector)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    /// Legacy deployment table parser.
    public func parseDeploymentsTable(namespace: String, from raw: String) -> [DeploymentSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }

                let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
                guard parts.count >= 1 else { return nil }

                let ready = parseOptionalInt(parts.count >= 2 ? parts[1] : nil) ?? 0
                let desired = parseOptionalInt(parts.count >= 3 ? parts[2] : nil) ?? 0

                return DeploymentSummary(
                    name: parts[0],
                    namespace: namespace,
                    readyReplicas: ready,
                    desiredReplicas: desired
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    /// Legacy all-namespace deployment table parser.
    public func parseDeploymentsAllNamespacesTable(from raw: String) -> [DeploymentSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }

                let parts = trimmed.split(whereSeparator: \.isWhitespace).map(String.init).filter { !$0.isEmpty }
                guard parts.count >= 2 else { return nil }

                let ready = parseOptionalInt(parts.count >= 3 ? parts[2] : nil) ?? 0
                let desired = parseOptionalInt(parts.count >= 4 ? parts[3] : nil) ?? 0

                return DeploymentSummary(
                    name: parts[1],
                    namespace: parts[0],
                    readyReplicas: ready,
                    desiredReplicas: desired
                )
            }
            .sorted {
                if $0.namespace != $1.namespace {
                    return $0.namespace.localizedCaseInsensitiveCompare($1.namespace) == .orderedAscending
                }
                return $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending
            }
    }

    public func parseStatefulSets(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeDeploymentItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                ClusterResourceSummary(
                    kind: .statefulSet,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: "\(item.status.readyReplicas ?? 0)/\(item.spec.replicas ?? 0) ready",
                    secondaryText: Self.selectorDescription(item.spec.selector),
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseDaemonSets(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeDaemonSetItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                ClusterResourceSummary(
                    kind: .daemonSet,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: "\(item.status.numberReady ?? 0)/\(item.status.desiredNumberScheduled ?? 0) ready",
                    secondaryText: Self.selectorDescription(item.spec?.selector),
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    /// Parses legacy jobs table output (tab-separated columns).
    public func parseJobsTable(namespace: String, from raw: String) -> [ClusterResourceSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line -> ClusterResourceSummary? in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }
                let cols = trimmed.split(separator: "\t", omittingEmptySubsequences: false).map {
                    String($0).trimmingCharacters(in: .whitespaces)
                }
                guard cols.count >= 4 else { return nil }
                let name = cols[0]
                guard !name.isEmpty else { return nil }
                let succeeded = Self.parseTableInt(cols[1])
                let active = Self.parseTableInt(cols[2])
                let failed = Self.parseTableInt(cols[3])
                let label = Self.jobStatusLabelFromCounts(succeeded: succeeded, active: active, failed: failed)
                return ClusterResourceSummary(
                    kind: .job,
                    name: name,
                    namespace: namespace,
                    primaryText: label,
                    secondaryText: "\(Self.countDescription(succeeded, singular: "completion", plural: "completions")) · \(Self.countDescription(active, singular: "active pod", plural: "active pods"))"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    /// Parses legacy cronjobs table output (tab-separated; schedule may contain spaces).
    public func parseCronJobsTable(namespace: String, from raw: String) -> [ClusterResourceSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .compactMap { line -> ClusterResourceSummary? in
                let trimmed = String(line).trimmingCharacters(in: .whitespacesAndNewlines)
                guard !trimmed.isEmpty else { return nil }
                let cols = trimmed.split(separator: "\t", omittingEmptySubsequences: false).map {
                    String($0).trimmingCharacters(in: .whitespaces)
                }
                guard cols.count >= 3 else { return nil }
                let name = cols[0]
                guard !name.isEmpty else { return nil }
                let schedule = cols[1].isEmpty ? "—" : cols[1]
                let suspended = cols[2].lowercased() == "true"
                return ClusterResourceSummary(
                    kind: .cronJob,
                    name: name,
                    namespace: namespace,
                    primaryText: schedule,
                    secondaryText: suspended ? "Suspended" : "Active"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    private static func parseTableInt(_ raw: String) -> Int {
        let t = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        if t.isEmpty || t == "<none>" { return 0 }
        return Int(t) ?? 0
    }

    private static func jobStatusLabelFromCounts(succeeded: Int, active: Int, failed: Int) -> String {
        if failed > 0 {
            return "Failed (\(failed))"
        }
        if active > 0 {
            return "Running (\(active))"
        }
        if succeeded > 0 {
            return "Complete (\(succeeded))"
        }
        return "Pending"
    }

    public func parseJobs(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let items = try KubernetesListJSON.decodeLenientListItems(
            KubeJobItem.self,
            from: raw,
            invalidJSONMessage: "jobs JSON could not be parsed",
            invalidStructureMessage: "jobs: expected JSON object with items"
        )
        return items
            .map { item in
                let statusLabel = Self.jobStatusLabel(status: item.status)
                let succeeded = item.status?.succeeded ?? 0
                let active = item.status?.active ?? 0
                let progress = item.spec?.completions.map { "\(succeeded)/\($0) complete" }
                    ?? "\(Self.countDescription(succeeded, singular: "completion", plural: "completions")) · \(Self.countDescription(active, singular: "active pod", plural: "active pods"))"
                return ClusterResourceSummary(
                    kind: .job,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: statusLabel,
                    secondaryText: progress,
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    private static func jobStatusLabel(status: KubeJobStatus?) -> String {
        guard let status else { return "Unknown" }
        if let failed = status.failed, failed > 0 {
            return "Failed (\(failed))"
        }
        if let active = status.active, active > 0 {
            return "Running (\(active))"
        }
        if let succeeded = status.succeeded, succeeded > 0 {
            return "Complete (\(succeeded))"
        }
        return "Pending"
    }

    public func parseCronJobs(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let items = try KubernetesListJSON.decodeLenientListItems(
            KubeCronJobItem.self,
            from: raw,
            invalidJSONMessage: "cronjobs JSON could not be parsed",
            invalidStructureMessage: "cronjobs: expected JSON object with items"
        )
        return items
            .map { cron in
                let schedule = cron.spec?.schedule ?? "—"
                let suspended = cron.spec?.suspend == true
                return ClusterResourceSummary(
                    kind: .cronJob,
                    name: cron.metadata.name,
                    namespace: cron.metadata.namespace ?? namespace,
                    primaryText: schedule,
                    secondaryText: suspended ? "Suspended" : "Active",
                    ownerReferencesLine: ownerReferencesLine(from: cron.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseReplicaSets(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeReplicaSetItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let ready = item.status?.readyReplicas ?? 0
                let total = item.status?.replicas ?? item.spec?.replicas ?? 0
                return ClusterResourceSummary(
                    kind: .replicaSet,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: "\(ready)/\(total) ready",
                    secondaryText: Self.selectorDescription(item.spec?.selector),
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parsePersistentVolumeClaims(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubePVCItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let phase = item.status?.phase ?? "Unknown"
                let size = item.spec?.resources?.requests?.storage ?? item.status?.capacity?.storage ?? "—"
                let secondaryText = item.spec?.volumeName.map { "PV \($0) · \(size)" } ?? size
                return ClusterResourceSummary(
                    kind: .persistentVolumeClaim,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: phase,
                    secondaryText: secondaryText,
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parsePersistentVolumes(from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubePVItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let phase = item.status?.phase ?? "Unknown"
                let cap = item.spec?.capacity?.storage ?? "—"
                return ClusterResourceSummary(
                    kind: .persistentVolume,
                    name: item.metadata.name,
                    namespace: nil,
                    primaryText: phase,
                    secondaryText: cap,
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseStorageClasses(from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeStorageClassItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let isDefault = item.metadata.annotations?["storageclass.kubernetes.io/is-default-class"] == "true"
                let provisioner = item.provisioner ?? "—"
                return ClusterResourceSummary(
                    kind: .storageClass,
                    name: item.metadata.name,
                    namespace: nil,
                    primaryText: provisioner,
                    secondaryText: isDefault ? "Yes" : "No"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseHorizontalPodAutoscalers(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeHPAItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let min = item.spec?.minReplicas.map(String.init) ?? "—"
                let max = item.spec?.maxReplicas.map(String.init) ?? "—"
                let targetKind = item.spec?.scaleTargetRef?.kind ?? "?"
                let targetName = item.spec?.scaleTargetRef?.name ?? "?"
                let current = item.status?.currentReplicas.map(String.init) ?? "—"
                return ClusterResourceSummary(
                    kind: .horizontalPodAutoscaler,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: "\(min)–\(max) replicas (current \(current))",
                    secondaryText: "\(targetKind)/\(targetName)",
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseNetworkPolicies(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeNetworkPolicyItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let types = item.spec?.policyTypes?.joined(separator: ", ") ?? "—"
                return ClusterResourceSummary(
                    kind: .networkPolicy,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: types,
                    secondaryText: Self.selectorDescription(item.spec?.podSelector, emptyDescription: "All pods"),
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseServices(namespace: String, from raw: String) throws -> [ServiceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeServiceItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                ServiceSummary(
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    type: item.spec.type ?? "ClusterIP",
                    clusterIP: item.spec.clusterIP ?? "-",
                    selector: item.spec.selector
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseEndpoints(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeEndpointItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let ready = item.subsets?.reduce(0) { $0 + ($1.addresses?.count ?? 0) } ?? 0
                let notReady = item.subsets?.reduce(0) { $0 + ($1.notReadyAddresses?.count ?? 0) } ?? 0
                let ports = Self.endpointPortLine(from: item.subsets)
                return ClusterResourceSummary(
                    kind: .endpoint,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: "\(ready)/\(ready + notReady) ready",
                    secondaryText: ports.isEmpty ? "No ports" : ports,
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseIngresses(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeIngressItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let host = item.spec.rules?.first?.host ?? "-"
                let address = item.status.loadBalancer?.ingress?.first?.hostname
                    ?? item.status.loadBalancer?.ingress?.first?.ip
                    ?? "No address"
                let serviceNames = Self.ingressServiceNames(from: item)
                let secondaryText = serviceNames.isEmpty
                    ? address
                    : "Service \(serviceNames.joined(separator: ", "))"

                return ClusterResourceSummary(
                    kind: .ingress,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: host,
                    secondaryText: secondaryText,
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseServiceAccounts(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeServiceAccountItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let pullSecrets = item.imagePullSecrets?.count ?? 0
                let secrets = item.secrets?.count ?? 0
                let token = item.automountServiceAccountToken.map { $0 ? "auto token" : "no auto token" } ?? "token default"
                return ClusterResourceSummary(
                    kind: .serviceAccount,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: Self.countDescription(secrets, singular: "secret", plural: "secrets"),
                    secondaryText: pullSecrets > 0
                        ? "\(Self.countDescription(pullSecrets, singular: "pull secret", plural: "pull secrets")) · \(token)"
                        : token,
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseConfigMaps(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeConfigMapItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let textEntryCount = item.data?.count ?? 0
                let binaryEntryCount = item.binaryData?.count ?? 0
                let entryCount = textEntryCount + binaryEntryCount
                return ClusterResourceSummary(
                    kind: .configMap,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: Self.countDescription(entryCount, singular: "key", plural: "keys"),
                    secondaryText: [
                        Self.countDescription(textEntryCount, singular: "text value", plural: "text values"),
                        Self.countDescription(binaryEntryCount, singular: "binary value", plural: "binary values")
                    ].joined(separator: " · "),
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseSecrets(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeSecretItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                ClusterResourceSummary(
                    kind: .secret,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: item.type ?? "Opaque",
                    secondaryText: Self.countDescription(item.data?.count ?? 0, singular: "value", plural: "values"),
                    ownerReferencesLine: ownerReferencesLine(from: item.metadata.ownerReferences)
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseNodes(from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeNodeItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let ready = item.status.conditions?.last(where: { $0.type == "Ready" })?.status == "True" ? "Ready" : "Not Ready"
                return ClusterResourceSummary(
                    kind: .node,
                    name: item.metadata.name,
                    namespace: nil,
                    primaryText: ready,
                    secondaryText: item.status.nodeInfo?.kubeletVersion ?? "Unknown version"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseEvents(from raw: String) throws -> [EventSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeEventItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let stamp = item.series?.lastObservedTime ?? item.lastTimestamp ?? item.eventTime ?? item.firstTimestamp
                return EventSummary(
                    eventIdentifier: item.metadata?.uid ?? item.metadata?.name,
                    eventNamespace: item.metadata?.namespace,
                    type: item.type ?? "Normal",
                    reason: item.reason ?? "Unknown",
                    objectName: item.involvedObject.name ?? "-",
                    message: item.message ?? "",
                    lastTimestamp: stamp,
                    involvedKind: item.involvedObject.kind,
                    involvedNamespace: item.involvedObject.namespace,
                    involvedUID: nonEmpty(item.involvedObject.uid)
                )
            }
            .sorted { lhs, rhs in
                let l = lhs.lastTimestamp ?? ""
                let r = rhs.lastTimestamp ?? ""
                if l != r { return l > r }
                return lhs.objectName.localizedCaseInsensitiveCompare(rhs.objectName) == .orderedAscending
            }
    }

    public func parseClusterRoleNames(from raw: String) -> [ClusterResourceSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .map { String($0).trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
            .map { name in
                ClusterResourceSummary(
                    kind: .clusterRole,
                    name: name,
                    namespace: nil,
                    primaryText: "—",
                    secondaryText: "Cluster role"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseClusterRoleBindingNames(from raw: String) -> [ClusterResourceSummary] {
        raw
            .split(whereSeparator: \.isNewline)
            .map { String($0).trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
            .map { name in
                ClusterResourceSummary(
                    kind: .clusterRoleBinding,
                    name: name,
                    namespace: nil,
                    primaryText: "—",
                    secondaryText: "Cluster role binding"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseRoles(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeRoleItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let ruleCount = item.rules?.count ?? 0
                return ClusterResourceSummary(
                    kind: .role,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: Self.countDescription(ruleCount, singular: "rule", plural: "rules"),
                    secondaryText: "Namespaced role"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseRoleBindings(namespace: String, from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeRoleBindingItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let subjectCount = item.subjects?.count ?? 0
                let refKind = item.roleRef.kind ?? "Role"
                let refName = item.roleRef.name ?? "-"
                return ClusterResourceSummary(
                    kind: .roleBinding,
                    name: item.metadata.name,
                    namespace: item.metadata.namespace ?? namespace,
                    primaryText: "→ \(refKind)/\(refName)",
                    secondaryText: Self.countDescription(subjectCount, singular: "subject", plural: "subjects")
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseClusterRoles(from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeClusterRoleItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let ruleCount = item.rules?.count ?? 0
                return ClusterResourceSummary(
                    kind: .clusterRole,
                    name: item.metadata.name,
                    namespace: nil,
                    primaryText: Self.countDescription(ruleCount, singular: "rule", plural: "rules"),
                    secondaryText: "Cluster role"
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseClusterRoleBindings(from raw: String) throws -> [ClusterResourceSummary] {
        let decoded = try JSONDecoder().decode(KubeList<KubeClusterRoleBindingItem>.self, from: Data(raw.utf8))
        return decoded.items
            .map { item in
                let subjectCount = item.subjects?.count ?? 0
                let refKind = item.roleRef.kind ?? "ClusterRole"
                let refName = item.roleRef.name ?? "-"
                return ClusterResourceSummary(
                    kind: .clusterRoleBinding,
                    name: item.metadata.name,
                    namespace: nil,
                    primaryText: "→ \(refKind)/\(refName)",
                    secondaryText: Self.countDescription(subjectCount, singular: "subject", plural: "subjects")
                )
            }
            .sorted { $0.name.localizedCaseInsensitiveCompare($1.name) == .orderedAscending }
    }

    public func parseServiceSelector(from raw: String) throws -> [String: String] {
        let decoded = try JSONDecoder().decode(KubeServiceItem.self, from: Data(raw.utf8))
        return decoded.spec.selector ?? [:]
    }

    public func parseDeploymentSelector(from raw: String) throws -> [String: String] {
        let decoded = try JSONDecoder().decode(KubeDeploymentSelectorItem.self, from: Data(raw.utf8))
        return decoded.spec.selector?.matchLabels ?? [:]
    }

    /// The deployment's whole selector as a `labelSelector` query; nil when
    /// it is empty or uses an operator Kubernetes does not define.
    public func parseDeploymentLabelSelector(from raw: String) throws -> String? {
        let decoded = try JSONDecoder().decode(KubeDeploymentSelectorItem.self, from: Data(raw.utf8))
        return Self.labelSelectorQuery(decoded.spec.selector)
    }

    /// `matchLabels` and `matchExpressions` in the label selector syntax the
    /// API server reads, as `kubectl get pods -l` takes it.
    private static func labelSelectorQuery(_ selector: KubeLabelSelector?) -> String? {
        guard let selector else { return nil }
        var requirements = (selector.matchLabels ?? [:])
            .sorted { $0.key < $1.key }
            .map { "\($0.key)=\($0.value)" }
        for expression in selector.matchExpressions ?? [] {
            let values = (expression.values ?? []).sorted().joined(separator: ",")
            switch expression.operator {
            case "In":
                guard !values.isEmpty else { return nil }
                requirements.append("\(expression.key) in (\(values))")
            case "NotIn":
                guard !values.isEmpty else { return nil }
                requirements.append("\(expression.key) notin (\(values))")
            case "Exists":
                requirements.append(expression.key)
            case "DoesNotExist":
                requirements.append("!\(expression.key)")
            default:
                return nil
            }
        }
        return requirements.isEmpty ? nil : requirements.joined(separator: ",")
    }

    private struct KubeList<Item: Decodable>: Decodable {
        let items: [Item]
    }

    private struct KubePodItem: Decodable {
        let metadata: KubePodRowMetadata
        let spec: KubePodSpec?
        let status: KubePodRowStatus?
    }

    private struct KubePodSpec: Decodable {
        let nodeName: String?
        let containers: [KubePodSpecContainer]?
        let initContainers: [KubePodSpecContainer]?
        let ephemeralContainers: [KubePodSpecContainer]?
    }

    private struct KubePodSpecContainer: Decodable {
        let name: String
        let image: String?
        let restartPolicy: String?
        let resources: KubeContainerResources?
    }

    private struct KubeContainerResources: Decodable {
        let requests: [String: KubeQuantityText]?
        let limits: [String: KubeQuantityText]?
    }

    /// A quantity is text, but a whole number may come as one.
    private struct KubeQuantityText: Decodable {
        let text: String?

        init(text: String) {
            self.text = text
        }

        init(from decoder: Decoder) throws {
            let container = try decoder.singleValueContainer()
            if let text = try? container.decode(String.self) {
                self.text = text
            } else {
                text = (try? container.decode(Double.self)).map { "\($0)" }
            }
        }
    }

    private static func quantity(_ resource: String, in list: String, of container: [String: Any]) -> KubeQuantityText? {
        let value = ((container["resources"] as? [String: Any])?[list] as? [String: Any])?[resource]
        return (value as? String ?? (value as? NSNumber)?.stringValue).map(KubeQuantityText.init(text:))
    }

    private static func containerResources<Container>(
        _ containers: [Container],
        name: (Container) -> String,
        request: (Container, String) -> KubeQuantityText?,
        limit: (Container, String) -> KubeQuantityText?
    ) -> [ContainerResourceUse]? {
        guard !containers.isEmpty else { return nil }
        // Zero means unset for a limit, and says nothing as a request.
        func cpu(_ quantity: KubeQuantityText?) -> Int64? {
            quantity.map { Int64(KubernetesQuantity.cpuMillicores($0.text)) }.flatMap { $0 > 0 ? $0 : nil }
        }
        func memory(_ quantity: KubeQuantityText?) -> Int64? {
            quantity.map { Int64(KubernetesQuantity.clampedInt(KubernetesQuantity.memoryBytes($0.text))) }.flatMap { $0 > 0 ? $0 : nil }
        }
        return containers.map { container in
            ContainerResourceUse(
                name: name(container),
                cpu: .init(request: cpu(request(container, "cpu")), limit: cpu(limit(container, "cpu"))),
                memory: .init(request: memory(request(container, "memory")), limit: memory(limit(container, "memory")))
            )
        }
    }

    private struct KubePodRowMetadata: Decodable {
        let uid: String?
        let name: String
        let namespace: String?
        let creationTimestamp: String?
        let deletionTimestamp: String?
        let labels: [String: String]?
        let ownerReferences: [KubeOwnerReference]?
        let annotations: KubePodRowAnnotations?
    }

    /// The annotations the pod list reads; the rest are not kept.
    private struct KubePodRowAnnotations: Decodable {
        let defaultContainer: String?
        let mirror: String?

        enum CodingKeys: String, CodingKey {
            case defaultContainer = "kubectl.kubernetes.io/default-container"
            case mirror = "kubernetes.io/config.mirror"
        }
    }

    private static let defaultContainerAnnotation = "kubectl.kubernetes.io/default-container"
    private static let mirrorAnnotation = "kubernetes.io/config.mirror"

    private struct KubeOwnerReference: Decodable {
        let kind: String?
        let name: String?
    }

    private struct KubePodRowStatus: Decodable {
        let phase: String?
        let reason: String?
        let conditions: [KubePodCondition]?
        let podIP: String?
        let hostIP: String?
        let qosClass: String?
        let containerStatuses: [KubePodContainerStatus]?
        let initContainerStatuses: [KubePodContainerStatus]?
        let ephemeralContainerStatuses: [KubePodContainerStatus]?
    }

    private struct KubePodContainerStatus: Decodable {
        let name: String?
        let ready: Bool?
        let started: Bool?
        let restartCount: Int?
        let state: KubeContainerState?
        let lastState: KubeContainerState?
    }

    private struct KubePodCondition: Decodable {
        let type: String?
        let status: String?
        let reason: String?
    }

    private struct KubeContainerState: Decodable {
        struct Waiting: Decodable { let reason: String? }
        struct Running: Decodable { let startedAt: String? }
        struct Terminated: Decodable {
            let reason: String?
            let exitCode: Int?
            let signal: Int?
            let finishedAt: String?
        }
        let waiting: Waiting?
        let running: Running?
        let terminated: Terminated?
    }

    private func podDisplayStatus(_ item: KubePodItem) -> KubernetesPodDisplayStatus.Result {
        func states(_ statuses: [KubePodContainerStatus]?) -> [KubernetesPodDisplayStatus.ContainerState] {
            (statuses ?? []).map { container in
                KubernetesPodDisplayStatus.ContainerState(
                    name: container.name ?? "",
                    ready: container.ready ?? false,
                    started: container.started,
                    waitingReason: container.state?.waiting?.reason,
                    running: container.state?.running != nil,
                    terminated: container.state?.terminated.map {
                        KubernetesPodDisplayStatus.Terminated(reason: $0.reason, exitCode: $0.exitCode ?? 0, signal: $0.signal ?? 0)
                    }
                )
            }
        }
        let deletion = item.metadata.deletionTimestamp?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        return KubernetesPodDisplayStatus.compute(KubernetesPodDisplayStatus.Input(
            phase: (item.status?.phase ?? "").trimmingCharacters(in: .whitespacesAndNewlines),
            reason: item.status?.reason,
            isDeleting: !deletion.isEmpty,
            conditions: (item.status?.conditions ?? []).compactMap { condition in
                condition.type.map { KubernetesPodDisplayStatus.Condition(type: $0, status: condition.status ?? "", reason: condition.reason) }
            },
            containerCount: item.spec?.containers?.count ?? 0,
            initContainers: (item.spec?.initContainers ?? []).map { ($0.name, $0.restartPolicy == "Always") },
            initContainerStatuses: states(item.status?.initContainerStatuses),
            containerStatuses: states(item.status?.containerStatuses)
        ))
    }

    private struct KubeMetadata: Decodable {
        let name: String
        let namespace: String?
        let uid: String?
        let ownerReferences: [KubeOwnerReference]?
    }

    private struct KubeDeploymentSpec: Decodable {
        let replicas: Int?
        let selector: KubeLabelSelector?
    }

    private struct KubeDeploymentStatus: Decodable {
        let readyReplicas: Int?
    }

    private struct KubeDaemonSetStatus: Decodable {
        let numberReady: Int?
        let desiredNumberScheduled: Int?
    }

    private struct KubeDaemonSetSpec: Decodable {
        let selector: KubeLabelSelector?
    }

    private struct KubeDeploymentItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeDeploymentSpec
        let status: KubeDeploymentStatus
    }

    private struct KubeDaemonSetItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeDaemonSetSpec?
        let status: KubeDaemonSetStatus
    }

    private struct KubeJobItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeJobSpec?
        let status: KubeJobStatus?
    }

    private struct KubeJobSpec: Decodable {
        let completions: Int?
    }

    private struct KubeJobStatus: Decodable {
        let active: Int?
        let succeeded: Int?
        let failed: Int?
    }

    private struct KubeCronJobItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeCronJobSpec?
    }

    private struct KubeCronJobSpec: Decodable {
        let schedule: String?
        let suspend: Bool?
    }

    private struct KubeReplicaSetItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeReplicaSetSpec?
        let status: KubeReplicaSetStatus?
    }

    private struct KubeReplicaSetSpec: Decodable {
        let replicas: Int?
        let selector: KubeLabelSelector?
    }

    private struct KubeReplicaSetStatus: Decodable {
        let replicas: Int?
        let readyReplicas: Int?
        let availableReplicas: Int?
    }

    private struct KubeStorageQuantity: Decodable {
        let storage: String?
    }

    private struct KubePVCResources: Decodable {
        let requests: KubeStorageQuantity?
    }

    private struct KubePVCSpec: Decodable {
        let resources: KubePVCResources?
        let volumeName: String?
        let storageClassName: String?
    }

    private struct KubePVCStatus: Decodable {
        let phase: String?
        let capacity: KubeStorageQuantity?
    }

    private struct KubePVCItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubePVCSpec?
        let status: KubePVCStatus?
    }

    private struct KubePVSpec: Decodable {
        let capacity: KubeStorageQuantity?
    }

    private struct KubePVStatus: Decodable {
        let phase: String?
    }

    private struct KubePVItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubePVSpec?
        let status: KubePVStatus?
    }

    private struct KubeStorageClassMetadata: Decodable {
        let name: String
        let annotations: [String: String]?
    }

    private struct KubeStorageClassItem: Decodable {
        let metadata: KubeStorageClassMetadata
        let provisioner: String?
    }

    private struct KubeScaleTargetRef: Decodable {
        let kind: String?
        let name: String?
    }

    private struct KubeHPASpec: Decodable {
        let minReplicas: Int?
        let maxReplicas: Int?
        let scaleTargetRef: KubeScaleTargetRef?
    }

    private struct KubeHPAStatus: Decodable {
        let currentReplicas: Int?
    }

    private struct KubeHPAItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeHPASpec?
        let status: KubeHPAStatus?
    }

    private struct KubeNetworkPolicySpec: Decodable {
        let policyTypes: [String]?
        let podSelector: KubeLabelSelector?
    }

    private struct KubeNetworkPolicyItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeNetworkPolicySpec?
    }

    private struct KubeDeploymentSelectorItem: Decodable {
        let spec: KubeDeploymentSpec
    }

    private struct KubeLabelSelector: Decodable {
        let matchLabels: [String: String]?
        let matchExpressions: [KubeLabelSelectorRequirement]?
    }

    private struct KubeLabelSelectorRequirement: Decodable {
        let key: String
        let `operator`: String
        let values: [String]?
    }

    private struct KubeServiceSpec: Decodable {
        let type: String?
        let clusterIP: String?
        let selector: [String: String]?
    }

    private struct KubeServiceItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeServiceSpec
    }

    private struct KubeEndpointAddress: Decodable {}

    private struct KubeEndpointPort: Decodable {
        let name: String?
        let port: Int?
        let `protocol`: String?
    }

    private struct KubeEndpointSubset: Decodable {
        let addresses: [KubeEndpointAddress]?
        let notReadyAddresses: [KubeEndpointAddress]?
        let ports: [KubeEndpointPort]?
    }

    private struct KubeEndpointItem: Decodable {
        let metadata: KubeMetadata
        let subsets: [KubeEndpointSubset]?
    }

    private struct KubeServiceAccountSecretReference: Decodable {
        let name: String?
    }

    private struct KubeServiceAccountItem: Decodable {
        let metadata: KubeMetadata
        let secrets: [KubeServiceAccountSecretReference]?
        let imagePullSecrets: [KubeServiceAccountSecretReference]?
        let automountServiceAccountToken: Bool?
    }

    private static func countDescription(_ count: Int, singular: String, plural: String) -> String {
        "\(count) \(count == 1 ? singular : plural)"
    }

    private static func selectorDescription(
        _ selector: KubeLabelSelector?,
        emptyDescription: String = "—"
    ) -> String {
        let labels = selector?.matchLabels ?? [:]
        let labelItems = labels
            .sorted { lhs, rhs in
                lhs.key.localizedStandardCompare(rhs.key) == .orderedAscending
            }
            .map { "\($0.key)=\($0.value)" }
        let expressionItems = (selector?.matchExpressions ?? [])
            .sorted { lhs, rhs in
                let keyOrder = lhs.key.localizedStandardCompare(rhs.key)
                if keyOrder != .orderedSame { return keyOrder == .orderedAscending }
                return lhs.operator.localizedStandardCompare(rhs.operator) == .orderedAscending
            }
            .map(selectorRequirementDescription)
        let items = labelItems + expressionItems
        guard !items.isEmpty else { return emptyDescription }
        let visibleItems = items.prefix(2)
        let hiddenCount = max(0, items.count - visibleItems.count)
        return hiddenCount > 0
            ? visibleItems.joined(separator: ", ") + " +\(hiddenCount)"
            : visibleItems.joined(separator: ", ")
    }

    private static func selectorRequirementDescription(_ requirement: KubeLabelSelectorRequirement) -> String {
        let values = (requirement.values ?? []).sorted {
            $0.localizedStandardCompare($1) == .orderedAscending
        }
        switch requirement.operator.lowercased() {
        case "in":
            return "\(requirement.key) in (\(values.joined(separator: ", ")))"
        case "notin":
            return "\(requirement.key) notin (\(values.joined(separator: ", ")))"
        case "exists":
            return "\(requirement.key) exists"
        case "doesnotexist":
            return "!\(requirement.key)"
        default:
            let suffix = values.isEmpty ? "" : " (\(values.joined(separator: ", ")))"
            return "\(requirement.key) \(requirement.operator)\(suffix)"
        }
    }

    private static func endpointPortLine(from subsets: [KubeEndpointSubset]?) -> String {
        var seen = Set<String>()
        var ports: [String] = []
        for port in subsets?.flatMap({ $0.ports ?? [] }) ?? [] {
            guard let number = port.port else { continue }
            let label = [port.name, String(number), port.protocol].compactMap { value -> String? in
                guard let value, !value.isEmpty else { return nil }
                return value
            }.joined(separator: "/")
            guard !label.isEmpty, seen.insert(label).inserted else { continue }
            ports.append(label)
        }
        return ports.prefix(4).joined(separator: ", ")
    }

    private static func ingressServiceNames(from item: KubeIngressItem) -> [String] {
        var seen = Set<String>()
        var names: [String] = []

        func append(_ name: String?) {
            guard let name, !name.isEmpty, seen.insert(name).inserted else { return }
            names.append(name)
        }

        append(item.spec.defaultBackend?.service?.name)
        for rule in item.spec.rules ?? [] {
            for path in rule.http?.paths ?? [] {
                append(path.backend.service?.name)
            }
        }

        return names
    }

    private struct KubeIngressBackendService: Decodable {
        let name: String?
    }

    private struct KubeIngressBackend: Decodable {
        let service: KubeIngressBackendService?
    }

    private struct KubeIngressPath: Decodable {
        let backend: KubeIngressBackend
    }

    private struct KubeIngressHTTPRule: Decodable {
        let paths: [KubeIngressPath]?
    }

    private struct KubeIngressRule: Decodable {
        let host: String?
        let http: KubeIngressHTTPRule?
    }

    private struct KubeIngressSpec: Decodable {
        let defaultBackend: KubeIngressBackend?
        let rules: [KubeIngressRule]?
    }

    private struct KubeLoadBalancerIngress: Decodable {
        let hostname: String?
        let ip: String?
    }

    private struct KubeLoadBalancerStatus: Decodable {
        let ingress: [KubeLoadBalancerIngress]?
    }

    private struct KubeIngressStatus: Decodable {
        let loadBalancer: KubeLoadBalancerStatus?
    }

    private struct KubeIngressItem: Decodable {
        let metadata: KubeMetadata
        let spec: KubeIngressSpec
        let status: KubeIngressStatus
    }

    private struct KubeConfigMapItem: Decodable {
        let metadata: KubeMetadata
        let data: [String: String]?
        let binaryData: [String: String]?
    }

    private struct KubeSecretItem: Decodable {
        let metadata: KubeMetadata
        let type: String?
        let data: [String: String]?
    }

    private struct KubeNodeCondition: Decodable {
        let type: String?
        let status: String?
    }

    private struct KubeNodeInfo: Decodable {
        let kubeletVersion: String?
    }

    private struct KubeNodeStatus: Decodable {
        let conditions: [KubeNodeCondition]?
        let nodeInfo: KubeNodeInfo?
    }

    private struct KubeNodeItem: Decodable {
        let metadata: KubeMetadata
        let status: KubeNodeStatus
    }

    private struct KubeEventObject: Decodable {
        let uid: String?
        let kind: String?
        let name: String?
        let namespace: String?
    }

    private struct KubeEventItem: Decodable {
        struct Series: Decodable { let lastObservedTime: String? }
        let series: Series?
        let eventTime: String?
        let metadata: KubeMetadata?
        let type: String?
        let reason: String?
        let message: String?
        let lastTimestamp: String?
        let firstTimestamp: String?
        let involvedObject: KubeEventObject
    }

    private struct KubePolicyRule: Decodable {}

    private struct KubeRoleRef: Decodable {
        let kind: String?
        let name: String?
    }

    private struct KubeSubject: Decodable {
        let kind: String?
        let name: String?
    }

    private struct KubeRoleItem: Decodable {
        let metadata: KubeMetadata
        let rules: [KubePolicyRule]?
    }

    private struct KubeClusterRoleItem: Decodable {
        let metadata: KubeMetadata
        let rules: [KubePolicyRule]?
    }

    private struct KubeRoleBindingItem: Decodable {
        let metadata: KubeMetadata
        let subjects: [KubeSubject]?
        let roleRef: KubeRoleRef
    }

    private struct KubeClusterRoleBindingItem: Decodable {
        let metadata: KubeMetadata
        let subjects: [KubeSubject]?
        let roleRef: KubeRoleRef
    }
}
