import Foundation
import RuneCore
import RuneKube
import RuneSecurity

struct ClusterHealthChecks {
    let language: RuneLanguage

    static func run(
        client: KubernetesClient, sources: [KubeConfigSource], context: KubeContext,
        native: any KubernetesNativeAuthConfiguring, language: RuneLanguage
    ) async -> [RuneHealthCheck] {
        let projector = Self(language: language)
        async let server = try? client.serverVersion(from: sources, context: context)
        let nodes = try? await client.nodeVersions(from: sources, context: context)
        guard !Task.isCancelled else { return [] }
        var checks: [RuneHealthCheck] = []
        var azure: AKSClusterHealth?
        if !KubeConfigDiscoverer.isIsolatedKubeconfigActive(),
           let descriptor = try? KubeConfigNativeAuthAnalyzer().analyze(sources: sources).contexts.first(where: {
               $0.contextName == context.name
           }) {
            let reader = AKSClusterHealthReader(
                native: native as? any AKSNativeHealthProviding,
                cli: RuneExternalCommandPolicy.allowsExternalCommands ? ProcessCloudKubeConfigCommandRunner() : nil
            )
            do {
                azure = try await reader.read(context: descriptor, subscriptions: Set(nodes?.compactMap(\.subscription) ?? []))
                if let azure { checks += projector.azureChecks(azure) }
            } catch {
                checks.append(RuneHealthCheck(
                    id: "health-aks-unavailable", title: "AKS · " + language.text(.healthOperation),
                    status: .warning, message: language.text(.healthAzureUnavailable)
                ))
            }
        }
        checks.append(projector.versionCheck(server: await server, nodes: nodes, azure: azure))
        if let imageCheck = projector.imageMismatch(nodes: nodes ?? [], azure: azure) { checks.append(imageCheck) }
        return checks
    }

    private func stateStatus(_ state: String?) -> RuneHealthCheckStatus {
        switch state?.lowercased() {
        case "succeeded": .passed
        case "failed", "canceled", "cancelled": .failed
        default: .warning
        }
    }

    func azureChecks(_ azure: AKSClusterHealth) -> [RuneHealthCheck] {
        let missing = language.text(.freshnessNoData)
        let operation = stateStatus(azure.state)
        var message = [azure.state ?? missing, azure.latestOperation, azure.latestFailure?.code, azure.failure?.code]
            .compactMap { $0 }
        if azure.latestFailure?.mentionsTags == true || azure.failure?.mentionsTags == true {
            message.append(language.text(.healthTagHint))
        }
        if operation == .failed {
            message.append("Azure → Activity log")
            if let time = azure.operationTime { message.append(time) }
        }
        var seen = Set<String>()
        var checks = [
            RuneHealthCheck(
                id: "health-aks-operation", title: "AKS · " + language.text(.healthOperation),
                status: operation, message: message.filter { seen.insert($0).inserted }.joined(separator: " · ")
            ),
            RuneHealthCheck(
                id: "health-aks-power", title: "AKS · " + language.text(.healthPower),
                status: azure.power?.lowercased() == "running" ? .passed : .warning, message: azure.power ?? missing
            )
        ]
        let pools = azure.pools
        let states = pools.map { stateStatus($0.state) }
        let status: RuneHealthCheckStatus = states.contains(.failed) ? .failed
            : pools.isEmpty || states.contains(.warning) ? .warning : .passed
        let summaries = Dictionary(grouping: pools, by: { $0.state ?? missing })
            .map { "\($0.key) × \($0.value.count)" }.sorted()
        var summary = pools.isEmpty ? [missing] : summaries
        if pools.contains(where: { $0.failure?.mentionsTags == true }) { summary.append(language.text(.healthTagHint)) }
        let details = pools.sorted {
            stateStatus($0.state) == .failed && stateStatus($1.state) != .failed
        }.map {
            [$0.name, $0.state ?? missing, $0.current, $0.failure?.code].compactMap { $0 }.joined(separator: " · ")
        }
        checks.append(RuneHealthCheck(
            id: "health-aks-pools", title: "AKS · " + language.text(.healthPools),
            status: status, message: summary.joined(separator: " · "), detail: details.joined(separator: "\n")
        ))
        return checks
    }

    func versionCheck(server: String?, nodes: [ClusterNodeVersion]?, azure: AKSClusterHealth?) -> RuneHealthCheck {
        // A provider can report a minor-only target, e.g. 1.32. A missing patch
        // does not imply .0. Distribution suffixes need not match across roles.
        let control = Version(server)
        let active = Version(azure?.current)
        var versions = [control, active, Version(azure?.target)].compactMap { $0 }
        var summary = [language.text(.healthControlPlane) + " " + ((control ?? active)?.text ?? "–")]
        var details: [String] = []
        if let active, active.text != control?.text, control != nil { summary.append("AKS " + active.text) }
        if let target = Version(azure?.target), target.differs(from: active ?? control) {
            summary.append("→ " + target.text)
        }
        var incomplete = control == nil && active == nil
        var poolsByVersion: [String: [String]] = [:]
        for pool in azure?.pools ?? [] {
            let current = Version(pool.current)
            let target = Version(pool.target)
            versions += [current, target].compactMap { $0 }
            if current == nil { incomplete = true }
            var value = current?.text ?? "–"
            if let target, target.differs(from: current) { value += " → " + target.text }
            poolsByVersion[value, default: []].append(pool.name)
        }
        if !poolsByVersion.isEmpty {
            summary.append(language.text(.healthPools) + " " + poolsByVersion.keys.sorted().joined(separator: ", "))
            for key in poolsByVersion.keys.sorted() {
                details.append(key + " · " + (poolsByVersion[key] ?? []).sorted().joined(separator: ", "))
            }
        }
        var nodeGroups: [String: [String]] = [:]
        for node in nodes ?? [] {
            let version = Version(node.version)
            if let version { versions.append(version) } else { incomplete = true }
            let name = (node.pool.map { $0 + "/" } ?? "") + node.name
            nodeGroups[version?.text ?? "–", default: []].append(name)
        }
        if nodeGroups.isEmpty {
            incomplete = true
            summary.append(language.text(.nodes) + " · " + language.text(.freshnessNoData))
        } else {
            let counts = nodeGroups.keys.sorted().map { "\($0) × \(nodeGroups[$0]?.count ?? 0)" }
            summary.append("kubelet " + counts.joined(separator: ", "))
            for key in nodeGroups.keys.sorted() {
                let names = nodeGroups[key, default: []].sorted()
                details.append(key + " · " + names.prefix(5).joined(separator: ", ") + (names.count > 5 ? " …" : ""))
            }
        }
        let mismatch = Set(versions.map(\.minor)).count > 1 || Set(versions.compactMap(\.patch)).count > 1
        if mismatch { summary.insert(language.text(.healthVersionMismatch), at: 0) }
        return RuneHealthCheck(
            id: "health-versions", title: "Kubernetes · " + language.text(.columnVersion),
            status: mismatch || incomplete ? .warning : .passed,
            message: summary.joined(separator: " · "),
            detail: mismatch ? details.joined(separator: "\n") : nil
        )
    }

    /// Different pools can intentionally use different operating systems.
    func imageMismatch(nodes: [ClusterNodeVersion], azure: AKSClusterHealth?) -> RuneHealthCheck? {
        var images: [String: Set<String>] = [:]
        for node in nodes {
            if let pool = node.pool, let image = node.image, !image.isEmpty {
                images[pool, default: []].insert(image)
            }
        }
        for pool in azure?.pools ?? [] {
            if let image = pool.image { images[pool.name, default: []].insert(image) }
        }
        let differences = images.filter { $0.value.count > 1 }
        guard !differences.isEmpty else { return nil }
        let detail = differences.map { pool, versions in
            pool + " · " + versions.sorted().joined(separator: ", ")
        }.sorted().joined(separator: "\n")
        return RuneHealthCheck(
            id: "health-node-images", title: "AKS · " + language.text(.healthNodeImages),
            status: .warning, message: language.text(.healthVersionMismatch), detail: detail
        )
    }

    private struct Version {
        let minor: String
        let patch: Int?
        var text: String { minor + (patch.map { ".\($0)" } ?? "") }

        init?(_ raw: String?) {
            guard let raw, raw.utf8.count <= 100 else { return nil }
            let release = raw.trimmingCharacters(in: .whitespacesAndNewlines).prefix { $0 != "+" && $0 != "-" }
            let digits = release.dropFirst(release.first == "v" ? 1 : 0)
            let parts = digits.split(separator: ".", omittingEmptySubsequences: false)
            guard (2...3).contains(parts.count), parts.allSatisfy({ Int($0) != nil }) else { return nil }
            minor = parts.prefix(2).joined(separator: ".")
            patch = parts.count == 3 ? Int(parts[2]) : nil
        }

        func differs(from other: Self?) -> Bool {
            guard let other else { return true }
            return minor != other.minor || (patch != nil && other.patch != nil && patch != other.patch)
        }
    }
}
