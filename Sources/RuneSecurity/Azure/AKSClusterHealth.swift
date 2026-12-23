import Foundation
import RuneCore

/// Only the status fields needed for display survive decoding. In particular,
/// Azure policy errors may contain resource IDs, tag values and identities.
package struct AKSClusterHealth: Sendable {
    package struct Failure: Sendable {
        package let code: String?
        package let mentionsTags: Bool

        init(_ error: [String: Any]) {
            let code = error["code"] as? String
            self.code = code.flatMap {
                $0.range(of: #"^[A-Za-z][A-Za-z0-9._-]{0,79}$"#, options: .regularExpression) == nil ? nil : $0
            }
            let message = (error["message"] as? String) ?? ""
            // PolicyViolation can name the field only in the policy evaluation.
            let policyFields = (error["additionalInfo"] as? [[String: Any]] ?? []).flatMap { item -> [String] in
                guard let info = item["info"] as? [String: Any],
                      let evaluation = info["evaluationDetails"] as? [String: Any],
                      let expressions = evaluation["evaluatedExpressions"] as? [[String: Any]] else { return [] }
                return expressions.compactMap { $0["expression"] as? String }
            }
            let evidence = ([code ?? "", message] + policyFields).joined(separator: " ")
            mentionsTags = evidence.range(
                of: #"(?i)\btags?\b|(?:missing|required|invalid|disallowed)tags?|tag(?:name|value|policy)"#,
                options: .regularExpression
            ) != nil
        }

        static func parse(_ raw: Any?, depth: Int = 0) -> Self? {
            guard depth < 8, let error = raw as? [String: Any] else { return nil }
            let parent = Self(error)
            let children = (error["details"] as? [[String: Any]] ?? []).compactMap { parse($0, depth: depth + 1) }
            return children.first(where: \.mentionsTags) ?? (parent.mentionsTags ? parent : children.first ?? parent)
        }
    }

    package struct Pool: Sendable {
        package let name: String
        package let state: String?
        package let current: String?
        package let target: String?
        package let image: String?
        package let failure: Failure?
    }

    package let power: String?
    package let state: String?
    package let current: String?
    package let target: String?
    package let pools: [Pool]
    package let failure: Failure?
    package private(set) var latestFailure: Failure?
    package private(set) var latestOperation: String?
    package private(set) var operationTime: String?

    private static func field(_ value: Any?) -> String? {
        guard let value = value as? String, value.utf8.count <= 80,
              value.range(of: #"^[a-zA-Z0-9][a-zA-Z0-9._+-]*$"#, options: .regularExpression) != nil else { return nil }
        return value
    }

    private static func failure(_ resource: [String: Any]) -> Failure? {
        let status = resource["status"] as? [String: Any]
        return Failure.parse(status?["provisioningError"])
    }

    package init(data: Data, expectedHost: String) throws {
        guard let resource = try JSONSerialization.jsonObject(with: data) as? [String: Any] else {
            throw AKSHealthError.unavailable
        }
        // ARM wraps properties, while Azure CLI flattens them.
        let properties = resource["properties"] as? [String: Any] ?? resource
        let hosts = ["fqdn", "privateFQDN", "privateFqdn"].compactMap { properties[$0] as? String }
        guard !expectedHost.isEmpty, hosts.contains(where: { $0.lowercased() == expectedHost.lowercased() }) else {
            throw AKSHealthError.unmatched
        }
        power = Self.field((properties["powerState"] as? [String: Any])?["code"])
        state = Self.field(properties["provisioningState"])
        current = Self.field(properties["currentKubernetesVersion"])
        target = Self.field(properties["kubernetesVersion"])
        failure = Self.failure(properties)
        pools = (properties["agentPoolProfiles"] as? [[String: Any]] ?? []).map { pool in
            Pool(
                name: Self.field(pool["name"]) ?? "–",
                state: Self.field(pool["provisioningState"]),
                current: Self.field(pool["currentOrchestratorVersion"]),
                target: Self.field(pool["orchestratorVersion"]),
                image: Self.field(pool["nodeImageVersion"]),
                failure: Self.failure(pool)
            )
        }
    }

    mutating func addLatestOperation(_ data: Data) {
        guard let operation = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              (operation["status"] as? String)?.lowercased() == "failed" else { return }
        latestOperation = Self.field(operation["operationName"]) ?? Self.field(operation["operationType"])
        if let timestamp = (operation["endTime"] ?? operation["startTime"]) as? String,
           let date = (try? Date(timestamp, strategy: .iso8601.time(includingFractionalSeconds: true)))
                ?? (try? Date(timestamp, strategy: .iso8601)) {
            operationTime = date.ISO8601Format()
        }
        latestFailure = Failure.parse(operation["error"])
    }
}

package enum AKSHealthError: Error {
    case unavailable
    case unmatched
}

struct AKSHealthTarget {
    let group: String
    let name: String
    let subscription: UUID?

    init(context: KubernetesNativeAuthContextDescriptor, subscription: UUID?, configuration: [String: String] = [:]) throws {
        if let group = configuration["resourceGroup"], let name = configuration["clusterName"],
           let id = configuration["subscriptionID"].flatMap(UUID.init(uuidString:)) {
            self.group = try AKSNativeClusterValidation.resourceGroup(group)
            self.name = try AKSNativeClusterValidation.clusterName(name)
            self.subscription = id
        } else {
            // Standard AKS kubeconfigs use clusterUser_<group>_<cluster>.
            // Match the exact suffix, since either part may contain underscores.
            let name = try AKSNativeClusterValidation.clusterName(context.clusterName)
            let user = context.userName ?? ""
            guard let prefix = ["clusterUser_", "clusterAdmin_"].first(where: { user.hasPrefix($0) }),
                  user.hasSuffix("_" + name) else { throw AKSHealthError.unmatched }
            let group = String(user.dropFirst(prefix.count).dropLast(name.count + 1))
            self.group = try AKSNativeClusterValidation.resourceGroup(group)
            self.name = name
            self.subscription = subscription
        }
    }

    func url(latest: Bool) throws -> URL {
        guard let subscription else { throw AKSHealthError.unmatched }
        var components = URLComponents()
        components.scheme = "https"
        components.host = AKSNativeClusterImporter.resourceManagerHost
        components.path = "/subscriptions/\(subscription.uuidString.lowercased())/resourceGroups/\(group)/providers/Microsoft.ContainerService/managedClusters/\(name)"
            + (latest ? "/operations/latest" : "")
        components.queryItems = [URLQueryItem(
            name: "api-version", value: latest ? "2026-07-02-preview" : AKSNativeClusterImporter.apiVersion
        )]
        guard let url = components.url else { throw AKSHealthError.unmatched }
        return url
    }
}

package protocol AKSNativeHealthProviding: Sendable {
    func bindImportedAKS(to request: KubernetesNativeCredentialRequest, clientSecret: String, cluster: AKSNativeClusterImportRequest) async throws
    func aksHealth(context: KubernetesNativeAuthContextDescriptor, subscription: UUID?, host: String) async throws -> AKSClusterHealth?
}

package struct AKSClusterHealthReader: Sendable {
    let native: (any AKSNativeHealthProviding)?
    let cli: (any CloudKubeConfigCommandRunning)?

    package init(native: (any AKSNativeHealthProviding)?, cli: (any CloudKubeConfigCommandRunning)?) {
        self.native = native
        self.cli = cli
    }

    package func read(context: KubernetesNativeAuthContextDescriptor, subscriptions: Set<UUID>) async throws -> AKSClusterHealth? {
        guard let url = URL(string: context.cluster.server), url.scheme == "https",
              let host = url.host?.lowercased(),
              host.hasSuffix(".azmk8s.io") || context.provider == .azureKubelogin else { return nil }
        guard subscriptions.count <= 1 else { throw AKSHealthError.unmatched }
        try Task.checkCancellation()
        if context.provider == .azureKubelogin,
           let health = try await native?.aksHealth(context: context, subscription: subscriptions.first, host: host) {
            return health
        }
        guard let cli, host.hasSuffix(".azmk8s.io") else { throw AKSHealthError.unavailable }
        let target = try AKSHealthTarget(context: context, subscription: subscriptions.first)
        guard !target.group.hasPrefix("-") else { throw AKSHealthError.unmatched }

        return try await Self.fetch(host: host) { latest in
            var arguments: [String]
            if let subscription = target.subscription {
                arguments = ["rest", "--method", "get", "--url", try target.url(latest: latest).absoluteString,
                             "--subscription", subscription.uuidString]
                arguments += ["--query", latest ? Self.operationQuery : "properties." + Self.query]
            } else {
                guard !latest else { throw AKSHealthError.unavailable }
                arguments = ["aks", "show", "--resource-group", target.group, "--name", target.name, "--query", Self.query]
            }
            let result = try await cli.run(CloudKubeConfigCommandPreview(
                executable: "az", arguments: arguments + ["--only-show-errors", "--output", "json"],
                displayCommand: "az (AKS health)", environment: ["AZURE_EXTENSION_USE_DYNAMIC_INSTALL": "no"]
            ), timeout: 12)
            guard !result.timedOut, result.exitCode == 0 else { throw AKSHealthError.unavailable }
            return Data(result.stdout.utf8)
        }
    }

    private static let operationQuery = "{status:status,error:error,operationName:operationName,operationType:operationType,"
        + "startTime:startTime,endTime:endTime}"
    private static let query = "{fqdn:fqdn,privateFQDN:privateFQDN,privateFqdn:privateFqdn,powerState:powerState,"
        + "provisioningState:provisioningState,status:status,kubernetesVersion:kubernetesVersion,"
        + "currentKubernetesVersion:currentKubernetesVersion,agentPoolProfiles:agentPoolProfiles[].{"
        + "name:name,provisioningState:provisioningState,status:status,nodeImageVersion:nodeImageVersion,"
        + "orchestratorVersion:orchestratorVersion,currentOrchestratorVersion:currentOrchestratorVersion}}"

    static func fetch(host: String, get: (_ latest: Bool) async throws -> Data) async throws -> AKSClusterHealth {
        var health = try await AKSClusterHealth(data: get(false), expectedHost: host)
        try Task.checkCancellation()
        // The operation endpoint has separate permissions. Its failure must
        // never hide a failed cluster or a more specific pool error.
        if health.state?.lowercased() == "failed", let latest = try? await get(true) {
            health.addLatestOperation(latest)
        }
        try Task.checkCancellation()
        return health
    }
}
