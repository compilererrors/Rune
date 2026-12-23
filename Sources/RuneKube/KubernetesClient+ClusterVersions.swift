import Foundation
import RuneCore

/// Transient input to the health checks. Never cache node provider IDs or labels.
package struct ClusterNodeVersion: Sendable {
    package let name: String
    package let version: String?
    package let pool: String?
    package let image: String?
    package let subscription: UUID?

    package init(name: String, version: String?, pool: String? = nil, image: String? = nil, subscription: UUID? = nil) {
        self.name = name
        self.version = version
        self.pool = pool
        self.image = image
        self.subscription = subscription
    }

    static func parse(_ raw: String) throws -> [Self] {
        struct Node: Decodable {
            struct Metadata: Decodable {
                let name: String
                let labels: [String: String]?
            }
            struct Spec: Decodable { let providerID: String? }
            struct Status: Decodable {
                struct Info: Decodable { let kubeletVersion: String? }
                let nodeInfo: Info?
            }
            let metadata: Metadata
            let spec: Spec?
            let status: Status?
        }
        struct List: Decodable { let items: [Node] }

        return try JSONDecoder().decode(List.self, from: Data(raw.utf8)).items.map { node in
            let parts = node.spec?.providerID?.split(separator: "/", maxSplits: 3) ?? []
            let subscription = parts.count == 4 && parts[0].lowercased() == "azure:"
                && parts[1].lowercased() == "subscriptions" ? UUID(uuidString: String(parts[2])) : nil
            let labels = node.metadata.labels
            return Self(
                name: node.metadata.name,
                version: node.status?.nodeInfo?.kubeletVersion,
                pool: labels?["kubernetes.azure.com/agentpool"] ?? labels?["agentpool"],
                image: labels?["kubernetes.azure.com/node-image-version"],
                subscription: subscription
            )
        }
    }
}

extension KubernetesClient {
    package func nodeVersions(from sources: [KubeConfigSource], context: KubeContext) async throws -> [ClusterNodeVersion] {
        let raw = try await restClient.collection(
            environment: kubeconfigEnvironment(from: sources), contextName: context.name,
            resource: "nodes", namespace: nil, timeout: 15
        )
        return try ClusterNodeVersion.parse(raw)
    }

    package func serverVersion(from sources: [KubeConfigSource], context: KubeContext) async throws -> String {
        struct Version: Decodable { let gitVersion: String }
        let raw = try await restClient.rawGET(
            environment: kubeconfigEnvironment(from: sources), contextName: context.name,
            apiPath: "/version", timeout: 8
        )
        return try JSONDecoder().decode(Version.self, from: Data(raw.utf8)).gitVersion
    }
}
