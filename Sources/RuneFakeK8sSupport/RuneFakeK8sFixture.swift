import Foundation

public struct RuneFakeK8sFixture: Sendable {
    public let contexts: [RuneFakeK8sCluster]
    public let listKindsOmittingRemainingItemCount: Set<String>
    public let transientFailureTargets: Set<String>
    public let delayedResponseTargets: [String: UInt64]
    public let selfSubjectAccessReviewDenials: Set<RuneFakeK8sRBACRule>
    public var keepAliveConnections: Bool = false
    /// Retain JSON ConfigMap updates and check versions across consecutive saves.
    public var versionedConfigMaps = false
    public var firstConfigMapUpdateAnnotations: [String: String] = [:]
    /// Resource versions a watch may not start from: answered with 410 Gone.
    public var expiredWatchResourceVersions: Set<String> = []
    public var watchSendsResourceChanges = true
    /// A path the cluster is served under, as behind a proxy that reaches
    /// several clusters ("/k8s/clusters/c-sample"). Requests outside it are
    /// answered with 404; the kubeconfig's server URL ends with it.
    public var serverPathPrefix = ""
    public var serverVersion = "v1.30.0-fake"
    /// Pod name to the log reads of it that are refused with 403, counted
    /// from 1: a log that can be read, then cannot, then can again.
    public var podLogReadsThatFail: [String: Set<Int>] = [:]
    /// Pod name to a number of extra lines in each of its containers' logs,
    /// for a large log.
    public var podLogExtraLineCount: [String: Int] = [:]
    /// When set, a log read that is not followed sends its first 64 KiB at
    /// once and the rest this much later, as a slow kubelet does.
    public var podLogSlowTailNanoseconds: UInt64 = 0
    /// Pod name to its containers that are not running: a followed read of
    /// one sends its lines and ends, as the kubelet ends it.
    public var podLogEndedContainers: [String: Set<String>] = [:]
    /// Pod name to how long a read of its log waits before the answer
    /// starts, as a kubelet on a slow node does. Followed reads too.
    public var podLogFirstByteDelayNanoseconds: [String: UInt64] = [:]

    public init(
        contexts: [RuneFakeK8sCluster] = RuneFakeK8sFixture.defaultContexts,
        listKindsOmittingRemainingItemCount: Set<String> = [],
        transientFailureTargets: Set<String> = [],
        delayedResponseTargets: [String: UInt64] = [:],
        selfSubjectAccessReviewDenials: Set<RuneFakeK8sRBACRule> = []
    ) {
        self.contexts = contexts
        self.listKindsOmittingRemainingItemCount = listKindsOmittingRemainingItemCount
        self.transientFailureTargets = transientFailureTargets
        self.delayedResponseTargets = delayedResponseTargets
        self.selfSubjectAccessReviewDenials = selfSubjectAccessReviewDenials
    }

    public static let defaultContextName = "fake-orbit-mesh"

    public static let defaultContexts: [RuneFakeK8sCluster] = [
        RuneFakeK8sCluster(
            contextName: "fake-orbit-mesh",
            defaultNamespace: "alpha-zone",
            namespaces: [
                RuneFakeK8sNamespace(
                    name: "alpha-zone",
                    pods: [
                        RuneFakeK8sPod(
                            name: "orbit-lens-6f58d7d89b-hx9q2",
                            deploymentName: "orbit-lens",
                            phase: "Running",
                            restarts: 1,
                            cpu: "42m",
                            memory: "96Mi",
                            podIP: "10.42.0.10",
                            nodeName: "orbit-node-a",
                            labels: ["app": "orbit-lens", "tier": "alpha-zone"],
                            containers: ["lens"],
                            limits: ["memory": "128Mi"]
                        ),
                        RuneFakeK8sPod(
                            name: "ember-gate-75c9f746b8-kq2wm",
                            deploymentName: "ember-gate",
                            phase: "Running",
                            restarts: 0,
                            cpu: "31m",
                            memory: "88Mi",
                            podIP: "10.42.0.11",
                            nodeName: "orbit-node-b",
                            labels: ["app": "ember-gate", "tier": "alpha-zone"],
                            containers: ["gate", "metrics"]
                        )
                    ],
                    deployments: [
                        RuneFakeK8sDeployment(name: "ember-gate", readyReplicas: 1, replicas: 2, selector: ["app": "ember-gate"]),
                        RuneFakeK8sDeployment(name: "orbit-lens", readyReplicas: 2, replicas: 2, selector: ["app": "orbit-lens"])
                    ],
                    services: [
                        RuneFakeK8sService(name: "ember-gate", selector: ["app": "ember-gate"], clusterIP: "10.96.0.21"),
                        RuneFakeK8sService(name: "orbit-lens", selector: ["app": "orbit-lens"], clusterIP: "10.96.0.20")
                    ],
                    statefulSets: [
                        RuneFakeK8sStatefulSet(name: "ledger-store", readyReplicas: 1, replicas: 2, selector: ["app": "ledger-store"])
                    ]
                ),
                RuneFakeK8sNamespace(
                    name: "bravo-zone",
                    pods: [
                        RuneFakeK8sPod(
                            name: "bravo-spoke-59fd6dfb4b-s9n2p",
                            deploymentName: "bravo-spoke",
                            phase: "Pending",
                            restarts: 0,
                            cpu: "0m",
                            memory: "0Mi",
                            podIP: nil,
                            nodeName: "orbit-node-c",
                            labels: ["app": "bravo-spoke", "tier": "bravo-zone"],
                            containers: ["spoke"]
                        )
                    ],
                    deployments: [
                        RuneFakeK8sDeployment(name: "bravo-spoke", readyReplicas: 0, replicas: 1, selector: ["app": "bravo-spoke"])
                    ],
                    services: [
                        RuneFakeK8sService(name: "bravo-spoke", selector: ["app": "bravo-spoke"], clusterIP: "10.96.1.20")
                    ],
                    statefulSets: []
                )
            ],
            nodes: [
                RuneFakeK8sNode(name: "orbit-node-a", internalIP: "10.10.0.11", cpu: "410m", memory: "1820Mi"),
                RuneFakeK8sNode(name: "orbit-node-b", internalIP: "10.10.0.12", cpu: "360m", memory: "1710Mi"),
                RuneFakeK8sNode(name: "orbit-node-c", internalIP: "10.10.0.13", cpu: "390m", memory: "1640Mi")
            ]
        )
    ]

    public func cluster(named contextName: String?) -> RuneFakeK8sCluster? {
        let name = contextName?.isEmpty == false ? contextName! : Self.defaultContextName
        return contexts.first { $0.contextName == name } ?? contexts.first
    }
}

public struct RuneFakeK8sRBACRule: Hashable, Sendable {
    public let namespace: String?
    public let verb: String
    public let resource: String
    public let apiGroup: String?
    public let subresource: String?

    public init(
        namespace: String?,
        verb: String,
        resource: String,
        apiGroup: String? = nil,
        subresource: String? = nil
    ) {
        self.namespace = namespace
        self.verb = verb
        self.resource = resource
        self.apiGroup = apiGroup
        self.subresource = subresource
    }
}

public struct RuneFakeK8sCluster: Sendable {
    public let contextName: String
    public let defaultNamespace: String
    public let namespaces: [RuneFakeK8sNamespace]
    public let nodes: [RuneFakeK8sNode]
    public let operatorResources: [RuneFakeK8sOperatorResource]

    public init(
        contextName: String,
        defaultNamespace: String,
        namespaces: [RuneFakeK8sNamespace],
        nodes: [RuneFakeK8sNode],
        operatorResources: [RuneFakeK8sOperatorResource] = []
    ) {
        self.contextName = contextName
        self.defaultNamespace = defaultNamespace
        self.namespaces = namespaces
        self.nodes = nodes
        self.operatorResources = operatorResources
    }
}

public struct RuneFakeK8sNamespace: Sendable {
    public let name: String
    public let pods: [RuneFakeK8sPod]
    public let deployments: [RuneFakeK8sDeployment]
    public let services: [RuneFakeK8sService]
    public let statefulSets: [RuneFakeK8sStatefulSet]
    public let failingLogPodNames: Set<String>

    public init(
        name: String,
        pods: [RuneFakeK8sPod],
        deployments: [RuneFakeK8sDeployment],
        services: [RuneFakeK8sService],
        statefulSets: [RuneFakeK8sStatefulSet] = [],
        failingLogPodNames: Set<String> = []
    ) {
        self.name = name
        self.pods = pods
        self.deployments = deployments
        self.services = services
        self.statefulSets = statefulSets
        self.failingLogPodNames = failingLogPodNames
    }
}

public struct RuneFakeK8sPod: Sendable {
    public let name: String
    public let deploymentName: String
    public let phase: String
    public let restarts: Int
    public let cpu: String
    public let memory: String
    public let podIP: String?
    public let nodeName: String
    public let labels: [String: String]
    public let containers: [String]
    public var nativeSidecars: [String] = []
    public var blockingInitContainer: String? = nil
    public var containerWaitingReason: String? = nil
    public var isTerminating: Bool = false
    /// `resources.limits` of every container.
    public var limits: [String: String] = [:]
}

public struct RuneFakeK8sDeployment: Sendable {
    public let name: String
    public let readyReplicas: Int
    public let replicas: Int
    public let selector: [String: String]
    /// Sent as `spec.selector.matchExpressions` beside `selector`.
    public var matchExpressions: [RuneFakeK8sSelectorRequirement] = []
}

public struct RuneFakeK8sSelectorRequirement: Sendable {
    public let key: String
    public let `operator`: String
    public let values: [String]

    public init(key: String, operator: String, values: [String] = []) {
        self.key = key
        self.operator = `operator`
        self.values = values
    }
}

public struct RuneFakeK8sStatefulSet: Sendable {
    public let name: String
    public let readyReplicas: Int
    public let replicas: Int
    public let selector: [String: String]
}

public struct RuneFakeK8sService: Sendable {
    public let name: String
    public let selector: [String: String]
    public let clusterIP: String
}

public struct RuneFakeK8sNode: Sendable {
    public let name: String
    public let internalIP: String
    public let cpu: String
    public let memory: String
}

public struct RuneFakeK8sOperatorResource: Sendable {
    public let apiGroup: String
    public let apiVersion: String
    public let plural: String
    public let kind: String
    public let name: String
    public let namespace: String?
    public let conditionType: String
    public let conditionStatus: String
    public let reason: String
    public let message: String
    public let printerColumns: [String: String]
    public let printerColumnDefinitions: [String: String]

    public init(
        apiGroup: String,
        apiVersion: String,
        plural: String,
        kind: String,
        name: String,
        namespace: String?,
        conditionType: String,
        conditionStatus: String,
        reason: String,
        message: String,
        printerColumns: [String: String] = [:],
        printerColumnDefinitions: [String: String] = [:]
    ) {
        self.apiGroup = apiGroup
        self.apiVersion = apiVersion
        self.plural = plural
        self.kind = kind
        self.name = name
        self.namespace = namespace
        self.conditionType = conditionType
        self.conditionStatus = conditionStatus
        self.reason = reason
        self.message = message
        self.printerColumns = printerColumns
        self.printerColumnDefinitions = printerColumnDefinitions
    }
}
