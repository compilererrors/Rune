import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func loadDemoCluster() {
        guard UserDefaults.standard.runeEnableDemoCluster else {
            state.setError(RuneError.invalidInput(message: RuneLanguage.current.text(.demoClusterDisabledInSettings)))
            return
        }

        if let previousContextName = state.selectedContext?.name,
           previousContextName != demoContextName {
            stopAndClearTerminalSessions(contextName: previousContextName)
        }

        clusterLoadGeneration = UUID()
        bootstrapTask?.cancel()
        bootstrapTask = nil
        // The kubeconfig watch keeps running: it idles while the demo is
        // selected and must still be there when a real context is chosen again.
        scheduledRefreshTask?.cancel()
        pendingCurrentViewRefreshID = nil
        cancelPendingLogReload()
        resourceDetailsTask?.cancel()
        overviewPrefetchTask?.cancel()
        overviewPrefetchTask = nil
        invalidateContextOverviewPrefetch()
        invalidateContextListRequest()
        invalidateSnapshotRequest()
        invalidateHelmReleaseListRequest()
        invalidateOperatorResourceListRequest()
        invalidateReplicaSetListRequest()
        clearLoadingOperations()
        latestResourceDetailsRequestID = UUID()
        isLaunchExperienceVisible = false
        state.isLoadingLogs = false
        state.finishResourceDetailLoad()
        state.clearError()
        state.clearManualNamespaceMode()
        state.clearResourceDetails()
        clearResourceBulkSelections()

        let context = demoContext
        state.setNamespaces([])
        state.selectedNamespace = ""
        state.setContexts(contextsIncludingEnabledDemo(state.contexts))
        state.selectedContext = context
        state.selectedNamespace = "demo"
        state.selectedSection = .overview
        applyDemoClusterSnapshot()
        applyDemoResourceDetailsForCurrentSelection()
        state.setSnapshotFreshness(
            RuneSnapshotFreshness(
                status: .live,
                updatedAt: Date(),
                message: RuneLanguage.current.text(.demoClusterLoaded)
            )
        )
    }

    public func resetDemoCluster() {
        loadDemoCluster()
    }

    func applyDemoClusterSnapshot() {
        let pods = [
            PodSummary(
                name: "api-6f78d9d7c9-2xkq8",
                namespace: "demo",
                status: "Running",
                totalRestarts: 0,
                ageDescription: "18m",
                cpuUsage: "42m",
                memoryUsage: "96Mi",
                podIP: "10.42.0.21",
                hostIP: "192.0.2.10",
                nodeName: "demo-node-a",
                qosClass: "Burstable",
                containersReady: "1/1",
                containerNamesLine: "api",
                containerResources: [ContainerResourceUse(
                    name: "api",
                    cpu: .init(request: 100, limit: 250, used: 42),
                    memory: .init(request: 64 << 20, limit: 128 << 20, used: 96 << 20)
                )]
            ),
            PodSummary(
                name: "worker-7c9d8f6b5c-mk42q",
                namespace: "demo",
                status: "Running",
                totalRestarts: 1,
                containerRestarts: [ContainerRestart(container: "worker", count: 1, reason: "Error", exitCode: 1)],
                ageDescription: "17m",
                cpuUsage: "21m",
                memoryUsage: "74Mi",
                podIP: "10.42.0.22",
                hostIP: "192.0.2.11",
                nodeName: "demo-node-b",
                qosClass: "Burstable",
                containersReady: "1/1",
                containerNamesLine: "worker",
                containerResources: [ContainerResourceUse(
                    name: "worker",
                    cpu: .init(request: 50, limit: 200, used: 21),
                    memory: .init(request: 64 << 20, limit: 256 << 20, used: 74 << 20)
                )]
            ),
            PodSummary(
                name: "checkout-5d79f6c8b9-vx4lp",
                namespace: "demo",
                status: "CrashLoopBackOff",
                totalRestarts: 7,
                containerRestarts: [ContainerRestart(container: "checkout", count: 7, reason: "OOMKilled", exitCode: 137)],
                ageDescription: "6m",
                cpuUsage: "8m",
                memoryUsage: "52Mi",
                podIP: "10.42.0.23",
                hostIP: "192.0.2.11",
                nodeName: "demo-node-b",
                qosClass: "Burstable",
                containersReady: "0/1",
                containerNamesLine: "checkout",
                containerResources: [ContainerResourceUse(
                    name: "checkout",
                    cpu: .init(request: 50, limit: 200, used: 8),
                    memory: .init(request: 32 << 20, limit: 56 << 20, used: 52 << 20)
                )]
            )
        ]
        let deployments = [
            DeploymentSummary(name: "api", namespace: "demo", readyReplicas: 1, desiredReplicas: 1, selector: ["app": "api"]),
            DeploymentSummary(name: "worker", namespace: "demo", readyReplicas: 1, desiredReplicas: 1, selector: ["app": "worker"]),
            DeploymentSummary(name: "checkout", namespace: "demo", readyReplicas: 0, desiredReplicas: 2, selector: ["app": "checkout"])
        ]
        let statefulSets = [
            ClusterResourceSummary(kind: .statefulSet, name: "postgres", namespace: "demo", primaryText: "1/1 ready", secondaryText: "app=postgres")
        ]
        let daemonSets = [
            ClusterResourceSummary(kind: .daemonSet, name: "node-agent", namespace: "kube-system", primaryText: "2/2 ready", secondaryText: "app=node-agent")
        ]
        let jobs = [
            ClusterResourceSummary(kind: .job, name: "data-backfill", namespace: "demo", primaryText: "Complete (1)", secondaryText: "1/1 complete")
        ]
        let replicaSets = [
            ClusterResourceSummary(kind: .replicaSet, name: "api-6f78d9d7c9", namespace: "demo", primaryText: "1/1 ready", secondaryText: "app=api")
        ]
        let horizontalPodAutoscalers = [
            ClusterResourceSummary(kind: .horizontalPodAutoscaler, name: "api", namespace: "demo", primaryText: "1–5 replicas (current 3)", secondaryText: "Deployment/api")
        ]
        let services = [
            ServiceSummary(name: "api", namespace: "demo", type: "ClusterIP", clusterIP: "10.96.12.44", selector: ["app": "api"])
        ]
        let ingresses = [
            ClusterResourceSummary(kind: .ingress, name: "api", namespace: "demo", primaryText: "api.demo.invalid", secondaryText: "Service api:80")
        ]
        let networkPolicies = [
            ClusterResourceSummary(kind: .networkPolicy, name: "api-allow-web", namespace: "demo", primaryText: "Ingress", secondaryText: "app=api")
        ]
        let events = [
            EventSummary(type: "Normal", reason: "Started", objectName: "api-6f78d9d7c9-2xkq8", message: "Started container api", lastTimestamp: "2026-05-05T10:00:00Z", involvedKind: "Pod", involvedNamespace: "demo"),
            EventSummary(type: "Warning", reason: "BackOff", objectName: "checkout-5d79f6c8b9-vx4lp", message: "Back-off restarting failed demo container", lastTimestamp: "2026-05-05T10:05:00Z", involvedKind: "Pod", involvedNamespace: "demo")
        ]
        let configMaps = [
            ClusterResourceSummary(kind: .configMap, name: "api-settings", namespace: "demo", primaryText: "3 keys", secondaryText: "3 text values · 0 binary values")
        ]
        let secrets = [
            ClusterResourceSummary(kind: .secret, name: "api-token", namespace: "demo", primaryText: "Opaque", secondaryText: "2 values")
        ]
        let cronJobs = [
            ClusterResourceSummary(kind: .cronJob, name: "nightly-report", namespace: "demo", primaryText: "0 2 * * *", secondaryText: "Active")
        ]
        let persistentVolumeClaims = [
            ClusterResourceSummary(kind: .persistentVolumeClaim, name: "postgres-data", namespace: "demo", primaryText: "Bound", secondaryText: "10Gi")
        ]
        let persistentVolumes = [
            ClusterResourceSummary(kind: .persistentVolume, name: "demo-pv-postgres", namespace: nil, primaryText: "Bound", secondaryText: "10Gi demo-retain")
        ]
        let storageClasses = [
            ClusterResourceSummary(kind: .storageClass, name: "demo-retain", namespace: nil, primaryText: "no-provisioner", secondaryText: "No")
        ]
        let nodes = [
            ClusterResourceSummary(kind: .node, name: "demo-node-a", namespace: nil, primaryText: "Ready", secondaryText: "v1.32.0"),
            ClusterResourceSummary(kind: .node, name: "demo-node-b", namespace: nil, primaryText: "Ready", secondaryText: "v1.32.0")
        ]
        let roles = [
            ClusterResourceSummary(kind: .role, name: "api-reader", namespace: "demo", primaryText: "2 rules", secondaryText: "Namespaced role")
        ]
        let roleBindings = [
            ClusterResourceSummary(kind: .roleBinding, name: "api-reader-binding", namespace: "demo", primaryText: "→ Role/api-reader", secondaryText: "1 subject")
        ]
        let clusterRoles = [
            ClusterResourceSummary(kind: .clusterRole, name: "demo-view", namespace: nil, primaryText: "3 rules", secondaryText: "Cluster role")
        ]
        let clusterRoleBindings = [
            ClusterResourceSummary(kind: .clusterRoleBinding, name: "demo-view-binding", namespace: nil, primaryText: "→ ClusterRole/demo-view", secondaryText: "1 subject")
        ]
        let helmReleases = [
            HelmReleaseSummary(
                name: "api",
                namespace: "demo",
                revision: 2,
                updated: "2026-05-05 10:03:00",
                status: "deployed",
                chart: "api-1.2.0",
                appVersion: "1.2.0"
            )
        ]
        let operatorResources = [
            OperatorResourceSummary(
                family: "olm",
                kind: "Subscription",
                apiPath: "/apis/operators.coreos.com/v1alpha1/namespaces/demo/subscriptions",
                name: "demo-operator",
                namespace: "demo",
                status: "AtLatestKnown",
                message: "Demo operator subscription is healthy"
            )
        ]

        state.setNamespaces(["demo", "kube-system"])
        state.setPods(pods)
        state.setDeployments(deployments)
        state.setStatefulSets(statefulSets)
        state.setDaemonSets(daemonSets)
        state.setJobs(jobs)
        state.setServices(services)
        state.setEvents(events)
        state.setConfigMaps(configMaps)
        state.setCronJobs(cronJobs)
        state.setReplicaSets(replicaSets)
        state.setPersistentVolumeClaims(persistentVolumeClaims)
        state.setPersistentVolumes(persistentVolumes)
        state.setStorageClasses(storageClasses)
        state.setHorizontalPodAutoscalers(horizontalPodAutoscalers)
        state.setNetworkPolicies(networkPolicies)
        state.setIngresses(ingresses)
        state.setSecrets(secrets)
        state.setNodes(nodes)
        state.setRBACData(
            roles: roles,
            serviceAccounts: [],
            roleBindings: roleBindings,
            clusterRoles: clusterRoles,
            clusterRoleBindings: clusterRoleBindings
        )
        rbacDataScope = RBACDataScope(
            kubeConfigSources: state.kubeConfigSources,
            context: demoContext,
            namespace: "demo"
        )
        state.setHelmReleases(helmReleases)
        state.setOperatorResources(operatorResources)
        state.markResourceListsLive(
            RuneResourceListFamily.allCases,
            message: RuneLanguage.current.text(.demoClusterLoaded)
        )
        state.setOverviewSnapshot(
            pods: pods,
            deploymentsCount: deployments.count,
            servicesCount: services.count,
            ingressesCount: ingresses.count,
            configMapsCount: configMaps.count,
            cronJobsCount: cronJobs.count,
            nodesCount: nodes.count,
            clusterCPUPercent: 34,
            clusterMemoryPercent: 41,
            events: events
        )
        state.setPodLogs("2026-05-05T10:00:00Z started demo API\n2026-05-05T10:00:02Z handled GET /healthz\n")
        state.setUnifiedServiceLogs("[api-6f78d9d7c9-2xkq8] 2026-05-05T10:00:00Z started demo API\n[worker-7c9d8f6b5c-mk42q] 2026-05-05T10:00:04Z processed demo job", pods: pods.map(\.name))
    }

    func applyDemoResourceDetailsForCurrentSelection(requestID: UUID? = nil) {
        guard state.selectedContext?.name == demoContextName else { return }

        if state.selectedSection == .helm {
            applyDemoHelmDetailsForCurrentSelection()
            return
        }

        guard let reference = demoCurrentResourceReference() else {
            state.setResourceYAML("")
            state.setResourceDescribe("")
            return
        }

        let yaml = demoResourceYAML(
            kind: reference.kind,
            name: reference.name,
            namespace: reference.namespace
        )
        let describe = demoResourceDescribe(
            kind: reference.kind,
            name: reference.name,
            namespace: reference.namespace
        )
        if let requestID {
            applyResourceManifestResults(
                (.success(yaml), .success(describe)),
                kind: reference.kind,
                name: reference.name,
                requestID: requestID
            )
        } else {
            state.setResourceYAML(yaml)
            state.setResourceDescribe(describe)
        }
        applyDemoLogsForCurrentSelection(contextName: demoContextName, namespace: state.selectedNamespace)
    }

    private func demoCurrentResourceReference() -> (kind: KubeResourceKind, name: String, namespace: String?)? {
        switch state.selectedWorkloadKind {
        case .pod:
            guard let pod = state.selectedPod else { return nil }
            return (.pod, pod.name, pod.namespace)
        case .deployment:
            guard let deployment = state.selectedDeployment else { return nil }
            return (.deployment, deployment.name, deployment.namespace)
        case .service:
            guard let service = state.selectedService else { return nil }
            return (.service, service.name, service.namespace)
        case .statefulSet:
            return state.selectedStatefulSet.map { ($0.kind, $0.name, $0.namespace) }
        case .daemonSet:
            return state.selectedDaemonSet.map { ($0.kind, $0.name, $0.namespace) }
        case .job:
            return state.selectedJob.map { ($0.kind, $0.name, $0.namespace) }
        case .cronJob:
            return state.selectedCronJob.map { ($0.kind, $0.name, $0.namespace) }
        case .replicaSet:
            return state.selectedReplicaSet.map { ($0.kind, $0.name, $0.namespace) }
        case .persistentVolumeClaim:
            return state.selectedPersistentVolumeClaim.map { ($0.kind, $0.name, $0.namespace) }
        case .persistentVolume:
            return state.selectedPersistentVolume.map { ($0.kind, $0.name, $0.namespace) }
        case .storageClass:
            return state.selectedStorageClass.map { ($0.kind, $0.name, $0.namespace) }
        case .horizontalPodAutoscaler:
            return state.selectedHorizontalPodAutoscaler.map { ($0.kind, $0.name, $0.namespace) }
        case .networkPolicy:
            return state.selectedNetworkPolicy.map { ($0.kind, $0.name, $0.namespace) }
        case .endpoint:
            return state.selectedEndpoint.map { ($0.kind, $0.name, $0.namespace) }
        case .ingress:
            return state.selectedIngress.map { ($0.kind, $0.name, $0.namespace) }
        case .configMap:
            return state.selectedConfigMap.map { ($0.kind, $0.name, $0.namespace) }
        case .secret:
            return state.selectedSecret.map { ($0.kind, $0.name, $0.namespace) }
        case .node:
            return state.selectedNode.map { ($0.kind, $0.name, $0.namespace) }
        case .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return state.selectedRBACResource.map { ($0.kind, $0.name, $0.namespace) }
        case .event:
            return nil
        }
    }

    private func demoResourceYAML(kind: KubeResourceKind, name: String, namespace: String?) -> String {
        let apiVersion: String = {
            switch kind {
            case .deployment, .statefulSet, .daemonSet, .replicaSet: return "apps/v1"
            case .job, .cronJob: return "batch/v1"
            case .horizontalPodAutoscaler: return "autoscaling/v2"
            case .networkPolicy: return "networking.k8s.io/v1"
            case .role, .roleBinding, .clusterRole, .clusterRoleBinding: return "rbac.authorization.k8s.io/v1"
            case .ingress: return "networking.k8s.io/v1"
            case .storageClass: return "storage.k8s.io/v1"
            default: return "v1"
            }
        }()
        let namespaceLine = namespace.map { "  namespace: \($0)\n" } ?? ""
        return """
        apiVersion: \(apiVersion)
        kind: \(kind.singularTypeName)
        metadata:
          name: \(name)
        \(namespaceLine)  labels:
            app.kubernetes.io/part-of: rune-demo
        spec:
          demo: true
        status:
          phase: Ready
        """
    }

    private func demoResourceDescribe(kind: KubeResourceKind, name: String, namespace: String?) -> String {
        """
        Name:           \(name)
        Namespace:      \(namespace ?? "<cluster>")
        Kind:           \(kind.singularTypeName)
        Status:         Ready
        Labels:         app.kubernetes.io/part-of=rune-demo

        Events:
          Type    Reason    Age   From        Message
          Normal  Synced    1m    rune-demo   In-memory demo resource is healthy
        """
    }

    func applyDemoLogsForCurrentSelection(contextName: String, namespace: String) {
        state.setLastLogFetchError(nil)
        state.isLoadingLogs = false
        switch state.selectedWorkloadKind {
        case .pod:
            guard let pod = state.selectedPod else { return }
            // A reload replaces the read, as on a real cluster; appending
            // stacked the same demo lines once per reload.
            state.replacePodLogRead(
                "2026-05-05T10:00:00Z started demo API\n2026-05-05T10:00:02Z handled GET /healthz\n",
                contextName: contextName,
                namespace: namespace,
                podName: pod.name
            )
            state.clearUnifiedServiceLogs()
        case .deployment:
            guard let deployment = state.selectedDeployment else { return }
            state.replaceUnifiedServiceLogRead(
                "[api-6f78d9d7c9-2xkq8] 2026-05-05T10:03:00Z deployment rollout complete\n[api-6f78d9d7c9-2xkq8] 2026-05-05T10:03:04Z ready to serve traffic\n",
                pods: state.pods.map(\.name),
                contextName: contextName,
                namespace: namespace,
                kind: .deployment,
                resourceName: deployment.name
            )
        case .service:
            guard let service = state.selectedService else { return }
            state.replaceUnifiedServiceLogRead(
                "[api-6f78d9d7c9-2xkq8] 2026-05-05T10:04:00Z service route accepted demo request\n[worker-7c9d8f6b5c-mk42q] 2026-05-05T10:04:03Z processed background job\n",
                pods: state.pods.map(\.name),
                contextName: contextName,
                namespace: namespace,
                kind: .service,
                resourceName: service.name
            )
        default:
            state.clearUnifiedServiceLogs()
        }
    }

    func applyDemoHelmDetailsForCurrentSelection() {
        guard state.selectedHelmRelease != nil else {
            state.setHelmValues("")
            state.setHelmManifest("")
            state.setHelmHistory([])
            return
        }
        state.setHelmValues("""
        replicaCount: 1
        image:
          repository: rune-demo/api
          tag: 1.2.0
        service:
          port: 80
        """)
        state.setHelmManifest("""
        apiVersion: apps/v1
        kind: Deployment
        metadata:
          name: api
          namespace: demo
        spec:
          replicas: 1
        """)
        state.setHelmHistory([
            HelmReleaseRevision(revision: 1, updated: "2026-05-05 10:00:00", status: "superseded", chart: "api-1.1.0", appVersion: "1.1.0", description: "Initial demo install"),
            HelmReleaseRevision(revision: 2, updated: "2026-05-05 10:03:00", status: "deployed", chart: "api-1.2.0", appVersion: "1.2.0", description: "Demo rollout")
        ])
    }

    func applyDemoOperatorResourceDetailsForCurrentSelection(requestID: UUID? = nil) {
        guard let resource = state.selectedOperatorResource else {
            state.clearResourceDetails()
            return
        }
        let yaml = """
        apiVersion: operators.coreos.com/v1alpha1
        kind: \(resource.kind)
        metadata:
          name: \(resource.name)
          namespace: \(resource.namespace ?? "demo")
        status:
          state: \(resource.status)
        """
        let describe = """
        Name:       \(resource.name)
        Namespace:  \(resource.namespace ?? "<cluster>")
        Operator:   \(resource.kind)
        Status:     \(resource.status)

        \(resource.message)
        """
        if let requestID {
            applyOperatorResourceManifestResults(
                (.success(yaml), .success(describe)),
                resource: resource,
                requestID: requestID
            )
        } else {
            state.setResourceYAML(yaml)
            state.setResourceDescribe(describe)
        }
    }
}
