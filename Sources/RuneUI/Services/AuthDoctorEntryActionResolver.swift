import Foundation
import RuneCore

public enum AuthDoctorEntryDestination: Equatable, Sendable {
    case section(RuneSection)
    case resource(section: RuneSection, kind: KubeResourceKind)
    case rbacCanIPreset(
        verb: String,
        resource: String,
        apiGroup: String?,
        subresource: String?,
        scope: AuthDoctorRBACPreflightScope
    )
    case podLogs
    case podExec
    case podPortForward
    case kubeconfigReview
    case documentation(URL)
}

public struct AuthDoctorEntryResolution: Equatable, Sendable {
    public let title: String
    public let systemImage: String
    public let help: String
    public let destination: AuthDoctorEntryDestination
}

public enum AuthDoctorEntryActionResolver {
    private static let providerLoginDocumentationCheckIDs: Set<String> = [
        "cloud-login-tools",
        "eks-role-profile",
        "gke-auth-plugin-profile",
        "aks-kubelogin-profile",
        "doks-doctl-profile",
        "rancher-cli-profile",
        "openshift-cli-profile"
    ]

    private static let execAuthDocumentationCheckIDs: Set<String> = providerLoginDocumentationCheckIDs.union([
        "exec-auth",
        "exec-auth-cache",
        "exec-auth-profile",
        "exec-auth-tools"
    ])

    public static func resolve(check: RuneHealthCheck, hasPodTarget: Bool) -> AuthDoctorEntryResolution? {
        switch check.id {
        case "health-versions", "health-node-images":
            return .init(
                title: text(.nodes), systemImage: "server.rack", help: text(.paletteHelpNodes),
                destination: .resource(section: .storage, kind: .node)
            )
        case "pod-list", "rbac-pods-list":
            return .init(
                title: openPodsTitle,
                systemImage: "cube.box",
                help: text(.authDoctorOpenPodsHelp),
                destination: .resource(section: .workloads, kind: .pod)
            )

        case "pod-logs" where hasPodTarget:
            return .init(
                title: text(.authDoctorOpenLogs),
                systemImage: "doc.text.magnifyingglass",
                help: text(.authDoctorOpenPodLogsHelp),
                destination: .podLogs
            )

        case "pod-logs":
            return .init(
                title: openPodsTitle,
                systemImage: "cube.box",
                help: text(.authDoctorOpenPodsForLogsHelp),
                destination: .resource(section: .workloads, kind: .pod)
            )

        case "rbac-pod-logs" where check.status != .passed:
            return rbacCanIAction(
                verb: "get",
                resource: "pods",
                subresource: "log",
                help: text(.authDoctorCanIPodLogsHelp)
            )

        case "rbac-pod-logs" where hasPodTarget:
            return .init(
                title: text(.authDoctorOpenLogs),
                systemImage: "doc.text.magnifyingglass",
                help: text(.authDoctorOpenPodLogsHelp),
                destination: .podLogs
            )

        case "rbac-pod-logs":
            return .init(
                title: openPodsTitle,
                systemImage: "cube.box",
                help: text(.authDoctorOpenPodsForLogsHelp),
                destination: .resource(section: .workloads, kind: .pod)
            )

        case "rbac-pod-exec" where check.status != .passed:
            return rbacCanIAction(
                verb: "create",
                resource: "pods",
                subresource: "exec",
                help: text(.authDoctorCanIPodExecHelp)
            )

        case "rbac-pod-exec" where hasPodTarget:
            return .init(
                title: text(.authDoctorOpenExec),
                systemImage: "terminal",
                help: text(.authDoctorOpenExecHelp),
                destination: .podExec
            )

        case "rbac-pod-exec":
            return .init(
                title: openPodsTitle,
                systemImage: "cube.box",
                help: text(.authDoctorOpenPodsForExecHelp),
                destination: .resource(section: .workloads, kind: .pod)
            )

        case "rbac-port-forward" where check.status != .passed:
            return rbacCanIAction(
                verb: "create",
                resource: "pods",
                subresource: "portforward",
                help: text(.authDoctorCanIPortForwardHelp)
            )

        case "rbac-port-forward" where hasPodTarget:
            return .init(
                title: text(.authDoctorOpenPortForward),
                systemImage: "arrow.left.and.right",
                help: text(.authDoctorOpenPortForwardHelp),
                destination: .podPortForward
            )

        case "rbac-port-forward":
            return .init(
                title: openPodsTitle,
                systemImage: "cube.box",
                help: text(.authDoctorOpenPodsForPortForwardHelp),
                destination: .resource(section: .workloads, kind: .pod)
            )

        case "namespace", "namespace-list":
            return .init(
                title: text(.authDoctorOpenWorkloads),
                systemImage: "cube.box",
                help: text(.authDoctorOpenWorkloadsHelp),
                destination: .resource(section: .workloads, kind: .pod)
            )

        case "kubeconfig", "kubeconfig-files", "contexts", "selected-context", "context-namespace", "auth-provider-profile":
            return .init(
                title: text(.authDoctorReviewConfig),
                systemImage: "doc.text.magnifyingglass",
                help: text(.authDoctorReviewConfigHelp),
                destination: .kubeconfigReview
            )

        default:
            if let target = AuthDoctorRBACPreflightTarget.target(forCheckID: check.id) {
                if check.status != .passed {
                    return rbacCanIAction(for: target)
                }
                return .init(
                    title: target.actionTitle,
                    systemImage: target.systemImage,
                    help: target.help,
                    destination: target.destination
                )
            }
            guard let documentationAction = documentationAction(for: check) else { return nil }
            return .init(
                title: documentationAction.title,
                systemImage: documentationAction.systemImage,
                help: documentationAction.help,
                destination: .documentation(documentationAction.url)
            )
        }
    }

    private static func documentationAction(for check: RuneHealthCheck) -> (
        title: String,
        systemImage: String,
        help: String,
        url: URL
    )? {
        if providerLoginDocumentationCheckIDs.contains(check.id),
           let providerAction = providerLoginDocumentationAction(for: check.message) {
            return providerAction
        }

        guard let url = documentationURL(for: check) else { return nil }
        switch check.id {
        case "kubeconfig", "kubeconfig-files", "contexts", "selected-context", "context-namespace", "auth-provider-profile":
            return (
                title: text(.authDoctorKubeconfigDocs),
                systemImage: "doc.text.magnifyingglass",
                help: text(.authDoctorKubeconfigDocsHelp),
                url: url
            )
        case let id where execAuthDocumentationCheckIDs.contains(id):
            return (
                title: text(.authDoctorExecAuthDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorExecAuthDocsHelp),
                url: url
            )
        case "oidc-token-profile":
            return (
                title: text(.authDoctorOIDCAuthDocs),
                systemImage: "person.badge.key",
                help: text(.authDoctorOIDCAuthDocsHelp),
                url: url
            )
        case "api-auth", "client-certificate-auth":
            return (
                title: text(.authDoctorAuthDocs),
                systemImage: "person.badge.key",
                help: text(.authDoctorAuthDocsHelp),
                url: url
            )
        case "transport", "proxy-profile", "custom-ca-profile":
            return (
                title: text(.authDoctorAPIAccessDocs),
                systemImage: "network.badge.shield.half.filled",
                help: text(.authDoctorAPIAccessDocsHelp),
                url: url
            )
        case "api-authorization",
             "rbac-access-summary",
             "rbac-pods-list",
             "rbac-pod-logs",
             "rbac-pod-exec",
             "rbac-port-forward":
            return (
                title: text(.authDoctorRBACDocs),
                systemImage: "person.2.badge.gearshape",
                help: text(.authDoctorRBACDocsHelp),
                url: url
            )
        case let id where id.hasPrefix("rbac-") && AuthDoctorRBACPreflightTarget.target(forCheckID: id) != nil:
            return (
                title: text(.authDoctorRBACDocs),
                systemImage: "person.2.badge.gearshape",
                help: text(.authDoctorRBACListDocsHelp),
                url: url
            )
        case "namespace", "namespace-list":
            return (
                title: text(.authDoctorNamespaceDocs),
                systemImage: "square.grid.3x3",
                help: text(.authDoctorNamespaceDocsHelp),
                url: url
            )
        case "pod-logs":
            return (
                title: text(.authDoctorLogsDocs),
                systemImage: "doc.text.magnifyingglass",
                help: text(.authDoctorLogsDocsHelp),
                url: url
            )
        case "pod-list":
            return (
                title: text(.authDoctorPodDocs),
                systemImage: "cube.box",
                help: text(.authDoctorPodDocsHelp),
                url: url
            )
        default:
            return (
                title: text(.authDoctorDocs),
                systemImage: "book",
                help: text(.authDoctorDocsHelp),
                url: url
            )
        }
    }

    private static func providerLoginDocumentationAction(for message: String) -> (
        title: String,
        systemImage: String,
        help: String,
        url: URL
    )? {
        let normalized = message.lowercased()
        if normalized.contains("aws") || normalized.contains("eks") {
            return (
                title: text(.authDoctorEKSLoginDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorEKSLoginDocsHelp),
                url: URL(string: "https://docs.aws.amazon.com/eks/latest/userguide/create-kubeconfig.html")!
            )
        }
        if normalized.contains("gcloud") || normalized.contains("gke-gcloud-auth-plugin") || normalized.contains("gke") {
            return (
                title: text(.authDoctorGKELoginDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorGKELoginDocsHelp),
                url: URL(string: "https://cloud.google.com/kubernetes-engine/docs/how-to/cluster-access-for-kubectl")!
            )
        }
        if normalized.contains("az") || normalized.contains("aks") || normalized.contains("kubelogin") {
            return (
                title: text(.authDoctorAKSLoginDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorAKSLoginDocsHelp),
                url: URL(string: "https://learn.microsoft.com/en-us/azure/aks/kubelogin-authentication")!
            )
        }
        if normalized.contains("doctl") || normalized.contains("doks") || normalized.contains("digitalocean") {
            return (
                title: text(.authDoctorDOKSLoginDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorDOKSLoginDocsHelp),
                url: URL(string: "https://docs.digitalocean.com/products/kubernetes/how-to/connect-to-cluster/")!
            )
        }
        if normalized.contains("rancher") {
            return (
                title: text(.authDoctorRancherKubeconfigDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorRancherKubeconfigDocsHelp),
                url: URL(string: "https://ranchermanager.docs.rancher.com/how-to-guides/new-user-guides/manage-clusters/access-clusters/use-kubectl-and-kubeconfig")!
            )
        }
        if normalized.contains("openshift") || normalized.contains(" oc ") || normalized.contains("oc ") {
            return (
                title: text(.authDoctorOpenShiftCLIDocs),
                systemImage: "key.viewfinder",
                help: text(.authDoctorOpenShiftCLIDocsHelp),
                url: URL(string: "https://docs.redhat.com/en/documentation/openshift_container_platform/4.17/html/cli_tools/openshift-cli-oc")!
            )
        }
        return nil
    }

    private static func rbacCanIAction(for target: AuthDoctorRBACPreflightTarget) -> AuthDoctorEntryResolution {
        AuthDoctorEntryResolution(
            title: text(.authDoctorCheckRBAC),
            systemImage: "person.badge.key",
            help: text(.authDoctorCheckRBACHelp),
            destination: .rbacCanIPreset(
                verb: target.verb,
                resource: target.resource,
                apiGroup: target.apiGroup,
                subresource: target.subresource,
                scope: target.scope
            )
        )
    }

    private static func rbacCanIAction(
        verb: String,
        resource: String,
        subresource: String?,
        help: String
    ) -> AuthDoctorEntryResolution {
        AuthDoctorEntryResolution(
            title: text(.authDoctorCheckRBAC),
            systemImage: "person.badge.key",
            help: help,
            destination: .rbacCanIPreset(
                verb: verb,
                resource: resource,
                apiGroup: nil,
                subresource: subresource,
                scope: .namespace
            )
        )
    }

    private static func text(_ key: RuneLocalizedStringKey) -> String {
        RuneLanguage.current.text(key)
    }

    private static var openPodsTitle: String {
        let language = RuneLanguage.current
        return language.text(.authDoctorOpenKind, ["kind": KubeResourceKind.pod.localizedTitle { language.text($0) }])
    }

    public static func documentationURL(for check: RuneHealthCheck) -> URL? {
        let path: String
        switch check.id {
        case "health-aks-operation", "health-aks-pools", "health-aks-unavailable":
            path = "https://learn.microsoft.com/en-us/troubleshoot/azure/azure-kubernetes/availability-performance/cluster-node-virtual-machine-failed-state"
        case "kubeconfig", "kubeconfig-files", "contexts", "selected-context", "context-namespace", "auth-provider-profile":
            path = "https://kubernetes.io/docs/tasks/access-application-cluster/configure-access-multiple-clusters/"
        case let id where execAuthDocumentationCheckIDs.contains(id):
            path = "https://kubernetes.io/docs/reference/access-authn-authz/authentication/#client-go-credential-plugins"
        case "oidc-token-profile",
             "api-auth",
             "client-certificate-auth":
            path = "https://kubernetes.io/docs/reference/access-authn-authz/authentication/#client-go-credential-plugins"
        case "transport", "proxy-profile", "custom-ca-profile":
            path = "https://kubernetes.io/docs/tasks/administer-cluster/access-cluster-api/"
        case "api-authorization":
            path = "https://kubernetes.io/docs/reference/access-authn-authz/rbac/"
        case "pod-list":
            path = "https://kubernetes.io/docs/concepts/workloads/pods/"
        case "pod-logs":
            path = "https://kubernetes.io/docs/reference/kubectl/generated/kubectl_logs/"
        case let id where id.hasPrefix("rbac-") && AuthDoctorRBACPreflightTarget.target(forCheckID: id) != nil:
            path = "https://kubernetes.io/docs/reference/access-authn-authz/rbac/"
        case "rbac-access-summary", "rbac-pods-list", "rbac-pod-logs", "rbac-pod-exec", "rbac-port-forward":
            path = "https://kubernetes.io/docs/reference/access-authn-authz/rbac/"
        case "namespace", "namespace-list":
            path = "https://kubernetes.io/docs/concepts/overview/working-with-objects/namespaces/"
        default:
            return nil
        }
        return URL(string: path)
    }
}
