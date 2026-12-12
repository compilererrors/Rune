import Foundation
import RuneCore

public enum AuthDoctorRBACPreflightScope: Equatable, Sendable {
    case namespace
    case cluster
}

public struct AuthDoctorRBACPreflightTarget: Sendable {
    public let id: String
    public let title: String
    public let verb: String
    public let resource: String
    public let apiGroup: String?
    public let subresource: String?
    public let actionTitle: String
    public let systemImage: String
    public let help: String
    public let destination: AuthDoctorEntryDestination
    public let scope: AuthDoctorRBACPreflightScope

    public init(
        id: String,
        title: String,
        verb: String = "list",
        resource: String,
        apiGroup: String? = nil,
        subresource: String? = nil,
        actionTitle: String,
        systemImage: String,
        help: String,
        destination: AuthDoctorEntryDestination,
        scope: AuthDoctorRBACPreflightScope = .namespace
    ) {
        self.id = id
        self.title = title
        self.verb = verb
        self.resource = resource
        self.apiGroup = apiGroup
        self.subresource = subresource
        self.actionTitle = actionTitle
        self.systemImage = systemImage
        self.help = help
        self.destination = destination
        self.scope = scope
    }

    public func namespace(activeNamespace: String) -> String? {
        switch scope {
        case .namespace:
            return activeNamespace
        case .cluster:
            return nil
        }
    }

    /// The resource lists Auth Doctor checks for RBAC list access, titled in the interface language.
    public static var emptyViewTargets: [AuthDoctorRBACPreflightTarget] {
        emptyViewTargets(language: .current)
    }

    private static let emptyViewTargetIDs: Set<String> = Set(emptyViewTargets(language: .english).map(\.id))

    private static func emptyViewTargets(language: RuneLanguage) -> [AuthDoctorRBACPreflightTarget] {
        func kindTitle(_ kind: KubeResourceKind) -> String {
            kind.localizedTitle { language.text($0) }
        }
        func rbacTitle(_ kind: KubeResourceKind) -> String {
            language.text(.authDoctorRBACKindCheck, ["kind": kindTitle(kind)])
        }
        func openTitle(_ kind: KubeResourceKind) -> String {
            language.text(.authDoctorOpenKind, ["kind": kindTitle(kind)])
        }
        func namespacedHelp(_ kind: KubeResourceKind) -> String {
            language.text(.authDoctorOpenNamespacedKindHelp, ["kind": kindTitle(kind)])
        }
        func clusterHelp(_ kind: KubeResourceKind) -> String {
            language.text(.authDoctorOpenClusterKindHelp, ["kind": kindTitle(kind)])
        }
        return [
            .workload(
                id: "rbac-deployments-list",
                title: language.text(.authDoctorRBACDeploymentsCheck),
                resource: "deployments",
                apiGroup: "apps",
                kind: .deployment,
                language: language,
                systemImage: "square.stack.3d.up"
            ),
            .workload(
                id: "rbac-statefulsets-list",
                title: rbacTitle(.statefulSet),
                resource: "statefulsets",
                apiGroup: "apps",
                kind: .statefulSet,
                language: language,
                systemImage: "externaldrive.connected.to.line.below"
            ),
            .workload(
                id: "rbac-daemonsets-list",
                title: rbacTitle(.daemonSet),
                resource: "daemonsets",
                apiGroup: "apps",
                kind: .daemonSet,
                language: language,
                systemImage: "server.rack"
            ),
            .workload(
                id: "rbac-jobs-list",
                title: rbacTitle(.job),
                resource: "jobs",
                apiGroup: "batch",
                kind: .job,
                language: language,
                systemImage: "checklist"
            ),
            .workload(
                id: "rbac-cronjobs-list",
                title: rbacTitle(.cronJob),
                resource: "cronjobs",
                apiGroup: "batch",
                kind: .cronJob,
                language: language,
                systemImage: "clock.arrow.circlepath"
            ),
            .workload(
                id: "rbac-replicasets-list",
                title: rbacTitle(.replicaSet),
                resource: "replicasets",
                apiGroup: "apps",
                kind: .replicaSet,
                language: language,
                systemImage: "rectangle.stack"
            ),
            .workload(
                id: "rbac-hpas-list",
                title: rbacTitle(.horizontalPodAutoscaler),
                resource: "horizontalpodautoscalers",
                apiGroup: "autoscaling",
                kind: .horizontalPodAutoscaler,
                language: language,
                systemImage: "speedometer"
            ),
            .makeResource(
                id: "rbac-services-list",
                title: language.text(.authDoctorRBACServicesCheck),
                resource: "services",
                actionTitle: openTitle(.service),
                systemImage: "point.3.connected.trianglepath.dotted",
                help: namespacedHelp(.service),
                destination: .resource(section: .networking, kind: .service)
            ),
            .makeResource(
                id: "rbac-endpoints-list",
                title: rbacTitle(.endpoint),
                resource: "endpoints",
                actionTitle: openTitle(.endpoint),
                systemImage: "point.3.connected.trianglepath.dotted",
                help: namespacedHelp(.endpoint),
                destination: .resource(section: .networking, kind: .endpoint)
            ),
            .makeResource(
                id: "rbac-ingresses-list",
                title: rbacTitle(.ingress),
                resource: "ingresses",
                apiGroup: "networking.k8s.io",
                actionTitle: openTitle(.ingress),
                systemImage: "point.3.filled.connected.trianglepath.dotted",
                help: namespacedHelp(.ingress),
                destination: .resource(section: .networking, kind: .ingress)
            ),
            .makeResource(
                id: "rbac-networkpolicies-list",
                title: rbacTitle(.networkPolicy),
                resource: "networkpolicies",
                apiGroup: "networking.k8s.io",
                actionTitle: openTitle(.networkPolicy),
                systemImage: "lock.shield",
                help: namespacedHelp(.networkPolicy),
                destination: .resource(section: .networking, kind: .networkPolicy)
            ),
            .makeResource(
                id: "rbac-configmaps-list",
                title: rbacTitle(.configMap),
                resource: "configmaps",
                actionTitle: openTitle(.configMap),
                systemImage: "slider.horizontal.3",
                help: namespacedHelp(.configMap),
                destination: .resource(section: .config, kind: .configMap)
            ),
            .makeResource(
                id: "rbac-secrets-list",
                title: rbacTitle(.secret),
                resource: "secrets",
                actionTitle: openTitle(.secret),
                systemImage: "key",
                help: language.text(.authDoctorOpenSecretsHelp),
                destination: .resource(section: .config, kind: .secret)
            ),
            .makeResource(
                id: "rbac-pvcs-list",
                title: rbacTitle(.persistentVolumeClaim),
                resource: "persistentvolumeclaims",
                actionTitle: openTitle(.persistentVolumeClaim),
                systemImage: "externaldrive",
                help: language.text(.authDoctorOpenPVCsHelp),
                destination: .resource(section: .storage, kind: .persistentVolumeClaim)
            ),
            .clusterResource(
                id: "rbac-nodes-list",
                title: rbacTitle(.node),
                resource: "nodes",
                actionTitle: openTitle(.node),
                systemImage: "server.rack",
                help: clusterHelp(.node),
                destination: .resource(section: .storage, kind: .node)
            ),
            .clusterResource(
                id: "rbac-pvs-list",
                title: rbacTitle(.persistentVolume),
                resource: "persistentvolumes",
                actionTitle: openTitle(.persistentVolume),
                systemImage: "externaldrive.badge.checkmark",
                help: clusterHelp(.persistentVolume),
                destination: .resource(section: .storage, kind: .persistentVolume)
            ),
            .clusterResource(
                id: "rbac-storageclasses-list",
                title: rbacTitle(.storageClass),
                resource: "storageclasses",
                apiGroup: "storage.k8s.io",
                actionTitle: openTitle(.storageClass),
                systemImage: "tray.2",
                help: clusterHelp(.storageClass),
                destination: .resource(section: .storage, kind: .storageClass)
            ),
            .makeResource(
                id: "rbac-roles-list",
                title: rbacTitle(.role),
                resource: "roles",
                apiGroup: "rbac.authorization.k8s.io",
                actionTitle: openTitle(.role),
                systemImage: "person.badge.key",
                help: namespacedHelp(.role),
                destination: .resource(section: .rbac, kind: .role)
            ),
            .makeResource(
                id: "rbac-serviceaccounts-list",
                title: rbacTitle(.serviceAccount),
                resource: "serviceaccounts",
                actionTitle: openTitle(.serviceAccount),
                systemImage: "person.crop.circle.badge.checkmark",
                help: namespacedHelp(.serviceAccount),
                destination: .resource(section: .rbac, kind: .serviceAccount)
            ),
            .makeResource(
                id: "rbac-rolebindings-list",
                title: rbacTitle(.roleBinding),
                resource: "rolebindings",
                apiGroup: "rbac.authorization.k8s.io",
                actionTitle: openTitle(.roleBinding),
                systemImage: "link.badge.plus",
                help: namespacedHelp(.roleBinding),
                destination: .resource(section: .rbac, kind: .roleBinding)
            ),
            .clusterResource(
                id: "rbac-clusterroles-list",
                title: rbacTitle(.clusterRole),
                resource: "clusterroles",
                apiGroup: "rbac.authorization.k8s.io",
                actionTitle: openTitle(.clusterRole),
                systemImage: "person.2.badge.key",
                help: clusterHelp(.clusterRole),
                destination: .resource(section: .rbac, kind: .clusterRole)
            ),
            .clusterResource(
                id: "rbac-clusterrolebindings-list",
                title: rbacTitle(.clusterRoleBinding),
                resource: "clusterrolebindings",
                apiGroup: "rbac.authorization.k8s.io",
                actionTitle: openTitle(.clusterRoleBinding),
                systemImage: "link.badge.plus",
                help: clusterHelp(.clusterRoleBinding),
                destination: .resource(section: .rbac, kind: .clusterRoleBinding)
            ),
            .makeResource(
                id: "rbac-events-list",
                title: language.text(.authDoctorRBACEventsCheck),
                resource: "events",
                actionTitle: openTitle(.event),
                systemImage: "calendar.badge.exclamationmark",
                help: language.text(.authDoctorOpenEventsHelp),
                destination: .section(.events)
            )
        ]
    }

    private static func clusterResource(
        id: String,
        title: String,
        resource: String,
        apiGroup: String? = nil,
        actionTitle: String,
        systemImage: String,
        help: String,
        destination: AuthDoctorEntryDestination
    ) -> AuthDoctorRBACPreflightTarget {
        makeResource(
            id: id,
            title: title,
            resource: resource,
            apiGroup: apiGroup,
            actionTitle: actionTitle,
            systemImage: systemImage,
            help: help,
            destination: destination,
            scope: .cluster
        )
    }

    public static func target(forCheckID id: String) -> AuthDoctorRBACPreflightTarget? {
        guard emptyViewTargetIDs.contains(id) else { return nil }
        return emptyViewTargets.first { $0.id == id }
    }

    private static func workload(
        id: String,
        title: String,
        resource: String,
        apiGroup: String,
        kind: KubeResourceKind,
        language: RuneLanguage,
        systemImage: String
    ) -> AuthDoctorRBACPreflightTarget {
        let kindTitle = kind.localizedTitle { language.text($0) }
        return makeResource(
            id: id,
            title: title,
            resource: resource,
            apiGroup: apiGroup,
            actionTitle: language.text(.authDoctorOpenKind, ["kind": kindTitle]),
            systemImage: systemImage,
            help: language.text(.authDoctorOpenNamespacedKindHelp, ["kind": kindTitle]),
            destination: .resource(section: .workloads, kind: kind)
        )
    }

    private static func makeResource(
        id: String,
        title: String,
        resource: String,
        apiGroup: String? = nil,
        actionTitle: String,
        systemImage: String,
        help: String,
        destination: AuthDoctorEntryDestination,
        scope: AuthDoctorRBACPreflightScope = .namespace
    ) -> AuthDoctorRBACPreflightTarget {
        AuthDoctorRBACPreflightTarget(
            id: id,
            title: title,
            resource: resource,
            apiGroup: apiGroup,
            actionTitle: actionTitle,
            systemImage: systemImage,
            help: help,
            destination: destination,
            scope: scope
        )
    }
}
