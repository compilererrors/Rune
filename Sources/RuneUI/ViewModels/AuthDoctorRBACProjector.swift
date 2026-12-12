import Foundation
import RuneCore

public struct AuthDoctorRBACCapability: Hashable, Sendable {
    public let id: String
    public let title: String
    public let verb: String
    public let resource: String
    public let apiGroup: String?
    public let subresource: String?
    public let allowed: Bool

    public init(
        id: String,
        title: String,
        verb: String,
        resource: String,
        apiGroup: String? = nil,
        subresource: String? = nil,
        allowed: Bool
    ) {
        self.id = id
        self.title = title
        self.verb = verb
        self.resource = resource
        self.apiGroup = apiGroup
        self.subresource = subresource
        self.allowed = allowed
    }

    public var target: String {
        let group = apiGroup?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let groupPrefix = group.isEmpty ? "" : "\(group)/"
        return "\(groupPrefix)\(resource)\(subresource.map { "/" + $0 } ?? "")"
    }

    fileprivate func deniedCapabilityLabel(_ language: RuneLanguage) -> String {
        switch (resource, subresource) {
        case ("pods", nil):
            return language.text(.authDoctorDeniedPodListing)
        case ("deployments", nil):
            return language.text(.authDoctorDeniedDeploymentListing)
        case ("pods", "log"):
            return language.text(.authDoctorDeniedLogs)
        case ("pods", "exec"):
            return language.text(.authDoctorDeniedExec)
        case ("pods", "portforward"):
            return language.text(.authDoctorDeniedPortForward)
        default:
            return target
        }
    }
}

public enum AuthDoctorRBACProjector {
    public static func check(for capability: AuthDoctorRBACCapability, namespace: String?) -> RuneHealthCheck {
        let language = RuneLanguage.current
        let scope = namespace ?? language.text(.authDoctorClusterScope)
        let arguments = ["verb": capability.verb, "target": capability.target, "scope": scope]
        return RuneHealthCheck(
            id: capability.id,
            title: capability.title,
            status: capability.allowed ? .passed : .warning,
            message: language.text(capability.allowed ? .authDoctorRBACAllows : .authDoctorRBACDenied, arguments)
        )
    }

    public static func accessSummary(namespace: String, capabilities: [AuthDoctorRBACCapability]) -> RuneHealthCheck? {
        guard let podList = capabilities.first(where: { $0.resource == "pods" && $0.subresource == nil && $0.verb == "list" }) else {
            return nil
        }
        let language = RuneLanguage.current

        if !podList.allowed {
            return RuneHealthCheck(
                id: "rbac-access-summary",
                title: language.text(.authDoctorRBACAccessSummary),
                status: .failed,
                message: language.text(.authDoctorRBACDeniedPodListing, ["namespace": namespace])
            )
        }

        let denied = capabilities
            .filter { !$0.allowed && !($0.resource == "pods" && $0.subresource == nil && $0.verb == "list") }
            .map { $0.deniedCapabilityLabel(language) }

        if denied.isEmpty, !hasCompletePodMatrix(capabilities) {
            return nil
        }

        if denied.isEmpty {
            return RuneHealthCheck(
                id: "rbac-access-summary",
                title: language.text(.authDoctorRBACAccessSummary),
                status: .passed,
                message: language.text(.authDoctorRBACAllowsPodAccess, ["namespace": namespace])
            )
        }

        return RuneHealthCheck(
            id: "rbac-access-summary",
            title: language.text(.authDoctorRBACAccessSummary),
            status: .warning,
            message: language.text(
                denied.count == 1 ? .authDoctorPartialPodAccessOne : .authDoctorPartialPodAccessMany,
                ["namespace": namespace, "denied": listPhrase(denied, language: language)]
            )
        )
    }

    private static func hasCompletePodMatrix(_ capabilities: [AuthDoctorRBACCapability]) -> Bool {
        let keys = Set(capabilities.map { "\($0.verb):\($0.resource):\($0.subresource ?? "")" })
        return keys.isSuperset(of: [
            "list:pods:",
            "get:pods:log",
            "create:pods:exec",
            "create:pods:portforward"
        ])
    }

    /// "a", "a and b", "a, b, and c" in English; joined the way the language lists things.
    private static func listPhrase(_ values: [String], language: RuneLanguage) -> String {
        let formatter = ListFormatter()
        formatter.locale = language.numberLocale
        return formatter.string(from: values) ?? values.joined(separator: ", ")
    }
}
