import Foundation
import RuneCore
import RuneSecurity

public struct AuthDoctorKubeconfigInspector: Sendable {
    private enum ExecutableState {
        case available
        case missing
        case notExecutable
    }

    private enum ProviderKind: CaseIterable, Hashable {
        case eks
        case gke
        case aks
        case oidc
        case doks
        case rancher
        case openShift

        func hint(_ language: RuneLanguage) -> String {
            switch self {
            case .eks: return language.text(.authDoctorHintEKS)
            case .gke: return language.text(.authDoctorHintGKE)
            case .aks: return language.text(.authDoctorHintAKS)
            case .oidc: return language.text(.authDoctorHintOIDC)
            case .doks: return language.text(.authDoctorHintDOKS)
            case .rancher: return language.text(.authDoctorHintRancher)
            case .openShift: return language.text(.authDoctorHintOpenShift)
            }
        }
    }

    private struct InspectionScope {
        let users: [AuthDoctorKubeconfigProjection.User]
        let clusters: [AuthDoctorKubeconfigProjection.Cluster]
    }

    private let fileExists: @Sendable (String) -> Bool
    private let isExecutable: @Sendable (String) -> Bool
    private let executableSearchPaths: [String]
    private let externalCommandsAllowed: @Sendable () -> Bool

    /// Production initializer. Availability means the file both exists and is executable.
    public init(
        executableSearchPaths: [String] = RuneExecutableSearchPath.directories(),
        externalCommandsAllowed: @escaping @Sendable () -> Bool = { RuneExternalCommandPolicy.allowsExternalCommands }
    ) {
        self.fileExists = { path in FileManager.default.fileExists(atPath: path) }
        self.isExecutable = { path in
            var isDirectory: ObjCBool = false
            guard FileManager.default.fileExists(atPath: path, isDirectory: &isDirectory),
                  !isDirectory.boolValue else { return false }
            return FileManager.default.isExecutableFile(atPath: path)
        }
        self.executableSearchPaths = executableSearchPaths
        self.externalCommandsAllowed = externalCommandsAllowed
    }

    /// Compatibility initializer for existing deterministic callers. A reported file is treated as executable.
    public init(
        fileExists: @escaping @Sendable (String) -> Bool,
        executableSearchPaths: [String] = RuneExecutableSearchPath.directories(),
        externalCommandsAllowed: @escaping @Sendable () -> Bool = { RuneExternalCommandPolicy.allowsExternalCommands }
    ) {
        self.fileExists = fileExists
        self.isExecutable = fileExists
        self.executableSearchPaths = executableSearchPaths
        self.externalCommandsAllowed = externalCommandsAllowed
    }

    /// Deterministic initializer used when callers need to distinguish a missing file from a non-executable file.
    public init(
        fileExists: @escaping @Sendable (String) -> Bool,
        isExecutable: @escaping @Sendable (String) -> Bool,
        executableSearchPaths: [String] = RuneExecutableSearchPath.directories(),
        externalCommandsAllowed: @escaping @Sendable () -> Bool = { RuneExternalCommandPolicy.allowsExternalCommands }
    ) {
        self.fileExists = fileExists
        self.isExecutable = isExecutable
        self.executableSearchPaths = executableSearchPaths
        self.externalCommandsAllowed = externalCommandsAllowed
    }

    public func inspect(sources: [KubeConfigSource]) -> [RuneHealthCheck] {
        inspect(sources: sources, activeContextName: nil)
    }

    /// Inspects only the explicitly selected context when supplied. Otherwise kubeconfig `current-context`
    /// is used when it can be resolved across the supplied sources.
    public func inspect(
        sources: [KubeConfigSource],
        activeContextName: String?
    ) -> [RuneHealthCheck] {
        guard !sources.isEmpty else { return [] }

        var projections: [AuthDoctorKubeconfigProjection] = []
        var unreadableCount = 0
        for source in sources {
            do {
                let content = try String(contentsOf: source.url, encoding: .utf8)
                projections.append(AuthDoctorKubeconfigProjection.parse(content, sourceURL: source.url))
            } catch {
                unreadableCount += 1
            }
        }

        let scope = inspectionScope(projections: projections, activeContextName: activeContextName)
        let providers = detectedProviders(in: scope)
        let language = RuneLanguage.current
        let providerHints = ProviderKind.allCases.filter(providers.contains).map { $0.hint(language) }
        let execEntries = scope.users.compactMap(\.exec)
        let usesExecAuth = !execEntries.isEmpty
        let canRunExternalCommands = externalCommandsAllowed()
        let nativeSubstitutionAvailable = !canRunExternalCommands
            && hasNativeSubstitution(sources: sources, activeContextName: activeContextName)
        var checks: [RuneHealthCheck] = []

        checks.append(RuneHealthCheck(
            id: "kubeconfig-files",
            title: language.text(.authDoctorKubeconfigFiles),
            status: unreadableCount == 0 ? .passed : .warning,
            message: unreadableCount == 0
                ? language.text(.authDoctorKubeconfigSourcesReadable, count: sources.count)
                : language.text(.authDoctorKubeconfigSourcesUnreadable, count: unreadableCount)
        ))

        checks.append(RuneHealthCheck(
            id: "auth-provider-profile",
            title: language.text(.authDoctorAuthProviderProfile),
            status: .passed,
            message: providerHints.isEmpty
                ? language.text(.authDoctorGenericKubeconfigProfile)
                : providerHints.joined(separator: " ")
        ))

        if usesExecAuth {
            checks.append(RuneHealthCheck(
                id: "exec-auth-profile",
                title: language.text(.authDoctorExecAuthProfile),
                status: canRunExternalCommands || nativeSubstitutionAvailable ? .passed : .warning,
                message: nativeSubstitutionAvailable
                    ? language.text(.authDoctorExecNativeReplacement)
                    : canRunExternalCommands
                    ? language.text(.authDoctorExecAuthVerifiedLive)
                    : RuneExternalCommandPolicy.disabledMessage
            ))
            if nativeSubstitutionAvailable {
                checks.append(RuneHealthCheck(
                    id: "exec-auth-tools",
                    title: language.text(.authDoctorExecAuthTools),
                    status: .passed,
                    message: language.text(.authDoctorNoExternalAuthExecutable)
                ))
            } else {
                checks.append(contentsOf: execConfigurationChecks(execEntries))
                checks.append(execToolsCheck(execEntries, externalCommandsAllowed: canRunExternalCommands))
            }
        }

        if !nativeSubstitutionAvailable {
            checks.append(contentsOf: providerLifecycleChecks(
                providers: providers,
                users: scope.users,
                externalCommandsAllowed: canRunExternalCommands
            ))
        }

        let cloudToolEntries = requiredCloudToolEntries(from: execEntries)
        if !cloudToolEntries.isEmpty, !nativeSubstitutionAvailable {
            checks.append(cloudToolsCheck(cloudToolEntries, externalCommandsAllowed: canRunExternalCommands))
        }

        if scope.clusters.contains(where: \.hasProxyURL) {
            checks.append(RuneHealthCheck(
                id: "proxy-profile",
                title: language.text(.authDoctorProxyProfile),
                status: .passed,
                message: language.text(.authDoctorProxyDetected)
            ))
        }

        if scope.clusters.contains(where: \.hasCustomCA) {
            checks.append(RuneHealthCheck(
                id: "custom-ca-profile",
                title: language.text(.authDoctorCustomCAProfile),
                status: .passed,
                message: language.text(.authDoctorCustomCADetected)
            ))
        }

        return checks
    }

    private func hasNativeSubstitution(
        sources: [KubeConfigSource],
        activeContextName: String?
    ) -> Bool {
        guard let analysis = try? KubeConfigNativeAuthAnalyzer().analyze(sources: sources) else {
            return false
        }
        let requestedName = activeContextName?.trimmingCharacters(in: .whitespacesAndNewlines)
        let targetName = requestedName?.isEmpty == false ? requestedName : analysis.currentContext
        if let targetName {
            return analysis.contexts.first(where: { $0.contextName == targetName })?.credentialRequest != nil
        }
        return analysis.contexts.count == 1 && analysis.contexts[0].credentialRequest != nil
    }

    private func inspectionScope(
        projections: [AuthDoctorKubeconfigProjection],
        activeContextName: String?
    ) -> InspectionScope {
        var contexts: [String: AuthDoctorKubeconfigProjection.Context] = [:]
        var users: [String: AuthDoctorKubeconfigProjection.User] = [:]
        var clusters: [String: AuthDoctorKubeconfigProjection.Cluster] = [:]
        var mergedCurrentContext: String?

        for projection in projections {
            if mergedCurrentContext == nil, projection.currentContext?.isEmpty == false {
                mergedCurrentContext = projection.currentContext
            }
            for context in projection.contexts where contexts[context.name] == nil {
                contexts[context.name] = context
            }
            for user in projection.users where users[user.name] == nil {
                users[user.name] = user
            }
            for cluster in projection.clusters where clusters[cluster.name] == nil {
                clusters[cluster.name] = cluster
            }
        }

        let explicitContext = activeContextName?.trimmingCharacters(in: .whitespacesAndNewlines)
        let selectedContextName = explicitContext?.isEmpty == false ? explicitContext : mergedCurrentContext
        if let selectedContextName,
           let context = contexts[selectedContextName] {
            return InspectionScope(
                users: users[context.user].map { [$0] } ?? [],
                clusters: clusters[context.cluster].map { [$0] } ?? []
            )
        }

        return InspectionScope(
            users: Array(users.values),
            clusters: Array(clusters.values)
        )
    }

    private func execConfigurationChecks(
        _ entries: [AuthDoctorKubeconfigProjection.User.Exec]
    ) -> [RuneHealthCheck] {
        let language = RuneLanguage.current
        var checks: [RuneHealthCheck] = []
        let alwaysCount = entries.filter {
            $0.interactiveMode?.caseInsensitiveCompare("Always") == .orderedSame
        }.count
        if alwaysCount > 0 {
            checks.append(RuneHealthCheck(
                id: "exec-auth-interactive-mode",
                title: language.text(.authDoctorExecAuthInteractivity),
                status: .failed,
                message: language.text(.authDoctorExecAuthRequiresInteractive)
            ))
        }

        let missingV1InteractiveMode = entries.contains { entry in
            entry.apiVersion == "client.authentication.k8s.io/v1"
                && entry.interactiveMode?.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty != false
        }
        if missingV1InteractiveMode {
            checks.append(RuneHealthCheck(
                id: "exec-auth-v1-interactive-mode",
                title: language.text(.authDoctorExecAuthV1Configuration),
                status: .failed,
                message: language.text(.authDoctorExecAuthV1MissingInteractiveMode)
            ))
        }

        let hasInvalidMode = entries.contains { entry in
            guard let mode = entry.interactiveMode?.trimmingCharacters(in: .whitespacesAndNewlines),
                  !mode.isEmpty else { return false }
            return mode != "Never" && mode != "IfAvailable" && mode != "Always"
        }
        if hasInvalidMode {
            checks.append(RuneHealthCheck(
                id: "exec-auth-invalid-interactive-mode",
                title: language.text(.authDoctorExecAuthInteractivity),
                status: .failed,
                message: language.text(.authDoctorExecAuthInvalidInteractiveMode)
            ))
        }
        return checks
    }

    private func execToolsCheck(
        _ entries: [AuthDoctorKubeconfigProjection.User.Exec],
        externalCommandsAllowed: Bool
    ) -> RuneHealthCheck {
        let language = RuneLanguage.current
        guard externalCommandsAllowed else {
            return RuneHealthCheck(
                id: "exec-auth-tools",
                title: language.text(.authDoctorExecAuthTools),
                status: .warning,
                message: language.text(.authDoctorExecAuthCommandsBlocked)
            )
        }

        let assessments = entries.map { entry in
            (entry: entry, state: executableState(for: entry.command, sourceDirectory: entry.sourceDirectory))
        }
        let missing = uniqueSafeCommandNames(assessments.filter { $0.state == .missing }.map { $0.entry.command })
        let notExecutable = uniqueSafeCommandNames(assessments.filter { $0.state == .notExecutable }.map { $0.entry.command })
        let hints = assessments
            .filter { $0.state != .available }
            .compactMap { safeInstallHint($0.entry.installHint) }
            .uniqued()

        var messages: [String] = []
        if !missing.isEmpty {
            messages.append(language.text(.authDoctorMissingExecAuthTools, ["tools": missing.joined(separator: ", ")]))
        }
        if !notExecutable.isEmpty {
            messages.append(language.text(.authDoctorExecAuthToolsNotExecutable, ["tools": notExecutable.joined(separator: ", ")]))
        }
        if !hints.isEmpty {
            messages.append(language.text(.authDoctorPluginGuidance, ["hints": hints.prefix(2).joined(separator: " ")]))
        }
        if messages.isEmpty {
            messages.append(language.text(.authDoctorExecAuthToolsFound))
        }

        return RuneHealthCheck(
            id: "exec-auth-tools",
            title: language.text(.authDoctorExecAuthTools),
            status: missing.isEmpty && notExecutable.isEmpty ? .passed : .warning,
            message: messages.joined(separator: " ")
        )
    }

    private func cloudToolsCheck(
        _ entries: [AuthDoctorKubeconfigProjection.User.Exec],
        externalCommandsAllowed: Bool
    ) -> RuneHealthCheck {
        let language = RuneLanguage.current
        guard externalCommandsAllowed else {
            return RuneHealthCheck(
                id: "cloud-login-tools",
                title: language.text(.authDoctorCloudLoginTools),
                status: .warning,
                message: language.text(.authDoctorCloudToolsBlocked)
            )
        }

        let assessments = entries.map { entry in
            (name: safeCommandName(entry.command), state: executableState(for: entry.command, sourceDirectory: entry.sourceDirectory))
        }
        let missing = assessments.filter { $0.state == .missing }.map(\.name).uniqued().sorted()
        let notExecutable = assessments.filter { $0.state == .notExecutable }.map(\.name).uniqued().sorted()
        var messages: [String] = []
        if !missing.isEmpty {
            messages.append(language.text(.authDoctorMissingOnPath, ["tools": missing.joined(separator: ", ")]))
        }
        if !notExecutable.isEmpty {
            messages.append(language.text(.authDoctorFoundNotExecutable, ["tools": notExecutable.joined(separator: ", ")]))
        }
        if messages.isEmpty {
            messages.append(language.text(.authDoctorCloudToolsFound))
        }
        return RuneHealthCheck(
            id: "cloud-login-tools",
            title: language.text(.authDoctorCloudLoginTools),
            status: missing.isEmpty && notExecutable.isEmpty ? .passed : .warning,
            message: messages.joined(separator: " ")
        )
    }

    private func providerLifecycleChecks(
        providers: Set<ProviderKind>,
        users: [AuthDoctorKubeconfigProjection.User],
        externalCommandsAllowed: Bool
    ) -> [RuneHealthCheck] {
        let language = RuneLanguage.current
        let execEntries = users.compactMap(\.exec)
        var checks: [RuneHealthCheck] = []

        if providers.contains(.eks) {
            let hasRoleHint = execEntries.contains(where: \.hasEKSRoleArgument)
            let message: String
            if !externalCommandsAllowed, !execEntries.isEmpty {
                message = language.text(.authDoctorEKSCommandsBlocked)
            } else if hasRoleHint {
                message = language.text(.authDoctorEKSRoleDetected)
            } else {
                message = language.text(.authDoctorEKSNoRoleHint)
            }
            checks.append(RuneHealthCheck(
                id: "eks-role-profile",
                title: language.text(.authDoctorEKSRoleProfile),
                status: hasRoleHint && (externalCommandsAllowed || execEntries.isEmpty) ? .passed : .warning,
                message: message
            ))
        }

        if providers.contains(.gke) {
            checks.append(providerToolCheck(
                id: "gke-auth-plugin-profile",
                title: language.text(.authDoctorGKEAuthPlugin),
                providerName: "GKE",
                command: "gke-gcloud-auth-plugin",
                configuredEntries: execEntries,
                externalCommandsAllowed: externalCommandsAllowed
            ))
        }

        if providers.contains(.aks) {
            checks.append(providerToolCheck(
                id: "aks-kubelogin-profile",
                title: language.text(.authDoctorAKSKubelogin),
                providerName: "AKS",
                command: "kubelogin",
                configuredEntries: execEntries,
                externalCommandsAllowed: externalCommandsAllowed
            ))
        }

        if providers.contains(.doks) {
            checks.append(providerToolCheck(
                id: "doks-doctl-profile",
                title: language.text(.authDoctorDOKSDoctl),
                providerName: "DOKS",
                command: "doctl",
                configuredEntries: execEntries,
                externalCommandsAllowed: externalCommandsAllowed
            ))
        }

        if providers.contains(.rancher) {
            checks.append(providerToolCheck(
                id: "rancher-cli-profile",
                title: language.text(.authDoctorRancherCLI),
                providerName: "Rancher",
                command: "rancher",
                configuredEntries: execEntries,
                externalCommandsAllowed: externalCommandsAllowed
            ))
        }

        if providers.contains(.openShift) {
            checks.append(providerToolCheck(
                id: "openshift-cli-profile",
                title: language.text(.authDoctorOpenShiftCLI),
                providerName: "OpenShift",
                command: "oc",
                configuredEntries: execEntries,
                externalCommandsAllowed: externalCommandsAllowed
            ))
        }

        if providers.contains(.oidc) {
            checks.append(oidcLifecycleCheck(users: users))
        }
        return checks
    }

    private func providerToolCheck(
        id: String,
        title: String,
        providerName: String,
        command: String,
        configuredEntries: [AuthDoctorKubeconfigProjection.User.Exec],
        externalCommandsAllowed: Bool
    ) -> RuneHealthCheck {
        let language = RuneLanguage.current
        guard externalCommandsAllowed else {
            return RuneHealthCheck(
                id: id,
                title: title,
                status: .warning,
                message: language.text(.authDoctorProviderCommandsBlocked, ["provider": providerName])
            )
        }
        let configuredEntry = configuredEntries.first { safeCommandName($0.command) == command }
        let state = configuredEntry.map {
            executableState(for: $0.command, sourceDirectory: $0.sourceDirectory)
        } ?? executableState(for: command, sourceDirectory: "")
        let message: String
        switch state {
        case .available:
            message = language.text(.authDoctorProviderToolAvailable, ["provider": providerName, "command": command])
        case .missing:
            message = language.text(.authDoctorProviderToolMissing, ["provider": providerName, "command": command])
        case .notExecutable:
            message = language.text(.authDoctorProviderToolNotExecutable, ["provider": providerName, "command": command])
        }
        return RuneHealthCheck(
            id: id,
            title: title,
            status: state == .available ? .passed : .warning,
            message: message
        )
    }

    private func oidcLifecycleCheck(users: [AuthDoctorKubeconfigProjection.User]) -> RuneHealthCheck {
        let language = RuneLanguage.current
        let expiryValues = users.compactMap(\.authExpiry)
        if expiryValues.contains(where: { value in
            guard let date = Self.parseDate(value) else { return false }
            return date <= Date()
        }) {
            return RuneHealthCheck(
                id: "oidc-token-profile",
                title: language.text(.authDoctorOIDCTokenProfile),
                status: .warning,
                message: language.text(.authDoctorOIDCExpired)
            )
        }
        if !expiryValues.isEmpty, expiryValues.contains(where: { Self.parseDate($0) == nil }) {
            return RuneHealthCheck(
                id: "oidc-token-profile",
                title: language.text(.authDoctorOIDCTokenProfile),
                status: .warning,
                message: language.text(.authDoctorOIDCUnparsableExpiry)
            )
        }
        return RuneHealthCheck(
            id: "oidc-token-profile",
            title: language.text(.authDoctorOIDCTokenProfile),
            status: .passed,
            message: expiryValues.isEmpty
                ? language.text(.authDoctorOIDCNoExpiry)
                : language.text(.authDoctorOIDCFutureExpiry)
        )
    }

    private func detectedProviders(in scope: InspectionScope) -> Set<ProviderKind> {
        var providers = Set<ProviderKind>()
        for cluster in scope.clusters {
            let server = cluster.server.lowercased()
            if server.contains("eks.amazonaws.com") { providers.insert(.eks) }
            if server.contains("container.googleapis.com") { providers.insert(.gke) }
            if server.contains("azmk8s.io") || server.contains("azure.com") { providers.insert(.aks) }
            if server.contains("digitalocean.com") { providers.insert(.doks) }
            if server.contains("rancher") { providers.insert(.rancher) }
            if server.contains("openshift") { providers.insert(.openShift) }
        }
        for user in scope.users {
            if user.authProviderName?.lowercased() == "oidc" { providers.insert(.oidc) }
            guard let command = user.exec?.command else { continue }
            switch safeCommandName(command).lowercased() {
            case "aws", "aws-iam-authenticator": providers.insert(.eks)
            case "gcloud", "gke-gcloud-auth-plugin": providers.insert(.gke)
            case "az", "kubelogin": providers.insert(.aks)
            case "doctl": providers.insert(.doks)
            case "rancher": providers.insert(.rancher)
            case "oc": providers.insert(.openShift)
            default: break
            }
        }
        return providers
    }

    private func requiredCloudToolEntries(
        from entries: [AuthDoctorKubeconfigProjection.User.Exec]
    ) -> [AuthDoctorKubeconfigProjection.User.Exec] {
        let knownTools: Set<String> = [
            "aws", "aws-iam-authenticator", "az", "kubelogin", "gcloud",
            "gke-gcloud-auth-plugin", "doctl", "rancher", "oc"
        ]
        var seen = Set<String>()
        return entries.filter { entry in
            let name = safeCommandName(entry.command)
            return knownTools.contains(name) && seen.insert(entry.command).inserted
        }
    }

    private func executableState(for command: String, sourceDirectory: String) -> ExecutableState {
        let trimmed = command.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return .missing }

        let candidates: [String]
        if trimmed.contains("/") {
            let expanded = NSString(string: trimmed).expandingTildeInPath
            if expanded.hasPrefix("/") || sourceDirectory.isEmpty {
                candidates = [expanded]
            } else {
                candidates = [URL(fileURLWithPath: sourceDirectory).appendingPathComponent(expanded).standardized.path]
            }
        } else {
            candidates = executableSearchPaths.map {
                URL(fileURLWithPath: $0).appendingPathComponent(trimmed).path
            }
        }

        var foundFile = false
        for candidate in candidates where fileExists(candidate) {
            foundFile = true
            if isExecutable(candidate) { return .available }
        }
        return foundFile ? .notExecutable : .missing
    }

    private func uniqueSafeCommandNames(_ commands: [String]) -> [String] {
        commands.map(safeCommandName).uniqued().sorted()
    }

    private func safeCommandName(_ command: String) -> String {
        let trimmed = command.trimmingCharacters(in: .whitespacesAndNewlines)
        let name = trimmed.contains("/")
            ? URL(fileURLWithPath: trimmed).lastPathComponent
            : trimmed
        let printable = name.unicodeScalars
            .filter { !CharacterSet.controlCharacters.contains($0) }
            .map(String.init)
            .joined()
        guard printable.count > 80 else { return printable }
        return String(printable.prefix(77)) + "..."
    }

    private func safeInstallHint(_ value: String?) -> String? {
        guard let value else { return nil }
        let normalized = value
            .split(whereSeparator: { $0.isWhitespace })
            .joined(separator: " ")
            .trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalized.isEmpty else { return nil }
        guard normalized.count > 240 else { return normalized }
        return String(normalized.prefix(237)) + "..."
    }

    private static func parseDate(_ value: String) -> Date? {
        var normalized = value
        if normalized.hasSuffix("z") {
            normalized = String(normalized.dropLast()) + "Z"
        }
        if let separatorIndex = normalized.firstIndex(of: "t") {
            normalized.replaceSubrange(separatorIndex...separatorIndex, with: "T")
        }
        let iso = ISO8601DateFormatter()
        iso.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let date = iso.date(from: normalized) { return date }
        iso.formatOptions = [.withInternetDateTime]
        return iso.date(from: normalized)
    }
}

private extension Sequence where Element == String {
    func uniqued() -> [String] {
        var seen = Set<String>()
        return filter { seen.insert($0).inserted }
    }
}
