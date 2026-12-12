import Foundation

enum AddClusterProviderIdentifier: String, CaseIterable, Identifiable, Sendable {
    case aks
    case eks
    case gke
    case local

    var id: String { rawValue }
}

enum AddClusterProviderExecutionMode: Sendable, Equatable {
    case externalCLI
    case nativeOnly

    init(externalCommandsAllowed: Bool) {
        self = externalCommandsAllowed ? .externalCLI : .nativeOnly
    }
}

enum AddClusterProviderFieldIdentifier: String, Sendable, Equatable {
    case clusterName
    case resourceGroup
    case subscription
    case region
    case profile
    case roleARN
    case location
    case projectID
    case awsAccessKeyID
    case awsSecretAccessKey
    case awsSessionToken
    case azureTenantID
    case azureClientID
    case azureClientSecret
    case googleServiceAccountJSON
}

enum AddClusterProviderFieldInput: Sendable, Equatable {
    case text
    case secureText
    case sensitiveJSONFile

    var isSensitive: Bool {
        switch self {
        case .text:
            return false
        case .secureText, .sensitiveJSONFile:
            return true
        }
    }
}

enum AddClusterProviderFieldRequirement: Sendable, Equatable {
    case required
    case optional
    case requiredForOptionalMethod
}

struct AddClusterProviderField: Sendable, Equatable, Identifiable {
    let id: AddClusterProviderFieldIdentifier
    let title: String
    let requirement: AddClusterProviderFieldRequirement
    let input: AddClusterProviderFieldInput
    let helpText: String?

    var isRequired: Bool {
        requirement == .required
    }

    init(
        _ id: AddClusterProviderFieldIdentifier,
        title: String,
        isRequired: Bool,
        input: AddClusterProviderFieldInput = .text,
        helpText: String? = nil
    ) {
        self.id = id
        self.title = title
        requirement = isRequired ? .required : .optional
        self.input = input
        self.helpText = helpText
    }

    init(
        _ id: AddClusterProviderFieldIdentifier,
        title: String,
        requirement: AddClusterProviderFieldRequirement,
        input: AddClusterProviderFieldInput = .text,
        helpText: String? = nil
    ) {
        self.id = id
        self.title = title
        self.requirement = requirement
        self.input = input
        self.helpText = helpText
    }
}

enum AddClusterProviderActionIdentifier: String, Sendable, Equatable {
    case runExternalCLI
    case runNativeImport
    case connectNativeCredentials
    case chooseServiceAccountJSON
    case importKubeconfig
    case copyExternalCommand
    case copyLocalSetupCommand
    case refreshContexts
    case runAuthDoctor
    case disconnectNativeCredentials

    var isCLIOnly: Bool {
        switch self {
        case .runExternalCLI, .copyExternalCommand:
            return true
        case .runNativeImport,
             .connectNativeCredentials,
             .chooseServiceAccountJSON,
             .importKubeconfig,
             .copyLocalSetupCommand,
             .refreshContexts,
             .runAuthDoctor,
             .disconnectNativeCredentials:
            return false
        }
    }
}

struct AddClusterProviderAction: Sendable, Equatable, Identifiable {
    let id: AddClusterProviderActionIdentifier
    let title: String
    let systemImage: String
    let isDestructive: Bool

    init(
        _ id: AddClusterProviderActionIdentifier,
        title: String,
        systemImage: String,
        isDestructive: Bool = false
    ) {
        self.id = id
        self.title = title
        self.systemImage = systemImage
        self.isDestructive = isDestructive
    }
}

struct AddClusterProviderPresentation: Sendable, Equatable {
    let provider: AddClusterProviderIdentifier
    let executionMode: AddClusterProviderExecutionMode
    let title: String
    let shortTitle: String
    let subtitle: String
    let note: String
    let symbolName: String
    let fields: [AddClusterProviderField]
    let primaryAction: AddClusterProviderAction
    let utilityActions: [AddClusterProviderAction]
    let showsCommandDetails: Bool
    let requiresCompatibleImportedContext: Bool

    var allowsExternalCommandExecution: Bool {
        primaryAction.id == .runExternalCLI
    }

    var exposesCLIOnlyActions: Bool {
        primaryAction.id.isCLIOnly || utilityActions.contains { $0.id.isCLIOnly }
    }

    /// Shares cluster details with the main form while keeping each input and
    /// accessibility identity unique when the optional method is expanded.
    func credentialFields(excluding sharedFields: [AddClusterProviderField]) -> [AddClusterProviderField] {
        let sharedIdentifiers = Set(sharedFields.map(\.id))
        return fields.filter { !sharedIdentifiers.contains($0.id) }
    }

    var credentialSectionTitle: String {
        guard executionMode == .nativeOnly else { return RuneLanguage.current.text(.addClusterCredentials) }
        switch provider {
        case .aks:
            return RuneLanguage.current.text(.addClusterServicePrincipal)
        case .eks:
            return RuneLanguage.current.text(.addClusterAccessKeys)
        case .gke:
            return RuneLanguage.current.text(.addClusterServiceAccount)
        case .local:
            return RuneLanguage.current.text(.addClusterCredentials)
        }
    }

    var credentialSectionDescription: String {
        guard executionMode == .nativeOnly else { return "" }
        switch provider {
        case .aks:
            return RuneLanguage.current.text(.addClusterAKSCredentialsDescription)
        case .eks:
            return RuneLanguage.current.text(.addClusterEKSCredentialsDescription)
        case .gke:
            return RuneLanguage.current.text(.addClusterGKECredentialsDescription)
        case .local:
            return ""
        }
    }

    var compactSubtitle: String {
        if provider == .local {
            return RuneLanguage.current.text(.addClusterLocalKubeconfig)
        }
        switch executionMode {
        case .externalCLI:
            return RuneLanguage.current.text(.addClusterAutomaticCLISetup)
        case .nativeOnly:
            return RuneLanguage.current.text(.addClusterKubeconfigAndAuth)
        }
    }

    var localCLISetupDescription: String {
        switch provider {
        case .aks:
            return RuneLanguage.current.text(.addClusterAKSLocalSetup)
        case .eks:
            return RuneLanguage.current.text(.addClusterEKSLocalSetup)
        case .gke:
            return RuneLanguage.current.text(.addClusterGKELocalSetup)
        case .local:
            return ""
        }
    }

    var localCLISetupCommands: [String] {
        switch provider {
        case .aks: return ["az login"]
        case .eks: return ["aws configure sso", "aws sso login --profile <profile>"]
        case .gke: return ["gcloud auth login"]
        case .local: return []
        }
    }

    var localCLISetupDocumentationURL: URL? {
        switch provider {
        case .aks:
            return URL(string: "https://learn.microsoft.com/en-us/cli/azure/authenticate-azure-cli-interactively")
        case .eks:
            return URL(string: "https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sso.html")
        case .gke:
            return URL(string: "https://cloud.google.com/kubernetes-engine/docs/how-to/cluster-access-for-kubectl")
        case .local:
            return nil
        }
    }

    func primaryAction(hasCompatibleImportedContext: Bool) -> AddClusterProviderAction {
        guard executionMode == .nativeOnly,
              requiresCompatibleImportedContext,
              !hasCompatibleImportedContext else {
            return primaryAction
        }
        return AddClusterProviderAction(
            .importKubeconfig,
            title: RuneLanguage.current.text(.addClusterImportKubeconfig),
            systemImage: "doc.badge.plus"
        )
    }

    func utilityActions(hasCompatibleImportedContext: Bool) -> [AddClusterProviderAction] {
        guard executionMode == .nativeOnly,
              requiresCompatibleImportedContext else {
            return utilityActions
        }
        if !hasCompatibleImportedContext {
            return utilityActions.filter { $0.id != .importKubeconfig }
        }
        return utilityActions.map { action in
            guard action.id == .importKubeconfig else { return action }
            return AddClusterProviderAction(
                .importKubeconfig,
                title: RuneLanguage.current.text(.addClusterImportAnother),
                systemImage: action.systemImage
            )
        }
    }

    static func resolve(
        provider: AddClusterProviderIdentifier,
        externalCommandsAllowed: Bool,
        isNativeProfileConnected: Bool = false
    ) -> AddClusterProviderPresentation {
        resolve(
            provider: provider,
            mode: AddClusterProviderExecutionMode(externalCommandsAllowed: externalCommandsAllowed),
            isNativeProfileConnected: isNativeProfileConnected
        )
    }

    static func resolve(
        provider: AddClusterProviderIdentifier,
        mode: AddClusterProviderExecutionMode,
        isNativeProfileConnected: Bool = false
    ) -> AddClusterProviderPresentation {
        if provider == .local {
            return localPresentation(mode: mode)
        }

        switch mode {
        case .externalCLI:
            return externalCLIPresentation(provider: provider)
        case .nativeOnly:
            return nativePresentation(
                provider: provider,
                isNativeProfileConnected: isNativeProfileConnected
            )
        }
    }

    private static func externalCLIPresentation(
        provider: AddClusterProviderIdentifier
    ) -> AddClusterProviderPresentation {
        let language = RuneLanguage.current
        let fields: [AddClusterProviderField]
        let subtitle: String
        let note: String

        switch provider {
        case .aks:
            subtitle = language.text(.addClusterCLIAutomaticKubeconfig, ["cli": "Azure CLI"])
            note = language.text(.addClusterSignedInCLINote, ["cli": "Azure CLI"])
            fields = [
                AddClusterProviderField(.clusterName, title: language.text(.addClusterFieldClusterName), isRequired: true),
                AddClusterProviderField(.resourceGroup, title: language.text(.addClusterFieldResourceGroup), isRequired: true),
                AddClusterProviderField(
                    .subscription,
                    title: language.text(.addClusterFieldSubscriptionIDOrName),
                    isRequired: false,
                    helpText: language.text(.addClusterSubscriptionHelp)
                )
            ]
        case .eks:
            subtitle = language.text(.addClusterCLIAutomaticKubeconfig, ["cli": "AWS CLI"])
            note = language.text(.addClusterEKSNote)
            fields = [
                AddClusterProviderField(.clusterName, title: language.text(.addClusterFieldClusterName), isRequired: true),
                AddClusterProviderField(.region, title: language.text(.addClusterFieldRegion), isRequired: true),
                AddClusterProviderField(.profile, title: language.text(.addClusterFieldAWSProfile), isRequired: false),
                AddClusterProviderField(.roleARN, title: language.text(.addClusterFieldRoleARN), isRequired: false)
            ]
        case .gke:
            subtitle = language.text(.addClusterCLIAutomaticKubeconfig, ["cli": "Google Cloud CLI"])
            note = language.text(.addClusterSignedInCLINote, ["cli": "Google Cloud CLI"])
            fields = [
                AddClusterProviderField(.clusterName, title: language.text(.addClusterFieldClusterName), isRequired: true),
                AddClusterProviderField(.location, title: language.text(.addClusterFieldLocation), isRequired: true),
                AddClusterProviderField(.projectID, title: language.text(.addClusterFieldProjectID), isRequired: true)
            ]
        case .local:
            return localPresentation(mode: .externalCLI)
        }

        return AddClusterProviderPresentation(
            provider: provider,
            executionMode: .externalCLI,
            title: provider.title,
            shortTitle: provider.shortTitle,
            subtitle: subtitle,
            note: note,
            symbolName: provider.symbolName,
            fields: fields,
            primaryAction: AddClusterProviderAction(
                .runExternalCLI,
                title: language.text(.addClusterAddCluster),
                systemImage: "icloud.and.arrow.down"
            ),
            utilityActions: [
                AddClusterProviderAction(.importKubeconfig, title: language.text(.addClusterImportFile), systemImage: "doc.badge.plus"),
                AddClusterProviderAction(.copyExternalCommand, title: language.text(.copy), systemImage: "doc.on.doc"),
                AddClusterProviderAction(.refreshContexts, title: language.text(.refresh), systemImage: "arrow.clockwise"),
                AddClusterProviderAction(.runAuthDoctor, title: language.text(.addClusterDoctor), systemImage: "stethoscope")
            ],
            showsCommandDetails: true,
            requiresCompatibleImportedContext: false
        )
    }

    private static func nativePresentation(
        provider: AddClusterProviderIdentifier,
        isNativeProfileConnected _: Bool
    ) -> AddClusterProviderPresentation {
        let language = RuneLanguage.current
        let fields: [AddClusterProviderField]
        let subtitle: String
        let note: String
        let primaryAction: AddClusterProviderAction

        switch provider {
        case .aks:
            subtitle = language.text(.addClusterNativeSubtitle)
            note = language.text(.addClusterAKSNativeNote)
            fields = [
                AddClusterProviderField(.clusterName, title: language.text(.addClusterFieldClusterName), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.resourceGroup, title: language.text(.addClusterFieldResourceGroup), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.subscription, title: language.text(.addClusterFieldSubscriptionID), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.azureTenantID, title: language.text(.addClusterFieldTenantID), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.azureClientID, title: language.text(.addClusterFieldClientID), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(
                    .azureClientSecret,
                    title: language.text(.addClusterFieldClientSecret),
                    requirement: .requiredForOptionalMethod,
                    input: .secureText
                )
            ]
            primaryAction = AddClusterProviderAction(
                .importKubeconfig,
                title: language.text(.addClusterImportKubeconfig),
                systemImage: "doc.badge.plus"
            )
        case .eks:
            subtitle = language.text(.addClusterNativeSubtitle)
            note = language.text(.addClusterEKSNativeNote)
            fields = [
                AddClusterProviderField(.clusterName, title: language.text(.addClusterFieldClusterName), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.region, title: language.text(.addClusterFieldRegion), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.awsAccessKeyID, title: language.text(.addClusterFieldAccessKeyID), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(
                    .awsSecretAccessKey,
                    title: language.text(.addClusterFieldSecretAccessKey),
                    requirement: .requiredForOptionalMethod,
                    input: .secureText
                ),
                AddClusterProviderField(
                    .awsSessionToken,
                    title: language.text(.addClusterFieldSessionToken),
                    isRequired: false,
                    input: .secureText
                )
            ]
            primaryAction = AddClusterProviderAction(
                .importKubeconfig,
                title: language.text(.addClusterImportKubeconfig),
                systemImage: "doc.badge.plus"
            )
        case .gke:
            subtitle = language.text(.addClusterNativeSubtitle)
            note = language.text(.addClusterGKENativeNote)
            fields = [
                AddClusterProviderField(.clusterName, title: language.text(.addClusterFieldClusterName), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.location, title: language.text(.addClusterFieldLocation), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(.projectID, title: language.text(.addClusterFieldProjectID), requirement: .requiredForOptionalMethod),
                AddClusterProviderField(
                    .googleServiceAccountJSON,
                    title: language.text(.addClusterFieldCredentialsJSON),
                    requirement: .requiredForOptionalMethod,
                    input: .sensitiveJSONFile
                )
            ]
            primaryAction = AddClusterProviderAction(
                .importKubeconfig,
                title: language.text(.addClusterImportKubeconfig),
                systemImage: "doc.badge.plus"
            )
        case .local:
            return localPresentation(mode: .nativeOnly)
        }

        let utilityActions: [AddClusterProviderAction]
        switch provider {
        case .aks:
            utilityActions = [
                AddClusterProviderAction(
                    .runNativeImport,
                    title: language.text(.addClusterImportWithServicePrincipal),
                    systemImage: "key.fill"
                ),
                AddClusterProviderAction(.refreshContexts, title: language.text(.refresh), systemImage: "arrow.clockwise"),
                AddClusterProviderAction(.runAuthDoctor, title: language.text(.addClusterDoctor), systemImage: "stethoscope")
            ]
        case .eks:
            utilityActions = [
                AddClusterProviderAction(
                    .runNativeImport,
                    title: language.text(.addClusterImportWithAccessKeys),
                    systemImage: "key.fill"
                ),
                AddClusterProviderAction(.refreshContexts, title: language.text(.refresh), systemImage: "arrow.clockwise"),
                AddClusterProviderAction(.runAuthDoctor, title: language.text(.addClusterDoctor), systemImage: "stethoscope")
            ]
        case .gke:
            utilityActions = [
                AddClusterProviderAction(
                    .chooseServiceAccountJSON,
                    title: language.text(.addClusterImportWithServiceAccount),
                    systemImage: "key.fill"
                ),
                AddClusterProviderAction(.refreshContexts, title: language.text(.refresh), systemImage: "arrow.clockwise"),
                AddClusterProviderAction(.runAuthDoctor, title: language.text(.addClusterDoctor), systemImage: "stethoscope")
            ]
        case .local:
            utilityActions = []
        }
        return AddClusterProviderPresentation(
            provider: provider,
            executionMode: .nativeOnly,
            title: provider.title,
            shortTitle: provider.shortTitle,
            subtitle: subtitle,
            note: note,
            symbolName: provider.symbolName,
            fields: fields,
            primaryAction: primaryAction,
            utilityActions: utilityActions,
            showsCommandDetails: false,
            requiresCompatibleImportedContext: false
        )
    }

    private static func localPresentation(
        mode: AddClusterProviderExecutionMode
    ) -> AddClusterProviderPresentation {
        let language = RuneLanguage.current
        return AddClusterProviderPresentation(
            provider: .local,
            executionMode: mode,
            title: AddClusterProviderIdentifier.local.title,
            shortTitle: AddClusterProviderIdentifier.local.shortTitle,
            subtitle: "kind, k3s, k3d, minikube, Docker, OpenShift",
            note: language.text(.addClusterLocalNote),
            symbolName: AddClusterProviderIdentifier.local.symbolName,
            fields: [],
            primaryAction: AddClusterProviderAction(
                .importKubeconfig,
                title: language.text(.addClusterImport),
                systemImage: "doc.badge.plus"
            ),
            utilityActions: [
                AddClusterProviderAction(
                    .copyLocalSetupCommand,
                    title: language.text(.copy),
                    systemImage: "doc.on.doc"
                ),
                AddClusterProviderAction(.refreshContexts, title: language.text(.refresh), systemImage: "arrow.clockwise"),
                AddClusterProviderAction(.runAuthDoctor, title: language.text(.addClusterDoctor), systemImage: "stethoscope")
            ],
            showsCommandDetails: true,
            requiresCompatibleImportedContext: false
        )
    }
}

extension AddClusterProviderIdentifier {
    var title: String {
        switch self {
        case .aks: return "Microsoft AKS"
        case .eks: return "Amazon EKS"
        case .gke: return "Google GKE"
        case .local: return RuneLanguage.current.text(.addClusterLocalCluster)
        }
    }

    var shortTitle: String {
        switch self {
        case .aks: return "AKS"
        case .eks: return "EKS"
        case .gke: return "GKE"
        case .local: return RuneLanguage.current.text(.addClusterLocal)
        }
    }

    var cloudCLIName: String? {
        switch self {
        case .aks: return "Azure CLI"
        case .eks: return "AWS CLI"
        case .gke: return "Google Cloud CLI"
        case .local: return nil
        }
    }

    var symbolName: String {
        switch self {
        case .aks: return "square.grid.3x3.fill"
        case .eks: return "shippingbox.fill"
        case .gke: return "hexagon.fill"
        case .local: return "laptopcomputer"
        }
    }
}
