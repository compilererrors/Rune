import Foundation
import RuneCore
import RuneSecurity

public struct AddClusterImportReviewFailure {
    public let message: String
    public let checks: [RuneHealthCheck]
    /// The first blocking issues, so the message can be written again in English for support.
    public var issues: [KubeConfigImportIssue] = []
}

public struct AddClusterCloudImportDiagnostic: Equatable {
    public enum RecoveryAction: Equatable {
        case signInToAzure
    }

    public let title: String
    public let classification: String
    public let message: String
    public let operationShape: String
    public let nextAction: String
    public let documentationTitle: String
    public let documentationURL: URL
    public let recoveryAction: RecoveryAction?
    /// The same diagnostic in English when it was made in another language.
    public var supportText: SupportText? = nil

    public var commandShape: String { operationShape }

    /// What support bundles and logs record: always English.
    public struct SupportText: Equatable {
        public let title: String
        public let classification: String
        public let message: String
        public let operationShape: String
        public let nextAction: String
    }

    public var supportFields: SupportText {
        supportText ?? SupportText(
            title: title,
            classification: classification,
            message: message,
            operationShape: operationShape,
            nextAction: nextAction
        )
    }
}

public enum AddClusterCloudImportWorkflow {
    /// Status texts the Add Cluster panel asks for on every refresh, made
    /// once per language. Indexed by `providerIndex`.
    private final class ProviderTexts {
        let running: [String]
        let imported: [String]
        let loginCheckTitle: [String]
        let loginCheckMessage: String
        let failed: String

        init(running: [String], imported: [String], loginCheckTitle: [String], loginCheckMessage: String, failed: String) {
            self.running = running
            self.imported = imported
            self.loginCheckTitle = loginCheckTitle
            self.loginCheckMessage = loginCheckMessage
            self.failed = failed
        }
    }

    private static let providerTexts = RuneLanguageMemo { language in
        func each(_ key: RuneLocalizedStringKey) -> [String] {
            [CloudKubeConfigProvider.aks, .eks, .gke].map { language.text(key, ["provider": providerCode($0)]) }
        }
        return ProviderTexts(
            running: each(.cloudImportRunningStatus),
            imported: each(.cloudImportImportedStatus),
            loginCheckTitle: each(.cloudImportCloudLoginCheckTitle),
            loginCheckMessage: language.text(.cloudImportLoginFailureCheckMessage),
            failed: language.text(.cloudImportFailedStatus)
        )
    }

    private static func providerIndex(_ provider: CloudKubeConfigProvider) -> Int {
        switch provider {
        case .aks: return 0
        case .eks: return 1
        case .gke: return 2
        }
    }

    public static func runningStatus(for provider: CloudKubeConfigProvider) -> String {
        providerTexts.value().running[providerIndex(provider)]
    }

    public static func importedStatus(for provider: CloudKubeConfigProvider) -> String {
        providerTexts.value().imported[providerIndex(provider)]
    }

    public static func readyForReviewStatus(for provider: CloudKubeConfigProvider) -> String {
        text(.cloudImportReadyForReviewStatus, ["cli": providerTitle(provider)])
    }

    public static func nativeReadyForReviewStatus(for provider: CloudKubeConfigProvider) -> String {
        text(.cloudImportNativeReadyForReviewStatus, ["provider": nativeProviderTitle(provider)])
    }

    public static func nativeCancelledStatus(for provider: CloudKubeConfigProvider) -> String {
        text(.cloudImportNativeCancelledStatus, ["provider": nativeProviderTitle(provider)])
    }

    public static func failedStatus() -> String {
        providerTexts.value().failed
    }

    public static func diagnostic(for error: Error, provider: CloudKubeConfigProvider) -> AddClusterCloudImportDiagnostic {
        withSupportText { makeDiagnostic(for: error, provider: provider) }
    }

    /// Adds the English twin that support bundles and logs record.
    private static func withSupportText(
        _ make: () -> AddClusterCloudImportDiagnostic
    ) -> AddClusterCloudImportDiagnostic {
        var diagnostic = make()
        guard RuneLanguage.current != .english else { return diagnostic }
        diagnostic.supportText = RuneLanguage.inEnglish(make).supportFields
        return diagnostic
    }

    private static func makeDiagnostic(for error: Error, provider: CloudKubeConfigProvider) -> AddClusterCloudImportDiagnostic {
        let title: String
        let classification: String
        let message: String
        let nextAction: String
        var recoveryAction: AddClusterCloudImportDiagnostic.RecoveryAction? = nil

        if let error = error as? CloudKubeConfigImportError {
            switch error {
            case .missingRequiredField(let field):
                title = text(.cloudImportMissingFieldTitle)
                classification = text(.cloudImportMissingFieldClassification)
                message = text(.cloudImportMissingFieldMessage, ["field": localizedFieldName(field)])
                nextAction = text(.cloudImportMissingFieldNextAction)
            case .externalCommandsUnavailable:
                title = text(.cloudImportCLIUnavailableTitle)
                classification = text(.cloudImportCLIUnavailableClassification)
                message = text(.cloudImportCLIUnavailableMessage)
                nextAction = text(.cloudImportCLIUnavailableNextAction)
            case .commandFailed(_, let exitCode, let output):
                if let providerFailure = providerCommandFailureDiagnostic(
                    provider: provider,
                    exitCode: exitCode,
                    output: output
                ) {
                    title = providerFailure.title
                    classification = providerFailure.classification
                    message = providerFailure.message
                    nextAction = providerFailure.nextAction
                    recoveryAction = providerFailure.recoveryAction
                } else {
                    title = text(.cloudImportCLIFailedTitle)
                    classification = text(.cloudImportExitCodeClassification, ["code": "\(exitCode)"])
                    message = text(.cloudImportCLIFailedMessage, ["cli": providerTitle(provider)])
                    nextAction = text(.cloudImportCLIFailedNextAction)
                }
            case .commandTimedOut(_, let timeoutSeconds, _):
                title = text(.cloudImportCLITimedOutTitle)
                classification = text(.cloudImportTimeoutClassification, ["seconds": "\(timeoutSeconds)"])
                message = text(.cloudImportCLITimedOutMessage, ["cli": providerTitle(provider)])
                nextAction = text(.cloudImportCLITimedOutNextAction)
            case .noKubeconfigDiscovered:
                title = text(.cloudImportNoKubeconfigTitle)
                classification = text(.cloudImportNoKubeconfigClassification)
                message = text(.cloudImportNoKubeconfigMessage, ["cli": providerTitle(provider)])
                nextAction = text(.cloudImportNoKubeconfigNextAction)
            }
        } else {
            title = text(.cloudImportFailedTitle)
            classification = text(.cloudImportProviderImportFailedClassification)
            message = text(.cloudImportProviderImportFailedMessage)
            nextAction = text(.cloudImportProviderImportFailedNextAction)
        }

        return AddClusterCloudImportDiagnostic(
            title: title,
            classification: classification,
            message: message,
            operationShape: commandShape(for: provider),
            nextAction: nextAction,
            documentationTitle: documentationTitle(for: provider),
            documentationURL: documentationURL(for: provider),
            recoveryAction: recoveryAction
        )
    }

    public static func nativeDiagnostic(
        for error: Error,
        provider: CloudKubeConfigProvider
    ) -> AddClusterCloudImportDiagnostic {
        withSupportText { makeNativeDiagnostic(for: error, provider: provider) }
    }

    private static func makeNativeDiagnostic(
        for error: Error,
        provider: CloudKubeConfigProvider
    ) -> AddClusterCloudImportDiagnostic {
        let failure = nativeFailurePresentation(for: error, provider: provider)
        return AddClusterCloudImportDiagnostic(
            title: failure.title,
            classification: failure.classification,
            message: failure.message,
            operationShape: nativeOperationShape(for: provider),
            nextAction: failure.nextAction,
            documentationTitle: documentationTitle(for: provider),
            documentationURL: documentationURL(for: provider),
            recoveryAction: nil
        )
    }

    public static func blockedReviewDiagnostic(
        for provider: CloudKubeConfigProvider,
        failure: AddClusterImportReviewFailure
    ) -> AddClusterCloudImportDiagnostic {
        withSupportText {
            makeBlockedReviewDiagnostic(for: provider, failure: failure)
        }
    }

    private static func makeBlockedReviewDiagnostic(
        for provider: CloudKubeConfigProvider,
        failure: AddClusterImportReviewFailure
    ) -> AddClusterCloudImportDiagnostic {
        AddClusterCloudImportDiagnostic(
            title: text(.cloudImportKubeconfigRejectedTitle),
            classification: text(.cloudImportReviewFailedClassification),
            message: failure.issues.isEmpty
                ? failure.message
                : blockingImportErrorMessage(for: Array(failure.issues.prefix(3))),
            operationShape: commandShape(for: provider),
            nextAction: text(.cloudImportKubeconfigRejectedNextAction),
            documentationTitle: documentationTitle(for: provider),
            documentationURL: documentationURL(for: provider),
            recoveryAction: nil
        )
    }

    public static func azureSignInDiagnostic(for error: Error) -> AddClusterCloudImportDiagnostic {
        withSupportText { makeAzureSignInDiagnostic(for: error) }
    }

    private static func makeAzureSignInDiagnostic(for error: Error) -> AddClusterCloudImportDiagnostic {
        let timedOut: Bool
        if let signInError = error as? AzureCLISignInError,
           case .timedOut = signInError {
            timedOut = true
        } else {
            timedOut = false
        }
        return AddClusterCloudImportDiagnostic(
            title: timedOut ? text(.cloudImportAzureSignInTimedOutTitle) : text(.cloudImportAzureSignInUnfinishedTitle),
            classification: timedOut
                ? text(.cloudImportSignInTimeoutClassification)
                : text(.cloudImportSignInFailedClassification),
            message: timedOut
                ? text(.cloudImportAzureSignInTimedOutMessage)
                : text(.cloudImportAzureSignInFailedMessage),
            operationShape: commandShape(for: .aks),
            nextAction: text(.cloudImportAzureSignInNextAction),
            documentationTitle: documentationTitle(for: .aks),
            documentationURL: documentationURL(for: .aks),
            recoveryAction: .signInToAzure
        )
    }

    private struct NativeFailurePresentation {
        let title: String
        let classification: String
        let message: String
        let nextAction: String
    }

    private static func nativeFailurePresentation(
        for error: Error,
        provider: CloudKubeConfigProvider
    ) -> NativeFailurePresentation {
        switch provider {
        case .aks:
            if let error = error as? AKSNativeClusterImportError {
                return aksNativeFailurePresentation(for: error)
            }
        case .eks:
            if let error = error as? AWSEKSClusterImportError {
                return eksNativeFailurePresentation(for: error)
            }
            if let error = error as? AWSEKSNativeAuthError {
                return eksNativeAuthFailurePresentation(for: error)
            }
        case .gke:
            if let error = error as? GKENativeClusterImportError {
                return gkeNativeFailurePresentation(for: error)
            }
            if let error = error as? GCPServiceAccountAuthError {
                return gkeCredentialFailurePresentation(for: error)
            }
        }

        return NativeFailurePresentation(
            title: text(.cloudImportNativeImportFailed),
            classification: text(.cloudImportNativeImportFailed),
            message: text(.cloudImportNativeConnectionFailedMessage, ["provider": nativeProviderTitle(provider)]),
            nextAction: nativeDefaultNextAction(for: provider)
        )
    }

    private static func aksNativeFailurePresentation(
        for error: AKSNativeClusterImportError
    ) -> NativeFailurePresentation {
        switch error {
        case .invalidRequest:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidDetailsTitle, ["provider": "AKS"]),
                classification: text(.cloudImportInvalidInputClassification),
                message: text(.cloudImportAKSInvalidRequestMessage),
                nextAction: text(.cloudImportAKSInvalidRequestNextAction)
            )
        case .invalidCredentials:
            return NativeFailurePresentation(
                title: text(.cloudImportAzureAuthFailedTitle),
                classification: text(.cloudImportAuthenticationFailedClassification),
                message: text(.cloudImportAzureInvalidCredentialsMessage),
                nextAction: text(.cloudImportAzureCheckSecretNextAction)
            )
        case let .authenticationFailed(statusCode, _):
            return nativeAuthenticationFailurePresentation(
                title: text(.cloudImportAzureAuthFailedTitle),
                providerTitle: "Microsoft Entra ID",
                statusCode: statusCode,
                message: text(.cloudImportEntraRejectedMessage),
                nextAction: text(.cloudImportAzureCheckSecretNextAction)
            )
        case let .clusterRequestFailed(statusCode, _):
            if statusCode == 401 {
                return nativeAuthenticationFailurePresentation(
                    title: text(.cloudImportAzureAuthFailedTitle),
                    providerTitle: "Azure Resource Manager",
                    statusCode: statusCode,
                    message: text(.cloudImportARMRejectedMessage),
                    nextAction: text(.cloudImportAzureCheckSecretNextAction)
                )
            }
            if statusCode == 403 {
                return NativeFailurePresentation(
                    title: text(.cloudImportPermissionDeniedTitle, ["provider": "AKS"]),
                    classification: text(.cloudImportAuthorizationFailedClassification),
                    message: text(.cloudImportAKSPermissionDeniedMessage),
                    nextAction: text(.cloudImportAKSGrantAccessNextAction)
                )
            }
            if statusCode == 404 {
                return NativeFailurePresentation(
                    title: text(.cloudImportClusterNotFoundTitle, ["provider": "AKS"]),
                    classification: text(.cloudImportClusterNotFoundClassification),
                    message: text(.cloudImportAKSNotFoundMessage),
                    nextAction: text(.cloudImportAKSNotFoundNextAction)
                )
            }
            return rejectedNativeRequestPresentation(
                providerTitle: "Microsoft AKS",
                statusCode: statusCode,
                nextAction: text(.cloudImportCheckServiceHealthNextAction, ["provider": "Azure"])
            )
        case .transport:
            return NativeFailurePresentation(
                title: text(.cloudImportAzureConnectionFailedTitle),
                classification: text(.cloudImportNetworkFailureClassification),
                message: text(.cloudImportAzureTransportMessage),
                nextAction: text(.cloudImportAzureTransportNextAction)
            )
        case .tenantMismatch:
            return NativeFailurePresentation(
                title: text(.cloudImportAKSTenantMismatchTitle),
                classification: text(.cloudImportTenantMismatchClassification),
                message: text(.cloudImportAKSTenantMismatchMessage),
                nextAction: text(.cloudImportAKSTenantMismatchNextAction)
            )
        case .invalidEndpoint,
             .responseTooLarge,
             .invalidProviderResponse,
             .invalidKubeConfig,
             .incompatibleKubeConfig:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidResponseTitle, ["provider": "AKS"]),
                classification: text(.cloudImportProviderResponseRejectedClassification),
                message: text(.cloudImportAKSInvalidResponseMessage),
                nextAction: text(.cloudImportInvalidResponseNextAction)
            )
        }
    }

    private static func eksNativeFailurePresentation(
        for error: AWSEKSClusterImportError
    ) -> NativeFailurePresentation {
        switch error {
        case .invalidClusterName, .invalidRegion:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidDetailsTitle, ["provider": "EKS"]),
                classification: text(.cloudImportInvalidInputClassification),
                message: text(.cloudImportEKSInvalidDetailsMessage),
                nextAction: text(.cloudImportEKSCheckNameRegionNextAction)
            )
        case .unsupportedPartition:
            return NativeFailurePresentation(
                title: text(.cloudImportAWSPartitionUnsupportedTitle),
                classification: text(.cloudImportUnsupportedEnvironmentClassification),
                message: text(.cloudImportAWSPartitionUnsupportedMessage),
                nextAction: text(.cloudImportAWSPartitionUnsupportedNextAction)
            )
        case .networkFailure:
            return NativeFailurePresentation(
                title: text(.cloudImportAWSConnectionFailedTitle),
                classification: text(.cloudImportNetworkFailureClassification),
                message: text(.cloudImportEKSNetworkMessage),
                nextAction: text(.cloudImportEKSNetworkNextAction)
            )
        case .authenticationFailed:
            return NativeFailurePresentation(
                title: text(.cloudImportAWSAuthFailedTitle),
                classification: text(.cloudImportAuthenticationFailedClassification),
                message: text(.cloudImportEKSAuthFailedMessage),
                nextAction: text(.cloudImportAWSCheckKeysNextAction)
            )
        case .accessDenied:
            return NativeFailurePresentation(
                title: text(.cloudImportPermissionDeniedTitle, ["provider": "EKS"]),
                classification: text(.cloudImportAuthorizationFailedClassification),
                message: text(.cloudImportEKSAccessDeniedMessage),
                nextAction: text(.cloudImportGrantPermissionNextAction, ["permission": "eks:DescribeCluster"])
            )
        case .clusterNotFound:
            return NativeFailurePresentation(
                title: text(.cloudImportClusterNotFoundTitle, ["provider": "EKS"]),
                classification: text(.cloudImportClusterNotFoundClassification),
                message: text(.cloudImportEKSNotFoundMessage),
                nextAction: text(.cloudImportEKSNotFoundNextAction)
            )
        case let .requestRejected(statusCode):
            return rejectedNativeRequestPresentation(
                providerTitle: "Amazon EKS",
                statusCode: statusCode,
                nextAction: text(.cloudImportCheckServiceHealthNextAction, ["provider": "AWS"])
            )
        case .clusterNotReady:
            return NativeFailurePresentation(
                title: text(.cloudImportEKSNotReadyTitle),
                classification: text(.cloudImportClusterUnavailableClassification),
                message: text(.cloudImportEKSNotReadyMessage),
                nextAction: text(.cloudImportEKSNotReadyNextAction)
            )
        case .invalidHTTPResponse,
             .responseTooLarge,
             .invalidClusterResponse,
             .invalidClusterEndpoint,
             .invalidCertificateAuthority:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidResponseTitle, ["provider": "EKS"]),
                classification: text(.cloudImportProviderResponseRejectedClassification),
                message: text(.cloudImportUnsafeResponseMessage, ["provider": "Amazon EKS"]),
                nextAction: text(.cloudImportInvalidResponseNextAction)
            )
        }
    }

    private static func eksNativeAuthFailurePresentation(
        for error: AWSEKSNativeAuthError
    ) -> NativeFailurePresentation {
        switch error {
        case .invalidCredentials:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidAWSCredentialsTitle),
                classification: text(.cloudImportAuthenticationFailedClassification),
                message: text(.cloudImportInvalidAWSCredentialsMessage),
                nextAction: text(.cloudImportAWSCheckKeysNextAction)
            )
        case .expiredCredentials:
            return NativeFailurePresentation(
                title: text(.cloudImportAWSCredentialsExpiredTitle),
                classification: text(.cloudImportSessionExpiredClassification),
                message: text(.cloudImportAWSCredentialsExpiredMessage),
                nextAction: text(.cloudImportAWSCredentialsExpiredNextAction)
            )
        case .missingRegion,
             .invalidRegion,
             .missingClusterIdentifier,
             .conflictingClusterIdentifiers,
             .invalidClusterIdentifier:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidDetailsTitle, ["provider": "EKS"]),
                classification: text(.cloudImportInvalidInputClassification),
                message: text(.cloudImportEKSInvalidIdentifierMessage),
                nextAction: text(.cloudImportEKSCheckNameRegionNextAction)
            )
        case .missingOptionValue,
             .duplicateOption,
             .unsupportedOption,
             .unsupportedArgument,
             .unsupportedRoleAssumption,
             .customEndpointUnsupported,
             .unsupportedPartition,
             .tokenTooLarge:
            return NativeFailurePresentation(
                title: text(.cloudImportAWSNativeUnsupportedTitle),
                classification: text(.cloudImportUnsupportedConfigurationClassification),
                message: text(.cloudImportAWSNativeUnsupportedMessage),
                nextAction: text(.cloudImportAWSNativeUnsupportedNextAction)
            )
        }
    }

    private static func gkeNativeFailurePresentation(
        for error: GKENativeClusterImportError
    ) -> NativeFailurePresentation {
        switch error {
        case .missingRequiredField, .invalidResourceIdentifier:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidDetailsTitle, ["provider": "GKE"]),
                classification: text(.cloudImportInvalidInputClassification),
                message: text(.cloudImportGKEInvalidDetailsMessage),
                nextAction: text(.cloudImportGKECheckDetailsNextAction)
            )
        case .authenticationFailed:
            return NativeFailurePresentation(
                title: text(.cloudImportGoogleAuthFailedTitle),
                classification: text(.cloudImportAuthenticationFailedClassification),
                message: text(.cloudImportGKEAuthFailedMessage),
                nextAction: text(.cloudImportGKEAuthFailedNextAction)
            )
        case .networkFailure:
            return NativeFailurePresentation(
                title: text(.cloudImportGoogleCloudConnectionFailedTitle),
                classification: text(.cloudImportNetworkFailureClassification),
                message: text(.cloudImportGKENetworkMessage),
                nextAction: text(.cloudImportGKENetworkNextAction)
            )
        case let .requestRejected(statusCode):
            if statusCode == 403 {
                return NativeFailurePresentation(
                    title: text(.cloudImportPermissionDeniedTitle, ["provider": "GKE"]),
                    classification: text(.cloudImportAuthorizationFailedClassification),
                    message: text(.cloudImportGKEAccessDeniedMessage),
                    nextAction: text(.cloudImportGrantPermissionNextAction, ["permission": "container.clusters.get"])
                )
            }
            if statusCode == 404 {
                return NativeFailurePresentation(
                    title: text(.cloudImportClusterNotFoundTitle, ["provider": "GKE"]),
                    classification: text(.cloudImportClusterNotFoundClassification),
                    message: text(.cloudImportGKENotFoundMessage),
                    nextAction: text(.cloudImportGKECheckDetailsNextAction)
                )
            }
            return rejectedNativeRequestPresentation(
                providerTitle: "Google GKE",
                statusCode: statusCode,
                nextAction: text(.cloudImportCheckServiceHealthNextAction, ["provider": "Google Cloud"])
            )
        case .invalidHTTPResponse,
             .responseTooLarge,
             .invalidClusterResponse,
             .invalidClusterEndpoint,
             .invalidCertificateAuthority:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidResponseTitle, ["provider": "GKE"]),
                classification: text(.cloudImportProviderResponseRejectedClassification),
                message: text(.cloudImportUnsafeResponseMessage, ["provider": "Google Cloud"]),
                nextAction: text(.cloudImportInvalidResponseNextAction)
            )
        }
    }

    private static func gkeCredentialFailurePresentation(
        for error: GCPServiceAccountAuthError
    ) -> NativeFailurePresentation {
        switch error {
        case .invalidJSON,
             .unsupportedCredentialType,
             .missingRequiredField,
             .invalidClientEmail,
             .invalidPrivateKey,
             .invalidTokenURI,
             .signingFailed:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidGoogleCredentialTitle),
                classification: text(.cloudImportCredentialRejectedClassification),
                message: text(.cloudImportInvalidGoogleCredentialMessage),
                nextAction: text(.cloudImportInvalidGoogleCredentialNextAction)
            )
        case .networkFailure:
            return NativeFailurePresentation(
                title: text(.cloudImportGoogleOAuthConnectionFailedTitle),
                classification: text(.cloudImportNetworkFailureClassification),
                message: text(.cloudImportGoogleOAuthNetworkMessage),
                nextAction: text(.cloudImportGoogleOAuthNetworkNextAction)
            )
        case let .tokenEndpointRejected(statusCode):
            return nativeAuthenticationFailurePresentation(
                title: text(.cloudImportGoogleAuthFailedTitle),
                providerTitle: "Google OAuth",
                statusCode: statusCode,
                message: text(.cloudImportGoogleOAuthRejectedMessage),
                nextAction: text(.cloudImportGoogleOAuthRejectedNextAction)
            )
        case .invalidHTTPResponse, .responseTooLarge, .invalidTokenResponse:
            return NativeFailurePresentation(
                title: text(.cloudImportInvalidGoogleOAuthResponseTitle),
                classification: text(.cloudImportProviderResponseRejectedClassification),
                message: text(.cloudImportInvalidGoogleOAuthResponseMessage),
                nextAction: text(.cloudImportInvalidGoogleOAuthResponseNextAction)
            )
        }
    }

    private static func nativeAuthenticationFailurePresentation(
        title: String,
        providerTitle: String,
        statusCode: Int,
        message: String,
        nextAction: String
    ) -> NativeFailurePresentation {
        if (400...403).contains(statusCode) {
            return NativeFailurePresentation(
                title: title,
                classification: text(.cloudImportAuthenticationFailedClassification),
                message: message,
                nextAction: nextAction
            )
        }
        return rejectedNativeRequestPresentation(
            providerTitle: providerTitle,
            statusCode: statusCode,
            nextAction: text(.cloudImportCheckProviderHealthNextAction)
        )
    }

    private static func rejectedNativeRequestPresentation(
        providerTitle: String,
        statusCode: Int,
        nextAction: String
    ) -> NativeFailurePresentation {
        let safeStatusCode = (100...599).contains(statusCode) ? statusCode : 0
        if safeStatusCode == 429 {
            return NativeFailurePresentation(
                title: text(.cloudImportThrottledTitle),
                classification: "HTTP 429",
                message: text(.cloudImportThrottledMessage, ["provider": providerTitle]),
                nextAction: text(.cloudImportThrottledNextAction)
            )
        }
        if (500...599).contains(safeStatusCode) {
            return NativeFailurePresentation(
                title: text(.cloudImportProviderUnavailableTitle),
                classification: "HTTP \(safeStatusCode)",
                message: text(.cloudImportProviderUnavailableMessage, ["provider": providerTitle]),
                nextAction: text(.cloudImportProviderUnavailableNextAction)
            )
        }
        return NativeFailurePresentation(
            title: text(.cloudImportProviderRejectedTitle),
            classification: "HTTP \(safeStatusCode)",
            message: text(.cloudImportProviderRejectedMessage, ["provider": providerTitle]),
            nextAction: nextAction
        )
    }

    private static func nativeDefaultNextAction(for provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks:
            return text(.cloudImportAKSNativeDefaultNextAction)
        case .eks:
            return text(.cloudImportEKSNativeDefaultNextAction)
        case .gke:
            return text(.cloudImportGKENativeDefaultNextAction)
        }
    }

    private static func nativeOperationShape(for provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks:
            return "Microsoft Entra ID → Azure Resource Manager HTTPS API → kubeconfig review → Keychain"
        case .eks:
            return "AWS Signature V4 → Amazon EKS HTTPS API → kubeconfig review → Keychain"
        case .gke:
            return "Google OAuth → GKE HTTPS API → kubeconfig review → Keychain"
        }
    }

    private static func providerCommandFailureDiagnostic(
        provider: CloudKubeConfigProvider,
        exitCode: Int32,
        output: String
    ) -> (
        title: String,
        classification: String,
        message: String,
        nextAction: String,
        recoveryAction: AddClusterCloudImportDiagnostic.RecoveryAction?
    )? {
        let lower = output.lowercased()

        if lower.contains("required provider cli not found")
            || lower.contains("command not found") {
            return (
                title: text(.cloudImportCLINotInstalledTitle),
                classification: text(.cloudImportCLINotFoundClassification),
                message: text(.cloudImportCLINotInstalledMessage, ["cli": providerTitle(provider)]),
                nextAction: text(.cloudImportCLINotInstalledNextAction, ["cli": providerTitle(provider)]),
                recoveryAction: nil
            )
        }

        switch provider {
        case .aks:
            if lower.contains("aadsts50173")
                || lower.contains("provided grant has expired")
                || lower.contains("fresh auth token is needed") {
                return (
                    title: text(.cloudImportAzureSignInExpiredTitle),
                    classification: text(.cloudImportSignInRequiredClassification),
                    message: text(.cloudImportAzureSignInExpiredMessage),
                    nextAction: text(.cloudImportAzureSignInExpiredNextAction),
                    recoveryAction: .signInToAzure
                )
            }
            if lower.contains("authorizationfailed")
                || lower.contains("listclusterusercredential")
                || lower.contains("does not have authorization to perform action") {
                return (
                    title: text(.cloudImportAzureAuthorizationFailedTitle),
                    classification: text(.cloudImportPermissionDeniedTitle, ["provider": "AKS"]),
                    message: text(.cloudImportAzureCLIForbiddenMessage),
                    nextAction: text(.cloudImportAzureCLIForbiddenNextAction),
                    recoveryAction: nil
                )
            }
        case .eks:
            if lower.contains("accessdenied")
                || lower.contains("not authorized to perform") {
                return (
                    title: text(.cloudImportPermissionDeniedTitle, ["provider": "EKS"]),
                    classification: text(.cloudImportAuthorizationFailedClassification),
                    message: text(.cloudImportEKSCLIAccessDeniedMessage),
                    nextAction: text(.cloudImportGrantPermissionNextAction, ["permission": "eks:DescribeCluster"]),
                    recoveryAction: nil
                )
            }
            if lower.contains("resourcenotfoundexception")
                || lower.contains("cluster not found") {
                return (
                    title: text(.cloudImportClusterNotFoundTitle, ["provider": "EKS"]),
                    classification: text(.cloudImportClusterNotFoundClassification),
                    message: text(.cloudImportEKSCLINotFoundMessage),
                    nextAction: text(.cloudImportEKSNotFoundNextAction),
                    recoveryAction: nil
                )
            }
            if lower.contains("expiredtoken")
                || lower.contains("invalidclienttokenid")
                || lower.contains("unrecognizedclientexception")
                || lower.contains("security token included in the request is invalid") {
                return (
                    title: text(.cloudImportAWSAuthFailedTitle),
                    classification: text(.cloudImportAuthenticationFailedClassification),
                    message: text(.cloudImportAWSCLIAuthFailedMessage),
                    nextAction: text(.cloudImportAWSCLIAuthFailedNextAction),
                    recoveryAction: nil
                )
            }
        case .gke:
            if lower.contains("permission_denied")
                || lower.contains("permission 'container.clusters.get'")
                || lower.contains("required 'container.clusters.get' permission") {
                return (
                    title: text(.cloudImportPermissionDeniedTitle, ["provider": "GKE"]),
                    classification: text(.cloudImportAuthorizationFailedClassification),
                    message: text(.cloudImportGKECLIAccessDeniedMessage),
                    nextAction: text(.cloudImportGrantPermissionNextAction, ["permission": "container.clusters.get"]),
                    recoveryAction: nil
                )
            }
            if lower.contains("not_found")
                || lower.contains("cluster not found") {
                return (
                    title: text(.cloudImportClusterNotFoundTitle, ["provider": "GKE"]),
                    classification: text(.cloudImportClusterNotFoundClassification),
                    message: text(.cloudImportGKECLINotFoundMessage),
                    nextAction: text(.cloudImportGKECheckDetailsNextAction),
                    recoveryAction: nil
                )
            }
            if lower.contains("invalid_grant")
                || lower.contains("reauthentication is needed")
                || lower.contains("no active account selected") {
                return (
                    title: text(.cloudImportGoogleAuthFailedTitle),
                    classification: text(.cloudImportAuthenticationFailedClassification),
                    message: text(.cloudImportGoogleCLIAuthFailedMessage),
                    nextAction: text(.cloudImportGoogleCLIAuthFailedNextAction),
                    recoveryAction: nil
                )
            }
        }

        if lower.contains("not logged in")
            || lower.contains("login required")
            || lower.contains("please run")
            || lower.contains("az login")
            || lower.contains("gcloud auth login")
            || lower.contains("aws sso login") {
            return (
                title: text(.cloudImportLoginRequiredTitle),
                classification: text(.cloudImportLoginRequiredClassification),
                message: text(.cloudImportLoginRequiredMessage, ["cli": providerTitle(provider)]),
                nextAction: text(.cloudImportLoginRequiredNextAction),
                recoveryAction: provider == .aks ? .signInToAzure : nil
            )
        }

        return nil
    }

    public static func blockingIssues(in reviews: [KubeConfigImportReview]) -> [KubeConfigImportIssue] {
        var issues: [KubeConfigImportIssue] = []
        issues.reserveCapacity(reviews.count)
        for review in reviews {
            for issue in review.issues where issue.severity == .error {
                issues.append(issue)
            }
        }
        return issues
    }

    public static func blockingImportErrorMessage(for issues: [KubeConfigImportIssue]) -> String {
        var message = ""
        for issue in issues.prefix(3) {
            if !message.isEmpty {
                message.append(" ")
            }
            message.append(safeImportReviewIssueMessage(for: issue))
        }
        return message
    }

    public static func blockingFailure(in reviews: [KubeConfigImportReview]) -> AddClusterImportReviewFailure? {
        var issues: [KubeConfigImportIssue] = []
        issues.reserveCapacity(5)
        var message = ""
        var messageCount = 0

        for review in reviews {
            for issue in review.issues where issue.severity == .error {
                if issues.count < 5 {
                    issues.append(issue)
                }
                if messageCount < 3 {
                    if !message.isEmpty {
                        message.append(" ")
                    }
                    message.append(safeImportReviewIssueMessage(for: issue))
                    messageCount += 1
                }
                if issues.count == 5 && messageCount == 3 {
                    return AddClusterImportReviewFailure(
                        message: message,
                        checks: importReviewFailureChecks(for: issues),
                        issues: issues
                    )
                }
            }
        }

        guard !issues.isEmpty else { return nil }
        return AddClusterImportReviewFailure(
            message: message,
            checks: importReviewFailureChecks(for: issues),
            issues: issues
        )
    }

    public static func importReviewFailureChecks(for issues: [KubeConfigImportIssue]) -> [RuneHealthCheck] {
        var checks: [RuneHealthCheck] = []
        checks.reserveCapacity(1 + min(5, issues.count))
        checks.append(RuneHealthCheck(
            id: "kubeconfig-import",
            title: text(.cloudImportKubeconfigImportCheckTitle),
            status: .failed,
            message: text(.cloudImportReviewBlockedCheckMessage)
        ))
        for issue in issues.prefix(5) {
            checks.append(RuneHealthCheck(
                id: "kubeconfig-import-\(safeHealthCheckIDSuffix(for: issue.id))",
                title: text(.cloudImportReviewCheckTitle),
                status: .failed,
                message: safeImportReviewIssueMessage(for: issue)
            ))
        }
        return checks
    }

    public static func safeImportReviewIssueMessage(for issue: KubeConfigImportIssue) -> String {
        let id = issue.id
        if id == "missing-current-context" {
            return text(.kubeconfigReviewMissingCurrentContext)
        }
        if id == "missing-contexts" {
            return text(.kubeconfigReviewMissingContexts)
        }
        if id == "missing-current-context-reference" {
            return text(.kubeconfigReviewUnknownCurrentContext)
        }
        if id.hasPrefix("duplicate-context-") {
            return text(.kubeconfigReviewDuplicateContext)
        }
        if id.hasPrefix("duplicate-cluster-") {
            return text(.kubeconfigReviewDuplicateCluster)
        }
        if id.hasPrefix("duplicate-user-") {
            return text(.kubeconfigReviewDuplicateUser)
        }
        if id.hasPrefix("missing-cluster-") {
            return text(.kubeconfigReviewMissingCluster)
        }
        if id.hasPrefix("missing-server-") {
            return text(.kubeconfigReviewMissingServer)
        }
        if id.hasPrefix("missing-exec-plugin-") {
            return text(.kubeconfigReviewMissingExecPlugin)
        }
        switch id {
        case "empty":
            return text(.kubeconfigReviewEmpty)
        case "cluster-missing-name":
            return text(.kubeconfigReviewClusterMissingName)
        case "context-missing-name":
            return text(.kubeconfigReviewContextMissingName)
        case "user-missing-name":
            return text(.kubeconfigReviewUserMissingName)
        case "unsupported-yaml-feature":
            return text(.kubeconfigReviewUnsupportedYAML)
        case "unsupported-multi-document":
            return text(.kubeconfigReviewMultipleDocuments)
        case "malformed-yaml":
            return text(.kubeconfigReviewMalformedYAML)
        case "list-without-section":
            return text(.kubeconfigReviewListOutsideSection)
        default:
            return text(.kubeconfigReviewBlockingIssue)
        }
    }

    public static func cloudLoginFailureChecks(for provider: CloudKubeConfigProvider) -> [RuneHealthCheck] {
        [
            RuneHealthCheck(
                id: cloudLoginCheckID(for: provider),
                title: cloudLoginCheckTitle(for: provider),
                status: .failed,
                message: providerTexts.value().loginCheckMessage
            )
        ]
    }

    public static func nativeImportFailureChecks(
        for provider: CloudKubeConfigProvider,
        diagnostic: AddClusterCloudImportDiagnostic? = nil
    ) -> [RuneHealthCheck] {
        let message: String
        if let diagnostic {
            message = text(.cloudImportNativeFailureCheckDetails, [
                "message": diagnostic.message,
                "classification": diagnostic.classification,
                "nextAction": diagnostic.nextAction
            ])
        } else {
            switch provider {
            case .aks:
                message = text(.cloudImportAKSNativeFailureCheckMessage)
            case .eks:
                message = text(.cloudImportEKSNativeFailureCheckMessage)
            case .gke:
                message = text(.cloudImportGKENativeFailureCheckMessage)
            }
        }
        return [
            RuneHealthCheck(
                id: cloudLoginCheckID(for: provider),
                title: cloudLoginCheckTitle(for: provider),
                status: .failed,
                message: message
            )
        ]
    }

    public static func commandShape(for provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks:
            return "az aks get-credentials --resource-group <resource-group> --name <cluster-name> --overwrite-existing"
        case .eks:
            return "aws eks update-kubeconfig --region <region> --name <cluster-name> [--profile <profile>] [--role-arn <role-arn>]"
        case .gke:
            return "gcloud container clusters get-credentials <cluster-name> --location <location> --project <project-id>"
        }
    }

    private static func providerTitle(_ provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks: return "Azure CLI"
        case .eks: return "AWS CLI"
        case .gke: return "Google Cloud CLI"
        }
    }

    private static func providerCode(_ provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks: return "AKS"
        case .eks: return "EKS"
        case .gke: return "GKE"
        }
    }

    /// The provider form field names come from RuneSecurity in English.
    private static func localizedFieldName(_ field: String) -> String {
        switch field {
        case "Cluster name": return text(.addClusterFieldClusterName)
        case "Resource group": return text(.addClusterFieldResourceGroup)
        case "Region": return text(.addClusterFieldRegion)
        case "Location": return text(.cloudImportFieldLocation)
        case "Project ID": return text(.addClusterFieldProjectID)
        default: return field
        }
    }

    private static func text(_ key: RuneLocalizedStringKey) -> String {
        RuneLanguage.current.text(key)
    }

    private static func text(_ key: RuneLocalizedStringKey, _ arguments: [String: String]) -> String {
        RuneLanguage.current.text(key, arguments)
    }

    private static func nativeProviderTitle(_ provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks: return "Microsoft AKS"
        case .eks: return "Amazon EKS"
        case .gke: return "Google GKE"
        }
    }

    private static func documentationTitle(for provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks: return text(.authDoctorAKSLoginDocs)
        case .eks: return text(.authDoctorEKSLoginDocs)
        case .gke: return text(.authDoctorGKELoginDocs)
        }
    }

    private static func documentationURL(for provider: CloudKubeConfigProvider) -> URL {
        switch provider {
        case .aks:
            return URL(string: "https://learn.microsoft.com/en-us/azure/aks/kubelogin-authentication")!
        case .eks:
            return URL(string: "https://docs.aws.amazon.com/eks/latest/userguide/create-kubeconfig.html")!
        case .gke:
            return URL(string: "https://cloud.google.com/kubernetes-engine/docs/how-to/cluster-access-for-kubectl")!
        }
    }

    private static func cloudLoginCheckID(for provider: CloudKubeConfigProvider) -> String {
        switch provider {
        case .aks: return "cloud-login-aks"
        case .eks: return "cloud-login-eks"
        case .gke: return "cloud-login-gke"
        }
    }

    private static func cloudLoginCheckTitle(for provider: CloudKubeConfigProvider) -> String {
        providerTexts.value().loginCheckTitle[providerIndex(provider)]
    }

    private static func safeHealthCheckIDSuffix(for rawID: String) -> String {
        var hash: UInt64 = 14_695_981_039_346_656_037
        var count = 0
        var isSafe = !rawID.isEmpty
        for byte in rawID.utf8 {
            hash ^= UInt64(byte)
            hash &*= 1_099_511_628_211
            count += 1
            isSafe = isSafe
                && count <= 64
                && ((48...57).contains(byte)
                || (65...90).contains(byte)
                || (97...122).contains(byte)
                || byte == 45
                || byte == 95)
        }
        if isSafe {
            return rawID
        }
        return "issue-\(String(hash, radix: 16))"
    }
}
