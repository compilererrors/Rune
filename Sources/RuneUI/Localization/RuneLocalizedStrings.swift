import Foundation
import RuneCore

public enum RuneLanguage: String, CaseIterable, Identifiable, Sendable {
    case english = "en"
    case spanish = "es"
    case german = "de"
    case french = "fr"
    case hindi = "hi"
    case simplifiedChinese = "zh-Hans"
    case swedish = "sv"
    case japanese = "ja"
    case korean = "ko"
    case brazilianPortuguese = "pt-BR"
    case italian = "it"
    case dutch = "nl"
    case traditionalChinese = "zh-Hant"
    case polish = "pl"
    case danish = "da"
    case norwegian = "nb"
    case finnish = "fi"
    case turkish = "tr"
    case ukrainian = "uk"
    case russian = "ru"
    case czech = "cs"
    case vietnamese = "vi"
    case indonesian = "id"
    case greek = "el"
    case hungarian = "hu"
    case romanian = "ro"
    case catalan = "ca"
    case croatian = "hr"
    case slovak = "sk"
    case thai = "th"
    case malay = "ms"
    case europeanPortuguese = "pt-PT"

    public var id: String { rawValue }

    public var displayName: String {
        switch self {
        case .english: return "English"
        case .spanish: return "Español"
        case .german: return "Deutsch"
        case .french: return "Français"
        case .hindi: return "हिन्दी"
        case .simplifiedChinese: return "简体中文"
        case .swedish: return "Svenska"
        case .japanese: return "日本語"
        case .korean: return "한국어"
        case .brazilianPortuguese: return "Português (Brasil)"
        case .italian: return "Italiano"
        case .dutch: return "Nederlands"
        case .traditionalChinese: return "繁體中文"
        case .polish: return "Polski"
        case .danish: return "Dansk"
        case .norwegian: return "Norsk bokmål"
        case .finnish: return "Suomi"
        case .turkish: return "Türkçe"
        case .ukrainian: return "Українська"
        case .russian: return "Русский"
        case .czech: return "Čeština"
        case .vietnamese: return "Tiếng Việt"
        case .indonesian: return "Bahasa Indonesia"
        case .greek: return "Ελληνικά"
        case .hungarian: return "Magyar"
        case .romanian: return "Română"
        case .catalan: return "Català"
        case .croatian: return "Hrvatski"
        case .slovak: return "Slovenčina"
        case .thai: return "ไทย"
        case .malay: return "Bahasa Melayu"
        case .europeanPortuguese: return "Português (Portugal)"
        }
    }

    public static func resolved(_ rawValue: String) -> RuneLanguage {
        RuneLanguage(rawValue: rawValue) ?? .english
    }

    /// The first of the Mac's preferred languages that Rune has, or English.
    /// Used until the person picks a language in Settings.
    public static func systemPreferred(
        _ preferredLanguages: [String] = Locale.preferredLanguages
    ) -> RuneLanguage {
        for identifier in preferredLanguages {
            if let language = matching(identifier) {
                return language
            }
        }
        return .english
    }

    /// Makes the Mac's language the interface language for anyone who has
    /// not chosen one; a choice made in Settings still wins.
    public static func registerSystemDefault(
        in defaults: UserDefaults = .standard,
        preferredLanguages: [String] = Locale.preferredLanguages
    ) {
        defaults.register(defaults: [
            RuneSettingsKeys.interfaceLanguage: systemPreferred(preferredLanguages).rawValue
        ])
        RuneCurrentLanguageCache.shared.invalidate()
    }

    static func matching(_ identifier: String) -> RuneLanguage? {
        let locale = Locale(identifier: identifier)
        guard let code = locale.language.languageCode?.identifier.lowercased() else { return nil }
        switch code {
        case "zh":
            let script = locale.language.script?.identifier
            if script == "Hant" { return .traditionalChinese }
            if script == "Hans" { return .simplifiedChinese }
            let region = locale.language.region?.identifier
            return ["TW", "HK", "MO"].contains(region ?? "") ? .traditionalChinese : .simplifiedChinese
        case "pt":
            let region = locale.language.region?.identifier
            return region == nil || region == "BR" ? .brazilianPortuguese : .europeanPortuguese
        case "no", "nn":
            return .norwegian
        default:
            return allCases.first { $0.rawValue == code }
        }
    }
}

public enum RuneLocalizedStringKey: String, CaseIterable, Sendable {
    case allContainers
    case apply
    case applyYAML
    case chooseContainerHelp
    case clusterRoles
    case clusterRoleBindings
    case commands
    case config
    case configMaps
    case copyAll
    case copyAndExportLogOutputHelp
    case copySelection
    case cronJobs
    case daemonSets
    case deployments
    case describe
    case done
    case draft
    case edit
    case endpoints
    case events
    case exec
    case exportAllPodsFullZip
    case exportDescribe
    case exportFullUnfilteredZip
    case exportVisibleResultsZip
    case file
    case findInDescribe
    case findInLogs
    case findInYAML
    case helm
    case hideManaged
    case history
    case horizontalPodAutoscalers
    case ingresses
    case jobs
    case kind
    case logs
    case manifest
    case matchCase
    case networking
    case networkPolicies
    case nodes
    case operatorResources
    case overview
    case persistentVolumeClaims
    case persistentVolumes
    case portForward
    case container
    case language
    case more
    case pause
    case pauseTailHelp
    case pod
    case pods
    case previous
    case previousLogsHelp
    case quickEdit
    case quickSaveLogs
    case quickSaveLogsHelp
    case releases
    case replicaSets
    case reload
    case reloadLogsHelp
    case resume
    case resumeTailHelp
    case rbac
    case roles
    case roleBindings
    case rollout
    case saveCurrentLogsHelp
    case saveLogs
    case searchLogs
    case logsSearchPlaceholder
    case secrets
    case serviceAccounts
    case services
    case settingsAppearance
    case settingsCache
    case settingsClearCachedClusterData
    case settingsPodColors
    case settingsPodShowsLimitShare
    case settingsPodShowsLimitShareHelp
    case settingsPodColorEnabled
    case settingsPodColorEnabledHelp
    case settingsPodColorBasis
    case settingsPodColorBasisHelp
    case podColorHealth
    case settingsPodColorScope
    case settingsPodColorScopeHelp
    case podColorValue
    case podColorRow
    case settingsPodColorWarning
    case settingsPodColorCritical
    case settingsPodColorPercentHelp
    case podShareOfLimit
    case podShareOfRequest
    case podShareNone
    case settingsDemoCluster
    case settingsDiagnostics
    case settingsDiagnosticsSubtitle
    case settingsFontSize
    case settingsFontSizeDetail
    case settingsGeneral
    case settingsGeneralSubtitle
    case settingsHideManagedFieldsByDefault
    case settingsHideManagedFieldsByDefaultHelp
    case settingsKeyBindings
    case settingsKeyBindingsSubtitle
    case settingsLanguageDetail
    case settingsLogs
    case settingsLogsSubtitle
    case settingsMaintenance
    case settingsPerformance
    case settingsPerformanceSubtitle
    case settingsPersistNamespaceListCache
    case settingsPersistNamespaceListCacheHelp
    case settingsReset
    case settingsSafety
    case settingsSafetySubtitle
    case settingsShowDemoClusterContext
    case settingsShowDemoClusterContextHelp
    case settingsShowHoverTooltips
    case settingsShowHoverTooltipsHelp
    case settingsShowResourceTableScrollEdgeGlow
    case settingsShowResourceTableScrollEdgeGlowHelp
    case settingsShowSplitResizeHandles
    case settingsShowSplitResizeHandlesHelp
    case settingsSimpleMode
    case settingsSimpleModeHelp
    case settingsSimpleModeManagedFieldsNote
    case settingsThemes
    case settingsThemesSubtitle
    case startTailHelp
    case statefulSets
    case storage
    case storageClasses
    case stopTail
    case tail
    case terminal
    case unifiedLogs
    case unsavedEdits
    case values
    case workloads
    case window
    case yaml
    case yamlEditsStayLocal
    case yamlManifest
    /// "{index} of {total}" for the current search match.
    case matchPosition
    case noResults
    case addCluster
    case addClusterAKSCredentialsDescription
    case addClusterAKSLocalSetup
    case addClusterAKSNativeNote
    case addClusterAKSOptionalImportHelp
    case addClusterAccessKeys
    case addClusterAddCluster
    case addClusterAddManualTokenCluster
    case addClusterAddWithCLI
    case addClusterAdvanced
    case addClusterAuthenticationStatusLabel
    case addClusterAutomaticCLISetup
    case addClusterBackToAddCluster
    case addClusterBindAWSCredentialsHelp
    case addClusterBindAzureSecretHelp
    case addClusterBindGoogleServiceAccountHelp
    case addClusterCLIAutomaticKubeconfig
    case addClusterCancelImport
    case addClusterCancelSignIn
    case addClusterCheckingCredentialProfile
    case addClusterCheckingImportedContexts
    case addClusterCheckingNativeCredentialProfile
    case addClusterChooseCompatibleContext
    case addClusterChooseCompatibleNativeContext
    case addClusterChooseImportedContextToConnect
    case addClusterChooseJSON
    case addClusterChooseJSONBelow
    case addClusterChooseJSONBelowValue
    case addClusterChooseKubeconfig
    case addClusterCloudAndLocalSection
    case addClusterClusterSection
    case addClusterCommandDetails
    case addClusterCompleteOptionalMethodFields
    case addClusterConnect
    case addClusterConnectWith
    case addClusterConnectWithRecommendedLabel
    case addClusterConnecting
    case addClusterConnectingEllipsis
    case addClusterContextNamePlaceholder
    case addClusterCopyLocalSetupCommandHelp
    case addClusterCopyNamedCommand
    case addClusterCopyProviderCommandHelp
    case addClusterCopySignInCommand
    case addClusterCopySignInCommandHelp
    case addClusterCouldNotReadImportedContexts
    case addClusterCredentials
    case addClusterCredentialsConnected
    case addClusterCredentialsNotConnected
    case addClusterDirectYAMLFiles
    case addClusterDismissProviderWarning
    case addClusterDoctor
    case addClusterEKSCredentialsDescription
    case addClusterEKSLocalSetup
    case addClusterEKSNativeNote
    case addClusterEKSNote
    case addClusterEKSOptionalImportHelp
    case addClusterEnterFieldsToRunImport
    case addClusterFavoriteImportedContexts
    case addClusterFieldAWSProfile
    case addClusterFieldAccessKeyID
    case addClusterFieldBearerToken
    case addClusterFieldClientID
    case addClusterFieldClientSecret
    case addClusterFieldClusterName
    case addClusterFieldContextName
    case addClusterFieldCredentialsJSON
    case addClusterFieldLocation
    case addClusterFieldNamespace
    case addClusterFieldProjectID
    case addClusterFieldRegion
    case addClusterFieldResourceGroup
    case addClusterFieldRoleARN
    case addClusterFieldSecretAccessKey
    case addClusterFieldServerURL
    case addClusterFieldSessionToken
    case addClusterFieldSubscriptionID
    case addClusterFieldSubscriptionIDOrName
    case addClusterFieldTenantID
    case addClusterFromClipboard
    case addClusterGKECredentialsDescription
    case addClusterGKELocalSetup
    case addClusterGKENativeNote
    case addClusterGKEOptionalImportHelp
    case addClusterHelpAndTools
    case addClusterImport
    case addClusterImportAnother
    case addClusterImportAnotherHelp
    case addClusterImportFile
    case addClusterImportFileTile
    case addClusterImportFolder
    case addClusterImportKubeconfig
    case addClusterImportKubeconfigFromFileHelp
    case addClusterImportKubeconfigHelp
    case addClusterImportKubeconfigToAdd
    case addClusterImportProviderKubeconfigToAdd
    case addClusterImportWithAccessKeys
    case addClusterImportWithServiceAccount
    case addClusterImportWithServicePrincipal
    case addClusterImportedContext
    case addClusterImporting
    case addClusterInstallationGuide
    case addClusterKubeconfigAndAuth
    case addClusterKubeconfigFiles
    case addClusterLocal
    case addClusterLocalCluster
    case addClusterLocalKubeconfig
    case addClusterLocalNote
    case addClusterLocalStart
    case addClusterLocalStatus
    case addClusterLocalStop
    case addClusterLoginOutput
    case addClusterManualTokenServer
    case addClusterMissingAccessKeyID
    case addClusterMissingClientID
    case addClusterMissingClientSecret
    case addClusterMissingClusterName
    case addClusterMissingLocation
    case addClusterMissingProjectID
    case addClusterMissingRegion
    case addClusterMissingResourceGroup
    case addClusterMissingSecretAccessKey
    case addClusterMissingSubscriptionID
    case addClusterMissingTenantID
    case addClusterNativeAuthContext
    case addClusterNativeCredentialsConnectedFor
    case addClusterNativeCredentialsNotConnectedFor
    case addClusterNativeSubtitle
    case addClusterOptional
    case addClusterOptionalFieldHint
    case addClusterOptionalMethodEnterFields
    case addClusterOptionalMethodFieldHint
    case addClusterOptionalNamespacePlaceholder
    case addClusterOptionalSection
    case addClusterProviderCLI
    case addClusterProviderImportRunning
    case addClusterProviderStatusLabel
    case addClusterReadingContexts
    case addClusterRecommended
    case addClusterRecommendedHelp
    case addClusterRecommendedHint
    case addClusterRefreshDetectedContexts
    case addClusterRefreshImportedContextsHelp
    case addClusterRefreshLocalContextsHelp
    case addClusterRemoveNativeCredentialsHelp
    case addClusterReplaceProfileNote
    case addClusterRequired
    case addClusterRequiredFieldHint
    case addClusterRequiredForThisMethod
    case addClusterRequiredTokenPlaceholder
    case addClusterRunAuthDoctorHelp
    case addClusterRunProviderCLIHelp
    case addClusterRunProviderCLIInBackgroundHelp
    case addClusterServiceAccount
    case addClusterServicePrincipal
    case addClusterSignInToAzureAndRetry
    case addClusterSignInToAzureAndRetryHelp
    case addClusterSignedInCLINote
    case addClusterSubscriptionHelp
    case addClusterTileHelp
    case addClusterToolConfig
    case addClusterTools
    case addClusterUseDefault
    case addClusterWatchingForSources
    case close
    case copy
    case menuPasteKubeconfig
    case onboardingConnectKubernetes
    case onboardingImportFolder
    case onboardingImportKubeconfig
    case onboardingImportKubeconfigHelp
    case onboardingIntro
    case onboardingOtherConnectionMethods
    case onboardingOtherConnectionMethodsHelp
    case onboardingProviderOrManualSetup
    case onboardingUseDefaultKubeconfig
    case refresh
    case authDoctor
    case healthCluster
    case healthOperation
    case healthPower
    case healthPools
    case healthNodeImages
    case healthControlPlane
    case healthVersionMismatch
    case healthTagHint
    case healthAzureUnavailable
    case authDoctorAKSKubelogin
    case authDoctorAKSLoginDocs
    case authDoctorAKSLoginDocsHelp
    case authDoctorAPIAccessDocs
    case authDoctorAPIAccessDocsHelp
    case authDoctorAPIAuth
    case authDoctorAPIAuthRejected
    case authDoctorAPIAuthorization
    case authDoctorAPIAuthorizationFailed
    case authDoctorAPITransport
    case authDoctorAPITransportWorked
    case authDoctorAPIUnreachable
    case authDoctorActiveNamespace
    case authDoctorAuthDocs
    case authDoctorAuthDocsHelp
    case authDoctorAuthProviderProfile
    case authDoctorAuthenticated
    case authDoctorCanIPodExecHelp
    case authDoctorCanIPodLogsHelp
    case authDoctorCanIPortForwardHelp
    case authDoctorCannotListNamespaces
    case authDoctorCannotListPods
    case authDoctorCheckRBAC
    case authDoctorCheckRBACHelp
    case authDoctorClientCertificateAuth
    case authDoctorClientCertificateAuthFailed
    case authDoctorCloudLoginTools
    case authDoctorCloudToolsBlocked
    case authDoctorCloudToolsFound
    case authDoctorClusterScope
    case authDoctorContextNamespace
    case authDoctorContexts
    case authDoctorCouldNotCheckNativeProfile
    case authDoctorCouldNotReadContextNamespace
    case authDoctorCouldNotReadContexts
    case authDoctorCouldNotReadLogs
    case authDoctorCouldNotVerifyRBAC
    case authDoctorCustomCADetected
    case authDoctorCustomCAProfile
    case authDoctorDOKSDoctl
    case authDoctorDOKSLoginDocs
    case authDoctorDOKSLoginDocsHelp
    case authDoctorDemoCluster
    case authDoctorDemoClusterActive
    case authDoctorDeniedDeploymentListing
    case authDoctorDeniedExec
    case authDoctorDeniedLogs
    case authDoctorDeniedPodListing
    case authDoctorDeniedPortForward
    case authDoctorDocs
    case authDoctorDocsHelp
    case authDoctorEKSCommandsBlocked
    case authDoctorEKSLoginDocs
    case authDoctorEKSLoginDocsHelp
    case authDoctorEKSNoRoleHint
    case authDoctorEKSRoleDetected
    case authDoctorEKSRoleProfile
    case authDoctorExecAuth
    case authDoctorExecAuthAPIVersionMismatch
    case authDoctorExecAuthCacheExpired
    case authDoctorExecAuthCacheExpiredAt
    case authDoctorExecAuthCacheHitNoExpiry
    case authDoctorExecAuthCacheHitUntil
    case authDoctorExecAuthCacheMiss
    case authDoctorExecAuthCacheTitle
    case authDoctorExecAuthCommandFailed
    case authDoctorExecAuthCommandNotStarted
    case authDoctorExecAuthCommandsBlocked
    case authDoctorExecAuthCompleted
    case authDoctorExecAuthDocs
    case authDoctorExecAuthDocsHelp
    case authDoctorExecAuthFailed
    case authDoctorExecAuthIncompleteCredentials
    case authDoctorExecAuthInteractivity
    case authDoctorExecAuthInvalidInteractiveMode
    case authDoctorExecAuthInvalidJSON
    case authDoctorExecAuthMissingStatus
    case authDoctorExecAuthProfile
    case authDoctorExecAuthRequiresInteractive
    case authDoctorExecAuthTimedOut
    case authDoctorExecAuthTools
    case authDoctorExecAuthToolsFound
    case authDoctorExecAuthToolsNotExecutable
    case authDoctorExecAuthV1Configuration
    case authDoctorExecAuthV1MissingInteractiveMode
    case authDoctorExecAuthVerifiedLive
    case authDoctorExecNativeReplacement
    case authDoctorFailedAPIRequest
    case authDoctorFailedAPIRequestMessage
    case authDoctorFoundNotExecutable
    case authDoctorGKEAuthPlugin
    case authDoctorGKELoginDocs
    case authDoctorGKELoginDocsHelp
    case authDoctorGenericKubeconfigProfile
    case authDoctorHintAKS
    case authDoctorHintDOKS
    case authDoctorHintEKS
    case authDoctorHintGKE
    case authDoctorHintOIDC
    case authDoctorHintOpenShift
    case authDoctorHintRancher
    case authDoctorKubeconfig
    case authDoctorKubeconfigDocs
    case authDoctorKubeconfigDocsHelp
    case authDoctorKubeconfigFiles
    case authDoctorKubernetesAuthentication
    case authDoctorLogsDocs
    case authDoctorLogsDocsHelp
    case authDoctorLogsReachable
    case authDoctorMissingExecAuthTools
    case authDoctorMissingOnPath
    case authDoctorNamespaceDocs
    case authDoctorNamespaceDocsHelp
    case authDoctorNamespaceList
    case authDoctorNativeAuthProfileNeeded
    case authDoctorNativeAuthentication
    case authDoctorNativeLoginNeeded
    case authDoctorNativeProfileConnected
    case authDoctorNativeProviderAuthentication
    case authDoctorNoContextsFound
    case authDoctorNoDefaultNamespace
    case authDoctorNoExternalAuthExecutable
    case authDoctorNoKubeconfigSource
    case authDoctorNoNamespaceSelected
    case authDoctorNoPodsForLogs
    case authDoctorNoSelectedContext
    case authDoctorOIDCAuthDocs
    case authDoctorOIDCAuthDocsHelp
    case authDoctorOIDCExpired
    case authDoctorOIDCFutureExpiry
    case authDoctorOIDCNoExpiry
    case authDoctorOIDCTokenProfile
    case authDoctorOIDCUnparsableExpiry
    case authDoctorOpenClusterKindHelp
    case authDoctorOpenEventsHelp
    case authDoctorOpenExec
    case authDoctorOpenExecHelp
    case authDoctorOpenKind
    case authDoctorOpenLogs
    case authDoctorOpenNamespacedKindHelp
    case authDoctorOpenPVCsHelp
    case authDoctorOpenPodLogsHelp
    case authDoctorOpenPodsForExecHelp
    case authDoctorOpenPodsForLogsHelp
    case authDoctorOpenPodsForPortForwardHelp
    case authDoctorOpenPodsHelp
    case authDoctorOpenPortForward
    case authDoctorOpenPortForwardHelp
    case authDoctorOpenSecretsHelp
    case authDoctorOpenShiftCLI
    case authDoctorOpenShiftCLIDocs
    case authDoctorOpenShiftCLIDocsHelp
    case authDoctorOpenWorkloads
    case authDoctorOpenWorkloadsHelp
    case authDoctorPartialPodAccessMany
    case authDoctorPartialPodAccessOne
    case authDoctorPluginGuidance
    case authDoctorPodDocs
    case authDoctorPodDocsHelp
    case authDoctorPodList
    case authDoctorPodLogs
    case authDoctorProviderCommandsBlocked
    case authDoctorProviderToolAvailable
    case authDoctorProviderToolMissing
    case authDoctorProviderToolNotExecutable
    case authDoctorProxyDetected
    case authDoctorProxyFailed
    case authDoctorProxyProfile
    case authDoctorRBACAccessSummary
    case authDoctorRBACAllows
    case authDoctorRBACAllowsPodAccess
    case authDoctorRBACDenied
    case authDoctorRBACDeniedPodListing
    case authDoctorRBACDeploymentsCheck
    case authDoctorRBACDocs
    case authDoctorRBACDocsHelp
    case authDoctorRBACEventsCheck
    case authDoctorRBACKindCheck
    case authDoctorRBACListDocsHelp
    case authDoctorRBACPodExec
    case authDoctorRBACPodList
    case authDoctorRBACPodLogs
    case authDoctorRBACPortForward
    case authDoctorRBACServicesCheck
    case authDoctorRancherCLI
    case authDoctorRancherKubeconfigDocs
    case authDoctorRancherKubeconfigDocsHelp
    case authDoctorReportFailedCheck
    case authDoctorReportHeader
    case authDoctorReportHeaderContext
    case authDoctorReportHeaderContextNamespace
    case authDoctorReportHeaderNamespace
    case authDoctorReportWarningCheck
    case authDoctorReviewConfig
    case authDoctorReviewConfigHelp
    case authDoctorRunning
    case authDoctorSelectedContext
    case authDoctorTLSFailed
    case cancel
    case contextRemovalCancelAccessibility
    case contextRemovalClusterUntouched
    case contextRemovalClusterUntouchedDetail
    case contextRemovalConfirm
    case contextRemovalCredentialsDeleted
    case contextRemovalCredentialsDeletedDetail
    case contextRemovalKubeconfigFile
    case contextRemovalPrivateBackup
    case contextRemovalPrivateBackupDetail
    case contextRemovalRemoving
    case contextRemovalTitle
    case gkeCredentialFileInvalidSize
    case gkeCredentialFilePanelTitle
    case gkeCredentialFileUnreadable
    case importAction
    case kubeConfigImportAlias
    case kubeConfigImportBusy
    case kubeConfigImportCancelAccessibility
    case kubeConfigImportCancelledNoCredentials
    case kubeConfigImportClearReportAccessibility
    case kubeConfigImportColorKey
    case kubeConfigImportConnectProviderCredentials
    case kubeConfigImportConnectionsReused
    case kubeConfigImportContextNamespace
    case kubeConfigImportDefaultNotFound
    case kubeConfigImportDuplicateChoiceRequired
    case kubeConfigImportDuplicateHandling
    case kubeConfigImportDuplicatePolicyApplied
    case kubeConfigImportExecPluginUnavailable
    case kubeConfigImportFullReview
    case kubeConfigImportGroup
    case kubeConfigImportHasWarnings
    case kubeConfigImportIcon
    case kubeConfigImportKeychainFailed
    case kubeConfigImportMetadata
    case kubeConfigImportNativeCredentialsConnected
    case kubeConfigImportNativeProfileMismatch
    case kubeConfigImportNeedsAttention
    case kubeConfigImportNoContextAdded
    case kubeConfigImportNoContextsFound
    case kubeConfigImportNoContextsInFile
    case kubeConfigImportNoFilesInFolder
    case kubeConfigImportNoIssues
    case kubeConfigImportNoRedactedPreview
    case kubeConfigImportNoSourcesLoaded
    case kubeConfigImportPasteboardEmpty
    case kubeConfigImportReconfirmationRequired
    case kubeConfigImportRedactedKubeconfig
    case kubeConfigImportReusedOne
    case kubeConfigImportReviewTitle
    case kubeConfigImportSaving
    case kubeConfigImportSavingAccessibility
    case kubeConfigImportSourceUnreadable
    case kubeConfigImportTags
    case kubeConfigImporting
    case kubeConfigPickerAddFolder
    case kubeConfigPickerDefaultConfigMessage
    case kubeConfigPickerFolderMessage
    case kubeConfigPickerUseConfig
    case menuRunAuthDoctor
    case rbacCanIAPIGroupPlaceholder
    case rbacCanIActionsAccessibility
    case rbacCanICheck
    case rbacCanIChecking
    case rbacCanIEnterResource
    case rbacCanIEnterVerb
    case rbacCanIIntro
    case rbacCanIRequestAccessibility
    case rbacCanIResourcePlaceholder
    case rbacCanIScope
    case rbacCanISelectContext
    case rbacCanISelectNamespace
    case rbacCanISubresourcePlaceholder
    case rbacCanITitle
    case rbacCanIUseSelected
    case rbacCanIVerbPlaceholder
    case apiAttempts
    case apiRefreshMetricsHelp
    case apiRetainedEndpointHighlights
    case authDoctorClearHelp
    case authDoctorCollapseOutput
    case authDoctorCopyIssues
    case authDoctorEmptyDetail
    case authDoctorExpandOutput
    case authDoctorRunAgain
    case authDoctorRunHelp
    case authDoctorRunningButton
    case authDoctorSaveMenuHelp
    case authDoctorStatusOK
    case authDoctorStatusReady
    case authDoctorStatusRunning
    case back
    case bulkClearSelection
    case bulkClearSelectionHelp
    case bulkDeselectAllVisibleHelp
    case bulkDeselectVisible
    case bulkSelectAllVisibleHelp
    case bulkSelectVisible
    case clear
    case clusterSignals
    case clusterSignalsClean
    case clusterSignalsClear
    case clusterSignalsDependencyEmpty
    case clusterSignalsDependencyMap
    case clusterSignalsDependencyMapHelp
    case clusterSignalsDependencyRowHelp
    case clusterSignalsDependencySummary
    case clusterSignalsGitOps
    case clusterSignalsGitOpsEmpty
    case clusterSignalsGitOpsHelp
    case clusterSignalsGitOpsRowHelp
    case clusterSignalsHelp
    case clusterSignalsIncidentTimeline
    case clusterSignalsIncidentTimelineEmpty
    case clusterSignalsIncidentTimelineHelp
    case clusterSignalsRowHelp
    case clusterSignalsRowRelatedHelp
    case clusterSignalsSectionAccessibility
    case clusterSignalsUnhealthy
    case clusterSignalsUnhealthyEmpty
    case clusterSignalsUnhealthyHelp
    case commandPalette
    case contentStateEmpty
    case contentStateError
    case contentStateLoading
    case contentStateNoFilteredResults
    case contentStateNothingSelected
    case contextMarkAsProduction
    case contextUnmarkProduction
    case disclosureCollapseHint
    case disclosureCollapseSection
    case disclosureCollapsed
    case disclosureExpandHint
    case disclosureExpandSection
    case disclosureExpanded
    case enterNamespaceDetail
    case enterNamespaceMenu
    case enterNamespacePlaceholder
    case enterNamespaceTitle
    case enterNamespaceUse
    case errorDetailAlwaysExpand
    case errorDetailAlwaysExpandMessage
    case errorDetailAlwaysExpandQuestion
    case errorDetailCopy
    case errorDetailCopyHelp
    case errorDetailMessageAccessibility
    case errorDetailNotNow
    case errorDetailShowLess
    case errorDetailShowWhole
    case eventHintNoKind
    case factRowCopy
    case forward
    case freshnessFailed
    case freshnessLive
    case freshnessNoData
    case freshnessReconnecting
    case freshnessRefreshing
    case freshnessStale
    case headerCapsuleAccessibility
    case headerCapsuleContext
    case headerCapsuleStatus
    case headerCapsuleValue
    case helmReleasesListTitle
    case insightArgoCDNotSynced
    case insightCertificateExpired
    case insightCertificateExpires
    case insightCertificateNotReady
    case insightContainersReady
    case insightFluxNotReconciled
    case insightGatewayNotReady
    case insightGitOpsAllDetail
    case insightGitOpsResources
    case insightJobFailed
    case insightNoMatchingPods
    case insightNodeNotReady
    case insightPodStatus
    case insightPodUnknownStatus
    case insightRelationBindsTo
    case insightRelationOwns
    case insightRelationRoutesTo
    case insightRelationSelects
    case insightReplicaTextReady
    case insightReplicasReady
    case insightRestartBadge
    case insightUnhealthyGitOps
    case launchLoadingWorkspace
    case launchLoadingWorkspaceAccessibility
    case liveStatusUpdates
    case liveStatusUpdatesOnHelp
    case liveStatusUpdatesPauseHelp
    case liveStatusUpdatesTurnOnHelp
    case manualNamespaceMode
    case manualNamespacesSection
    case menuHideInspector
    case menuHideSidebar
    case menuShowInspector
    case menuShowSidebar
    case namespaceFavorite
    case namespaceListForbiddenManualMode
    case namespaceRemoveFavorite
    case nonProductionContext
    case notSelected
    case noticeDismiss
    case noticeDismissLabel
    case operatorResourcesFocusTitle
    case overviewBadgeNone
    case overviewCardOpen
    case overviewPodHealth
    case overviewPodHealthOther
    case overviewRecentEventRowGoToHelp
    case overviewRecentEvents
    case overviewRecentEventsEmptyMessage
    case overviewRecentEventsEmptyTitle
    case overviewRecentEventsHelp
    case productionContextActive
    case readOnlyBadge
    case readWriteBadge
    case refreshInspector
    case showHiddenCharacters
    case lastContainerTermination
    case terminationNotReported
    case resizePanelHelp
    case resizeGripHelp
    case resizeGripLabel
    case resourceListControls
    case saveBundle
    case saveBundleAndOpen
    case saveBundleToExportFolder
    case savedFileOpenFile
    case savedFileOpenFileHelp
    case savedFileOpenFolder
    case savedFileOpenFolderHelp
    case selected
    case signalSeverityCritical
    case signalSeverityInfo
    case signalSeverityWarning
    case tabBarOverflowHint
    case toggleStateOff
    case toggleStateOn
    case toolbarBackHelp
    case toolbarForwardHelp
    case toolbarNoContext
    case toolbarSettings
    case cloudImportAKSGrantAccessNextAction
    case cloudImportAKSInvalidRequestMessage
    case cloudImportAKSInvalidRequestNextAction
    case cloudImportAKSInvalidResponseMessage
    case cloudImportAKSNativeDefaultNextAction
    case cloudImportAKSNativeFailureCheckMessage
    case cloudImportAKSNotFoundMessage
    case cloudImportAKSNotFoundNextAction
    case cloudImportAKSPermissionDeniedMessage
    case cloudImportAKSTenantMismatchMessage
    case cloudImportAKSTenantMismatchNextAction
    case cloudImportAKSTenantMismatchTitle
    case cloudImportARMRejectedMessage
    case cloudImportAWSAuthFailedTitle
    case cloudImportAWSCLIAuthFailedMessage
    case cloudImportAWSCLIAuthFailedNextAction
    case cloudImportAWSCheckKeysNextAction
    case cloudImportAWSConnectionFailedTitle
    case cloudImportAWSCredentialsExpiredMessage
    case cloudImportAWSCredentialsExpiredNextAction
    case cloudImportAWSCredentialsExpiredTitle
    case cloudImportAWSNativeUnsupportedMessage
    case cloudImportAWSNativeUnsupportedNextAction
    case cloudImportAWSNativeUnsupportedTitle
    case cloudImportAWSPartitionUnsupportedMessage
    case cloudImportAWSPartitionUnsupportedNextAction
    case cloudImportAWSPartitionUnsupportedTitle
    case cloudImportAuthenticationFailedClassification
    case cloudImportAuthorizationFailedClassification
    case cloudImportAzureAuthFailedTitle
    case cloudImportAzureAuthorizationFailedTitle
    case cloudImportAzureCLIForbiddenMessage
    case cloudImportAzureCLIForbiddenNextAction
    case cloudImportAzureCheckSecretNextAction
    case cloudImportAzureConnectionFailedTitle
    case cloudImportAzureInvalidCredentialsMessage
    case cloudImportAzureSignInBrowserHint
    case cloudImportAzureSignInCancelledStatus
    case cloudImportAzureSignInCompleteStatus
    case cloudImportAzureSignInExpiredMessage
    case cloudImportAzureSignInExpiredNextAction
    case cloudImportAzureSignInExpiredTitle
    case cloudImportAzureSignInFailedMessage
    case cloudImportAzureSignInFailedStatus
    case cloudImportAzureSignInNextAction
    case cloudImportAzureSignInTimedOutMessage
    case cloudImportAzureSignInTimedOutTitle
    case cloudImportAzureSignInUnfinishedTitle
    case cloudImportAzureSignInWaitingStatus
    case cloudImportAzureTransportMessage
    case cloudImportAzureTransportNextAction
    case cloudImportCLIFailedMessage
    case cloudImportCLIFailedNextAction
    case cloudImportCLIFailedTitle
    case cloudImportCLINotFoundClassification
    case cloudImportCLINotInstalledMessage
    case cloudImportCLINotInstalledNextAction
    case cloudImportCLINotInstalledTitle
    case cloudImportCLITimedOutMessage
    case cloudImportCLITimedOutNextAction
    case cloudImportCLITimedOutTitle
    case cloudImportCLIUnavailableClassification
    case cloudImportCLIUnavailableMessage
    case cloudImportCLIUnavailableNextAction
    case cloudImportCLIUnavailableTitle
    case cloudImportCancelledStatus
    case cloudImportCancellingNativeStatus
    case cloudImportCancellingStatus
    case cloudImportCheckProviderHealthNextAction
    case cloudImportCheckServiceHealthNextAction
    case cloudImportChooseGoogleServiceAccountStatus
    case cloudImportCloudLoginCheckTitle
    case cloudImportClusterNotFoundClassification
    case cloudImportClusterNotFoundTitle
    case cloudImportClusterUnavailableClassification
    case cloudImportConnectingNativeStatus
    case cloudImportCredentialRejectedClassification
    case cloudImportEKSAccessDeniedMessage
    case cloudImportEKSAuthFailedMessage
    case cloudImportEKSCLIAccessDeniedMessage
    case cloudImportEKSCLINotFoundMessage
    case cloudImportEKSCheckNameRegionNextAction
    case cloudImportEKSInvalidDetailsMessage
    case cloudImportEKSInvalidIdentifierMessage
    case cloudImportEKSNativeDefaultNextAction
    case cloudImportEKSNativeFailureCheckMessage
    case cloudImportEKSNetworkMessage
    case cloudImportEKSNetworkNextAction
    case cloudImportEKSNotFoundMessage
    case cloudImportEKSNotFoundNextAction
    case cloudImportEKSNotReadyMessage
    case cloudImportEKSNotReadyNextAction
    case cloudImportEKSNotReadyTitle
    case cloudImportEntraRejectedMessage
    case cloudImportExitCodeClassification
    case cloudImportFailedStatus
    case cloudImportFailedTitle
    case cloudImportFieldLocation
    case cloudImportGKEAccessDeniedMessage
    case cloudImportGKEAuthFailedMessage
    case cloudImportGKEAuthFailedNextAction
    case cloudImportGKECLIAccessDeniedMessage
    case cloudImportGKECLINotFoundMessage
    case cloudImportGKECheckDetailsNextAction
    case cloudImportGKEInvalidDetailsMessage
    case cloudImportGKENativeDefaultNextAction
    case cloudImportGKENativeFailureCheckMessage
    case cloudImportGKENetworkMessage
    case cloudImportGKENetworkNextAction
    case cloudImportGKENotFoundMessage
    case cloudImportGoogleAuthFailedTitle
    case cloudImportGoogleCLIAuthFailedMessage
    case cloudImportGoogleCLIAuthFailedNextAction
    case cloudImportGoogleCloudConnectionFailedTitle
    case cloudImportGoogleOAuthConnectionFailedTitle
    case cloudImportGoogleOAuthNetworkMessage
    case cloudImportGoogleOAuthNetworkNextAction
    case cloudImportGoogleOAuthRejectedMessage
    case cloudImportGoogleOAuthRejectedNextAction
    case cloudImportGrantPermissionNextAction
    case cloudImportImportedStatus
    case cloudImportInvalidAWSCredentialsMessage
    case cloudImportInvalidAWSCredentialsTitle
    case cloudImportInvalidDetailsTitle
    case cloudImportInvalidGoogleCredentialMessage
    case cloudImportInvalidGoogleCredentialNextAction
    case cloudImportInvalidGoogleCredentialTitle
    case cloudImportInvalidGoogleOAuthResponseMessage
    case cloudImportInvalidGoogleOAuthResponseNextAction
    case cloudImportInvalidGoogleOAuthResponseTitle
    case cloudImportInvalidInputClassification
    case cloudImportInvalidResponseNextAction
    case cloudImportInvalidResponseTitle
    case cloudImportIsolatedDestinationError
    case cloudImportKubeconfigImportCheckTitle
    case cloudImportKubeconfigRejectedNextAction
    case cloudImportKubeconfigRejectedTitle
    case cloudImportLoginFailureCheckMessage
    case cloudImportLoginRequiredClassification
    case cloudImportLoginRequiredMessage
    case cloudImportLoginRequiredNextAction
    case cloudImportLoginRequiredTitle
    case cloudImportMissingFieldClassification
    case cloudImportMissingFieldMessage
    case cloudImportMissingFieldNextAction
    case cloudImportMissingFieldTitle
    case cloudImportNativeCancelledStatus
    case cloudImportNativeConnectionFailedMessage
    case cloudImportNativeFailedAuthStatus
    case cloudImportNativeFailureCheckDetails
    case cloudImportNativeImportFailed
    case cloudImportNativeReadyAuthStatus
    case cloudImportNativeReadyForReviewStatus
    case cloudImportNetworkFailureClassification
    case cloudImportNoKubeconfigClassification
    case cloudImportNoKubeconfigMessage
    case cloudImportNoKubeconfigNextAction
    case cloudImportNoKubeconfigTitle
    case cloudImportPermissionDeniedTitle
    case cloudImportProviderImportFailedClassification
    case cloudImportProviderImportFailedMessage
    case cloudImportProviderImportFailedNextAction
    case cloudImportProviderRejectedMessage
    case cloudImportProviderRejectedTitle
    case cloudImportProviderResponseRejectedClassification
    case cloudImportProviderUnavailableMessage
    case cloudImportProviderUnavailableNextAction
    case cloudImportProviderUnavailableTitle
    case cloudImportReadyForReviewStatus
    case cloudImportReviewBlockedCheckMessage
    case cloudImportReviewCheckTitle
    case cloudImportReviewFailedClassification
    case cloudImportRunningStatus
    case cloudImportSessionExpiredClassification
    case cloudImportSignInFailedClassification
    case cloudImportSignInRequiredClassification
    case cloudImportSignInTimeoutClassification
    case cloudImportTenantMismatchClassification
    case cloudImportTerminalLaunchFailedError
    case cloudImportTerminalNotFoundError
    case cloudImportThrottledMessage
    case cloudImportThrottledNextAction
    case cloudImportThrottledTitle
    case cloudImportTimeoutClassification
    case cloudImportUnexpectedResultError
    case cloudImportUnsafeResponseMessage
    case cloudImportUnsupportedCommandError
    case cloudImportUnsupportedConfigurationClassification
    case cloudImportUnsupportedEnvironmentClassification
    case kubeconfigReviewBlockingIssue
    case kubeconfigReviewClusterMissingName
    case kubeconfigReviewContextMissingName
    case kubeconfigReviewDuplicateCluster
    case kubeconfigReviewDuplicateContext
    case kubeconfigReviewDuplicateUser
    case kubeconfigReviewEmpty
    case kubeconfigReviewListOutsideSection
    case kubeconfigReviewMalformedYAML
    case kubeconfigReviewMissingCluster
    case kubeconfigReviewMissingContexts
    case kubeconfigReviewMissingCurrentContext
    case kubeconfigReviewMissingExecPlugin
    case kubeconfigReviewMissingServer
    case kubeconfigReviewMultipleDocuments
    case kubeconfigReviewUnknownCurrentContext
    case kubeconfigReviewUnsupportedYAML
    case kubeconfigReviewUserMissingName
    case nativeAuthConnectFailedStatus
    case nativeAuthConnectedStatus
    case nativeAuthConnectingAWS
    case nativeAuthConnectingAzure
    case nativeAuthConnectingGoogle
    case nativeAuthDisconnectFailedStatus
    case nativeAuthDisconnectedStatus
    case nativeAuthRequestedContextProviderMismatch
    case nativeAuthSelectCompatibleContext
    case nativeAuthSelectImportedContextError
    case nativeAuthSelectedContextProviderMismatch
    case nativeAuthUnsupportedContextError
    case nativeAuthVerificationFailedStatus
    case nativeAuthVerificationSupersededStatus
    case nativeAuthVerifyingStatus
    case duplicateChoiceImportAsCopy
    case duplicateChoiceImportAsCopyDetail
    case duplicateChoiceSkipDuplicate
    case duplicateChoiceSkipDuplicateDetail
    case duplicateChoiceUpdateExisting
    case duplicateChoiceUpdateExistingDetail
    case duplicateChoiceWithDetail
    case noticeTitleActionCancelled
    case noticeTitleActionFailed
    case noticeTitleCheckTheAction
    case noticeTitleClusterDataNeedsAttention
    case noticeTitleCouldNotReadData
    case noticeTitleKubeconfigNeeded
    case noticeTitleKubernetesCommandFailed
    case reviewIssueClusterWithoutName
    case reviewIssueContextMissingCluster
    case reviewIssueContextMissingExecCommand
    case reviewIssueContextMissingServer
    case reviewIssueContextWithoutName
    case reviewIssueCurrentContextNotFound
    case reviewIssueDuplicateClusterName
    case reviewIssueDuplicateContextName
    case reviewIssueDuplicateUserName
    case reviewIssueEmpty
    case reviewIssueItemInWrongSection
    case reviewIssueListItemOutsideSections
    case reviewIssueMalformedYAML
    case reviewIssueMissingCurrentContext
    case reviewIssueMultipleDocuments
    case reviewIssueNoContexts
    case reviewIssueUnknownAlias
    case reviewIssueUserWithoutName
    case writeAuditActionBulkDelete
    case writeAuditActionControllerRolloutUndo
    case writeAuditActionCreateJob
    case writeAuditActionHelmRollback
    case writeAuditActionRolloutRestart
    case writeAuditActionRolloutUndo
    case writeAuditActionScale
    case writeAuditStatusBlocked
    case writeAuditStatusFailed
    case writeAuditStatusSucceeded
    case age
    case allNamespacesScope
    case apiPath
    case backend
    case boundRole
    case capacity
    case changeCause
    case cluster
    case clusterIP
    case clusterScope
    case containers
    case copyEventReason
    case copyHelmReleaseName
    case copyKindName
    case copyLabel
    case cpu
    case createJobNow
    case cronJobResume
    case cronJobSuspend
    case dataValues
    case delete
    case deploymentHistoryNotLoaded
    case deploymentRolloutActions
    case details
    case editConfigMapYAML
    case editConfigMapYAMLHelp
    case eventGoToHelp
    case eventHintWithKind
    case eventObject
    case eventTime
    case execNoOutput
    case export
    case exportEllipsis
    case exportJSON
    case exportPodLogsZip
    case exportPodYAMLZip
    case goToKind
    case goToResource
    case helmAppVersion
    case helmChart
    case helmInspectorAccessibility
    case helmRefreshCancelledReconnecting
    case helmReleaseFacts
    case helmReleaseSubtitle
    case helmReloadAfterConfigChange
    case helmFirstDeployed
    case helmChartAPIVersion
    case helmHooks
    case helmUpdated
    case hideHistory
    case hideInactiveReplicaSetsHelp
    case historyNotLoaded
    case host
    case hostIP
    case hpaTargetDeploymentSubtitle
    case inspectorAccessibility
    case inspectorLabelValue
    case inspectorMessage
    case inspectorNoClusterMessage
    case inspectorSelectItemMessage
    case isDefault
    case keys
    case listLiveScope
    case listRefreshingScope
    case loadReplicaSetsHistoryHelp
    case memory
    case modeAccessibility
    case noChangeCause
    case noClusterSelected
    case noEventMessage
    case noHistoryLoaded
    case noManifestLoaded
    case noRelatedPodsInSnapshot
    case noRelatedPodsMessage
    case noRolloutHistoryLoaded
    case noValuesLoaded
    case notAvailableShort
    case openEvents
    case openHelm
    case openRelatedHelp
    case openRelatedResourceHint
    case openWorkloads
    case operatorFamily
    case operatorRefreshCancelledReconnecting
    case operatorReloadAfterConfigChange
    case overviewEventsCardHelp
    case phase
    case placement
    case podIP
    case podSelector
    case policyTypes
    case ports
    case progress
    case provisioner
    case pullSecrets
    case qosClass
    case ready
    case referencedRole
    case relatedBindings
    case relatedEvents
    case relatedIngresses
    case relatedJobs
    case relatedPVCs
    case relatedPersistentVolume
    case relatedPods
    case relatedReplicaSets
    case relatedServices
    case replicaSetRefreshCancelledReconnecting
    case replicaSetReloadAfterConfigChange
    case replicas
    case replicasReady
    case resourceLoadDescribeFailed
    case resourceLoadRolloutHistoryFailed
    case resourceLoadYAMLFailed
    case resourceType
    case restartRollout
    case restarts
    case revision
    case revisionHistoryEmptyMessage
    case revisionNumber
    case revisionOptionalPlaceholder
    case revisions
    case rollback
    case rollbackCleanupOnFail
    case rollbackOptions
    case rollbackTimeout
    case rollbackTimeoutAccessibility
    case rollbackTimeoutHelp
    case rollbackWait
    case rolloutRevisions
    case rules
    case saveHistory
    case saveHistoryEllipsis
    case saveJSONAndOpen
    case saveJSONToExportFolder
    case saveManifestEllipsis
    case savePodLogsZipAndOpen
    case savePodLogsZipToExportFolder
    case saveValuesEllipsis
    case scale
    case scaleTarget
    case scaledToZero
    case schedule
    case scope
    case selectDeployment
    case selectEvent
    case selectHelmRelease
    case selectPod
    case selectService
    case selector
    case showHistory
    case showInactiveReplicaSetsHelp
    case showNodeInNodesHelp
    case simpleModeReplicaSetsNote
    case state
    case status
    case subjects
    case summary
    case target
    case usageAccessibility
    case writeAudit
    case writeAuditEmpty
    case writeAuditExportHelp
    case writeAuditNoMatches
    case writeAuditSearchPlaceholder
    case yamlDraftKeptAfterRefresh
    case describeEmptyMessage
    case describeEmptyTitle
    case describeLoadingTitle
    case describeMoreMenuAccessibility
    case describeMoreMenuHelp
    case describeRefreshFailedTitle
    case describeSaveAndOpen
    case describeSaveToExportFolder
    case editYAMLEllipsis
    case editYAMLHelp
    case execCommandPlaceholder
    case execEmptyHint
    case execExitCode
    case execRunInPod
    case findClose
    case findControlsAccessibility
    case findGo
    case findGoToMatchHelp
    case findGoToMatchTitle
    case findMatchNumberPlaceholder
    case findNextMatch
    case findNoMatches
    case findOfTotal
    case findPreviousMatch
    case genericResourceLoadingMessage
    case genericResourceLoadingTitle
    case genericResourceNoneFound
    case genericResourceNothingAvailable
    case logStatusLiveTailing
    case logStatusLiveUpdated
    case logStatusNoReadYet
    case logStatusPaused
    case logStatusPausedUpdated
    case logStatusPreviousRequested
    case logStatusReconnectFailed
    case logStatusRefreshing
    case logStatusTailOffUpdated
    case manifestApplyHelp
    case manifestFetchingFromCluster
    case manifestLastUpdated
    case manifestNoChangesToApply
    case manifestSelectedRBACResource
    case manifestSelectedResource
    case manifestStatusNoReadYet
    case manifestStatusRefreshing
    case manifestStatusStale
    case manifestUndoHelp
    case manifestUndoUnavailableHelp
    case openTerminal
    case portForwardActiveFor
    case portForwardClearInactive
    case portForwardClearInactiveHelp
    case portForwardNoSessionsFor
    case portForwardRecentFor
    case portForwardStart
    case selectResourceTitle
    case textNoOutput
    case textPreparing
    case undo
    case yamlAPIVersionMustBeString
    case yamlApplyLastFetched
    case yamlApplyLastFetchedHelp
    case yamlCheckingLocal
    case yamlCollapseIssuesHelp
    case yamlContainerMissingImage
    case yamlContainerMissingName
    case yamlContainerMustBeMapping
    case yamlDryRun
    case yamlDryRunHelp
    case yamlDryRunNote
    case yamlDryRunRunningHelp
    case yamlDuplicateKey
    case yamlDuplicateKeys
    case yamlEditorScopeMismatch
    case yamlEmptyMessage
    case yamlErrorsAndWarnings
    case yamlExpandEditor
    case yamlExpandEditorHelp
    case yamlExpandIssuesHelp
    case yamlExport
    case yamlExportHelp
    case yamlFieldHasNoValue
    case yamlFieldMustBeList
    case yamlFieldMustBeMapping
    case yamlFieldMustBeNumber
    case yamlFieldMustBeQuotedString
    case yamlFieldMustBeString
    case yamlFieldMustBeStringMapping
    case yamlFieldMustBeWholeNumber
    case yamlFooterEmpty
    case yamlFooterLoadFailed
    case yamlFooterLoading
    case yamlHideManagedFieldsHelp
    case yamlImport
    case yamlImportHelp
    case yamlImportPanelPrompt
    case yamlIndentationNotAligned
    case yamlIssueLocationLine
    case yamlIssueLocationLineColumn
    case yamlIssueSourceSyntax
    case yamlIssueSourceTransport
    case yamlJumpToProblemHelp
    case yamlKindMismatch
    case yamlKindMustBeString
    case yamlLoadingTitle
    case yamlManagedFieldsOwnershipMisaligned
    case yamlManagedFieldsShownWhileEditingHelp
    case yamlManifestMustBeMapping
    case yamlMismatchedClosing
    case yamlMissingField
    case yamlMoreMenuAccessibility
    case yamlMoreMenuHelp
    case yamlNameMismatch
    case yamlNamespaceMismatch
    case yamlNextProblem
    case yamlNextProblemShort
    case yamlNoLocalProblems
    case yamlNoneAvailable
    case yamlRefreshFailedTitle
    case yamlRevertDraft
    case yamlRevertDraftHelp
    case yamlSaveAndOpen
    case yamlSaveAndOpenHelp
    case yamlSaveToExportFolder
    case yamlSaveToExportFolderHelp
    case yamlSheetApplyHelp
    case yamlSyntaxProblemWithContext
    case yamlTabsInIndentation
    case yamlTargetInNamespace
    case yamlUnclosedDoubleQuotedString
    case yamlUnclosedFlowCollection
    case yamlUnclosedSingleQuotedString
    case yamlUnexpectedClosing
    case yamlUnexpectedIndentation
    case yamlUnsavedEditsAccessibility
    case yamlUnsavedEditsHelp
    case addClusterHelp
    case clearSearch
    case contextAddToFavorites
    case contextMarkedProduction
    case contextProductionDetected
    case contextRemoveFromFavorites
    case contextRemoveFromRune
    case contexts
    case favoritePodAdd
    case favoritePodAddSelected
    case favoritePodChooseHelp
    case favoritePodNoPods
    case favoritePodRemove
    case favoritePodRemoveSelected
    case favoritePodSelect
    case favoritePodSelectedPod
    case menuCluster
    case menuDisableReadOnlyMode
    case menuEnableReadOnlyMode
    case menuImportKubeconfig
    case menuLoadDemoCluster
    case menuResetDemoCluster
    case menuShowRuneWindow
    case namespaces
    case paletteAllPrefixes
    case paletteAllPrefixesHelp
    case paletteClose
    case paletteCommandPrefixes
    case paletteDeleteResource
    case paletteDeleteResourceSubtitle
    case paletteDisableReadOnly
    case paletteDisableReadOnlyShortSubtitle
    case paletteDisableReadOnlySubtitle
    case paletteEnableReadOnly
    case paletteEnableReadOnlyShortSubtitle
    case paletteEnableReadOnlySubtitle
    case paletteFavoriteWorkspaceNamed
    case paletteFavoriteWorkspaceTag
    case paletteHelmReleases
    case paletteHelpExportLogs
    case paletteHelpNodes
    case paletteHelpOpenLogs
    case paletteHelpOpenWorkspace
    case paletteHelpRBACKinds
    case paletteHelpSaveAndOpenLogs
    case paletteHelpSaveFolder
    case paletteHelpSaveLogs
    case paletteHelpSaveOpen
    case paletteHelpSaveView
    case paletteHelpSaveWorkspace
    case paletteHelpStorageJumps
    case paletteHelpToggleWorkspaceFavorite
    case paletteImportKubeconfig
    case paletteImportKubeconfigShortSubtitle
    case paletteImportKubeconfigSubtitle
    case paletteInstructions
    case paletteKeyboardHint
    case paletteKindInNamespace
    case paletteNoCommandsFound
    case paletteNoCommandsYet
    case paletteOpenDeployment
    case paletteOpenEndpoints
    case paletteOpenHelmRelease
    case paletteOpenLogs
    case paletteOpenLogsSubtitle
    case paletteOpenPod
    case paletteOpenSection
    case paletteOpenSectionKind
    case paletteOpenSectionSection
    case paletteOpenService
    case paletteOpenServiceAccount
    case palettePersistentVolumesShort
    case palettePrefixAccessibilityLabel
    case palettePrefixHelp
    case paletteRBACResourceKind
    case paletteReloadClusterData
    case paletteReloadClusterDataShortSubtitle
    case paletteReloadClusterDataSubtitle
    case paletteSaveAndOpenCurrentView
    case paletteSaveAndOpenCurrentViewSubtitle
    case paletteSaveAndOpenLogs
    case paletteSaveAndOpenLogsSubtitle
    case paletteSaveAndOpenShort
    case paletteSaveCurrentViewAs
    case paletteSaveCurrentViewAsSubtitle
    case paletteSaveCurrentViewToExportFolder
    case paletteSaveLogsAs
    case paletteSaveLogsAsSubtitle
    case paletteSaveLogsToExportFolder
    case paletteSaveWorkspaceNamed
    case paletteSaveWorkspaceSubtitle
    case paletteSearchPlaceholder
    case paletteSwitchConfigKind
    case paletteSwitchContext
    case paletteSwitchNamespace
    case paletteSwitchNetworkingKind
    case paletteSwitchSection
    case paletteSwitchStorageKind
    case paletteSwitchWorkloadKind
    case paletteTabKey
    case paletteTryAnotherNameOrPrefix
    case paletteUnfavoriteWorkspaceNamed
    case paletteUseDefaultExportFolderSubtitle
    case paletteWorkspaceTag
    case readOnlyMode
    case sidebarCommandShortcut
    case sidebarNoContextsYet
    case sidebarNoContextsYetMessage
    case sidebarNoMatchingContexts
    case sidebarNoMatchingContextsMessage
    case sidebarSearchContexts
    case sidebarSections
    case sortAscending
    case sortDescending
    case sortMenuAccessibilityLabel
    case sortMenuAccessibilityValue
    case sortMenuHelp
    case sortMenuOrder
    case sortMenuSort
    case sortMenuSortBy
    case allNamespaces
    case bulkSelectionAddHelp
    case bulkSelectionRemoveHelp
    case bulkSelectionSelectResource
    case clearFilter
    case clearResourceFilter
    case columnAPIPath
    case columnAge
    case columnAppVersionShort
    case columnBackend
    case columnCPU
    case columnCapacity
    case columnChart
    case columnClusterIP
    case columnData
    case columnDefault
    case columnDetail
    case columnDetailHelp
    case columnFamily
    case columnFavoriteHelp
    case columnHost
    case columnInfo
    case columnKeys
    case columnLastSeen
    case columnMemoryShort
    case columnMessage
    case columnName
    case columnNamespace
    case columnNamespaceHelp
    case columnNode
    case columnObject
    case columnPodSelector
    case columnPolicyTypes
    case columnPorts
    case columnPrinterColumns
    case columnProgress
    case columnProvisioner
    case columnReady
    case columnReason
    case columnReplicas
    case columnResourceNameHelp
    case columnRestarts
    case columnRevisionShort
    case columnRole
    case columnRules
    case columnSchedule
    case columnScope
    case columnSecrets
    case columnSelectionHelp
    case columnSelector
    case columnStatus
    case columnSubjects
    case columnTarget
    case columnTokenPolicy
    case columnType
    case columnValues
    case columnVersion
    case columnVolume
    case compareSelected
    case compareSelectedResourcesDetail
    case compareSelectedResourcesTitle
    case compareSummaryCluster
    case compareSummaryContext
    case compareSummaryCount
    case compareSummaryKind
    case compareSummaryNamespace
    case compareSummaryNoContext
    case compareSummaryPrimary
    case compareSummarySecondary
    case compareSummaryTitle
    case contentHeaderAccessibility
    case contentHeaderLoadingSection
    case contentHeaderSectionStatus
    case copied
    case copySummary
    case currentNamespace
    case deleteSelected
    case exportEventsEllipsis
    case exportEventsHelp
    case exportFullLogsZip
    case exportFullLogsZipAndOpen
    case exportFullLogsZipToExportFolder
    case exportMenu
    case exportYAMLZip
    case favoriteButtonAddHelp
    case favoriteButtonRemoveHelp
    case filterEvents
    case filterOperatorResources
    case filterReleases
    case filterResourceKind
    case helmBrowserPicker
    case helmNamespaceScope
    case helmNamespaceScopeHelp
    case menuCopyAPIPath
    case menuCopyAppVersion
    case menuCopyChart
    case menuCopyClusterIP
    case menuCopyContainerNames
    case menuCopyDeploymentName
    case menuCopyEventMessage
    case menuCopyEventReason
    case menuCopyFamily
    case menuCopyHelmReleaseName
    case menuCopyImages
    case menuCopyKind
    case menuCopyKindName
    case menuCopyLabels
    case menuCopyNamespace
    case menuCopyNodeName
    case menuCopyObjectKind
    case menuCopyObjectName
    case menuCopyOwnerReference
    case menuCopyPodIP
    case menuCopyPodName
    case menuCopyPrimaryDetail
    case menuCopyResourceName
    case menuCopySecondaryDetail
    case menuCopySelector
    case menuCopyServiceName
    case menuCopyStatus
    case menuDeleteKind
    case menuDescribe
    case menuExecShell
    case menuFavoriteResource
    case menuOpenLogs
    case menuOpenRollout
    case menuOpenUnifiedLogs
    case menuOpenYAML
    case menuPortForward
    case menuRemoveFavorite
    case namespaceScope
    case operatorHidePrinterColumns
    case operatorNoPrinterColumnsAvailable
    case operatorNoPrinterColumnsHelp
    case operatorPrinterColumnsAccessibility
    case operatorPrinterColumnsHelp
    case operatorPrinterColumnsMenu
    case operatorResourceControls
    case operatorResourceFocusAccessibility
    case operatorResourceFocusLabel
    case operatorResourceNextPage
    case operatorResourcePage
    case operatorResourcePreviousPage
    case operatorShowPrinterColumns
    case podStatusPhaseTooltip
    case podStatusReasonTooltip
    case printerColumnsHidden
    case printerColumnsShown
    case resourceFilterHelp
    case resourceListClusterScope
    case resourceListCountAccessibility
    case resourceListEmptyMessage
    case resourceListEmptyTitle
    case resourceListFilteredEmptyMessage
    case resourceListFilteredEmptyTitle
    case resourceListFreshnessAccessibility
    case resourceListFreshnessBadge
    case resourceListLoadFailedTitle
    case resourceListLoadingMessage
    case resourceListLoadingTitle
    case resourceListRefreshFailedMessage
    case resourceListScopeAllNamespaces
    case resourceListScopeCurrentNamespace
    case resourceListScopeFocusInNamespaces
    case resourceListScopeNamespace
    case resourceListScopeOperatorFocus
    case resourceListScopeOperatorResources
    case resourceListVisibleOfTotal
    case resourceTypePicker
    case resourceTypePickerHelp
    case retry
    case selectPodsToExportHelp
    case selectionActionsMenu
    case selectionActionsSingleHelp
    case sortAppVersion
    case sortMemory
    case sortNewestFirst
    case sortOldestFirst
    case sortRevision
    case tableClusterNamespace
    case tableClusterScopedTooltip
    case tableHeaderNotSorted
    case tableHeaderSortHelp
    case tableHeaderSortedAscending
    case tableHeaderSortedDescending
    case tableResetColumns
    case tableMoreColumnsHelp
    case tableNoCustomColumns
    case tableToggleNotSelected
    case tableToggleSelected
    case keyBindingCommandPalette
    case keyBindingCommandPaletteDetail
    case keyBindingDeleteDetail
    case keyBindingDescribeDetail
    case keyBindingEditDetail
    case keyBindingFilterResources
    case keyBindingFilterResourcesDetail
    case keyBindingFocusNextPane
    case keyBindingFocusNextPaneDetail
    case keyBindingFocusPreviousPane
    case keyBindingFocusPreviousPaneDetail
    case keyBindingHistoryBack
    case keyBindingHistoryBackDetail
    case keyBindingHistoryForward
    case keyBindingHistoryForwardDetail
    case keyBindingLogsDetail
    case keyBindingPortForwardDetail
    case keyBindingRolloutDetail
    case keyBindingSaveAndOpen
    case keyBindingSaveAndOpenDetail
    case keyBindingSaveLogs
    case keyBindingSaveLogsDetail
    case keyBindingSaveToExportFolder
    case keyBindingSaveToExportFolderDetail
    case keyBindingShell
    case keyBindingShellDetail
    case keyBindingYAMLDetail
    case settingsActions
    case settingsAlwaysExpandErrors
    case settingsAlwaysExpandErrorsHelp
    case settingsArchiveExportOpener
    case settingsArchiveExports
    case settingsArchiveExportsDetail
    case settingsBackgroundPrefetch
    case settingsBackgroundPrefetchOtherContexts
    case settingsBackgroundPrefetchOtherContextsHelp
    case settingsCacheClearedWithFailures
    case settingsChoose
    case settingsChooseApplication
    case settingsChooseFolder
    case settingsChooseTheme
    case settingsClearDebugTrace
    case settingsClearFolder
    case settingsCommandHistory
    case settingsCommandHistoryDetail
    case settingsCreateThemeTemplate
    case settingsCurrentValue
    case settingsCustomLogPresetDetail
    case settingsCustomLogPresetTitle
    case settingsCustomLogPresetType
    case settingsCustomLogWindows
    case settingsCustomThemes
    case settingsCustomThemesHelp
    case settingsDefaultExportFolder
    case settingsDefaultExportFolderDetail
    case settingsDefaultShortcuts
    case settingsDefaultShortcutsDetail
    case settingsDefaults
    case settingsDiagnosticsLogging
    case settingsDiagnosticsLoggingHelp
    case settingsErrorMessages
    case settingsExportDestination
    case settingsFontSizePoints
    case settingsLimitAdjust
    case settingsLimitAdjustHelp
    case settingsLimitRestoreHelp
    case settingsLimitValueAccessibility
    case settingsLogCache
    case settingsLogCacheDetail
    case settingsLogFile
    case settingsLogPresetLines
    case settingsLogPresetLinesHelp
    case settingsLogPresetTime
    case settingsLogPresetUnit
    case settingsMaintenanceDetail
    case settingsManageDebugTraceLog
    case settingsManageLog
    case settingsMemory
    case settingsMoreCustomThemeActions
    case settingsMoreInfo
    case settingsMoreThemes
    case settingsNavigation
    case settingsNewTheme
    case settingsNewThemeHelp
    case settingsNoMoreThemes
    case settingsNotConfigured
    case settingsOpenFolder
    case settingsOpenThemeFolder
    case settingsOpenThemesFolderHelp
    case settingsPaletteDestructiveCommands
    case settingsPaletteDestructiveCommandsHelp
    case settingsPinSymbolPin
    case settingsPinSymbolStar
    case settingsPinnedTabSymbol
    case settingsPinnedTabSymbolDetail
    case settingsPrivacySafeExportFilenames
    case settingsPrivacySafeExportFilenamesHelp
    case settingsRecentThemes
    case settingsRecordCommandHistory
    case settingsRecordCommandHistoryHelp
    case settingsReloadThemes
    case settingsReloadThemesHelp
    case settingsRequireApplyDryRun
    case settingsRequireApplyDryRunHelp
    case settingsRequireCommandHelp
    case settingsRequireControlHelp
    case settingsRequireCopyableCommand
    case settingsRequireCopyableCommandHelp
    case settingsRequireHelmDryRun
    case settingsRequireHelmDryRunHelp
    case settingsRequireOptionHelp
    case settingsRequirePostActionVerification
    case settingsRequirePostActionVerificationHelp
    case settingsRequireProductionSecondConfirmation
    case settingsRequireProductionSecondConfirmationHelp
    case settingsRequireRolloutDryRun
    case settingsRequireRolloutDryRunHelp
    case settingsRequireShiftHelp
    case settingsResetToDefault
    case settingsRevealInFinder
    case settingsRollbackSafety
    case settingsRememberScopeViews
    case settingsRememberScopeViewsHelp
    case settingsRememberNavigationHistory
    case settingsRememberNavigationHistoryHelp
    case settingsSaveLastAppState
    case settingsSaveLastAppStateHelp
    case settingsScrollback
    case settingsScrollbackDetail
    case settingsSelectedApplication
    case settingsSession
    case settingsShortcutConflict
    case settingsShortcutKey
    case settingsShortcutKeyLeft
    case settingsShortcutKeyRight
    case settingsShowRollbackPlan
    case settingsShowRollbackPlanHelp
    case settingsShowTimestamps
    case settingsShowTimestampsHelp
    case settingsSkipClusterOnTab
    case settingsSkipClusterOnTabHelp
    case settingsSystemDefault
    case settingsTextExportOpener
    case settingsTextExports
    case settingsTextExportsDetail
    case settingsThemeColors
    case settingsThemeJSONFiles
    case settingsThemeJSONFilesDetail
    case settingsThemeSelected
    case settingsTimeUnitDays
    case settingsTimeUnitHours
    case settingsTimeUnitMinutes
    case settingsTimestamps
    case settingsUnitCommands
    case settingsUnitLines
    case settingsUnitResources
    case settingsUnitSnapshots
    case settingsVerboseDebugTrace
    case settingsVerboseDebugTraceHelp
    case settingsVerboseTrace
    case settingsWriteSafety
    case settingsYAMLUndo
    case settingsYAMLUndoDetail
    case terminalRestoredReconnectHint
    case terminalRestoredWithoutConnection
    case textSize
    case textSizeBigger
    case textSizeBiggerHelp
    case textSizeSmaller
    case textSizeSmallerHelp
    case textSizeDefaultHelp
    case themeAppearanceDark
    case themeAppearanceLight
    case themeAppearanceSystem
    case themeContrastDark
    case themeContrastLight
    case themeNative
    case themeSourceCustom
    case themeSourceRune
    case themeSourceSystemColors
    case workspaceContextNotLoaded
    case contextRemovalCouldNotUpdateKubeconfig
    case contextRemovalDemoContext
    case contextRemovalKubeconfigChangedAfterReview
    case contextRemovalKubeconfigChangedWhilePreparing
    case contextRemovalUnsavedYAMLEdit
    case demoClusterDisabledInSettings
    case demoClusterLoaded
    case errorCommandFailed
    case errorInvalidInput
    case errorMissingKubeConfig
    case errorParseData
    case errorReadOnlyMode
    case errorUserCancelled
    case exportLogsSavedTitle
    case exportSavedToDefaultFolder
    case exportTranscriptSavedTitle
    case freshnessClusterConfigurationChanged
    case freshnessLiveFor
    case freshnessLiveWatchConnected
    case freshnessLiveWatchReconnecting
    case freshnessNamespacePlaceholder
    case freshnessPartialLoad
    case freshnessRefreshCancelled
    case freshnessRefreshingContext
    case inputExecCommandEmpty
    case inputExecCommandUnparsable
    case inputExecMissingClosingQuote
    case inputPortOutOfRange
    case inputRevisionNotPositive
    case kubeconfigReviewFileGrewTooLarge
    case kubeconfigReviewFileTooLarge
    case namespaceChooseManually
    case operatorFocusAll
    case operatorFocusUnhealthy
    case rbacCanIAllowed
    case rbacCanICouldNotVerify
    case rbacCanIDenied
    case rbacCanIScopeNamespace
    case rbacCanISummaryInClusterScope
    case rbacCanISummaryInNamespace
    case rollbackPlanAffectedSelector
    case rollbackPlanChart
    case rollbackPlanCommand
    case rollbackPlanCurrentReplicas
    case rollbackPlanCurrentRevision
    case rollbackPlanCurrentStatus
    case rollbackPlanPreviousRevision
    case rollbackPlanTargetRelease
    case rollbackPlanTargetResource
    case rollbackPlanTargetRevision
    case rollbackPlanUnknown
    case rollbackPlanUnknownNamespace
    case writeConfirmCopyCommand
    case writeConfirmCreateJob
    case writeConfirmDefaultLabel
    case writeConfirmDefaultTitle
    case writeConfirmProductionFinalMessage
    case writeConfirmProductionMessage
    case writeConfirmProductionSecondConfirmationMessage
    case writeConfirmReadOnlyMode
    case writeConfirmRestart
    case writeConfirmReviewProductionAction
    case writeConfirmRollback
    case writeConfirmRollbackPlanHeading
    case writeConfirmRun
    case writeConfirmScale
    case writeConfirmServerDryRunHeading
    case writeControllerRollbackDryRunUnavailable
    case writeApplyManifestKeepsOtherFields
    case writeDiffTruncated
    case writeDryRunBlocked
    case writeDryRunChecking
    case writeDryRunCouldNotComplete
    case writeDryRunPassed
    case writeFixYAMLErrorsBeforeApplying
    case writeHelmDryRunChecking
    case writeHelmRollbackDryRunAccepted
    case writeHelmRollbackOptionCleanupOnFailDisabled
    case writeHelmRollbackOptionCleanupOnFailEnabled
    case writeHelmRollbackOptionNoWait
    case writeHelmRollbackOptionWait
    case writeKubeconfigChangedAfterReview
    case writeMessageApply
    case writeMessageApplyWithDiff
    case writeMessageControllerRollback
    case writeMessageCreateJob
    case writeMessageDelete
    case writeMessageExec
    case writeMessageHelmRollback
    case writeMessageRestartDeployment
    case writeMessageRestartStatefulSet
    case writeMessageRollbackDeployment
    case writeMessageScale
    case writeReapplyBaselineDisabledForSecrets
    case writeReviewCancelOperation
    case writeReviewCommandPreview
    case writeReviewCopyCommand
    case writeRollbackDryRunAccepted
    case writeServerDryRunBlockedApply
    case writeTargetClusterWide
    case writeTargetContext
    case writeTargetIncludesClusterWide
    case writeTargetNamespace
    case writeTargetNamespaces
    case writeTargetUnavailable
    case writeTitleApply
    case writeTitleCopyRollbackCommandToPrevious
    case writeTitleCopyRollbackCommandToRevision
    case writeTitleCreateJob
    case writeTitleDelete
    case writeTitleExec
    case writeTitleHelmRollback
    case writeTitleRestartDeployment
    case writeTitleRestartStatefulSet
    case writeTitleRollbackDeploymentToPrevious
    case writeTitleRollbackDeploymentToRevision
    case writeTitleScaleDeployment
    case writeTitleScaleStatefulSet
    case yamlDryRunBlocked
    case yamlDryRunChecking
    case yamlDryRunCouldNotComplete
    case yamlDryRunFixLocalErrors
    case yamlDryRunPassed
    case clearSelection
    case findCloseFind
    case logFieldLevel
    case logFieldMessage
    case logFieldNamespace
    case logFieldRequestID
    case logFieldTimestamp
    case logFieldTraceID
    case logPresetAllLogs
    case logPresetCustomTime
    case logPresetLastDuration
    case logsClearLogSearch
    case logsClearSearch
    case logsControlsAccessibility
    case logsCouldNotLoad
    case logsCouldNotRefresh
    case logsCurrentLogs
    case logsFindControlsAccessibility
    case logsFollow
    case logsFollowing
    case logsGoToMatch
    case logsGoToMatchNumber
    case logsHideInsights
    case logsShowInsights
    case logsRegularExpression
    case logsLineFilter
    case logsLineFilterHelp
    case logsHighlightMatches
    case logsShowMatchingLines
    case logsHideMatchingLines
    case logsPatternInvalidShort
    case logsPatternInvalid
    case logsPatternUnsafe
    case logsPatternTooLong
    case logsLevels
    case logsLevelsHelp
    case logsLevelErrors
    case logsLevelWarnings
    case logsLevelInfo
    case logsLevelDebug
    case logsLevelOther
    case logsShowAllLevels
    case logsTintLinesByLevel
    case logsAllLevelsShown
    case logsSomeLevelsHidden
    case logsMenuValueTitle
    case logsLineFilterShortHighlight
    case logsLineFilterShortOnlyMatching
    case logsLineFilterShortHideMatching
    case logsLevelsAllShort
    case logsShowAllLines
    case logsNoLinesShownTitle
    case logsAllLinesHiddenMessage
    case logsIncludePreviousContainer
    case logsInsightsTitleWithSummary
    case logsJumpGo
    case logsJumpMatchField
    case logsLoadingMessage
    case logsLoadingTitle
    case logsMoreMenuHelp
    case logsNoOutputTitle
    case logsNoSearchResults
    case logsPaused
    case logsPodEmptyMessage
    case logsPodNoMatchesMessage
    case logsRange
    case logsRangeAccessibility
    case logsRangeHelp
    case logsRepeatedLines
    case logsSaveAndOpen
    case logsSaveAs
    case logsSaveAsDots
    case logsSaveLogsEllipsis
    case logsSaveMenu
    case logsSaveToExportFolder
    case logsSearchAndInsightsAccessibility
    case logsSearchMatchAccessibility
    case logsSearchMatchPosition
    case logsSearchOptions
    case logsSearchOptionsAccessibility
    case logsSearchRepeatedLineHelp
    case logsSearchStructuredFieldHelp
    case logsSearchingLogs
    case logsSourceSummaryHelp
    case logsStructuredLogs
    case logsTailStatusHelp
    case logsToggleOff
    case logsToggleOn
    case logsUnifiedEmptyMessage
    case logsUnifiedNoMatchesMessage
    case logsWindowAccessibility
    case portForwardActionsAccessibility
    case portForwardAddress
    case portForwardAddressPlaceholder
    case portForwardCancel
    case portForwardClearInactiveListHelp
    case portForwardClearRow
    case portForwardClearRowHelp
    case portForwardControlsAccessibility
    case portForwardCopyCommand
    case portForwardCopyKubectl
    case portForwardEndpointAccessibility
    case portForwardExpandControls
    case portForwardFieldLocalPort
    case portForwardFieldRemotePort
    case portForwardList
    case portForwardLocalPlaceholder
    case portForwardLocalPort
    case portForwardLocalPortInUse
    case portForwardMinimizeControls
    case portForwardNoActive
    case portForwardNoPodSelected
    case portForwardNoSessions
    case portForwardNotConnectedYet
    case portForwardOpenInBrowser
    case portForwardOpenLocalURLHelp
    case portForwardOpenURLHelp
    case portForwardPodTitle
    case portForwardRecentList
    case portForwardRemotePlaceholder
    case portForwardRemotePort
    case portForwardRetryHelp
    case portForwardRetryOutsideScope
    case portForwardSelectContextFirst
    case portForwardStartShort
    case portForwardStatusActive
    case portForwardStatusFailed
    case portForwardStatusStarting
    case portForwardStatusStopped
    case portForwardStop
    case portForwardStoppedMessage
    case portForwardUnsupportedKind
    case selectAll
    case terminalCancel
    case terminalClearActiveOutputHelp
    case terminalClearHistory
    case terminalClearOutput
    case terminalClearOutputShort
    case terminalCloseTab
    case terminalCloseTerminalTab
    case terminalCommandHistory
    case terminalCommonCommands
    case terminalConnect
    case terminalConnectPromptAccessibility
    case terminalConnectingEllipsis
    case terminalConnectionFailed
    case terminalControlsAccessibility
    case terminalCopyCommand
    case terminalCopyKubectlExecCommand
    case terminalCopyShellCommand
    case terminalDefaultContainer
    case terminalDetailContainer
    case terminalDetailLastExitCode
    case terminalDetailShell
    case terminalDetailStatus
    case terminalDisconnect
    case terminalFindControls
    case terminalFindInTerminal
    case terminalHistoryEmpty
    case terminalHistoryEntryHelp
    case terminalHistoryOff
    case terminalInsertCommandAccessibility
    case terminalInsertCommandHelp
    case terminalInspectorAccessibility
    case terminalLogTabAccessibility
    case terminalLogTabHelp
    case terminalLogsAddTabHelp
    case terminalLogsCloseTabFor
    case terminalLogsNewLogTab
    case terminalLogsNewLogs
    case terminalLogsOpenTabHelp
    case terminalMoreMenuHelp
    case terminalMoreShellActions
    case terminalMultilinePasteStaged
    case terminalNewShell
    case terminalNewShellTab
    case terminalNewShellTabForPodHelp
    case terminalNewShellTabHelp
    case terminalNextShellTab
    case terminalNoActiveShellTab
    case terminalNoOutput
    case terminalNoPodTargetedMessage
    case terminalNoPodTargetedTitle
    case terminalNotConnected
    case terminalNoteMetrics
    case terminalNotePrefill
    case terminalNotes
    case terminalOpenTab
    case terminalPasteToPrompt
    case terminalPinTab
    case terminalPlaceholderNewTab
    case terminalPlaceholderNoSession
    case terminalPlaceholderSelectPod
    case terminalPodShell
    case terminalPodShellConnected
    case terminalPodShellConnecting
    case terminalPodShellDisconnected
    case terminalPodShellFailed
    case terminalPreparingOutput
    case terminalPreviousShellTab
    case terminalPromptPlaceholder
    case terminalReady
    case terminalReadyForPod
    case terminalReconnect
    case terminalResizeGripHelp
    case terminalSaveActiveAndOpen
    case terminalSaveActiveToExportFolder
    case terminalSaveActiveTranscript
    case terminalSaveAllTranscriptsZip
    case terminalSaveAllZipAndOpen
    case terminalSaveAllZipToExportFolder
    case terminalScrollbackTrimmed
    case terminalScrollbackTrimmedHelp
    case terminalSelectPodForLogsMessage
    case terminalSelectPodForLogsTitle
    case terminalSelectPodForNewTabHelp
    case terminalSelectPodForYAMLMessage
    case terminalSelectPodForYAMLTitle
    case terminalSelectPodHint
    case terminalSend
    case terminalSessionTitle
    case terminalShowLogsForPodHelp
    case terminalShowPodInLogs
    case terminalStartShellHint
    case terminalStatusConnected
    case terminalStatusConnecting
    case terminalStatusDisconnected
    case terminalStatusFailed
    case terminalTabLabelContainer
    case terminalTabLabelExit
    case terminalTabLabelShell
    case terminalTabNumbered
    case terminalTargetChanged
    case terminalUnpinTab
    case terminalUseInPodShell
    case terminalUseInPodShellHelp
}

/// Text that changes with a number. Each language table holds one form per
/// plural category its language uses, every form with a `{count}` slot.
public enum RuneLocalizedPluralKey: String, CaseIterable, Sendable {
    case lineCount
    case addClusterContextsAvailableFromSources
    case addClusterKubeconfigSourcesLoaded
    case addClusterSourceCount
    case authDoctorContextsReadable
    case authDoctorKubeconfigSourcesReadable
    case authDoctorKubeconfigSourcesUnreadable
    case authDoctorNamespacesListed
    case authDoctorPodsReadable
    case authDoctorSourcesLoaded
    case kubeConfigFileCount
    case kubeConfigImportContextsHeading
    case kubeConfigImportContextsImported
    case kubeConfigImportContextsReadyToConfirm
    case kubeConfigImportContextsReadyToImport
    case kubeConfigImportDuplicateClusterNames
    case kubeConfigImportDuplicateContextNames
    case kubeConfigImportDuplicateUserNames
    case kubeConfigImportIssuesHeading
    case kubeConfigImportMoreContexts
    case kubeConfigImportMoreContextsKeepMetadata
    case kubeConfigImportReusedCount
    case kubeConfigImportSkipDuplicateConflict
    case authDoctorCheckCount
    case authDoctorFailedCount
    case authDoctorWarningCount
    case bulkSelectedCount
    case clusterSignalsItemCount
    case insightContainerRestartCount
    case insightGitOpsControllerDetail
    case insightGitOpsNeedAttention
    case insightPodCount
    case overviewCardCountRefreshing
    case overviewPodTotal
    case overviewRecentEventsShownCount
    case deploymentHistoryInactiveReplicaSets
    case yamlErrorCount
    case yamlErrorCountShort
    case yamlMoreIssuesNotShown
    case yamlValidationWarningCount
    case yamlWarningCountShort
    case exportSelectedPodsHelp
    case resourceCount
    case selectionActionsHelp
    case settingsCacheClearedPaths
    case settingsCommandsCount
    case settingsLinesCount
    case settingsResourcesCount
    case settingsSnapshotsCount
    case textSizePoints
    case writeBulkDeleteTargetsAndMore
    case writeConfirmDeleteCount
    case writeMessageDeleteMany
    case writeTitleDeleteMany
    case logDurationDaysShort
    case logDurationHoursShort
    case logDurationMinutesShort
    case logPresetCustomLines
    case logPresetRecentLines
    case logsDuplicateRepeatCount
    case logsJumpOfTotal
    case logsMatchCount
    case logsHiddenLinesNote
    case logsHiddenMatchCount
    case logsMatchesInTotalLines
    case logsNoMatchesInTotalLines
    case logsStructuredLineSummary
    case logsTopDuplicateCount
    case portForwardMoreSessions
}

/// The CLDR plural categories. Whole numbers only reach zero to other as
/// each language's rules allow; see `RuneLanguage.pluralCategory(for:)`.
public enum RunePluralCategory: String, CaseIterable, Sendable {
    case zero, one, two, few, many, other
}

extension RuneLanguage {
    /// CLDR cardinal plural rules for whole numbers (no decimals, no
    /// compact exponent), which is all Rune counts.
    public func pluralCategory(for count: Int) -> RunePluralCategory {
        let n = count.magnitude
        let mod10 = n % 10
        let mod100 = n % 100
        let isMillions = n != 0 && n % 1_000_000 == 0
        let slavicFew = (2...4).contains(mod10) && !(12...14).contains(mod100)
        switch self {
        case .japanese, .korean, .simplifiedChinese, .traditionalChinese, .vietnamese, .indonesian, .thai, .malay:
            return .other
        case .hindi:
            return n <= 1 ? .one : .other
        case .french, .brazilianPortuguese:
            if n <= 1 { return .one }
            return isMillions ? .many : .other
        case .spanish, .italian, .catalan, .europeanPortuguese:
            if n == 1 { return .one }
            return isMillions ? .many : .other
        case .russian, .ukrainian:
            if mod10 == 1 && mod100 != 11 { return .one }
            return slavicFew ? .few : .many
        case .polish:
            if n == 1 { return .one }
            return slavicFew ? .few : .many
        case .czech, .slovak:
            if n == 1 { return .one }
            return (2...4).contains(n) ? .few : .other
        case .croatian:
            if mod10 == 1 && mod100 != 11 { return .one }
            return slavicFew ? .few : .other
        case .romanian:
            if n == 1 { return .one }
            return n == 0 || (1...19).contains(mod100) ? .few : .other
        case .english, .german, .swedish, .dutch, .danish, .norwegian, .finnish, .turkish, .greek, .hungarian:
            return n == 1 ? .one : .other
        }
    }

    /// The categories whole numbers can reach in this language.
    public var pluralCategories: Set<RunePluralCategory> {
        Set([0, 1, 2, 3, 5, 11, 12, 21, 22, 25, 101, 111, 1_000_000].map(pluralCategory(for:)))
    }

    var numberLocale: Locale { Locale(identifier: rawValue) }
}

public struct RuneLocalizedStrings: Sendable {
    public static let shared = RuneLocalizedStrings()
    let supportIndex = RuneSupportTextIndex()

    /// One language table: plain texts and plural texts share a file, so a
    /// key lives in one place per language.
    enum Entry: Decodable, Sendable, Equatable {
        case text(String)
        case plural([String: String])

        init(from decoder: Decoder) throws {
            let container = try decoder.singleValueContainer()
            if let text = try? container.decode(String.self) {
                self = .text(text)
            } else {
                self = .plural(try container.decode([String: String].self))
            }
        }
    }

    private let store: TableStore

    public init() {
        self.init(bundle: Self.defaultBundle())
    }

    public init(bundle: Bundle) {
        store = TableStore(bundle: bundle)
    }

    /// The raw entries of one language table.
    func entries(for language: RuneLanguage) -> [String: Entry] {
        store.table(for: language).entries
    }

    public func string(_ key: RuneLocalizedStringKey, language: RuneLanguage) -> String {
        if case .text(let localized)? = store.table(for: language).compiled[key.rawValue], !localized.raw.isEmpty {
            return localized.raw
        }
        if case .text(let fallback)? = store.table(for: .english).compiled[key.rawValue], !fallback.raw.isEmpty {
            return fallback.raw
        }
        return key.rawValue
    }

    /// A text with named `{slots}` filled in.
    public func string(
        _ key: RuneLocalizedStringKey,
        language: RuneLanguage,
        arguments: [String: String]
    ) -> String {
        for table in [store.table(for: language), store.table(for: .english)] {
            if case .text(let template)? = table.compiled[key.rawValue], !template.raw.isEmpty {
                return template.filled(count: nil, arguments: arguments)
            }
        }
        return key.rawValue
    }

    /// The form of `key` that fits `count` in `language`, with the number
    /// written the way that language writes numbers.
    public func string(
        _ key: RuneLocalizedPluralKey,
        count: Int,
        language: RuneLanguage,
        arguments: [String: String] = [:]
    ) -> String {
        for candidate in [language, .english] {
            if case .plural(let forms)? = store.table(for: candidate).compiled[key.rawValue],
               let template = forms[candidate.pluralCategory(for: count)] ?? forms[.other] {
                return template.filled(count: Self.formattedCount(count, language: candidate), arguments: arguments)
            }
        }
        return Self.fill("{count} \(key.rawValue)", count: Self.formattedCount(count, language: .english), arguments: arguments)
    }

    /// Tables load the first time a language is asked for, so launching
    /// reads only the languages in use rather than all of them.
    private final class TableStore: @unchecked Sendable {
        private let bundle: Bundle
        private let lock = NSLock()
        private var tables: [RuneLanguage: Table] = [:]

        init(bundle: Bundle) {
            self.bundle = bundle
        }

        func table(for language: RuneLanguage) -> Table {
            lock.lock()
            defer { lock.unlock() }
            if let table = tables[language] { return table }
            let table = Table(entries: RuneLocalizedStrings.loadTable(language: language, bundle: bundle))
            tables[language] = table
            return table
        }
    }

    struct Table {
        let entries: [String: Entry]
        let compiled: [String: CompiledEntry]

        init(entries: [String: Entry]) {
            self.entries = entries
            var compiled: [String: CompiledEntry] = [:]
            compiled.reserveCapacity(entries.count)
            for (key, entry) in entries {
                switch entry {
                case .text(let text):
                    compiled[key] = .text(Template(text))
                case .plural(let forms):
                    var templates: [RunePluralCategory: Template] = [:]
                    for (name, form) in forms {
                        if let category = RunePluralCategory(rawValue: name) {
                            templates[category] = Template(form)
                        }
                    }
                    compiled[key] = .plural(templates)
                }
            }
            self.compiled = compiled
        }
    }

    enum CompiledEntry {
        case text(Template)
        case plural([RunePluralCategory: Template])
    }

    /// A text split once into literal runs and `{slot}` names, so filling
    /// it is only joining the pieces.
    struct Template {
        enum Piece {
            case literal(String)
            case slot(String)
        }

        let raw: String
        private let pieces: [Piece]?

        init(_ raw: String) {
            self.raw = raw
            guard raw.utf8.contains(UInt8(ascii: "{")) else {
                pieces = nil
                return
            }
            var pieces: [Piece] = []
            var rest = Substring(raw)
            while let open = rest.firstIndex(of: "{"),
                  let close = rest[open...].firstIndex(of: "}") {
                if open > rest.startIndex {
                    pieces.append(.literal(String(rest[..<open])))
                }
                pieces.append(.slot(String(rest[rest.index(after: open)..<close])))
                rest = rest[rest.index(after: close)...]
            }
            if !rest.isEmpty {
                pieces.append(.literal(String(rest)))
            }
            self.pieces = pieces
        }

        func filled(count: String?, arguments: [String: String]) -> String {
            guard let pieces else { return raw }
            var result = ""
            for piece in pieces {
                switch piece {
                case .literal(let text):
                    result += text
                case .slot(let name):
                    if name == "count", let count {
                        result += count
                    } else if let value = arguments[name] {
                        result += value
                    } else {
                        result += "{"
                        result += name
                        result += "}"
                    }
                }
            }
            return result
        }
    }

    /// Fills named `{slots}` in one pass; a slot without a value stays as written.
    static func fill(_ template: String, arguments: [String: String]) -> String {
        fill(template, count: nil, arguments: arguments)
    }

    private static func fill(_ template: String, count: String?, arguments: [String: String]) -> String {
        let bytes = template.utf8
        guard var open = bytes.firstIndex(of: UInt8(ascii: "{")) else { return template }
        var result = ""
        result.reserveCapacity(bytes.count + 16)
        var literalStart = bytes.startIndex
        while true {
            guard let close = bytes[bytes.index(after: open)...].firstIndex(of: UInt8(ascii: "}")) else { break }
            let name = template[bytes.index(after: open)..<close]
            let value: String?
            if name == "count", let count {
                value = count
            } else {
                value = arguments[String(name)]
            }
            if let value {
                result += template[literalStart..<open]
                result += value
                literalStart = bytes.index(after: close)
            }
            guard let next = bytes[bytes.index(after: close)...].firstIndex(of: UInt8(ascii: "{")) else { break }
            open = next
        }
        result += template[literalStart...]
        return result
    }

    /// Numbers the way each language writes them. One formatter per
    /// language, made once; formatting with a shared `NumberFormatter` is
    /// thread safe as long as nothing changes its settings afterwards.
    private static let countFormatters = CountFormatters()

    static func formattedCount(_ count: Int, language: RuneLanguage) -> String {
        // Every Rune language writes 0 to 999 with plain digits and no
        // separator; skipping the formatter keeps per-row counts cheap.
        if (0..<1_000).contains(count) {
            return String(count)
        }
        return countFormatters.string(count, language: language)
    }

    private final class CountFormatters: @unchecked Sendable {
        private let formatters: [RuneLanguage: NumberFormatter]

        init() {
            var formatters: [RuneLanguage: NumberFormatter] = [:]
            for language in RuneLanguage.allCases {
                let formatter = NumberFormatter()
                formatter.locale = language.numberLocale
                formatter.numberStyle = .decimal
                formatter.maximumFractionDigits = 0
                formatters[language] = formatter
            }
            self.formatters = formatters
        }

        func string(_ count: Int, language: RuneLanguage) -> String {
            formatters[language]?.string(from: NSNumber(value: count)) ?? String(count)
        }
    }

    private static func defaultBundle() -> Bundle {
        if let appBundle = appResourceBundle() {
            return appBundle
        }
        return .module
    }

    private static func appResourceBundle() -> Bundle? {
        let bundleNames = ["Rune_RuneUI.bundle", "RuneUI_RuneUI.bundle", "RuneUI.bundle"]
        let baseURLs = [
            Bundle.main.resourceURL,
            Bundle.main.bundleURL
        ].compactMap { $0 }

        return preferredAppResourceBundle(baseURLs: baseURLs, bundleNames: bundleNames)
    }

    static func preferredAppResourceBundle(
        baseURLs: [URL],
        bundleNames: [String] = ["Rune_RuneUI.bundle", "RuneUI_RuneUI.bundle", "RuneUI.bundle"]
    ) -> Bundle? {
        for baseURL in baseURLs {
            for bundleName in bundleNames {
                let url = baseURL.appendingPathComponent(bundleName)
                guard let bundle = Bundle(url: url), containsLocalizationCatalog(in: bundle) else {
                    continue
                }
                return bundle
            }
        }
        return nil
    }

    private static func containsLocalizationCatalog(in bundle: Bundle) -> Bool {
        bundle.url(forResource: RuneLanguage.english.rawValue, withExtension: "json", subdirectory: "RuneLocalizations") != nil
            || bundle.url(forResource: RuneLanguage.english.rawValue, withExtension: "json") != nil
    }

    fileprivate static func loadTable(language: RuneLanguage, bundle: Bundle) -> [String: Entry] {
        let url = bundle.url(
            forResource: language.rawValue,
            withExtension: "json",
            subdirectory: "RuneLocalizations"
        ) ?? bundle.url(
            forResource: language.rawValue,
            withExtension: "json"
        )

        guard
            let url,
            let data = try? Data(contentsOf: url),
            let table = try? JSONDecoder().decode([String: Entry].self, from: data)
        else {
            return [:]
        }
        return table
    }
}
