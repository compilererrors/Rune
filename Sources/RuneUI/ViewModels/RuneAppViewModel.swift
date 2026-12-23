import AppKit
import Combine
import CryptoKit
import Darwin
import Foundation
import RuneCore
import UniformTypeIdentifiers
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

@MainActor
public final class RuneAppViewModel: ObservableObject {
    struct ResourceYAMLCommitToken {
        let draftRevision: UInt64
        let hadUnsavedEdits: Bool
    }

    struct ResourceYAMLDryRunScope: Equatable {
        let yaml: String
        let draftRevision: UInt64
        let detailScope: ResourceDetailScope?
        let context: KubeContext
        let namespace: String
    }

    struct HelmReleaseListScope: Equatable {
        let kubeConfigSources: [KubeConfigSource]
        let sourceFingerprint: KubeConfigSourceFingerprint
        let context: KubeContext
        let namespace: String
        let allNamespaces: Bool
    }

    struct RBACDataScope: Equatable {
        let kubeConfigSources: [KubeConfigSource]
        let context: KubeContext
        let namespace: String
    }

    struct CronJobSuspendTarget: Hashable {
        let kubeConfigSources: [KubeConfigSource]
        let sourceFingerprint: KubeConfigSourceFingerprint
        let context: KubeContext
        let namespace: String
        let cronJobName: String
    }

    struct PendingWriteScopeSnapshot: Equatable, Sendable {
        let id: UInt64
        let kubeConfigSources: [KubeConfigSource]
        let sourceFingerprint: KubeConfigSourceFingerprint
        let sourceIdentity: ReviewedKubeConfigSourceIdentity?
        let context: KubeContext
        let namespace: String
        let isProduction: Bool
    }

    struct PendingKubeConfigContextRemovalScope {
        let sources: [KubeConfigSource]
        let identity: ReviewedKubeConfigSourceIdentity
    }

    struct AuthDoctorScope: Equatable {
        let kubeConfigSources: [KubeConfigSource]
        let selectedContext: KubeContext?
        let selectedNamespace: String
    }

    static let productionContextNameMarkers = ["prod", "production", "live", "critical"]

    // The state instance never changes. Its own notifications are forwarded below.
    public let state: RuneAppState

    @Published public var selectedLogPreset: PodLogPreset = .recentLines

    @Published public var includePreviousLogs: Bool = false

    @Published public var selectedLogContainer: String = ""

    @Published public internal(set) var pendingWriteDryRunStatus: String?
    var pendingWriteDryRunSummary: String?

    @Published public internal(set) var resourceYAMLDryRunStatus: String?
    @Published public internal(set) var resourceYAMLDryRunSummary: String?

    @Published public internal(set) var isRunningResourceYAMLDryRun = false

    @Published public var writeAuditSearchQuery: String = ""

    @Published public var isLogTailModeEnabled: Bool = false {
        didSet {
            if isLogTailModeEnabled {
                isLogStreamPaused = false
                failedLogTailReadsInARow = 0
                reloadLogsForSelection()
            } else {
                isLogStreamPaused = false
                tailLogsReloadTask?.cancel()
                tailLogsReloadTask = nil
            }
        }
    }

    @Published public var isLogStreamPaused: Bool = false {
        didSet {
            if isLogStreamPaused {
                tailLogsReloadTask?.cancel()
                tailLogsReloadTask = nil
            } else if isLogTailModeEnabled {
                // A followed pod log goes on at once from where it paused.
                scheduleNextTailLogsReload(followingAtOnce: true)
            }
        }
    }

    @Published public internal(set) var podSortColumn: PodListSortColumn = .name

    @Published public internal(set) var podSortAscending: Bool = true

    @Published public internal(set) var deploymentSortColumn: DeploymentListSortColumn = .name

    @Published public internal(set) var deploymentSortAscending: Bool = true

    @Published public internal(set) var serviceSortColumn: ServiceListSortColumn = .name

    @Published public internal(set) var serviceSortAscending: Bool = true

    @Published public internal(set) var genericResourceSortColumn: GenericResourceListSortColumn = .name

    @Published public internal(set) var genericResourceSortAscending: Bool = true

    @Published public internal(set) var helmReleaseSortColumn: HelmReleaseListSortColumn = .name

    @Published public internal(set) var helmReleaseSortAscending: Bool = true

    @Published public internal(set) var eventSortColumn: EventListSortColumn = .reason

    @Published public internal(set) var eventSortAscending: Bool = true

    @Published public internal(set) var operatorResourceSortColumn: OperatorResourceListSortColumn = .family

    @Published public internal(set) var operatorResourceSortAscending: Bool = true

    @Published public internal(set) var operatorResourcePage: Int = 0

    @Published public internal(set) var operatorResourceFocus: OperatorResourceFocus = .all

    @Published public internal(set) var hiddenOperatorPrinterColumnFamilies: Set<String> = []

    @Published public internal(set) var savedWorkspaces: [SavedWorkspaceSnapshot] = [] {
        didSet {
            invalidateCommandPaletteResultCache()
        }
    }

    @Published public internal(set) var kubeConfigImportReviews: [KubeConfigImportReview] = []

    @Published public internal(set) var kubeConfigImportContextMetadataDrafts: [String: ContextDisplayMetadata] = [:]

    @Published public internal(set) var kubeConfigImportReviewMode: KubeConfigImportReviewMode?

    @Published public internal(set) var isKubeConfigImportConfirmationPending = false

    @Published public internal(set) var canConfirmKubeConfigImport = false

    @Published public internal(set) var isPreparingKubeConfigImport = false

    @Published public internal(set) var isCommittingKubeConfigImport = false

    @Published public var favoriteImportedKubeConfigContexts: Bool = false

    @Published public var kubeConfigDuplicateHandlingChoice: KubeConfigDuplicateHandlingChoice = .skipDuplicate {
        didSet {
            refreshPendingKubeConfigImportResolution()
        }
    }

    var namespaceResolutionLookupCache: (namespaces: [String], lookup: [String: String])?

    @Published public var manualKubeConfigName: String = ""

    @Published public var manualKubeConfigServer: String = ""

    @Published public var manualKubeConfigNamespace: String = "default"

    @Published public var manualKubeConfigToken: String = ""

    @Published public internal(set) var cloudKubeConfigImportStatus: String?

    @Published public internal(set) var cloudKubeConfigImportDiagnostic: AddClusterCloudImportDiagnostic?

    @Published public internal(set) var cloudKubeConfigImportOutput: String = ""

    @Published public internal(set) var isRunningCloudKubeConfigImport = false

    @Published public internal(set) var isSigningInToAzure = false

    @Published public internal(set) var isRunningNativeCloudClusterImport = false

    @Published public internal(set) var nativeKubernetesAuthStatus: String?

    @Published public internal(set) var isConnectingNativeKubernetesAuth = false

    // These dialog values need object notifications, not individual publishers.
    // Keep reads direct while retaining will-change delivery before every mutation.
    private var pendingWriteActionValue: PendingWriteAction?

    public var pendingWriteAction: PendingWriteAction? {
        get { pendingWriteActionValue }
        set {
            objectWillChange.send()
            pendingRollbackPreparation = nil
            pendingApplyPreview = newValue?.applyPreview
            pendingWriteDryRunSummary = nil
            pendingWriteActionValue = newValue
            let appState = state
            if let pendingWriteAction,
               let context = appState.selectedContext {
                nextPendingWriteScopeID &+= 1
                pendingWriteScopeSnapshot = PendingWriteScopeSnapshot(
                    id: nextPendingWriteScopeID,
                    kubeConfigSources: appState.kubeConfigSources,
                    sourceFingerprint: kubeConfigSourceFingerprint(for: appState.kubeConfigSources),
                    sourceIdentity: try? ReviewedKubeConfigSourceIdentity(sources: appState.kubeConfigSources),
                    context: context,
                    namespace: appState.selectedNamespace,
                    isProduction: isProductionContext(context)
                )
                if pendingProductionDestructiveConfirmation != nil {
                    pendingProductionDestructiveConfirmation = nil
                }
                pendingProductionDestructiveConfirmationScopeID = nil
                switch pendingWriteAction {
                case .rolloutUndo, .controllerRolloutUndo:
                    break
                default:
                    if pendingRollbackPlan != nil {
                        pendingRollbackPlan = nil
                    }
                }
            } else {
                pendingWriteScopeSnapshot = nil
                if pendingProductionDestructiveConfirmation != nil {
                    pendingProductionDestructiveConfirmation = nil
                }
                pendingProductionDestructiveConfirmationScopeID = nil
            }
        }
    }

    private var pendingProductionDestructiveConfirmationValue: PendingWriteAction?

    public internal(set) var pendingProductionDestructiveConfirmation: PendingWriteAction? {
        get { pendingProductionDestructiveConfirmationValue }
        set {
            objectWillChange.send()
            pendingProductionDestructiveConfirmationValue = newValue
        }
    }

    var pendingWriteScopeSnapshot: PendingWriteScopeSnapshot?
    var pendingRollbackPreparation: Task<DeploymentRollbackPlan, Error>?
    private(set) var pendingApplyPreview: PendingWriteAction.ApplyPreview?

    private var nextPendingWriteScopeID: UInt64 = 0

    var pendingProductionDestructiveConfirmationScopeID: UInt64?

    /// The replica count being set for one workload; see `scaleReplicaInput`.
    @Published var scaleReplicaDraft: ScaleReplicaDraft?

    @Published public var execCommandInput: String = "printenv"

    @Published public var terminalSessionInput: String = ""

    /// Shell commands run in pod terminals, for the Commands tab.
    @Published public internal(set) var terminalCommandHistory = TerminalCommandHistory()

    /// What has been typed on each session's current line, while Rune can
    /// still tell what it is (cursor keys and Tab make it unknown).
    var typedTerminalLineBySessionID: [String: (text: String, isKnown: Bool)] = [:]

    /// Lines sent to each shell, oldest first, waiting for the shell to echo
    /// them. Only an echoed line is a command: a password typed at a prompt
    /// that hides its input never appears, and is never recorded.
    var unechoedTerminalLinesBySessionID: [String: [UnechoedTerminalLine]] = [:]

    struct UnechoedTerminalLine {
        let text: String
        let sentAt: ContinuousClock.Instant
        /// Line breaks seen in the output since it was sent.
        var lineBreaksSeen = 0
    }

    let terminalCommandHistoryDefaults: UserDefaults

    @Published public var portForwardLocalPortInput: String = "8080"

    @Published public var portForwardRemotePortInput: String = "8080"

    @Published public var portForwardAddressInput: String = "127.0.0.1"

    @Published public var rolloutRevisionInput: String = ""

    @Published public var helmRollbackWait: Bool = true

    @Published public var helmRollbackTimeoutInput: String = "5m"

    @Published public var helmRollbackCleanupOnFail: Bool = true

    @Published public internal(set) var pendingRollbackPlan: String?

    @Published public var rbacCanIVerb: String = "list" {
        didSet {
            guard rbacCanIVerb != oldValue else { return }
            invalidateRBACCanIRun()
        }
    }

    @Published public var rbacCanIResource: String = "pods" {
        didSet {
            guard rbacCanIResource != oldValue else { return }
            invalidateRBACCanIRun()
        }
    }

    @Published public var rbacCanIApiGroup: String = "" {
        didSet {
            guard rbacCanIApiGroup != oldValue else { return }
            invalidateRBACCanIRun()
        }
    }

    @Published public var rbacCanISubresource: String = "" {
        didSet {
            guard rbacCanISubresource != oldValue else { return }
            invalidateRBACCanIRun()
        }
    }

    @Published public var rbacCanIScope: RBACCanIScope = .namespace {
        didSet {
            guard rbacCanIScope != oldValue else { return }
            invalidateRBACCanIRun()
        }
    }

    @Published public internal(set) var rbacCanIResult: RBACCanIResult?

    @Published public internal(set) var isRunningRBACCanI = false

    @Published public internal(set) var kubernetesRequestMetricsSummary: KubernetesRequestMetricsDebugPresentation = .empty

    @Published public internal(set) var isRefreshingKubernetesRequestMetricsSummary = false

    @Published public var isSidebarVisible: Bool = UserDefaults.standard.runeLayoutSidebarVisible

    @Published public var isDetailPaneVisible: Bool = UserDefaults.standard.runeLayoutDetailPaneVisible

    @Published public var isLiveStatusUpdatesEnabled: Bool = false {
        didSet {
            if isLiveStatusUpdatesEnabled {
                startLiveStatusUpdates()
            } else {
                stopLiveStatusUpdates()
            }
        }
    }

    @Published public internal(set) var canNavigateBack = false

    @Published public internal(set) var canNavigateForward = false

    @Published public internal(set) var isLaunchExperienceVisible = true

    @Published public var isAuthDoctorSheetPresented = false

    @Published public internal(set) var commandPalettePrefillQuery = ""

    @Published public internal(set) var savedWorkspaceInspectorRestoreRequest: SavedWorkspaceInspectorRestoreRequest?

    @Published public internal(set) var workspaceCommandRequest: WorkspaceCommandRequest?

    @Published public internal(set) var isKubeConfigScopeReloadPending = false

    @Published public internal(set) var pendingKubeConfigContextRemoval: KubeConfigContextRemovalPreview?

    @Published public internal(set) var isRemovingKubeConfigContext = false

    @Published public internal(set) var kubeConfigContextRemovalError: String?

    var pendingKubeConfigContextRemovalScope: PendingKubeConfigContextRemovalScope?

    let kubeClient: KubernetesClient

    let terminalBackend: PodTerminalSessionBackend

    /// The demo cluster's shells run in memory, never on a real cluster.
    let demoTerminalBackend: PodTerminalSessionBackend = RuneDemoPodShell()

    var demoTerminalSessionIDs: Set<String> = []

    /// Closed shell tabs, newest last, for Cmd-Shift-T.
    var recentlyClosedTerminalTargets: [ClosedTerminalTarget] = []

    struct ClosedTerminalTarget: Equatable {
        let contextName: String
        let namespace: String
        let podName: String
        let containerName: String?
    }

    let bookmarkManager: BookmarkManager

    let pendingKubeConfigSourceAccess = SecurityScopedAccess()

    let picker: KubeConfigPicking

    let gkeCredentialFilePicker: any GKECredentialFilePicking

    let kubeConfigDiscoverer: KubeConfigDiscovering

    let store: ResourceStore

    let exporter: FileExporting

    let configuredExporter: ConfiguredExporting

    var exportErrorNoticeID: UUID?

    let supportBundleBuilder: any SupportBundleBuilding

    let contextPreferences: ContextPreferencesStoring

    let savedWorkspaceStore: SavedWorkspaceStoring

    let lastAppStateStore: LastAppStateStoring

    let terminalWorkspaceStateStore: TerminalWorkspaceStateStoring

    let kubeConfigImportValidator: KubeConfigImportValidator

    let kubeConfigImportStore: KubeConfigImportStoring

    let kubeConfigContextRemover: KubeConfigContextRemoving

    let kubeConfigDuplicateResolver = KubeConfigDuplicateResolver()

    let cloudKubeConfigImporter: CloudKubeConfigImporting

    let azureCLISignInRunner: AzureCLISignInRunning

    private var nativeCloudClusterImporterStorage: (any NativeCloudClusterImporting)?

    var nativeCloudClusterImporter: any NativeCloudClusterImporting {
        if let nativeCloudClusterImporterStorage { return nativeCloudClusterImporterStorage }
        let importer = NativeCloudClusterImporter()
        nativeCloudClusterImporterStorage = importer
        return importer
    }

    let nativeAuthConfigurator: any KubernetesNativeAuthConfiguring

    let helmCommandRunner: HelmCommandRunning

    let kubeContextList: KubeContextListing

    let helmReleaseList: HelmReleaseListing

    let operatorResourceList: OperatorResourceListing

    let replicaSetList: ReplicaSetListing

    private var overviewSnapshotPersistenceStorage: (any OverviewSnapshotCacheStoring)?

    var overviewSnapshotPersistence: any OverviewSnapshotCacheStoring {
        if let overviewSnapshotPersistenceStorage { return overviewSnapshotPersistenceStorage }
        let persistence = JSONOverviewSnapshotCacheStore()
        overviewSnapshotPersistenceStorage = persistence
        return persistence
    }

    private var namespaceListPersistenceStorage: (any NamespaceListPersisting)?

    var namespaceListPersistence: any NamespaceListPersisting {
        if let namespaceListPersistenceStorage { return namespaceListPersistenceStorage }
        let persistence = JSONNamespaceListPersistenceStore()
        namespaceListPersistenceStorage = persistence
        return persistence
    }

    let portForwardBrowserOpener: PortForwardBrowserOpening

    let diagnostics: DiagnosticsRecorder

    let rbacCanICheck: RBACCanIChecking

    let portForwardStart: PortForwardStarting?

    let cronJobSuspendPatch: CronJobSuspendPatching

    let resourceManifestLoad: ResourceManifestLoading?

    let operatorResourceManifestLoad: OperatorResourceManifestLoading?

    let snapshotRefreshConcurrencyLimiter = SnapshotRefreshConcurrencyLimiter(limit: 6)

    let terminalShellCommand = ["sh"]

    private var cancellables: [AnyCancellable] = []

    var hasBootstrapped = false

    var bootstrapTask: Task<Void, Never>?

    var kubeConfigSourceSyncTask: Task<Void, Never>?

    var sessionImportedKubeConfigSourcePaths = Set<String>()

    var latestKubeConfigSourceFingerprint: KubeConfigSourceFingerprint? {
        didSet {
            if oldValue != latestKubeConfigSourceFingerprint { scaleReplicaDraft = nil }
        }
    }

    /// The files as they were when a reload of them last failed. The check
    /// that runs every two seconds leaves them alone until they change.
    var failedKubeConfigReloadFingerprint: KubeConfigSourceFingerprint?

    var lastAppStateSourceScopeIdentityCache:
        (fingerprint: KubeConfigSourceFingerprint, contextName: String, identity: String)?

    var activeKubeConfigReloadFingerprint: KubeConfigSourceFingerprint?

    var pendingKubeConfigImport: KubeConfigImportTransaction?

    var pendingKubeConfigImportRegistrySnapshot: KubeConfigImportRegistrySnapshot?

    var pendingKubeConfigTemporaryDirectories: [URL] = []

    var pendingCloudKubeConfigProvider: CloudKubeConfigProvider?

    var pendingNativeCloudCredential: PendingNativeCloudCredential?

    var cloudKubeConfigImportTask: Task<Void, Never>?

    var cloudKubeConfigOutputID: UUID?

    var nativeCloudClusterImportTask: Task<Void, Never>?

    var azureCLISignInTask: Task<Void, Never>?

    var activeAzureCLISignInID: UUID?

    var nativeGKEImportPickerReservation: UUID?

    var nativeGKECredentialConnectPickerReservation: UUID?

    var authDoctorTask: Task<Void, Never>?
    var clusterHealthTask: Task<[RuneHealthCheck], Never>?
    @Published var clusterHealthChecks: [RuneHealthCheck] = []
    @Published var clusterHealthScopeID = UUID()

    var activeAuthDoctorRunID: UUID?

    var shouldRefreshKubernetesRequestMetricsSummaryAgain = false

    var clusterLoadGeneration = UUID()

    var contextNavigationRevision: UInt64 = 0

    var launchExperienceStartedAt = ContinuousClock.now

    var latestContextListRequestID = UUID()

    var latestSnapshotRequestID = UUID()

    var latestSnapshotRequestScope: ResourceSnapshotRequestScope?

    var latestResourceDetailsRequestID = UUID()

    var latestLogsReloadRequestID = UUID()
    var displayedLogScope: (resource: ResourceDetailScope, sources: KubeConfigSourceFingerprint, previousContainer: String?)?

    var latestHelmDetailsRequestID = UUID()

    /// The context and release the Helm values, manifest and history on screen belong to.
    struct HelmDetailsOwner: Equatable {
        let context: KubeContext
        let release: HelmReleaseSummary
        let fingerprint: KubeConfigSourceFingerprint
    }
    var helmDetailsOwnerKey: HelmDetailsOwner?
    var helmSelectionTask: Task<Void, Never>?

    var latestHelmReleaseListRequestID = UUID()

    var activeHelmReleaseListRequestID: UUID?

    var latestOperatorResourceListRequestID = UUID()

    var latestReplicaSetListRequestID = UUID()

    var activeLoadingOperations = Set<LoadingOperation>()

    var navigationHistory: [NavigationCheckpoint] = []

    var navigationIndex: Int = -1

    var isApplyingNavigationCheckpoint = false

    var visiblePodsCache: [PodSummary]?

    var podSortMemo: PodSortMemo?

    var visibleDeploymentsCache: [DeploymentSummary]?

    var visibleServicesCache: [ServiceSummary]?

    var visibleGenericResourceCaches: [KubeResourceKind: [ClusterResourceSummary]] = [:]

    /// The lists below are kept with the inputs they were made from, so
    /// they need no invalidation. Without them the events were sorted again
    /// on every update of the root view.
    var visibleEventsMemo: RuneListMemo<EventSummary, VisibleEventsKey>?

    var visibleHelmReleasesMemo: RuneListMemo<HelmReleaseSummary, VisibleHelmReleasesKey>?

    var visibleOperatorResourcesMemo: RuneListMemo<OperatorResourceSummary, VisibleOperatorResourcesKey>?

    var pagedOperatorResourcesMemo: RuneListMemo<OperatorResourceSummary, Int>?

    var visibleRBACResourcesMemo: RuneListMemo<ClusterResourceSummary, VisibleRBACResourcesKey>?

    var podIDsMemo: RuneDerivedMemo<PodSummary, Int, [String]>?

    var podsByIDMemo: RuneDerivedMemo<PodSummary, Int, [String: PodSummary]>?

    var terminalLogPodOptionsMemo: RuneListMemo<PodSummary, FavoriteFirstPodsKey>?

    var terminalLogPodOrderMemo: RuneSortOrderMemo<FavoriteFirstPodsKey>?

    var overviewInsightsMemo: OverviewInsightsMemo?

    var restartedPodsMemo: RuneDerivedMemo<PodSummary, Int, [PodSummary]>?
    var overviewPodStatusCountsMemo: RuneDerivedMemo<PodSummary, Int, [String: Int]>?

    var deferredSelectionRestoreGeneration: UInt64 = 0

    var isRunningDeferredSelectionRestore = false

    var pendingOpenEventSource: PendingEventSourceNavigation?

    /// Bounded retries while the snapshot plan hydrates the pending event source family.
    var navigateFromEventFetchAttempts = 0

    var scheduledRefreshTask: Task<Void, Never>?

    var pendingCurrentViewRefreshID: UUID?

    var savedWorkspaceRestoreTask: Task<Void, Never>?

    var lastAppStatePersistTask: Task<Void, Never>?

    var pendingLastAppStateRestore: LastAppStateSnapshot?

    var pendingLastAppStateRestoreGeneration: UInt64?

    var isApplyingLastAppStateRestore = false

    var navigationSelectionRestoreTask: Task<Void, Never>?

    var resourceDetailsTask: Task<Void, Never>?

    var resourceYAMLDryRunTask: Task<Void, Never>?

    var resourceYAMLValidationTask: Task<Void, Never>?

    var activeResourceYAMLDryRunRequestID: UUID?

    var resourceYAMLDryRunScope: ResourceYAMLDryRunScope?

    var rbacCanITask: Task<Void, Never>?

    var latestRBACCanIRequestID = UUID()

    var cronJobSuspendTasks: [CronJobSuspendTarget: Task<Void, Never>] = [:]

    var latestCronJobSuspendRequestIDs: [CronJobSuspendTarget: UUID] = [:]

    var pendingCronJobSuspendIntents: [CronJobSuspendTarget: Bool] = [:]

    var resourceDetailsRequestPreservingVisibleDocuments: UUID?

    var pendingYAMLVersionChange: (scope: PendingWriteScopeSnapshot, change: KubernetesManifestVersionChange)?

    var resourceYAMLCommitTokens: [UUID: ResourceYAMLCommitToken] = [:]

    var scheduledLogsReloadTask: Task<Void, Never>?

    var logsReloadTask: Task<Void, Never>?

    /// The wait before the next read of a followed log, or the open read of
    /// a followed pod log.
    var tailLogsReloadTask: Task<Void, Never>?

    var followedPodLog: FollowedPodLog?

    var pendingPodLogLines: PendingPodLogLines?

    var podLogLinesFlushTask: Task<Void, Never>?

    var lastPodLogLinesFlush: ContinuousClock.Instant?

    /// The most often lines of a read are drawn: ten times a second.
    let podLogLinesFlushNanoseconds: UInt64 = 100_000_000

    var terminalOutputFlushTask: Task<Void, Never>?

    var liveStatusUpdatesTask: Task<Void, Never>?

    var liveWatchRefreshInFlight = false

    var liveWatchRefreshQueued = false

    /// Sessions with output not yet shown; rendered once per flush.
    var pendingTerminalOutputSessionIDs: Set<String> = []

    var terminalScreenEmulatorBySessionID: [String: TerminalScreenEmulator] = [:]

    var terminalSessionAttemptByID: [String: UUID] = [:]

    var activePortForwardStartRequestIDs = Set<UUID>()

    var currentSavedWorkspaceInspectorState: SavedWorkspaceInspectorState?

    var commandPaletteContextMetadataCache: [String: ContextDisplayMetadata] = [:]

    var commandPaletteContextsWithoutMetadata: Set<String> = []

    var commandPaletteResultCache: [String: [CommandPaletteItem]] = [:]

    var commandPaletteResultCacheOrder: [String] = []

    var cachedProductionNameMarker: (contextName: String, isMatch: Bool)?

    var requiresProductionSecondConfirmation = UserDefaults.standard.runeWriteSafetyRequireProductionSecondConfirmation

    /// The save-last-state setting as last seen; nil before the first settings change.
    private var observedSaveLastAppState: Bool?
    private var observedRememberNavigationHistory = UserDefaults.standard.runeRememberNavigationHistory

    private var observedLogsShowTimestamps = UserDefaults.standard.runeLogsShowTimestamps

    var lastSavedAppStateSnapshot: LastAppStateSnapshot?
    var previousScopeViews: [RememberedScopeView] = []
    var pendingScopeView: RememberedScopeView?
    var restoringScopeView = false

    private var observedCustomLogPresetOne =
        UserDefaults.standard.runeCustomLogPresetConfig(slot: .one)

    private var observedCustomLogPresetTwo =
        UserDefaults.standard.runeCustomLogPresetConfig(slot: .two)

    var pendingForcedNamespaceRefresh = false

    /// Set during context switch with no explicit namespace so first metadata refresh can override stale carry-over namespace.
    var pendingNamespaceRevalidationContextName: String?

    var rbacDataScope: RBACDataScope?

    var namespaceMetadataRefreshedAt: [String: Date] = [:]

    var clusterUsageRefreshTask: Task<Void, Never>?
    var podMetricsRefreshTask: Task<Void, Never>?
    struct PodMetricsRead {
        let context: KubeContext
        let namespace: String
        let sources: [KubeConfigSource]
        let fingerprint: KubeConfigSourceFingerprint
        let started = ContinuousClock.now
        let task: Task<KubernetesClient.PodMetricsSnapshot?, Never>
    }
    var podMetricsRead: PodMetricsRead?

    /// In-memory overview rows keyed by `overviewCacheKey(contextName:namespace:)`; TTL `overviewSnapshotFreshnessTTL`. Mirrors disk where possible; merged with `ResourceStore` on apply.
    var overviewSnapshotCache: [String: OverviewSnapshotCacheEntry] = [:]

    /// One-shot bypass after cancelled/stale snapshots so the next load for a key does not get stuck behind cooldown.
    var bypassOverviewCooldownKeys: Set<String> = []

    /// Background task: `listPodStatuses` + count queries for sibling namespaces; cancelled on context change.
    var overviewPrefetchTask: Task<Void, Never>?

    /// Background task: warms overview cache for non-selected contexts; cancelled on context change.
    var contextOverviewPrefetchTask: Task<Void, Never>?

    var contextOverviewPrefetchGeneration = UUID()

    var helmBrowserResourceFamily: RuneResourceListFamily = .helmReleases

    var recentNamespacesByContext: [String: [String]] = [:]

    /// Recently selected contexts (most-recent first); used with favorites when selecting prefetch targets.
    var recentContextNames: [String] = []

    let demoContextName = "rune-demo"

    var demoContext: KubeContext { KubeContext(name: demoContextName) }

    static let operatorResourcePageSize = 40

    static let commandPaletteResultCacheLimit = 24

    let refreshDebounceNanoseconds: UInt64 = 120_000_000

    /// Coalesces rapid log preset toggles while still cancelling any in-flight fetch immediately.
    let logsReloadDebounceNanoseconds: UInt64 = 180_000_000

    let terminalOutputFlushNanoseconds: UInt64 = 33_000_000

    static let maximumCloudKubeConfigImportOutputCharacters = 12_000

    /// How long a followed log waits between reads, and a followed pod log
    /// before it is opened again after the server ended it. Tests shorten it.
    var tailLogsReloadNanoseconds: UInt64 = 3_000_000_000

    /// Counts the live watches started, so a watch that ends can tell whether
    /// it is still the one in place.
    var liveStatusUpdatesGeneration = 0

    /// Reads of the followed log that failed in a row. Each one doubles the
    /// wait before the next read, up to eight times the usual.
    var failedLogTailReadsInARow = 0

    let liveStatusUpdateNanoseconds: UInt64 = 12_000_000_000

    let kubeConfigSourceSyncNanoseconds: UInt64 = 2_000_000_000

    let launchExperienceMinimumNanoseconds: UInt64 = 240_000_000

    /// How long `listNamespaces` results are treated as fresh before the next snapshot refresh. Larger clusters feel snappier when we do not refetch namespaces on every navigation.
    let namespaceMetadataTTL: TimeInterval = 120

    /// Maximum age of `overviewSnapshotCache` entries before refresh is preferred over warm paths.
    let overviewSnapshotFreshnessTTL: TimeInterval = 60

    /// Cooldown for repeating heavy overview network calls (pod statuses + count queries).
    /// Within this window, Rune reuses warm overview cache and avoids issuing the same expensive requests.
    let overviewHeavyRequestCooldownTTL: TimeInterval = 12

    /// Maximum age for treating `overviewSnapshotPersistence` loads as warm data when hydrating memory.
    let overviewDiskSnapshotFreshnessTTL: TimeInterval = 60 * 5

    let overviewSnapshotRetentionTTL: TimeInterval = 60 * 20

    let maxOverviewSnapshotEntries = 180

    let maxRecentNamespacesPerContext = 4

    let maxRecentContexts = 8

    /// Cap on namespaces to prefetch per snapshot (pod status + resource counts).
    /// Disabled by default to avoid API pressure that can delay foreground pod loads.
    let maxOverviewPrefetchNamespaces = 0

    let overviewPrefetchThrottleNanoseconds: UInt64 = 120_000_000

    /// Max non-selected contexts to warm in background (favorites + recent first).
    let maxOverviewPrefetchContexts = 2

    let contextOverviewPrefetchThrottleNanoseconds: UInt64 = 250_000_000

    public init(
        state: RuneAppState = RuneAppState(),
        kubeClient: KubernetesClient = KubernetesClient(),
        terminalBackend: PodTerminalSessionBackend? = nil,
        bookmarkManager: BookmarkManager = BookmarkManager(store: UserDefaultsBookmarkStore()),
        picker: KubeConfigPicking = OpenPanelKubeConfigPicker(),
        gkeCredentialFilePicker: any GKECredentialFilePicking = OpenPanelGKECredentialFilePicker(),
        kubeConfigDiscoverer: KubeConfigDiscovering = KubeConfigDiscoverer(),
        store: ResourceStore = ResourceStore(),
        exporter: FileExporting = SavePanelExporter(),
        configuredExporter: ConfiguredExporting = ConfiguredFolderExporter(),
        supportBundleBuilder: any SupportBundleBuilding = JSONSupportBundleBuilder(),
        contextPreferences: ContextPreferencesStoring = UserDefaultsContextPreferencesStore(),
        savedWorkspaceStore: SavedWorkspaceStoring = JSONSavedWorkspaceStore(),
        lastAppStateStore: LastAppStateStoring = NoopLastAppStateStore(),
        terminalWorkspaceStateStore: TerminalWorkspaceStateStoring = NoopTerminalWorkspaceStateStore(),
        kubeConfigImportValidator: KubeConfigImportValidator = KubeConfigImportValidator(),
        kubeConfigImportStore: KubeConfigImportStoring = AppOwnedKubeConfigImportStore(),
        kubeConfigContextRemover: KubeConfigContextRemoving = KubeConfigContextRemover(),
        cloudKubeConfigImporter: CloudKubeConfigImporting = CloudKubeConfigCLIImporter(
            runner: RuneCloudKubeConfigCommandRunner()
        ),
        azureCLISignInRunner: AzureCLISignInRunning = AzureCLISignInRunner(
            runner: RuneCloudKubeConfigCommandRunner()
        ),
        nativeCloudClusterImporter: (any NativeCloudClusterImporting)? = nil,
        nativeAuthConfigurator: any KubernetesNativeAuthConfiguring = DefaultKubernetesNativeCredentialProvider.shared,
        helmCommandRunner: HelmCommandRunning = ProcessHelmCommandRunner(),
        kubeContextList: KubeContextListing? = nil,
        helmReleaseList: HelmReleaseListing? = nil,
        operatorResourceList: OperatorResourceListing? = nil,
        replicaSetList: ReplicaSetListing? = nil,
        overviewSnapshotPersistence: (any OverviewSnapshotCacheStoring)? = nil,
        namespaceListPersistence: (any NamespaceListPersisting)? = nil,
        portForwardBrowserOpener: PortForwardBrowserOpening = WorkspacePortForwardBrowserOpener(),
        diagnostics: DiagnosticsRecorder = DiagnosticsRecorder(),
        rbacCanICheck: RBACCanIChecking? = nil,
        portForwardStart: PortForwardStarting? = nil,
        cronJobSuspendPatch: CronJobSuspendPatching? = nil,
        resourceManifestLoad: ResourceManifestLoading? = nil,
        operatorResourceManifestLoad: OperatorResourceManifestLoading? = nil,
        terminalCommandHistoryDefaults: UserDefaults = .standard
    ) {
        self.state = state
        self.kubeClient = kubeClient
        self.terminalBackend = terminalBackend ?? kubeClient
        self.terminalCommandHistoryDefaults = terminalCommandHistoryDefaults
        self.terminalCommandHistory = Self.loadTerminalCommandHistory(from: terminalCommandHistoryDefaults)
        self.bookmarkManager = bookmarkManager
        self.picker = picker
        self.gkeCredentialFilePicker = gkeCredentialFilePicker
        self.kubeConfigDiscoverer = kubeConfigDiscoverer
        self.store = store
        self.exporter = exporter
        self.configuredExporter = configuredExporter
        self.supportBundleBuilder = supportBundleBuilder
        self.contextPreferences = contextPreferences
        self.savedWorkspaceStore = savedWorkspaceStore
        self.lastAppStateStore = lastAppStateStore
        self.terminalWorkspaceStateStore = terminalWorkspaceStateStore
        self.kubeConfigImportValidator = kubeConfigImportValidator
        self.kubeConfigImportStore = kubeConfigImportStore
        self.kubeConfigContextRemover = kubeConfigContextRemover
        self.cloudKubeConfigImporter = cloudKubeConfigImporter
        self.azureCLISignInRunner = azureCLISignInRunner
        self.nativeCloudClusterImporterStorage = nativeCloudClusterImporter
        self.nativeAuthConfigurator = nativeAuthConfigurator
        self.helmCommandRunner = helmCommandRunner
        self.kubeContextList = kubeContextList ?? { sources in
            try await kubeClient.listContexts(from: sources)
        }
        self.helmReleaseList = helmReleaseList ?? { sources, context, namespace, allNamespaces in
            try await kubeClient.listReleases(
                from: sources,
                context: context,
                namespace: namespace,
                allNamespaces: allNamespaces
            )
        }
        self.operatorResourceList = operatorResourceList ?? { sources, context, namespace in
            try await kubeClient.listOperatorResources(
                from: sources,
                context: context,
                namespace: namespace
            )
        }
        self.replicaSetList = replicaSetList ?? { sources, context, namespace in
            try await kubeClient.listReplicaSets(
                from: sources,
                context: context,
                namespace: namespace
            )
        }
        self.overviewSnapshotPersistenceStorage = overviewSnapshotPersistence
        self.namespaceListPersistenceStorage = namespaceListPersistence
        self.portForwardBrowserOpener = portForwardBrowserOpener
        self.diagnostics = diagnostics
        self.portForwardStart = portForwardStart
        self.resourceManifestLoad = resourceManifestLoad
        self.operatorResourceManifestLoad = operatorResourceManifestLoad
        self.cronJobSuspendPatch = cronJobSuspendPatch ?? { sources, context, namespace, name, suspend in
            try await kubeClient.patchCronJobSuspend(
                from: sources,
                context: context,
                namespace: namespace,
                name: name,
                suspend: suspend
            )
        }
        self.rbacCanICheck = rbacCanICheck ?? { sources, context, namespace, verb, resource, apiGroup, subresource in
            try await kubeClient.canI(
                from: sources,
                context: context,
                namespace: namespace,
                verb: verb,
                resource: resource,
                apiGroup: apiGroup,
                subresource: subresource
            )
        }

        if UserDefaults.standard.runeSaveLastAppState,
           var snapshot = lastAppStateStore.loadLastAppState() {
            if !UserDefaults.standard.runeRememberNavigationHistory, snapshot.navigation != nil {
                snapshot.navigation = nil
                lastAppStateStore.saveLastAppState(snapshot)
            }
            if UserDefaults.standard.runeRememberScopeViews {
                previousScopeViews = Array((snapshot.previousViews ?? []).prefix(RememberedScopeView.limit))
            } else if snapshot.previousViews != nil {
                snapshot.previousViews = nil
                lastAppStateStore.saveLastAppState(snapshot)
            }
            pendingLastAppStateRestore = snapshot
            pendingLastAppStateRestoreGeneration = deferredSelectionRestoreGeneration
            applyInitialLastAppState(snapshot)
        } else if !UserDefaults.standard.runeSaveLastAppState {
            lastAppStateStore.clearLastAppState()
            terminalWorkspaceStateStore.clearTerminalWorkspaceState()
        }

        self.state.setFavoriteContextNames(contextPreferences.loadFavoriteContextNames())
        self.state.setFavoriteResourceIDs(contextPreferences.loadFavoriteResourceIDs())
        self.state.setFavoriteNamespaceIDs(contextPreferences.loadFavoriteNamespaceIDs())
        self.state.setManualProductionContextIDs(contextPreferences.loadManualProductionContextIDs())
        self.hiddenOperatorPrinterColumnFamilies = contextPreferences.loadHiddenOperatorPrinterColumnFamilies()
        self.savedWorkspaces = savedWorkspaceStore.loadSavedWorkspaces()

        // Each subscription is unique and lives for the entire ViewModel lifetime.
        cancellables.reserveCapacity(80)

        state.objectWillChange
            .sink { [weak self] _ in
                self?.invalidateCommandPaletteResultCache()
                self?.objectWillChange.send()
            }
            .store(in: &cancellables)

        $selectedLogPreset
            .dropFirst()
            .sink { [weak self] _ in
                guard self?.isApplyingLastAppStateRestore != true else { return }
                self?.scheduleLogsReloadForSelection()
                self?.scheduleLastAppStatePersistence()
            }
            .store(in: &cancellables)

        $includePreviousLogs
            .dropFirst()
            .sink { [weak self] _ in
                guard self?.isApplyingLastAppStateRestore != true else { return }
                self?.scheduleLogsReloadForSelection()
                self?.scheduleLastAppStatePersistence()
            }
            .store(in: &cancellables)

        $selectedLogContainer
            .dropFirst()
            .sink { [weak self] _ in
                guard self?.isApplyingLastAppStateRestore != true else { return }
                self?.scheduleLogsReloadForSelection()
                self?.scheduleLastAppStatePersistence()
            }
            .store(in: &cancellables)

        func persistOnChange<Value>(_ publisher: Published<Value>.Publisher) {
            publisher.dropFirst()
                .sink { [weak self] _ in self?.scheduleLastAppStatePersistence() }
                .store(in: &cancellables)
        }
        persistOnChange(state.$selectedContext)
        persistOnChange(state.$selectedNamespace)
        persistOnChange(state.$selectedSection)
        persistOnChange(state.$selectedWorkloadKind)
        persistOnChange(state.$selectedPod)
        persistOnChange(state.$selectedDeployment)
        persistOnChange(state.$selectedService)
        persistOnChange(state.$selectedEvent)
        persistOnChange(state.$selectedStatefulSet)
        persistOnChange(state.$selectedDaemonSet)
        persistOnChange(state.$selectedJob)
        persistOnChange(state.$selectedCronJob)
        persistOnChange(state.$selectedReplicaSet)
        persistOnChange(state.$selectedPersistentVolumeClaim)
        persistOnChange(state.$selectedPersistentVolume)
        persistOnChange(state.$selectedStorageClass)
        persistOnChange(state.$selectedHorizontalPodAutoscaler)
        persistOnChange(state.$selectedNetworkPolicy)
        persistOnChange(state.$selectedEndpoint)
        persistOnChange(state.$selectedIngress)
        persistOnChange(state.$selectedConfigMap)
        persistOnChange(state.$selectedSecret)
        persistOnChange(state.$selectedNode)
        persistOnChange(state.$selectedHelmRelease)
        persistOnChange(state.$selectedOperatorResource)
        persistOnChange(state.$selectedRBACResource)
        persistOnChange(state.$isHelmAllNamespaces)
        persistOnChange($podSortColumn)
        persistOnChange($podSortAscending)
        persistOnChange($deploymentSortColumn)
        persistOnChange($deploymentSortAscending)
        persistOnChange($serviceSortColumn)
        persistOnChange($serviceSortAscending)
        persistOnChange($genericResourceSortColumn)
        persistOnChange($genericResourceSortAscending)
        persistOnChange($helmReleaseSortColumn)
        persistOnChange($helmReleaseSortAscending)
        persistOnChange($eventSortColumn)
        persistOnChange($eventSortAscending)
        persistOnChange($operatorResourceSortColumn)
        persistOnChange($operatorResourceSortAscending)
        persistOnChange($operatorResourceFocus)

        // Every change to the YAML (typing, Quick Edit, the editor sheet, a
        // draft restore, a document switch) schedules one validation of that
        // exact text. A newer change cancels the older run, and results are
        // published only while the text is still current, so the problems
        // shown always belong to the text on screen.
        state.$resourceYAML
            .sink { [weak self] yaml in
                guard let self else { return }
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    await Task.yield()
                    guard self.state.resourceYAML == yaml else { return }
                    if let dryRunScope = self.resourceYAMLDryRunScope,
                       !self.resourceYAMLDryRunScopeMatchesCurrentState(dryRunScope) {
                        self.invalidateResourceYAMLDryRun()
                    }
                    self.scheduleResourceYAMLValidation(yaml)
                }
            }
            .store(in: &cancellables)

        state.$resourceSearchQuery
            .removeDuplicates()
            .dropFirst()
            .sink { [weak self] _ in
                self?.operatorResourcePage = 0
            }
            .store(in: &cancellables)

        // A refresh republishes many lists; only the list that changed loses its
        // projection, so an unchanged 5,000-pod list is not re-sorted.
        func invalidateProjectionOnChange<Value>(
            _ publisher: Published<Value>.Publisher,
            _ invalidate: @escaping (RuneAppViewModel) -> Void
        ) {
            publisher.dropFirst()
                .sink { [weak self] _ in
                    guard let self else { return }
                    invalidate(self)
                }
                .store(in: &cancellables)
        }
        func invalidateGenericProjectionOnChange<Value>(_ publisher: Published<Value>.Publisher, kind: KubeResourceKind) {
            invalidateProjectionOnChange(publisher) { $0.visibleGenericResourceCaches[kind] = nil }
        }
        invalidateProjectionOnChange(state.$pods) { $0.visiblePodsCache = nil }
        invalidateProjectionOnChange(state.$deployments) { $0.visibleDeploymentsCache = nil }
        invalidateProjectionOnChange(state.$services) { $0.visibleServicesCache = nil }
        invalidateGenericProjectionOnChange(state.$statefulSets, kind: .statefulSet)
        invalidateGenericProjectionOnChange(state.$daemonSets, kind: .daemonSet)
        invalidateGenericProjectionOnChange(state.$jobs, kind: .job)
        invalidateGenericProjectionOnChange(state.$cronJobs, kind: .cronJob)
        invalidateGenericProjectionOnChange(state.$replicaSets, kind: .replicaSet)
        invalidateGenericProjectionOnChange(state.$persistentVolumeClaims, kind: .persistentVolumeClaim)
        invalidateGenericProjectionOnChange(state.$persistentVolumes, kind: .persistentVolume)
        invalidateGenericProjectionOnChange(state.$storageClasses, kind: .storageClass)
        invalidateGenericProjectionOnChange(state.$horizontalPodAutoscalers, kind: .horizontalPodAutoscaler)
        invalidateGenericProjectionOnChange(state.$networkPolicies, kind: .networkPolicy)
        invalidateGenericProjectionOnChange(state.$endpoints, kind: .endpoint)
        invalidateGenericProjectionOnChange(state.$ingresses, kind: .ingress)
        invalidateGenericProjectionOnChange(state.$configMaps, kind: .configMap)
        invalidateGenericProjectionOnChange(state.$secrets, kind: .secret)
        invalidateGenericProjectionOnChange(state.$nodes, kind: .node)
        invalidateProjectionOnChange(state.$favoriteResourceIDs) { $0.invalidateVisibleResourceCaches() }
        invalidateProjectionOnChange(state.$resourceSearchQuery) { $0.invalidateVisibleResourceCaches() }

        Publishers.CombineLatest3(
            state.$kubeConfigSources,
            state.$selectedContext,
            state.$selectedNamespace
        )
        .map { sources, context, namespace in
            AuthDoctorScope(
                kubeConfigSources: sources,
                selectedContext: context,
                selectedNamespace: namespace
            )
        }
        .removeDuplicates()
        .dropFirst()
        .sink { [weak self] scope in
            if self?.state.selectedContext != scope.selectedContext || self?.state.kubeConfigSources != scope.kubeConfigSources {
                self?.invalidateClusterHealth()
            }
            self?.invalidateAuthDoctorRunForScopeChange()
            self?.invalidateRBACCanIRun()
        }
        .store(in: &cancellables)

        NotificationCenter.default.publisher(for: .runeCachesDidClear)
            .receive(on: DispatchQueue.main)
            .sink { [weak self] _ in
                self?.handleCachesCleared()
            }
            .store(in: &cancellables)

        NotificationCenter.default.publisher(for: UserDefaults.didChangeNotification)
            .sink { @Sendable [weak self] _ in
                self?.receiveUserDefaultsDidChange()
            }
            .store(in: &cancellables)

        NotificationCenter.default.publisher(for: NSApplication.willTerminateNotification)
            .sink { [weak self] _ in
                self?.persistLastAppStateNow()
            }
            .store(in: &cancellables)
    }

    private nonisolated func receiveUserDefaultsDidChange() {
        if Thread.isMainThread {
            MainActor.assumeIsolated {
                handleUserDefaultsDidChange()
            }
        } else {
            Task { @MainActor [weak self] in
                self?.handleUserDefaultsDidChange()
            }
        }
    }

    private func handleUserDefaultsDidChange() {
        requiresProductionSecondConfirmation = UserDefaults.standard.runeWriteSafetyRequireProductionSecondConfirmation
        let customOne = UserDefaults.standard.runeCustomLogPresetConfig(slot: .one)
        let customTwo = UserDefaults.standard.runeCustomLogPresetConfig(slot: .two)
        let customOneChanged = customOne != observedCustomLogPresetOne
        let customTwoChanged = customTwo != observedCustomLogPresetTwo
        observedCustomLogPresetOne = customOne
        observedCustomLogPresetTwo = customTwo
        let showsLogTimestamps = UserDefaults.standard.runeLogsShowTimestamps
        if showsLogTimestamps != observedLogsShowTimestamps {
            observedLogsShowTimestamps = showsLogTimestamps
            switch state.selectedWorkloadKind {
            case .pod where state.selectedPod != nil,
                 .service where state.selectedService != nil,
                 .deployment where state.selectedDeployment != nil:
                scheduleLogsReloadForSelection()
            default:
                break
            }
        }
        if customOneChanged || customTwoChanged {
            // PodLogPreset titles and filters are computed from UserDefaults rather than
            // @Published state, so explicitly refresh the menu and active custom query.
            objectWillChange.send()
            if (selectedLogPreset == .customOne && customOneChanged)
                || (selectedLogPreset == .customTwo && customTwoChanged) {
                scheduleLogsReloadForSelection()
            }
        }
        // This runs on every settings write, whichever key changed. A saved
        // state is written again only when it differs (see
        // `saveLastAppStateIfChanged`), and turning saving off clears what
        // was kept once, not on every later write.
        let savesLastAppState = UserDefaults.standard.runeSaveLastAppState
        let remembersHistory = UserDefaults.standard.runeRememberNavigationHistory
        if remembersHistory != observedRememberNavigationHistory {
            observedRememberNavigationHistory = remembersHistory
            navigationPersistenceChanged(enabled: remembersHistory, keepingLastSession: savesLastAppState)
        }
        if !UserDefaults.standard.runeRememberScopeViews {
            clearRememberedScopeViews(keepingLastSession: savesLastAppState)
        }
        if savesLastAppState {
            scheduleLastAppStatePersistence()
        } else if observedSaveLastAppState != false {
            lastAppStatePersistTask?.cancel()
            lastAppStatePersistTask = nil
            pendingLastAppStateRestore = nil
            pendingLastAppStateRestoreGeneration = nil
            lastAppStateStore.clearLastAppState()
            terminalWorkspaceStateStore.clearTerminalWorkspaceState()
            lastSavedAppStateSnapshot = nil
        }
        observedSaveLastAppState = savesLastAppState
        commandPaletteContextMetadataCache.removeAll(keepingCapacity: true)
        commandPaletteContextsWithoutMetadata.removeAll(keepingCapacity: true)
        invalidateCommandPaletteResultCache()
        // Settings changes the command history limit in its own window.
        applyTerminalCommandHistoryLimit()
    }

    public var workloadKinds: [KubeResourceKind] {
        [.pod, .deployment, .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler]
    }

    public var networkingKinds: [KubeResourceKind] {
        [.service, .endpoint, .ingress, .networkPolicy]
    }

    public var configKinds: [KubeResourceKind] {
        [.configMap, .secret]
    }

    public var storageKinds: [KubeResourceKind] {
        [.persistentVolumeClaim, .persistentVolume, .storageClass, .node]
    }

    public var rbacKinds: [KubeResourceKind] {
        [.serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding]
    }

    public var visibleRBACResources: [ClusterResourceSummary] {
        let list: [ClusterResourceSummary] = {
            switch state.selectedWorkloadKind {
            case .serviceAccount: return state.serviceAccounts
            case .role: return state.rbacRoles
            case .roleBinding: return state.rbacRoleBindings
            case .clusterRole: return state.rbacClusterRoles
            case .clusterRoleBinding: return state.rbacClusterRoleBindings
            default: return []
            }
        }()
        // Read four times in one update of the root view (pane, list, header
        // and bulk selection), and sorted each time before it was kept.
        let key = VisibleRBACResourcesKey(
            kind: state.selectedWorkloadKind,
            query: state.resourceSearchQuery,
            column: genericResourceSortColumn,
            ascending: genericResourceSortAscending,
            favorites: state.favoriteResourceIDs,
            contextName: state.selectedContext?.name
        )
        if let kept = visibleRBACResourcesMemo?.result(for: list, key: key) {
            return kept
        }
        let result = genericResourceSorted(filtered(list) { summaryText(for: $0) })
        visibleRBACResourcesMemo = RuneListMemo(source: list, key: key, result: result)
        return result
    }

    public var writeActionsEnabled: Bool {
        !state.isReadOnlyMode && !isKubeConfigScopeReloadPending
    }

    /// Cluster mutations (apply, delete, scale, exec, rollout) — blocked while a snapshot or resource manifest is still loading so users do not act on stale YAML/lists.
    public var canApplyClusterMutations: Bool {
        guard writeActionsEnabled else { return false }
        if state.isLoading { return false }
        if state.isLoadingResourceDetails { return false }
        return true
    }

    public var canDryRunSelectedResourceYAML: Bool {
        canApplyClusterMutations
            && !isRunningResourceYAMLDryRun
            && state.resourceYAMLHasUnsavedEdits
            && !state.resourceYAML.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            && !state.resourceYAMLValidationIssues.contains(where: { $0.severity == .error })
            && loadedResourceDetailScopeMatchesCurrentSelection()
            && currentWritableResource() != nil
    }

    public var namespaceOptions: [String] {
        guard state.selectedContext != nil else { return [] }
        let manual = currentContextManualNamespaces()
        // Only expose namespaces that belong to the current context.
        // Source from the active state list (cleared on context switch) so we never leak a stale
        // namespace menu from cache before the current context has loaded.
        // If no verified list is loaded yet, expose only this context's selection/manual preferences.
        let options = state.namespaces
        if !options.isEmpty {
            return favoriteSortedNamespaces(sortedNamespaceOptions(options))
        }

        let selected = state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
        if !selected.isEmpty {
            return favoriteSortedNamespaces(sortedNamespaceOptions([selected] + manual))
        }

        return favoriteSortedNamespaces(sortedNamespaceOptions(manual))
    }

    public var manualNamespaceOptions: [String] {
        guard state.selectedContext != nil else { return [] }
        guard state.namespaces.isEmpty else { return [] }
        return favoriteSortedNamespaces(sortedNamespaceOptions(currentContextManualNamespaces()))
    }

    public var podLogContainerOptions: [String] {
        state.selectedPod?.logContainerNames ?? []
    }

    public var overviewUnhealthyItems: [OverviewSignalItem] {
        let items = overviewInsight(\.unhealthy) { $0.unhealthyItems() }
        let issues = clusterHealthIssues
        guard !issues.isEmpty else { return items }
        let health = issues.map {
            OverviewSignalItem(
                id: $0.id, title: $0.title, detail: $0.message, badge: RuneLanguage.current.text(.authDoctor),
                severity: $0.status == .failed ? .critical : .warning
            )
        }
        return health.filter { $0.severity == .critical } + items.filter { $0.severity == .critical }
            + health.filter { $0.severity != .critical } + items.filter { $0.severity != .critical }
    }

    public var overviewIncidentTimelineItems: [OverviewSignalItem] {
        overviewInsight(\.incidents) { $0.incidentTimelineItems() }
    }

    public var overviewDependencyItems: [OverviewDependencyItem] {
        overviewInsight(\.dependencies) { $0.dependencyItems() }
    }

    public var overviewGitOpsRollupItems: [OverviewGitOpsRollupItem] {
        overviewInsight(\.gitOpsRollups) { $0.gitOpsRollupItems() }
    }

    var restartedOverviewPods: [PodSummary] {
        let pods = state.overviewPods
        if let kept = restartedPodsMemo?.value(for: pods, key: 0) { return kept }
        // Move integer indices during the sort. Pod rows contain strings,
        // labels and restart histories, and only need copying once.
        var indices = pods.indices.filter { pods[$0].totalRestarts > 0 }
        indices.sort { left, right in
            if pods[left].totalRestarts != pods[right].totalRestarts {
                return pods[left].totalRestarts > pods[right].totalRestarts
            }
            if pods[left].namespace != pods[right].namespace {
                return pods[left].namespace < pods[right].namespace
            }
            return pods[left].name < pods[right].name
        }
        let restarted = indices.map { pods[$0] }
        restartedPodsMemo = RuneDerivedMemo(source: pods, key: 0, value: restarted)
        return restarted
    }

    /// How many Overview pods are in each phase, by lowercased phase. Counted
    /// once for a pod list; the health badges ask six times in one update.
    var overviewPodStatusCounts: [String: Int] {
        let pods = state.overviewPods
        if let kept = overviewPodStatusCountsMemo?.value(for: pods, key: 0) {
            return kept
        }
        var counts: [String: Int] = [:]
        for pod in pods {
            counts[pod.status.lowercased(), default: 0] += 1
        }
        overviewPodStatusCountsMemo = RuneDerivedMemo(source: pods, key: 0, value: counts)
        return counts
    }

    /// The Overview reads its insights on every update of the root view. Each
    /// is worked out once for a set of lists and kept until a list is replaced.
    private func overviewInsight<Value>(
        _ slot: WritableKeyPath<OverviewInsightsMemo, Value?>,
        _ project: (OverviewInsightsProjector) -> Value
    ) -> Value {
        let projector = overviewInsightsProjector
        let minute = Int(Date().timeIntervalSinceReferenceDate / 60)
        if let memo = overviewInsightsMemo, memo.minute == minute, memo.projector.sharesInputs(with: projector) {
            if let kept = memo[keyPath: slot] {
                return kept
            }
        } else {
            overviewInsightsMemo = OverviewInsightsMemo(projector: projector, minute: minute)
        }
        let value = project(projector)
        overviewInsightsMemo?[keyPath: slot] = value
        return value
    }

    private var overviewInsightsProjector: OverviewInsightsProjector {
        OverviewInsightsProjector(
            pods: state.overviewPods,
            deployments: state.deployments,
            services: state.services,
            ingresses: state.ingresses,
            persistentVolumeClaims: state.persistentVolumeClaims,
            persistentVolumes: state.persistentVolumes,
            events: state.overviewEvents,
            jobs: state.jobs,
            nodes: state.nodes,
            operatorResources: state.operatorResources
        )
    }
}
