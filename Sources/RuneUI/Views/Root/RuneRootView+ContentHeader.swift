import AppKit
import OSLog
import RuneCore
import RuneSecurity
import SwiftUI

extension RuneRootView {
    var contentPane: some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.contentModuleSpacing) {
            if let notice = viewModel.state.activeNotice {
                RuneNoticeBanner(
                    notice: notice,
                    onOpenFolder: viewModel.openSavedLogFolder,
                    onOpenFile: viewModel.openSavedLogFile
                ) {
                    viewModel.state.clearError()
                }
                .transition(.move(edge: .top).combined(with: .opacity))
            }

            contentHeader

            Group {
                switch viewModel.state.selectedSection {
                case .overview:
                    overviewPane
                case .workloads:
                    workloadsPane
                case .networking:
                    networkingPane
                case .config:
                    configPane
                case .storage:
                    storagePane
                case .events:
                    eventsPane
                case .helm:
                    helmPane
                case .terminal:
                    terminalPane
                case .rbac:
                    rbacPane
                }
            }
            .background(RuneRootLayoutProbe(kind: .resourceTableSurface, generation: layoutGeneration))
        }
        .padding(RuneUILayoutMetrics.paneOuterPadding)
        .frame(minWidth: 0, maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
        .background {
            ZStack(alignment: .trailing) {
                RuneGlassPaneSurface(role: .content)
                RuneGlassPaneBorder(role: .content)
                RuneRootLayoutProbe(kind: .content, generation: layoutGeneration)
                paneFocusOutline(isFocused: keyboardPaneFocus == .content)
            }
        }
    }

    var contentHeader: some View {
        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.contentControlSpacing) {
            RuneAdaptiveToolbar(appString(.contentHeaderAccessibility)) {
                HStack(spacing: RuneSpacing.sm) {
                    RuneSymbolTile(
                        viewModel.state.selectedSection.symbolName,
                        tint: Color.accentColor,
                        size: RuneControlHeight.row
                    )
                    Text(viewModel.state.selectedSection.localizedTitle(appString))
                        .runeText(.title, weight: .bold)
                        .lineLimit(1)

                    // A fixed slot that fades, so loading never shifts the header.
                    ProgressView()
                        .controlSize(.small)
                        .opacity(hasAvailableKubernetesContexts && viewModel.state.isLoading ? 1 : 0)
                        .accessibilityHidden(!(hasAvailableKubernetesContexts && viewModel.state.isLoading))
                        .accessibilityLabel(appString(.contentHeaderLoadingSection))
                }
            } secondary: {
                EmptyView()
            }

            if hasAvailableKubernetesContexts {
                contentHeaderStatusStrip
            }

            if hasAvailableKubernetesContexts, showsResourceFilterControls {
                // Events has one kind, so it has no kind picker and no label in its place.
                if viewModel.state.selectedSection != .events {
                    resourceFamilyControlRow
                }
                resourceListToolbar
            } else {
                sectionSpecificControls
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RuneRootLayoutProbe(kind: .header, generation: layoutGeneration))
    }

    var contentHeaderStatusStrip: some View {
        ScrollView(.horizontal, showsIndicators: false) {
            HStack(spacing: RuneSpacing.xs) {
                if viewModel.isProductionContext {
                    productionBanner
                }

                if viewModel.state.isReadOnlyMode {
                    RuneHeaderCapsule(
                        appString(.readOnlyBadge),
                        role: .status,
                        systemImage: "lock.fill",
                        tint: RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette),
                        foregroundColor: RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette),
                        fill: RuneSemanticColorRole.warning.color(in: activeAppearanceTheme.palette).opacity(0.16),
                        accessibilityLabel: interfaceLanguage.text(.modeAccessibility, ["mode": appString(.readOnlyBadge)])
                    )
                }

                // The cluster's load is in view in every section, as in k9s.
                // The Terminal doesn't read it.
                if viewModel.state.selectedSection != .terminal {
                    contextUsageBadge(label: "CPU", value: contextUsageValue(viewModel.state.overviewClusterCPUPercent))
                    contextUsageBadge(label: "MEM", value: contextUsageValue(viewModel.state.overviewClusterMemoryPercent))
                }

                // Live is the normal state and needs no chip; the strip only
                // speaks up while a list is refreshing, stale or failing.
                if let freshness = currentResourceListFreshness, ResourceListFreshnessPresentation.isWorthShowing(freshness.status) {
                    ResourceListFreshnessBadge(freshness: freshness)
                }

                if let counts = currentResourceListCounts {
                    RuneHeaderCapsule(
                        resourceListCountText(visible: counts.visible, total: counts.total),
                        role: .value,
                        systemImage: "list.bullet",
                        accessibilityLabel: interfaceLanguage.text(
                            .resourceListCountAccessibility,
                            ["visible": "\(counts.visible)", "total": "\(counts.total)"]
                        )
                    )
                    // Scope shows in one place: the toolbar's namespace menu (or
                    // Helm's scope menu). The strip only notes lists that the
                    // namespace menu does not apply to.
                    if let note = currentResourceListScopeNote {
                        RuneHeaderCapsule(note, role: .value, systemImage: "globe")
                    }
                }
            }
            .fixedSize(horizontal: true, vertical: false)
        }
        .accessibilityLabel(appString(.contentHeaderSectionStatus))
    }

    var showsResourceFilterControls: Bool {
        switch viewModel.state.selectedSection {
        case .overview, .terminal:
            return false
        default:
            return true
        }
    }

    /// The filter fills the row up to the actions; its clear button sits
    /// inside the field, so there is only the standard gap after it.
    var resourceFilterControls: some View {
        TextField(resourceFilterPrompt, text: Binding(get: {
            viewModel.state.resourceSearchQuery
        }, set: { newValue in
            viewModel.setResourceSearchQuery(newValue)
        }))
        .textFieldStyle(RuneControlTextFieldStyle(trailingAccessoryWidth: RuneUILayoutMetrics.iconButtonSize))
        .frame(minWidth: RuneUILayoutMetrics.resourceFilterFieldMinimumWidth, maxWidth: .infinity)
        .focused($textInputFocus, equals: .resourceFilter)
        .accessibilityLabel(resourceFilterPrompt)
        .overlay(alignment: .trailing) {
            RuneIconButton(
                appString(.clearResourceFilter),
                systemImage: "xmark.circle.fill",
                isDisabled: viewModel.state.resourceSearchQuery.isEmpty
            ) {
                viewModel.setResourceSearchQuery("")
                textInputFocus = .resourceFilter
            }
            .opacity(viewModel.state.resourceSearchQuery.isEmpty ? 0 : 1)
            .padding(.trailing, RuneSpacing.xxs)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .runeHelp(appString(.resourceFilterHelp), enabled: showHoverTooltips)
    }

    var resourceFilterPrompt: String {
        switch viewModel.state.selectedSection {
        case .events:
            return appString(.filterEvents)
        case .helm:
            return effectiveHelmBrowserTab == .releases ? appString(.filterReleases) : appString(.filterOperatorResources)
        default:
            return interfaceLanguage.text(
                .filterResourceKind,
                ["kind": viewModel.state.selectedWorkloadKind.localizedTitle(appString)]
            )
        }
    }

    @ViewBuilder
    var sectionSpecificControls: some View {
        switch viewModel.state.selectedSection {
        case .workloads:
            resourceKindPicker(kinds: viewModel.workloadKinds)
        case .networking:
            resourceKindPicker(kinds: viewModel.networkingKinds)
        case .config:
            resourceKindPicker(kinds: viewModel.configKinds)
        case .storage:
            resourceKindPicker(kinds: viewModel.storageKinds)
        case .rbac:
            resourceKindPicker(kinds: viewModel.rbacKinds)
        case .helm:
            helmBrowserPicker
        default:
            EmptyView()
        }
    }

    var resourceFamilyControlRow: some View {
        sectionSpecificControls
        .frame(
            maxWidth: .infinity,
            minHeight: resourceListControlRowMinimumHeight,
            alignment: .leading
        )
        .background(RuneRootLayoutProbe(kind: .resourceFamily, generation: layoutGeneration))
        .accessibilityIdentifier("resource-family-control-row")
    }

    func resourceKindPicker(kinds: [KubeResourceKind]) -> some View {
        let selection = Binding<KubeResourceKind>(get: {
            viewModel.state.selectedWorkloadKind
        }, set: { kind in
            viewModel.setWorkloadKind(kind)
        })

        return RuneTabBar(appString(.resourceTypePicker), selection: selection, tabs: kinds) { $0.localizedTitle(appString) }
        .controlSize(resourceListControlSize)
        .frame(maxWidth: .infinity, alignment: .leading)
        .accessibilityLabel(appString(.resourceTypePicker))
        .runeHelp(appString(.resourceTypePickerHelp), enabled: showHoverTooltips)
    }

    var helmBrowserPicker: some View {
        let selection = Binding<HelmBrowserTab>(
            get: { effectiveHelmBrowserTab },
            set: { tab in
                helmBrowserTab = tab
                viewModel.setHelmBrowserResourceFamily(tab.resourceListFamily)
            }
        )

        return RuneTabBar(appString(.helmBrowserPicker), selection: selection, tabs: HelmBrowserTab.allCases) { $0.localizedTitle(appString) }
        .controlSize(resourceListControlSize)
        .frame(maxWidth: .infinity, alignment: .leading)
        .accessibilityLabel(appString(.helmBrowserPicker))
    }

    var resourceListControlSize: ControlSize {
        if dynamicTypeSize.isAccessibilitySize
            || effectiveInterfaceFontSize > RuneInterfaceTypography.standardMenuFontSize + 1 {
            return .regular
        }
        return .small
    }

    var resourceListControlRowMinimumHeight: CGFloat {
        resourceListControlSize == .regular
            ? RuneUILayoutMetrics.resourceListToolbarAccessibilityMinimumHeight
            : RuneUILayoutMetrics.resourceListToolbarMinimumHeight
    }

    var effectiveInterfaceFontSize: CGFloat {
        RuneInterfaceTypography.effectiveMenuFontSize(
            configuredFontSize: configuredAppFontSize,
            systemDynamicTypeSize: dynamicTypeSize
        )
    }

    var resourceListToolbar: some View {
        RuneResourceListToolbar {
            resourceFilterControls
                .frame(
                    maxWidth: .infinity,
                    minHeight: resourceListControlRowMinimumHeight,
                    alignment: .leading
                )
                .background(RuneRootLayoutProbe(kind: .resourceFilterRail, generation: layoutGeneration))
        } actions: {
            ZStack(alignment: .leading) {
                Color.clear
                    .frame(height: resourceListControlRowMinimumHeight)
                    .allowsHitTesting(false)
                    .accessibilityHidden(true)
                resourceListToolbarActions
            }
                .frame(
                    maxWidth: .infinity,
                    minHeight: resourceListControlRowMinimumHeight,
                    alignment: .leading
                )
                .background(RuneRootLayoutProbe(kind: .resourceActionsRail, generation: layoutGeneration))
        }
        .background(RuneRootLayoutProbe(kind: .resourceToolbar, generation: layoutGeneration))
    }

    @ViewBuilder
    var resourceListToolbarActions: some View {
        RuneToolbarOverflowRow(spacing: RuneUILayoutMetrics.contentControlSpacing) {
            resourceSortMenu
            contextualResourceListToolbarActions
        }
    }

    @ViewBuilder
    var resourceSortMenu: some View {
        switch viewModel.state.selectedSection {
        case .workloads where viewModel.state.selectedWorkloadKind == .pod:
            RuneResourceSortMenu(
                options: [
                    (.name, appString(.columnName)), (.status, appString(.columnStatus)), (.age, appString(.columnAge)),
                    (.cpu, appString(.columnCPU)), (.cpuPercent, appString(.columnCPU) + " %"),
                    (.memory, appString(.sortMemory)), (.memoryPercent, appString(.sortMemory) + " %"), (.restarts, appString(.columnRestarts))
                ],
                column: viewModel.podSortColumn,
                ascending: viewModel.podSortAscending,
                ascendingTitle: viewModel.podSortColumn == .age ? appString(.sortNewestFirst) : appString(.sortAscending),
                descendingTitle: viewModel.podSortColumn == .age ? appString(.sortOldestFirst) : appString(.sortDescending),
                onSelectColumn: viewModel.togglePodSort,
                onReverseDirection: { viewModel.togglePodSort(viewModel.podSortColumn) }
            )
        case .workloads where viewModel.state.selectedWorkloadKind == .deployment:
            RuneResourceSortMenu(
                options: [(.name, appString(.columnName)), (.replicas, appString(.columnReplicas))],
                column: viewModel.deploymentSortColumn, ascending: viewModel.deploymentSortAscending,
                onSelectColumn: viewModel.toggleDeploymentSort,
                onReverseDirection: { viewModel.toggleDeploymentSort(viewModel.deploymentSortColumn) }
            )
        case .networking where viewModel.state.selectedWorkloadKind == .service:
            RuneResourceSortMenu(
                options: [(.name, appString(.columnName)), (.type, appString(.columnType)), (.clusterIP, appString(.columnClusterIP))],
                column: viewModel.serviceSortColumn, ascending: viewModel.serviceSortAscending,
                onSelectColumn: viewModel.toggleServiceSort,
                onReverseDirection: { viewModel.toggleServiceSort(viewModel.serviceSortColumn) }
            )
        case .workloads, .networking, .config, .storage, .rbac:
            let presentation = RuneGenericResourceColumnPresentation.resolve(
                for: viewModel.state.selectedWorkloadKind,
                language: interfaceLanguage
            )
            RuneResourceSortMenu(
                options: [
                    (.name, appString(.columnName)), (.namespace, appString(.columnNamespace)),
                    (.primary, presentation.primaryTitle), (.secondary, presentation.secondaryTitle)
                ],
                column: viewModel.genericResourceSortColumn, ascending: viewModel.genericResourceSortAscending,
                onSelectColumn: viewModel.toggleGenericResourceSort,
                onReverseDirection: { viewModel.toggleGenericResourceSort(viewModel.genericResourceSortColumn) }
            )
        case .events:
            RuneResourceSortMenu(
                options: [
                    (.lastSeen, appString(.columnLastSeen)), (.reason, appString(.columnReason)), (.type, appString(.columnType)),
                    (.object, appString(.columnObject)), (.namespace, appString(.columnNamespace))
                ],
                column: viewModel.eventSortColumn, ascending: viewModel.eventSortAscending,
                ascendingTitle: viewModel.eventSortColumn == .lastSeen ? appString(.sortOldestFirst) : appString(.sortAscending),
                descendingTitle: viewModel.eventSortColumn == .lastSeen ? appString(.sortNewestFirst) : appString(.sortDescending),
                onSelectColumn: viewModel.toggleEventSort,
                onReverseDirection: { viewModel.toggleEventSort(viewModel.eventSortColumn) }
            )
        case .helm:
            if effectiveHelmBrowserTab == .releases {
                RuneResourceSortMenu(
                    options: [
                        (.name, appString(.columnName)), (.namespace, appString(.columnNamespace)),
                        (.status, appString(.columnStatus)), (.revision, appString(.sortRevision)),
                        (.chart, appString(.columnChart)), (.appVersion, appString(.sortAppVersion))
                    ],
                    column: viewModel.helmReleaseSortColumn, ascending: viewModel.helmReleaseSortAscending,
                    onSelectColumn: viewModel.toggleHelmReleaseSort,
                    onReverseDirection: { viewModel.toggleHelmReleaseSort(viewModel.helmReleaseSortColumn) }
                )
            } else {
                RuneResourceSortMenu(
                    options: [
                        (.name, appString(.columnName)), (.namespace, appString(.columnNamespace)),
                        (.family, appString(.columnFamily)), (.kind, appString(.kind)),
                        (.status, appString(.columnStatus)), (.apiPath, appString(.columnAPIPath))
                    ],
                    column: viewModel.operatorResourceSortColumn, ascending: viewModel.operatorResourceSortAscending,
                    onSelectColumn: viewModel.toggleOperatorResourceSort,
                    onReverseDirection: { viewModel.toggleOperatorResourceSort(viewModel.operatorResourceSortColumn) }
                )
            }
        case .overview, .terminal:
            EmptyView()
        }
    }

    @ViewBuilder
    var contextualResourceListToolbarActions: some View {
        switch viewModel.state.selectedSection {
        case .workloads:
            switch viewModel.state.selectedWorkloadKind {
            case .pod:
                podBulkSelectionControls
            case .deployment:
                EmptyView()
            default:
                genericResourceBulkSelectionControls
            }
        case .networking:
            if viewModel.state.selectedWorkloadKind == .service {
                EmptyView()
            } else {
                genericResourceBulkSelectionControls
            }
        case .config, .storage, .rbac:
            genericResourceBulkSelectionControls
        case .events:
            Button {
                viewModel.saveVisibleEvents()
            } label: {
                Label(appString(.exportEventsEllipsis), systemImage: "square.and.arrow.up")
            }
            .buttonStyle(RuneToolbarButtonStyle())
            .runeMinimumInteractiveTarget()
            .help(appString(.exportEventsHelp))
        case .helm:
            helmResourceListToolbarActions
        case .overview, .terminal:
            EmptyView()
        }
    }

    @ViewBuilder
    var helmResourceListToolbarActions: some View {
        switch effectiveHelmBrowserTab {
        case .releases:
            helmNamespaceScopeMenu(compact: false)
        case .operatorResources:
            operatorResourceToolbarActions
        }
    }

    var operatorResourceToolbarActions: some View {
        ViewThatFits(in: .horizontal) {
            HStack(spacing: RuneUILayoutMetrics.contentControlSpacing) {
                operatorResourceFocusMenu(compact: false)
                operatorResourcePageControls
                operatorPrinterColumnsMenu(compact: false)
                helmNamespaceScopeMenu(compact: false)
            }
            .fixedSize(horizontal: true, vertical: false)

            HStack(spacing: RuneUILayoutMetrics.resourceListCompactRowSpacing) {
                operatorResourceFocusMenu(compact: true)
                operatorResourcePageControls
                operatorPrinterColumnsMenu(compact: true)
                helmNamespaceScopeMenu(compact: true)
            }
            .fixedSize(horizontal: true, vertical: false)
        }
        .accessibilityElement(children: .contain)
        .accessibilityLabel(appString(.operatorResourceControls))
    }

    func operatorResourceFocusMenu(compact: Bool) -> some View {
        RuneToolbarMenu {
            ForEach(OperatorResourceFocus.allCases) { focus in
                Button {
                    viewModel.setOperatorResourceFocus(focus)
                } label: {
                    if focus == viewModel.operatorResourceFocus {
                        Label(focus.title, systemImage: "checkmark")
                    } else {
                        Text(focus.title)
                    }
                }
            }
        } label: {
            if compact {
                Image(systemName: "scope")
            } else {
                Label(
                    interfaceLanguage.text(.operatorResourceFocusLabel, ["focus": viewModel.operatorResourceFocus.title]),
                    systemImage: "scope"
                )
            }
        }
        .runeMinimumInteractiveTarget()
        .help(viewModel.operatorResourceFocusSummary)
        .accessibilityLabel(appString(.operatorResourceFocusAccessibility))
        .accessibilityValue(viewModel.operatorResourceFocus.title)
    }

    var operatorResourcePageControls: some View {
        HStack(spacing: RuneSpacing.hairline) {
            Text(viewModel.operatorResourcePageSummary)
                .runeText(.micro, weight: .medium)
                .foregroundStyle(.runeSecondary)
                .monospacedDigit()
                .lineLimit(1)
                .fixedSize(horizontal: true, vertical: false)
                .accessibilityLabel(appString(.operatorResourcePage))
                .accessibilityValue(viewModel.operatorResourcePageSummary)

            RuneIconButton(
                appString(.operatorResourcePreviousPage),
                systemImage: "chevron.left",
                isDisabled: !viewModel.canPageOperatorResourcesBackward
            ) {
                viewModel.pageOperatorResourcesBackward()
            }

            RuneIconButton(
                appString(.operatorResourceNextPage),
                systemImage: "chevron.right",
                isDisabled: !viewModel.canPageOperatorResourcesForward
            ) {
                viewModel.pageOperatorResourcesForward()
            }
        }
        .accessibilityElement(children: .contain)
    }

    func operatorPrinterColumnsMenu(compact: Bool) -> some View {
        let family = viewModel.operatorPrinterColumnFamilyForCustomization
        let showsColumns = viewModel.showsOperatorPrinterColumnsForCurrentFamily

        return RuneToolbarMenu {
            if let family {
                Button {
                    viewModel.toggleOperatorPrinterColumnsForCurrentFamily()
                } label: {
                    Label(
                        interfaceLanguage.text(
                            showsColumns ? .operatorHidePrinterColumns : .operatorShowPrinterColumns,
                            ["family": family]
                        ),
                        systemImage: showsColumns ? "eye.slash" : "eye"
                    )
                }
            } else {
                Text(appString(.operatorNoPrinterColumnsAvailable))
            }
        } label: {
            if compact {
                Image(systemName: "tablecolumns")
            } else {
                Label(appString(.operatorPrinterColumnsMenu), systemImage: "tablecolumns")
            }
        }
        .runeMinimumInteractiveTarget()
        .disabled(family == nil)
        .help(
            family.map { interfaceLanguage.text(.operatorPrinterColumnsHelp, ["family": $0]) }
                ?? appString(.operatorNoPrinterColumnsHelp)
        )
        .accessibilityLabel(appString(.operatorPrinterColumnsAccessibility))
        .accessibilityValue(showsColumns ? appString(.printerColumnsShown) : appString(.printerColumnsHidden))
    }

    func helmNamespaceScopeMenu(compact: Bool) -> some View {
        RuneToolbarMenu {
            Button {
                viewModel.setHelmAllNamespaces(false)
            } label: {
                if viewModel.state.isHelmAllNamespaces {
                    Text(appString(.currentNamespace))
                } else {
                    Label(appString(.currentNamespace), systemImage: "checkmark")
                }
            }

            Button {
                viewModel.setHelmAllNamespaces(true)
            } label: {
                if viewModel.state.isHelmAllNamespaces {
                    Label(appString(.allNamespaces), systemImage: "checkmark")
                } else {
                    Text(appString(.allNamespaces))
                }
            }
        } label: {
            if compact {
                Image(systemName: viewModel.state.isHelmAllNamespaces ? "globe" : "square.stack.3d.up")
            } else {
                Label(
                    viewModel.state.isHelmAllNamespaces ? appString(.allNamespaces) : appString(.currentNamespace),
                    systemImage: viewModel.state.isHelmAllNamespaces ? "globe" : "square.stack.3d.up"
                )
            }
        }
        .runeMinimumInteractiveTarget()
        .help(appString(.helmNamespaceScopeHelp))
        .accessibilityLabel(appString(.helmNamespaceScope))
        .accessibilityValue(viewModel.state.isHelmAllNamespaces ? appString(.allNamespaces) : currentResourceListScopeLabel)
    }

    var podBulkSelectionControls: some View {
        RuneBulkSelectionBar(
            selectedCount: viewModel.selectedPodCount,
            visibleCount: viewModel.visiblePods.count,
            allVisibleSelected: viewModel.areAllVisiblePodsSelectedForBulkActions,
            onToggleVisibleSelection: viewModel.toggleAllVisiblePodsForBulkActions,
            onClearSelection: viewModel.clearPodBulkSelection
        ) {
            // Always present, dimmed until rows are selected, so selecting
            // never moves the toolbar.
            Group {
                RuneToolbarMenu {
                    Button {
                        viewModel.saveSelectedPodLogsZip()
                    } label: {
                        Label(appString(.exportFullLogsZip), systemImage: "archivebox")
                    }
                    .disabled(viewModel.state.isLoadingLogs)

                    Button {
                        viewModel.saveSelectedPodLogsZipToExportFolder(openAfterSave: false)
                    } label: {
                        Label(appString(.exportFullLogsZipToExportFolder), systemImage: "folder.badge.plus")
                    }
                    .disabled(viewModel.state.isLoadingLogs)

                    Button {
                        viewModel.saveSelectedPodLogsZipToExportFolder(openAfterSave: true)
                    } label: {
                        Label(appString(.exportFullLogsZipAndOpen), systemImage: "archivebox")
                    }
                    .disabled(viewModel.state.isLoadingLogs)

                    Button {
                        viewModel.saveSelectedPodYAMLZip()
                    } label: {
                        Label(appString(.exportYAMLZip), systemImage: "doc.zipper")
                    }
                    .disabled(viewModel.state.isLoadingResourceDetails)
                } label: {
                    Label(appString(.exportMenu), systemImage: "square.and.arrow.up")
                }
                .runeMinimumInteractiveTarget()
                .help(viewModel.selectedPodCount == 0
                    ? appString(.selectPodsToExportHelp)
                    : interfaceLanguage.text(.exportSelectedPodsHelp, count: viewModel.selectedPodCount))
            }
            .disabled(viewModel.selectedPodCount == 0)
        }
    }

    var genericResourceBulkSelectionControls: some View {
        RuneBulkSelectionBar(
            selectedCount: viewModel.selectedGenericResourceCount,
            visibleCount: viewModel.visibleGenericResourcesForBulkActions.count,
            allVisibleSelected: viewModel.areAllVisibleGenericResourcesSelectedForBulkActions,
            onToggleVisibleSelection: viewModel.toggleAllVisibleGenericResourcesForBulkActions,
            onClearSelection: viewModel.clearGenericResourceBulkSelection
        ) {
            Group {
                RuneToolbarMenu {
                    Button {
                        didCopyGenericResourceComparison = false
                        isGenericResourceComparisonPresented = true
                    } label: {
                        Label(appString(.compareSelected), systemImage: "rectangle.split.2x1")
                    }
                    .disabled(!viewModel.canCopySelectedGenericResourceComparison)

                    Divider()

                    Button(role: .destructive) {
                        viewModel.requestDeleteSelectedGenericResources()
                    } label: {
                        Label(appString(.deleteSelected), systemImage: "trash")
                    }
                    .disabled(!viewModel.canApplyClusterMutations)
                } label: {
                    Label(appString(.selectionActionsMenu), systemImage: "ellipsis.circle")
                }
                .runeMinimumInteractiveTarget()
                .help(genericSelectionActionsHelp)
                .popover(isPresented: $isGenericResourceComparisonPresented, arrowEdge: .bottom) {
                    genericResourceComparisonPopover
                }
            }
            .disabled(viewModel.selectedGenericResourceCount == 0)
        }
    }

    var genericSelectionActionsHelp: String {
        let count = viewModel.selectedGenericResourceCount
        if count < 2 {
            return appString(.selectionActionsSingleHelp)
        }
        return interfaceLanguage.text(.selectionActionsHelp, count: count)
    }

    var genericResourceComparisonPopover: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.sm) {
            HStack(spacing: RuneSpacing.xs) {
                Image(systemName: "rectangle.split.2x1")
                    .foregroundStyle(.runeAccent)
                Text(appString(.compareSelectedResourcesTitle))
                    .runeText(.headline)
            }

            Text(appString(.compareSelectedResourcesDetail))
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .fixedSize(horizontal: false, vertical: true)

            ScrollView([.vertical, .horizontal]) {
                Text(viewModel.selectedGenericResourceComparisonText)
                    .runeText(.code)
                    .textSelection(.enabled)
                    .fixedSize(horizontal: true, vertical: true)
                    .frame(maxWidth: .infinity, alignment: .topLeading)
                    .padding(RuneSpacing.inset)
            }
            .background(RuneSurfaceBackground(kind: .editor))

            HStack(spacing: RuneSpacing.xs) {
                if didCopyGenericResourceComparison {
                    Label(appString(.copied), systemImage: "checkmark")
                        .runeText(.micro, weight: .medium)
                        .foregroundStyle(.runeSecondary)
                }

                Spacer()

                Button(appString(.done)) {
                    isGenericResourceComparisonPresented = false
                }
                .keyboardShortcut(.cancelAction)

                Button(appString(.copySummary)) {
                    viewModel.copySelectedGenericResourceComparisonToClipboard()
                    didCopyGenericResourceComparison = true
                }
                .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
            }
        }
        .padding(RuneSpacing.md)
        .frame(width: 430, height: 340)
        .runePointerCursor()
    }
}
