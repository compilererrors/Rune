import AppKit
import CoreText
import RuneCore
import SwiftUI

fileprivate func copyLabelSelector(_ selector: [String: String]) -> String {
    selector
        .sorted { lhs, rhs in lhs.key.localizedStandardCompare(rhs.key) == .orderedAscending }
        .map { "\($0.key)=\($0.value)" }
        .joined(separator: ",")
}

enum RuneAppKitResourceListLayout {
    static let sortIndicatorTrailingInset: CGFloat = 10
    static let sortIndicatorResizeSafetyGap: CGFloat = 3
    static let sortIndicatorSize = NSSize(width: 10, height: 8)
    static let sortIndicatorReservedWidth: CGFloat = sortIndicatorTrailingInset + sortIndicatorSize.width + 4
    /// What the inset table style adds to the columns: 10 pt beside the first
    /// and the last, which are also drawn 6 pt wider than set. Columns that
    /// fill the pane leave this much, or the list scrolls sideways.
    static let viewportTrailingPadding: CGFloat = 32
    static let deploymentReplicaColumnWidth: CGFloat = 88
    static let deploymentFavoriteColumnWidth: CGFloat = PodTableLayout.favoriteColumnWidth
    static let deploymentMinimumNameColumnWidth: CGFloat = 260
    static let serviceTypeColumnWidth: CGFloat = 140
    static let serviceClusterIPColumnWidth: CGFloat = 172
    static let serviceFavoriteColumnWidth = PodTableLayout.favoriteColumnWidth
    static let serviceMinimumNameColumnWidth: CGFloat = 260
    static let genericSelectionColumnWidth = PodTableLayout.selectionColumnWidth
    static let genericPrimaryColumnWidth: CGFloat = 136
    static let genericSecondaryColumnWidth: CGFloat = 152
    static let genericNamespaceColumnWidth: CGFloat = 124
    static let genericPrimaryMinimumColumnWidth: CGFloat = 128
    static let genericSecondaryMinimumColumnWidth: CGFloat = 128
    static let genericNamespaceMinimumColumnWidth: CGFloat = 120
    static let genericFavoriteColumnWidth = PodTableLayout.favoriteColumnWidth
    static let genericMinimumNameColumnWidth: CGFloat = 300
    static let helmStatusColumnWidth: CGFloat = 100
    static let helmNamespaceColumnWidth: CGFloat = 150
    static let helmRevisionColumnWidth: CGFloat = 76
    static let helmChartColumnWidth: CGFloat = 220
    static let helmAppVersionColumnWidth: CGFloat = 120
    static let helmStatusMinimumColumnWidth: CGFloat = 84
    static let helmNamespaceMinimumColumnWidth: CGFloat = 104
    static let helmRevisionMinimumColumnWidth: CGFloat = 58
    static let helmChartMinimumColumnWidth: CGFloat = 112
    static let helmAppVersionMinimumColumnWidth: CGFloat = 80
    static let helmMinimumNameColumnWidth: CGFloat = 300
    static let eventTypeColumnWidth: CGFloat = 108
    static let eventObjectColumnWidth: CGFloat = 210
    static let eventNamespaceColumnWidth: CGFloat = 132
    static let eventLastSeenColumnWidth: CGFloat = 166
    static let eventMessageColumnWidth: CGFloat = 260
    static let eventTypeMinimumColumnWidth: CGFloat = 84
    static let eventObjectMinimumColumnWidth: CGFloat = 130
    static let eventNamespaceMinimumColumnWidth: CGFloat = 104
    /// Room for a whole timestamp, "2026-01-01T10:00:00Z".
    static let eventLastSeenMinimumColumnWidth: CGFloat = 144
    static let eventMessageMinimumColumnWidth: CGFloat = 160
    static let eventMinimumReasonColumnWidth: CGFloat = 136
    static let operatorFavoriteColumnWidth = PodTableLayout.favoriteColumnWidth
    static let operatorFamilyColumnWidth: CGFloat = 132
    static let operatorKindColumnWidth: CGFloat = 150
    static let operatorNamespaceColumnWidth: CGFloat = 126
    static let operatorStatusColumnWidth: CGFloat = 120
    static let operatorPrinterColumnsColumnWidth: CGFloat = 170
    static let operatorAPIPathColumnWidth: CGFloat = 260
    static let operatorFamilyMinimumColumnWidth: CGFloat = 96
    static let operatorKindMinimumColumnWidth: CGFloat = 110
    static let operatorNamespaceMinimumColumnWidth: CGFloat = 104
    static let operatorStatusMinimumColumnWidth: CGFloat = 90
    static let operatorAPIPathMinimumColumnWidth: CGFloat = 150
    static let operatorMinimumNameColumnWidth: CGFloat = 240

    private struct ColumnRule {
        let minimum: CGFloat
        let ideal: CGFloat
        let maximum: CGFloat
        let growthWeight: CGFloat

        init(minimum: CGFloat, ideal: CGFloat, maximum: CGFloat, growthWeight: CGFloat) {
            self.minimum = minimum
            self.ideal = max(minimum, ideal)
            self.maximum = max(self.ideal, maximum)
            self.growthWeight = max(0, growthWeight)
        }

        static func fixed(_ width: CGFloat) -> ColumnRule {
            ColumnRule(minimum: width, ideal: width, maximum: width, growthWeight: 0)
        }
    }

    static func availableColumnWidth(visibleWidth: CGFloat) -> CGFloat {
        max(0, visibleWidth.rounded(.toNearestOrAwayFromZero) - viewportTrailingPadding)
    }

    static func viewportFillingFlexibleWidth(
        baseWidth: CGFloat,
        occupiedWidth: CGFloat,
        visibleWidth: CGFloat,
        minimumWidth: CGFloat,
        maximumWidth: CGFloat
    ) -> CGFloat {
        let residualFillWidth = availableColumnWidth(visibleWidth: visibleWidth) - occupiedWidth
        return min(max(max(baseWidth, residualFillWidth), minimumWidth), maximumWidth)
    }

    static func sortIndicatorRect(in columnRect: NSRect) -> NSRect {
        NSRect(
            x: columnRect.maxX - sortIndicatorTrailingInset - sortIndicatorSize.width,
            y: columnRect.midY - (sortIndicatorSize.height / 2),
            width: sortIndicatorSize.width,
            height: sortIndicatorSize.height
        )
    }

    private static func solveColumnWidths(visibleWidth: CGFloat, rules: [ColumnRule]) -> [CGFloat] {
        let targetWidth = availableColumnWidth(visibleWidth: visibleWidth)
        var widths: [CGFloat] = []
        widths.reserveCapacity(rules.count)
        var minimumWidth: CGFloat = 0
        for rule in rules {
            widths.append(rule.minimum)
            minimumWidth += rule.minimum
        }
        guard targetWidth > minimumWidth else { return widths }

        var remaining = targetWidth - minimumWidth
        var idealGrowthTotal: CGFloat = 0
        for index in rules.indices {
            idealGrowthTotal += max(0, rules[index].ideal - widths[index])
        }
        if idealGrowthTotal > 0 {
            let budget = min(remaining, idealGrowthTotal)
            for index in rules.indices {
                let idealGrowth = max(0, rules[index].ideal - widths[index])
                if idealGrowth > 0 {
                    widths[index] += budget * (idealGrowth / idealGrowthTotal)
                }
            }
            remaining -= budget
        }

        while remaining > 0.01 {
            var totalWeight: CGFloat = 0
            for index in rules.indices
            where rules[index].growthWeight > 0 && widths[index] < rules[index].maximum - 0.01 {
                totalWeight += rules[index].growthWeight
            }
            guard totalWeight > 0 else { break }

            var consumed: CGFloat = 0
            for index in rules.indices
            where rules[index].growthWeight > 0 && widths[index] < rules[index].maximum - 0.01 {
                let requested = remaining * (rules[index].growthWeight / totalWeight)
                let growth = min(requested, rules[index].maximum - widths[index])
                widths[index] += growth
                consumed += growth
            }
            guard consumed > 0.01 else { break }
            remaining -= consumed
        }

        return inSteps(widths, rules: rules)
    }

    /// Every width that changes makes AppKit lay out that column's cells. While
    /// a window is resized the widest column takes what the others, which
    /// change a few points at a time, leave.
    private static func inSteps(_ widths: [CGFloat], rules: [ColumnRule]) -> [CGFloat] {
        guard let widest = rules.indices.max(by: { rules[$0].growthWeight < rules[$1].growthWeight }),
              rules[widest].growthWeight > 0 else { return widths }
        var stepped = widths
        var left: CGFloat = 0
        for index in rules.indices where index != widest && widths[index] > rules[index].minimum && widths[index] < rules[index].maximum {
            stepped[index] = rules[index].minimum + ((widths[index] - rules[index].minimum) / 4).rounded(.down) * 4
            left += widths[index] - stepped[index]
        }
        guard widths[widest] + left <= rules[widest].maximum else { return widths }
        stepped[widest] += left
        return stepped
    }

    static func minimumHeaderColumnWidth(title: String, reservesSortIndicator: Bool) -> CGFloat {
        let font = NSFont.systemFont(ofSize: NSFont.smallSystemFontSize, weight: .semibold)
        let textWidth = ceil((title as NSString).size(withAttributes: [.font: font]).width)
        let contentInset: CGFloat = 10
        let trailingWidth = reservesSortIndicator
            ? sortIndicatorSize.width + 4
            : 0
        // Reserve the same chrome on both sides. This keeps centered labels optically
        // centered and prevents a hover/active chevron from truncating short headers.
        return ceil(textWidth + ((contentInset + trailingWidth) * 2))
    }

    /// Header widths depend on the header titles, so they are measured per
    /// interface language, once each.
    private struct HeaderLayout {
        let pod: (cpu: CGFloat, memory: CGFloat, restarts: CGFloat, age: CGFloat, status: CGFloat)
        let helmRules: [ColumnRule]
        let eventRules: [ColumnRule]
        let operatorRules: [ColumnRule]

        init(language: RuneLanguage) {
            func header(_ key: RuneLocalizedStringKey, sortable: Bool = true) -> CGFloat {
                minimumHeaderColumnWidth(title: language.text(key), reservesSortIndicator: sortable)
            }
            pod = (
                cpu: header(.columnCPU),
                memory: header(.columnMemoryShort),
                restarts: header(.columnRestarts),
                age: header(.columnAge),
                status: header(.columnStatus)
            )
            helmRules = [
                ColumnRule(minimum: helmMinimumNameColumnWidth, ideal: 380, maximum: 10_000, growthWeight: 2.4),
                ColumnRule(minimum: max(helmStatusMinimumColumnWidth, header(.columnStatus)), ideal: helmStatusColumnWidth, maximum: 220, growthWeight: 0.9),
                ColumnRule(minimum: max(helmNamespaceMinimumColumnWidth, header(.columnNamespace)), ideal: helmNamespaceColumnWidth, maximum: 280, growthWeight: 1.1),
                ColumnRule(minimum: max(helmRevisionMinimumColumnWidth, header(.columnRevisionShort)), ideal: helmRevisionColumnWidth, maximum: 150, growthWeight: 0.6),
                ColumnRule(minimum: max(helmChartMinimumColumnWidth, header(.columnChart)), ideal: helmChartColumnWidth, maximum: 420, growthWeight: 1.7),
                ColumnRule(minimum: max(helmAppVersionMinimumColumnWidth, header(.columnAppVersionShort)), ideal: helmAppVersionColumnWidth, maximum: 240, growthWeight: 1)
            ]
            eventRules = [
                ColumnRule(minimum: eventMinimumReasonColumnWidth, ideal: 180, maximum: 10_000, growthWeight: 1.5),
                ColumnRule(minimum: max(eventTypeMinimumColumnWidth, header(.columnType)), ideal: eventTypeColumnWidth, maximum: 220, growthWeight: 0.8),
                ColumnRule(minimum: max(eventObjectMinimumColumnWidth, header(.columnObject)), ideal: eventObjectColumnWidth, maximum: 420, growthWeight: 1.4),
                ColumnRule(minimum: max(eventNamespaceMinimumColumnWidth, header(.columnNamespace)), ideal: eventNamespaceColumnWidth, maximum: 280, growthWeight: 1),
                ColumnRule(minimum: max(eventLastSeenMinimumColumnWidth, header(.columnLastSeen)), ideal: eventLastSeenColumnWidth, maximum: 320, growthWeight: 1.1),
                ColumnRule(minimum: max(eventMessageMinimumColumnWidth, header(.columnMessage, sortable: false)), ideal: eventMessageColumnWidth, maximum: 10_000, growthWeight: 2.2)
            ]
            operatorRules = [
                ColumnRule(minimum: operatorMinimumNameColumnWidth, ideal: 340, maximum: 10_000, growthWeight: 2.2),
                ColumnRule(minimum: max(operatorFamilyMinimumColumnWidth, header(.columnFamily)), ideal: operatorFamilyColumnWidth, maximum: 280, growthWeight: 1),
                ColumnRule(minimum: max(operatorKindMinimumColumnWidth, header(.kind)), ideal: operatorKindColumnWidth, maximum: 300, growthWeight: 1.1),
                ColumnRule(minimum: max(operatorNamespaceMinimumColumnWidth, header(.columnNamespace)), ideal: operatorNamespaceColumnWidth, maximum: 280, growthWeight: 1),
                ColumnRule(minimum: max(operatorStatusMinimumColumnWidth, header(.columnStatus)), ideal: operatorStatusColumnWidth, maximum: 260, growthWeight: 0.9),
                ColumnRule(minimum: max(120, header(.columnPrinterColumns, sortable: false)), ideal: operatorPrinterColumnsColumnWidth, maximum: 360, growthWeight: 1.3),
                ColumnRule(minimum: max(operatorAPIPathMinimumColumnWidth, header(.columnAPIPath)), ideal: operatorAPIPathColumnWidth, maximum: 10_000, growthWeight: 2),
                .fixed(operatorFavoriteColumnWidth)
            ]
        }
    }

    private final class HeaderLayoutCache: @unchecked Sendable {
        private let lock = NSLock()
        private var layouts: [RuneLanguage: HeaderLayout] = [:]

        func layout(for language: RuneLanguage) -> HeaderLayout {
            lock.lock()
            defer { lock.unlock() }
            if let layout = layouts[language] { return layout }
            let layout = HeaderLayout(language: language)
            layouts[language] = layout
            return layout
        }
    }

    private static let headerLayouts = HeaderLayoutCache()
    private static var podHeaderMinimums: (cpu: CGFloat, memory: CGFloat, restarts: CGFloat, age: CGFloat, status: CGFloat) {
        headerLayouts.layout(for: .current).pod
    }
    private static var helmColumnRules: [ColumnRule] { headerLayouts.layout(for: .current).helmRules }
    private static var eventColumnRules: [ColumnRule] { headerLayouts.layout(for: .current).eventRules }
    private static var operatorColumnRules: [ColumnRule] { headerLayouts.layout(for: .current).operatorRules }
    private static let deploymentColumnRules: [ColumnRule] = [
        ColumnRule(minimum: deploymentMinimumNameColumnWidth, ideal: 360, maximum: 10_000, growthWeight: 3),
        ColumnRule(minimum: deploymentReplicaColumnWidth, ideal: deploymentReplicaColumnWidth, maximum: 180, growthWeight: 1),
        .fixed(deploymentFavoriteColumnWidth)
    ]
    private static let serviceColumnRules: [ColumnRule] = [
        ColumnRule(minimum: serviceMinimumNameColumnWidth, ideal: 360, maximum: 10_000, growthWeight: 2.6),
        ColumnRule(minimum: serviceTypeColumnWidth, ideal: serviceTypeColumnWidth, maximum: 220, growthWeight: 1),
        ColumnRule(minimum: serviceClusterIPColumnWidth, ideal: serviceClusterIPColumnWidth, maximum: 260, growthWeight: 1.2),
        .fixed(serviceFavoriteColumnWidth)
    ]
    private static let genericColumnRules: [ColumnRule] = [
        .fixed(genericSelectionColumnWidth),
        ColumnRule(minimum: genericMinimumNameColumnWidth, ideal: 380, maximum: 10_000, growthWeight: 2.8),
        ColumnRule(minimum: genericPrimaryMinimumColumnWidth, ideal: genericPrimaryColumnWidth, maximum: 260, growthWeight: 1.1),
        ColumnRule(minimum: genericSecondaryMinimumColumnWidth, ideal: genericSecondaryColumnWidth, maximum: 360, growthWeight: 1.3),
        ColumnRule(minimum: genericNamespaceMinimumColumnWidth, ideal: genericNamespaceColumnWidth, maximum: 280, growthWeight: 1.1),
        .fixed(genericFavoriteColumnWidth)
    ]
    static func podColumnWidths(
        visibleWidth: CGFloat,
        minimumNameWidth: CGFloat
    ) -> (
        selection: CGFloat,
        name: CGFloat,
        cpu: CGFloat,
        memory: CGFloat,
        restarts: CGFloat,
        age: CGFloat,
        status: CGFloat,
        favorite: CGFloat
    ) {
        let cpuMinimum = max(
            PodTableLayout.cpuWidth,
            podHeaderMinimums.cpu
        )
        let memoryMinimum = max(
            PodTableLayout.memoryWidth,
            podHeaderMinimums.memory
        )
        let restartsMinimum = max(
            PodTableLayout.restartsWidth,
            podHeaderMinimums.restarts
        )
        let ageMinimum = max(
            PodTableLayout.ageWidth,
            podHeaderMinimums.age
        )
        let statusMinimum = max(
            PodTableLayout.statusTotalWidth,
            podHeaderMinimums.status
        )
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: [
                .fixed(PodTableLayout.selectionColumnWidth),
                ColumnRule(
                    minimum: PodTableLayout.clampedNameColumnWidth(minimumNameWidth),
                    ideal: 380,
                    maximum: PodTableLayout.nameColumnMaximumWidth,
                    growthWeight: 3
                ),
                ColumnRule(minimum: cpuMinimum, ideal: max(cpuMinimum, 78), maximum: 160, growthWeight: 0.7),
                ColumnRule(minimum: memoryMinimum, ideal: max(memoryMinimum, 86), maximum: 180, growthWeight: 0.8),
                ColumnRule(minimum: restartsMinimum, ideal: max(restartsMinimum, 108), maximum: 180, growthWeight: 0.9),
                ColumnRule(minimum: ageMinimum, ideal: max(ageMinimum, 82), maximum: 140, growthWeight: 0.6),
                ColumnRule(minimum: statusMinimum, ideal: max(statusMinimum, 118), maximum: 240, growthWeight: 1),
                .fixed(PodTableLayout.favoriteColumnWidth)
            ]
        )
        return (
            selection: widths[0],
            name: widths[1],
            cpu: widths[2],
            memory: widths[3],
            restarts: widths[4],
            age: widths[5],
            status: widths[6],
            favorite: widths[7]
        )
    }

    static func deploymentColumnWidths(visibleWidth: CGFloat) -> (name: CGFloat, replicas: CGFloat, favorite: CGFloat) {
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: deploymentColumnRules
        )
        return (
            name: widths[0],
            replicas: widths[1],
            favorite: widths[2]
        )
    }

    static func serviceColumnWidths(visibleWidth: CGFloat) -> (name: CGFloat, type: CGFloat, clusterIP: CGFloat, favorite: CGFloat) {
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: serviceColumnRules
        )
        return (
            name: widths[0],
            type: widths[1],
            clusterIP: widths[2],
            favorite: widths[3]
        )
    }

    static func genericColumnWidths(
        visibleWidth: CGFloat
    ) -> (selection: CGFloat, name: CGFloat, primary: CGFloat, secondary: CGFloat, namespace: CGFloat, favorite: CGFloat) {
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: genericColumnRules
        )
        return (
            selection: widths[0],
            name: widths[1],
            primary: widths[2],
            secondary: widths[3],
            namespace: widths[4],
            favorite: widths[5]
        )
    }

    static func helmColumnWidths(
        visibleWidth: CGFloat
    ) -> (name: CGFloat, status: CGFloat, namespace: CGFloat, revision: CGFloat, chart: CGFloat, appVersion: CGFloat) {
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: helmColumnRules
        )
        return (
            name: widths[0],
            status: widths[1],
            namespace: widths[2],
            revision: widths[3],
            chart: widths[4],
            appVersion: widths[5]
        )
    }

    static func eventColumnWidths(
        visibleWidth: CGFloat
    ) -> (reason: CGFloat, type: CGFloat, object: CGFloat, namespace: CGFloat, lastSeen: CGFloat, message: CGFloat) {
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: eventColumnRules
        )
        return (
            reason: widths[0],
            type: widths[1],
            object: widths[2],
            namespace: widths[3],
            lastSeen: widths[4],
            message: widths[5]
        )
    }

    static func operatorColumnWidths(
        visibleWidth: CGFloat
    ) -> (name: CGFloat, family: CGFloat, kind: CGFloat, namespace: CGFloat, status: CGFloat, printerColumns: CGFloat, apiPath: CGFloat, favorite: CGFloat) {
        let widths = solveColumnWidths(
            visibleWidth: visibleWidth,
            rules: operatorColumnRules
        )
        return (
            name: widths[0],
            family: widths[1],
            kind: widths[2],
            namespace: widths[3],
            status: widths[4],
            printerColumns: widths[5],
            apiPath: widths[6],
            favorite: widths[7]
        )
    }
}

struct RuneGenericResourceColumnPresentation {
    let primaryTitle: String
    let secondaryTitle: String
    let primaryAlignment: NSTextAlignment
    let secondaryAlignment: NSTextAlignment

    static func resolve(
        for kind: KubeResourceKind?,
        language: RuneLanguage = .current
    ) -> RuneGenericResourceColumnPresentation {
        func presentation(
            _ primaryTitle: RuneLocalizedStringKey,
            _ secondaryTitle: RuneLocalizedStringKey,
            primary primaryAlignment: NSTextAlignment = .left,
            secondary secondaryAlignment: NSTextAlignment = .left
        ) -> RuneGenericResourceColumnPresentation {
            RuneGenericResourceColumnPresentation(
                primaryTitle: language.text(primaryTitle),
                secondaryTitle: language.text(secondaryTitle),
                primaryAlignment: primaryAlignment,
                secondaryAlignment: secondaryAlignment
            )
        }

        switch kind {
        case .statefulSet, .daemonSet, .replicaSet:
            return presentation(.columnReady, .columnSelector, primary: .right)
        case .job:
            return presentation(.columnStatus, .columnProgress)
        case .cronJob:
            return presentation(.columnSchedule, .columnStatus)
        case .endpoint:
            return presentation(.columnReady, .columnPorts, primary: .right)
        case .ingress:
            return presentation(.columnHost, .columnBackend)
        case .configMap:
            return presentation(.columnKeys, .columnData, primary: .right)
        case .secret:
            return presentation(.columnType, .columnValues, secondary: .right)
        case .node:
            return presentation(.columnStatus, .columnVersion)
        case .serviceAccount:
            return presentation(.columnSecrets, .columnTokenPolicy, primary: .right)
        case .role, .clusterRole:
            return presentation(.columnRules, .columnScope, primary: .right)
        case .roleBinding, .clusterRoleBinding:
            return presentation(.columnRole, .columnSubjects, secondary: .right)
        case .persistentVolumeClaim:
            return presentation(.columnStatus, .columnVolume)
        case .persistentVolume:
            return presentation(.columnStatus, .columnCapacity, secondary: .right)
        case .storageClass:
            return presentation(.columnProvisioner, .columnDefault)
        case .horizontalPodAutoscaler:
            return presentation(.columnReplicas, .columnTarget, primary: .right)
        case .networkPolicy:
            return presentation(.columnPolicyTypes, .columnPodSelector)
        case .pod:
            return presentation(.columnStatus, .columnNode)
        case .deployment:
            return presentation(.columnReady, .columnStatus, primary: .right)
        case .service:
            return presentation(.columnType, .columnClusterIP, secondary: .right)
        case .event:
            return presentation(.columnType, .columnMessage)
        case nil:
            return presentation(.columnDetail, .columnInfo)
        }
    }

    static func tableID(for kind: KubeResourceKind?) -> String {
        "genericResources.\(kind?.rawValue ?? "unknown")"
    }
}

@MainActor
private final class RuneAppKitColumnWidthStore {
    static let shared = RuneAppKitColumnWidthStore()

    private let defaults: UserDefaults
    private let keyPrefix = "rune.settings.layout.resourceColumnWidths."
    private var cachedWidths: [String: CGFloat] = [:]
    private var knownPersistedKeys: Set<String> = []
    private var pendingWidths: [String: Double] = [:]
    private var pendingFlush: DispatchWorkItem?

    init(defaults: UserDefaults = .standard) {
        self.defaults = defaults
    }

    func width(tableID: String, columnID: String) -> CGFloat? {
        let storageKey = key(tableID: tableID, columnID: columnID)
        if let cachedWidth = cachedWidths[storageKey] {
            return cachedWidth
        }
        let value = defaults.double(forKey: storageKey)
        guard value > 0 else { return nil }
        let width = CGFloat(value)
        cachedWidths[storageKey] = width
        knownPersistedKeys.insert(storageKey)
        return width
    }

    func setWidth(_ width: CGFloat, tableID: String, columnID: String) {
        guard width > 0 else { return }
        let storageKey = key(tableID: tableID, columnID: columnID)
        let roundedWidth = width.rounded(.toNearestOrAwayFromZero)
        guard cachedWidths[storageKey] != roundedWidth else { return }
        cachedWidths[storageKey] = roundedWidth

        if !knownPersistedKeys.contains(storageKey) {
            if defaults.object(forKey: storageKey) == nil {
                defaults.set(Double(roundedWidth), forKey: storageKey)
            }
            knownPersistedKeys.insert(storageKey)
        }

        pendingWidths[storageKey] = Double(roundedWidth)
        schedulePendingFlush()
    }

    func removeWidth(tableID: String, columnID: String) {
        let storageKey = key(tableID: tableID, columnID: columnID)
        cachedWidths.removeValue(forKey: storageKey)
        knownPersistedKeys.remove(storageKey)
        pendingWidths.removeValue(forKey: storageKey)
        defaults.removeObject(forKey: storageKey)
    }

    func discardCachedWidths(for storageKeys: [String]) {
        for storageKey in storageKeys {
            cachedWidths.removeValue(forKey: storageKey)
            knownPersistedKeys.remove(storageKey)
            pendingWidths.removeValue(forKey: storageKey)
        }
        if pendingWidths.isEmpty {
            pendingFlush?.cancel()
            pendingFlush = nil
        }
    }

    private func key(tableID: String, columnID: String) -> String {
        keyPrefix + tableID + "." + columnID
    }

    private func schedulePendingFlush() {
        guard pendingFlush == nil else { return }
        let workItem = DispatchWorkItem { [weak self] in
            guard let self else { return }
            let widths = self.pendingWidths
            self.pendingWidths.removeAll(keepingCapacity: true)
            self.pendingFlush = nil
            for (storageKey, width) in widths {
                self.defaults.set(width, forKey: storageKey)
            }
        }
        pendingFlush = workItem
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.18, execute: workItem)
    }
}

enum PodShareVisibility {
    /// Previously, hiding an amount also hid its percentage. Import both
    /// generations of switches once so a column reset stays reset.
    static func migrate(hiddenKey: String, in defaults: UserDefaults = .standard) {
        let marker = hiddenKey + ".splitMetrics"
        guard !defaults.bool(forKey: marker) else { return }
        var hidden = Set(defaults.stringArray(forKey: hiddenKey) ?? [])
        let combined = defaults.object(forKey: RuneSettingsKeys.podShowsLimitShare) as? Bool ?? true
        for (amount, percent, key) in [
            ("cpu", "cpuPercent", RuneSettingsKeys.podShowsCPUShare),
            ("memory", "memoryPercent", RuneSettingsKeys.podShowsMemoryShare)
        ] {
            let enabled = defaults.object(forKey: key) as? Bool ?? combined
            if !enabled || hidden.contains(amount) { hidden.insert(percent) }
        }
        if !hidden.isEmpty { defaults.set(hidden.sorted(), forKey: hiddenKey) }
        defaults.set(true, forKey: marker)
    }

    /// Only reserve space for percentages the displayed list can render.
    static func available(in pods: [PodSummary]) -> (cpu: Bool, memory: Bool) {
        (pods.contains { $0.cpuUsage != nil && $0.cpuShare != nil },
         pods.contains { $0.memoryUsage != nil && $0.memoryShare != nil })
    }
}

/// The columns a list's user has hidden, kept per list.
@MainActor
private struct RuneResourceColumnVisibility {
    private static let keyPrefix = "rune.settings.layout.hiddenColumns."

    let tableID: String
    /// Names the rows and takes the room that is left. It is never hidden.
    let flexibleColumn: String
    /// Columns this list doesn't have right now, whatever its user chose.
    let unavailable: Set<String>
    /// As read when the list was last laid out.
    private let hidden: Set<String>

    // Earlier versions stored minimum preferences. Only an explicit drag or
    // content fit pins a column to an exact width, including a narrower Name.
    private var pinnedKey: String { "rune.settings.layout.resourceColumnWidths." + tableID + ".pinned" }

    func pin(_ id: String) {
        var ids = UserDefaults.standard.stringArray(forKey: pinnedKey) ?? []
        guard !ids.contains(id) else { return }
        ids.append(id)
        UserDefaults.standard.set(ids, forKey: pinnedKey)
    }

    private var key: String { Self.keyPrefix + tableID }

    private init(tableID: String, flexibleColumn: String, unavailable: Set<String>) {
        self.tableID = tableID
        self.flexibleColumn = flexibleColumn
        self.unavailable = unavailable
        if tableID == "pods" { PodShareVisibility.migrate(hiddenKey: Self.keyPrefix + tableID) }
        hidden = Set(UserDefaults.standard.stringArray(forKey: Self.keyPrefix + tableID) ?? [])
    }

    static func apply(to tableView: NSTableView, tableID: String, flexibleColumn: String, unavailable: Set<String> = []) {
        let visibility = RuneResourceColumnVisibility(tableID: tableID, flexibleColumn: flexibleColumn, unavailable: unavailable)
        (tableView.headerView as? RuneAppKitResourceTableHeaderView)?.columnVisibility = visibility
        let hidden = visibility.hidden
        for column in tableView.tableColumns {
            let id = column.identifier.rawValue
            let isHidden = unavailable.contains(id) || (id != flexibleColumn && hidden.contains(id))
            if column.isHidden != isHidden { column.isHidden = isHidden }
        }
    }

    /// Sets the widths `propose` gives, fitted to the pane, each column once,
    /// so an update that changes nothing touches no width.
    static func setWidths(in tableView: NSTableView, visibleWidth: CGFloat, _ propose: () -> Void) {
        guard (tableView.headerView as? RuneAppKitResourceTableHeaderView)?.trackingDivider != true else { return }
        RuneAppKitResourceColumnResizeNotificationGate.withSuppressedNotifications(for: tableView) {
            let outer = stagedResourceColumnWidths
            stagedResourceColumnWidths = [:]
            propose()
            let proposed = stagedResourceColumnWidths ?? [:]
            stagedResourceColumnWidths = outer
            let widths = fitted(proposed, in: tableView, visibleWidth: visibleWidth)
            for column in tableView.tableColumns {
                guard let width = widths[ObjectIdentifier(column)], abs(column.width - width) >= 1 else { continue }
                column.width = width
            }
        }
    }

    /// The list fills its pane, and scrolls sideways only when the columns'
    /// minimum widths don't fit. The room of hidden columns goes to the one
    /// that names the rows. Saved widths that are too wide for the pane, such
    /// as a name width saved in a wider window, give way: the other columns
    /// first, down to their minimums, then the name. They stay saved, so a
    /// wider pane shows them again.
    static func fitted(
        _ proposed: [ObjectIdentifier: CGFloat], in tableView: NSTableView, visibleWidth: CGFloat
    ) -> [ObjectIdentifier: CGFloat] {
        guard let visibility = (tableView.headerView as? RuneAppKitResourceTableHeaderView)?.columnVisibility,
              let flexible = tableView.tableColumn(withIdentifier: NSUserInterfaceItemIdentifier(visibility.flexibleColumn)),
              !flexible.isHidden
        else { return proposed }
        var widths = proposed
        func width(_ column: NSTableColumn) -> CGFloat { widths[ObjectIdentifier(column)] ?? column.width }
        let visible = tableView.tableColumns.filter { !$0.isHidden }
        let available = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
        if let ids = UserDefaults.standard.stringArray(forKey: visibility.pinnedKey), !ids.isEmpty {
            var pinned = Set<ObjectIdentifier>()
            for column in visible where ids.contains(column.identifier.rawValue) && column.resizingMask.contains(.userResizingMask) {
                guard let saved = RuneAppKitColumnWidthStore.shared.width(
                    tableID: visibility.tableID, columnID: column.identifier.rawValue
                ), saved.isFinite else { continue }
                let id = ObjectIdentifier(column)
                widths[id] = min(column.maxWidth, max(column.minWidth, saved))
                pinned.insert(id)
            }
            if !pinned.isEmpty {
                // Automatic columns make room first. If only explicit widths
                // remain, use the existing horizontal scroll path.
                let flexibleID = ObjectIdentifier(flexible)
                var room = available - visible.reduce(CGFloat(0)) { $0 + width($1) }
                if !pinned.contains(flexibleID) {
                    let before = width(flexible)
                    let after = min(flexible.maxWidth, max(flexible.minWidth, before + room))
                    widths[flexibleID] = after
                    room -= after - before
                }
                let automatic = visible.filter {
                    $0 !== flexible && !pinned.contains(ObjectIdentifier($0)) && $0.resizingMask.contains(.userResizingMask)
                }
                for (offset, column) in automatic.enumerated() where abs(room) >= 1 {
                    let before = width(column)
                    let adjustment = (room / CGFloat(automatic.count - offset)).rounded(.awayFromZero)
                    let after = min(column.maxWidth, max(column.minWidth, before + adjustment))
                    widths[ObjectIdentifier(column)] = after
                    room -= after - before
                }
                if room < -1 {
                    for column in automatic where room < -1 {
                        let before = width(column)
                        let after = max(column.minWidth, before + room)
                        widths[ObjectIdentifier(column)] = after
                        room -= after - before
                    }
                }
                return widths
            }
        }
        func automaticMinimum(_ column: NSTableColumn) -> CGFloat {
            (column.headerCell as? RuneAppKitResourceTableHeaderCell)?.automaticMinimum ?? column.minWidth
        }
        let room = available - visible.reduce(CGFloat(0)) { $0 + width($1) }
        if room >= 1, !visibility.hidden.isEmpty {
            widths[ObjectIdentifier(flexible)] = min(flexible.maxWidth, width(flexible) + room)
        } else if room <= -1 {
            let others = visible.filter { $0 !== flexible }
            let slack = others.reduce(CGFloat(0)) { $0 + max(0, width($1) - automaticMinimum($1)) }
            let share = slack > 0 ? min(1, -room / slack) : 0
            var othersWidth: CGFloat = 0
            for column in others {
                let current = width(column)
                let fitted = max(automaticMinimum(column), current - (max(0, current - automaticMinimum(column)) * share).rounded(.up))
                if fitted != current { widths[ObjectIdentifier(column)] = fitted }
                othersWidth += fitted
            }
            // In steps of 4 pt, as the solver changes the other columns: every
            // width that changes lays out the column's cells again.
            let room = ((available - othersWidth) / 4).rounded(.down) * 4
            widths[ObjectIdentifier(flexible)] = min(flexible.maxWidth, max(automaticMinimum(flexible), room))
        }
        return widths
    }

    /// Columns without a title, such as the check box and the star, belong to
    /// the row rather than to its facts.
    func canHide(_ column: NSTableColumn) -> Bool {
        let id = column.identifier.rawValue
        let optionalShare = tableID == "pods" && (id == "cpuPercent" || id == "memoryPercent")
        return id != flexibleColumn && (optionalShare || !unavailable.contains(id)) && !column.headerCell.stringValue.isEmpty
    }

    func isEnabled(_ id: String) -> Bool {
        !hidden.contains(id)
    }

    func setHidden(_ isHidden: Bool, columnID: String) {
        var hidden = hidden
        if isHidden { hidden.insert(columnID) } else { hidden.remove(columnID) }
        if hidden.isEmpty {
            showAll()
        } else {
            UserDefaults.standard.set(hidden.sorted(), forKey: key)
        }
    }

    func unpinAll() {
        UserDefaults.standard.removeObject(forKey: pinnedKey)
    }

    func showAll() {
        UserDefaults.standard.removeObject(forKey: key)
    }

    func isCustomized(_ tableView: NSTableView) -> Bool {
        !hidden.isEmpty || tableView.tableColumns.contains {
            RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: $0.identifier.rawValue) != nil
        }
    }
}

/// Opens the header's columns menu. It stays at the trailing edge of the
/// header however far the list is scrolled sideways.
@MainActor
final class RuneResourceColumnsButton: NSButton {
    weak var tableView: NSTableView?
    private var labelLanguage: RuneLanguage?
    private var symbol: (color: NSColor, image: NSImage)?

    init() {
        super.init(frame: .zero)
        isBordered = false
        title = ""
        target = self
        action = #selector(openMenu)
        // Clicks only; Tab goes from the filter to the list as before.
        refusesFirstResponder = true
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) is not used")
    }

    func refreshLabel() {
        let language = RuneLanguage.current
        guard language != labelLanguage else { return }
        labelLanguage = language
        toolTip = language.text(.operatorPrinterColumnsMenu)
        setAccessibilityLabel(toolTip)
    }

    override func draw(_ dirtyRect: NSRect) {
        guard let tableView else { return }
        let theme = RuneAppKitResourceTableTheme.resolved(for: tableView)
        theme.headerFill.setFill()
        NSBezierPath(
            roundedRect: bounds.insetBy(dx: 0, dy: 1),
            xRadius: RuneUILayoutMetrics.compactGlyphCornerRadius, yRadius: RuneUILayoutMetrics.compactGlyphCornerRadius
        ).fill()
        guard let symbol = symbolImage(theme.headerText.withAlphaComponent(isHighlighted ? 1 : 0.72)) else { return }
        symbol.draw(in: NSRect(
            x: (bounds.midX - symbol.size.width / 2).rounded(), y: (bounds.midY - symbol.size.height / 2).rounded(),
            width: symbol.size.width, height: symbol.size.height
        ))
    }

    /// Drawn with every step of a window resize, so made once per colour.
    private func symbolImage(_ color: NSColor) -> NSImage? {
        if let symbol, symbol.color == color { return symbol.image }
        let configuration = NSImage.SymbolConfiguration(pointSize: 11, weight: .medium).applying(.init(paletteColors: [color]))
        let image = NSImage(systemSymbolName: "rectangle.split.3x1", accessibilityDescription: nil)?.withSymbolConfiguration(configuration)
        symbol = image.map { (color, $0) }
        return image
    }

    override func menu(for event: NSEvent) -> NSMenu? {
        (tableView?.headerView as? RuneAppKitResourceTableHeaderView)?.makeColumnsMenu()
    }

    @objc private func openMenu() {
        let menu = (tableView?.headerView as? RuneAppKitResourceTableHeaderView)?.makeColumnsMenu()
        menu?.popUp(positioning: nil, at: NSPoint(x: 0, y: bounds.maxY + 4), in: self)
    }
}

/// Tests that replace stored preferences must also isolate cached widths and
/// prevent deferred resize writes from escaping their fixture lifetime.
@MainActor
func discardResourceColumnWidthStateForTesting(storageKeys: [String]) {
    RuneAppKitColumnWidthStore.shared.discardCachedWidths(for: storageKeys)
}

@MainActor
func invalidateResourceTableSelectionDisplay(
    _ rows: IndexSet,
    in tableView: NSTableView,
    displayImmediately: Bool = false
) {
    for row in rows {
        guard row >= 0, row < tableView.numberOfRows else { continue }
        if let rowView = tableView.rowView(atRow: row, makeIfNecessary: false) {
            rowView.needsDisplay = true
            if displayImmediately {
                rowView.displayIfNeeded()
            }
        } else {
            tableView.setNeedsDisplay(tableView.rect(ofRow: row))
        }
    }
}

/// Bridges AppKit row clicks and SwiftUI-published selection.
/// Deferred `apply()` can otherwise snap the table back to a stale published ID
/// after a click has already moved the AppKit selection forward.
@MainActor
protocol RuneAppKitResourceTableSelectionTrackingDelegate: AnyObject {
    func resourceTableDidFinishMouseSelection(_ tableView: NSTableView)
}

@MainActor
struct RuneAppKitResourceTableSelectionBridge {
    struct UserSelectionIntent: Equatable {
        fileprivate let id: String
        fileprivate let generation: Int
        fileprivate let expectedSelectionRevision: UInt64?
    }

    private(set) var pendingUserSelectedID: String?
    private var publishedSelectedIDBeforeUserSelection: String?
    private var staleApplyGeneration: Int?
    private var pendingExpectedSelectionRevision: UInt64?
    private var highWaterSelectionRevision: UInt64?
    private var highWaterSelectedID: String?
    private var userSelectionIntentGeneration = 0
    private var lastShownSelectedID: String?

    /// True when the selection now shown is another object than last time.
    mutating func noteShownSelection(_ id: String?) -> Bool {
        defer { lastShownSelectedID = id }
        return id != lastShownSelectedID
    }

    mutating func reset() {
        self = Self()
    }

    @discardableResult
    mutating func noteUserSelectedID(
        _ id: String,
        publishedSelectedID: String?,
        staleThroughApplyGeneration: Int,
        publishedSelectionRevision: UInt64? = nil
    ) -> UserSelectionIntent {
        userSelectionIntentGeneration += 1
        pendingUserSelectedID = id
        publishedSelectedIDBeforeUserSelection = publishedSelectedID
        staleApplyGeneration = staleThroughApplyGeneration
        let expectedSelectionRevision: UInt64?
        if let publishedSelectionRevision {
            let revisionFloor = max(
                publishedSelectionRevision,
                highWaterSelectionRevision ?? publishedSelectionRevision
            )
            expectedSelectionRevision = revisionFloor == .max ? .max : revisionFloor + 1
        } else {
            expectedSelectionRevision = nil
        }
        pendingExpectedSelectionRevision = expectedSelectionRevision
        return UserSelectionIntent(
            id: id,
            generation: userSelectionIntentGeneration,
            expectedSelectionRevision: expectedSelectionRevision
        )
    }

    mutating func clearPendingUserSelectedID() {
        guard pendingUserSelectedID != nil else { return }
        userSelectionIntentGeneration += 1
        pendingUserSelectedID = nil
        publishedSelectedIDBeforeUserSelection = nil
        staleApplyGeneration = nil
        pendingExpectedSelectionRevision = nil
    }

    @discardableResult
    mutating func confirmPublishedUserSelection(
        _ intent: UserSelectionIntent,
        selectionRevision: UInt64?
    ) -> Bool {
        guard intent.generation == userSelectionIntentGeneration,
              intent.id == pendingUserSelectedID else { return false }
        guard let selectionRevision,
              let pendingExpectedSelectionRevision else { return true }
        let confirmedRevision = max(selectionRevision, pendingExpectedSelectionRevision)
        self.pendingExpectedSelectionRevision = confirmedRevision
        recordHighWater(revision: confirmedRevision, selectedID: intent.id)
        return true
    }

    mutating func prepareToPublish(
        _ intent: UserSelectionIntent,
        displayedSelectedID: String?,
        staleThroughApplyGeneration: Int,
        publishedSelectedID: String? = nil,
        publishedSelectionRevision: UInt64? = nil
    ) -> Bool {
        guard intent.generation == userSelectionIntentGeneration,
              intent.id == pendingUserSelectedID else { return false }
        if let expectedSelectionRevision = intent.expectedSelectionRevision,
           let publishedSelectionRevision,
           publishedSelectionRevision >= expectedSelectionRevision,
           publishedSelectedID != intent.id {
            // A newer authoritative navigation happened while this gesture was
            // deferred. The old mouse intent must not overwrite it.
            clearPendingUserSelectedID()
            return false
        }
        guard displayedSelectedID == intent.id else { return false }
        staleApplyGeneration = staleThroughApplyGeneration
        return true
    }

    mutating func noteProposedUserSelection<Value: Hashable>(
        _ proposedSelectionIndexes: IndexSet,
        in tableView: NSTableView,
        displayedRows: [RuneAppKitResourceTableRowSnapshot<Value>]?,
        latestRows: [Value],
        latestRowID: (Value) -> String,
        publishedSelectedID: String?,
        staleThroughApplyGeneration: Int,
        publishedSelectionRevision: UInt64? = nil
    ) -> UserSelectionIntent? {
        guard proposedSelectionIndexes.count == 1,
              let row = proposedSelectionIndexes.first,
              let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
              snapshot.id != displayedResourceTableSelectedID(in: tableView, rows: displayedRows),
              latestRows.contains(where: { latestRowID($0) == snapshot.id })
        else { return nil }

        return noteUserSelectedID(
            snapshot.id,
            publishedSelectedID: publishedSelectedID,
            staleThroughApplyGeneration: staleThroughApplyGeneration,
            publishedSelectionRevision: publishedSelectionRevision
        )
    }

    mutating func userSelectionIntentToPublish(
        proposedIntent: UserSelectionIntent?,
        displayedSelectedID: String?,
        publishedSelectedID: String?,
        staleThroughApplyGeneration: Int,
        publishedSelectionRevision: UInt64? = nil
    ) -> UserSelectionIntent? {
        guard let displayedSelectedID else {
            clearPendingUserSelectedID()
            return nil
        }
        guard let proposedIntent else {
            return noteUserSelectedID(
                displayedSelectedID,
                publishedSelectedID: publishedSelectedID,
                staleThroughApplyGeneration: staleThroughApplyGeneration,
                publishedSelectionRevision: publishedSelectionRevision
            )
        }
        guard prepareToPublish(
            proposedIntent,
            displayedSelectedID: displayedSelectedID,
            staleThroughApplyGeneration: staleThroughApplyGeneration,
            publishedSelectedID: publishedSelectedID,
            publishedSelectionRevision: publishedSelectionRevision
        ) else { return nil }
        return proposedIntent
    }

    mutating func projectedSelectedID(
        publishedSelectedID: String?,
        pendingSelectionIsAvailable: Bool,
        applyGeneration: Int,
        publishedSelectionRevision: UInt64? = nil
    ) -> String? {
        if let publishedSelectionRevision {
            return projectedVersionedSelectedID(
                publishedSelectedID: publishedSelectedID,
                publishedSelectionRevision: publishedSelectionRevision,
                pendingSelectionIsAvailable: pendingSelectionIsAvailable
            )
        }

        guard let pendingUserSelectedID else {
            return publishedSelectedID
        }
        guard pendingSelectionIsAvailable else {
            clearPendingUserSelectedID()
            return publishedSelectedID
        }
        if publishedSelectedID == pendingUserSelectedID {
            clearPendingUserSelectedID()
            return publishedSelectedID
        }
        if publishedSelectedID != publishedSelectedIDBeforeUserSelection {
            // Published state moved somewhere other than the clicked row.
            // Treat that as newer external navigation and let it win.
            clearPendingUserSelectedID()
            return publishedSelectedID
        }
        if applyGeneration <= (staleApplyGeneration ?? -1) {
            // This apply was already scheduled when the click happened. Keep the
            // clicked row until SwiftUI has had a chance to publish that click.
            return pendingUserSelectedID
        }
        // A newer SwiftUI update published the same ID that preceded the click.
        // It is authoritative (including an intentional A → B → A transition).
        clearPendingUserSelectedID()
        return publishedSelectedID
    }

    private mutating func projectedVersionedSelectedID(
        publishedSelectedID: String?,
        publishedSelectionRevision: UInt64,
        pendingSelectionIsAvailable: Bool
    ) -> String? {
        if let pendingUserSelectedID,
           let pendingExpectedSelectionRevision {
            guard pendingSelectionIsAvailable else {
                if publishedSelectionRevision < pendingExpectedSelectionRevision {
                    // A stale/filtering projection can temporarily omit the
                    // row during mouse tracking. Keep the ID intent alive so a
                    // following projection can restore it before mouse-up.
                    return selectedIDProtectedByHighWater(
                        publishedSelectedID: publishedSelectedID,
                        publishedSelectionRevision: publishedSelectionRevision
                    )
                }
                clearPendingUserSelectedID()
                return selectedIDProtectedByHighWater(
                    publishedSelectedID: publishedSelectedID,
                    publishedSelectionRevision: publishedSelectionRevision
                )
            }

            if publishedSelectionRevision >= pendingExpectedSelectionRevision {
                recordHighWater(
                    revision: publishedSelectionRevision,
                    selectedID: publishedSelectedID
                )
                clearPendingUserSelectedID()
                return publishedSelectedID
            }

            // Older projections cannot supersede the latest user click.
            return pendingUserSelectedID
        }

        return selectedIDProtectedByHighWater(
            publishedSelectedID: publishedSelectedID,
            publishedSelectionRevision: publishedSelectionRevision
        )
    }

    private mutating func selectedIDProtectedByHighWater(
        publishedSelectedID: String?,
        publishedSelectionRevision: UInt64
    ) -> String? {
        if let highWaterSelectionRevision {
            if publishedSelectionRevision < highWaterSelectionRevision {
                return highWaterSelectedID
            }
            if publishedSelectionRevision == highWaterSelectionRevision,
               publishedSelectedID != highWaterSelectedID {
                return highWaterSelectedID
            }
        }
        recordHighWater(
            revision: publishedSelectionRevision,
            selectedID: publishedSelectedID
        )
        return publishedSelectedID
    }

    private mutating func recordHighWater(revision: UInt64, selectedID: String?) {
        guard highWaterSelectionRevision.map({ revision >= $0 }) ?? true else { return }
        highWaterSelectionRevision = revision
        highWaterSelectedID = selectedID
    }
}

@MainActor
func applyImmediateResourceContextMenuSelection(
    row: Int,
    in tableView: NSTableView
) {
    let rowsToRedraw = tableView.selectedRowIndexes.union(IndexSet(integer: row))
    tableView.selectRowIndexes(IndexSet(integer: row), byExtendingSelection: false)
    invalidateResourceTableSelectionDisplay(rowsToRedraw, in: tableView, displayImmediately: true)
}

@MainActor
func applyResourceTableSelection<Row>(
    selectedID: String?,
    rows: [Row],
    rowID: (Row) -> String,
    in tableView: NSTableView
) {
    let selectedRow = selectedID.flatMap { id in
        rows.firstIndex(where: { rowID($0) == id })
    }
    applyResourceTableSelection(selectedRow: selectedRow, in: tableView)
}

@MainActor
private func applyResourceTableSelection(selectedRow: Int?, in tableView: NSTableView) {
    let previousSelectedRows = tableView.selectedRowIndexes
    guard let selectedRow else {
        guard !previousSelectedRows.isEmpty else { return }
        let previouslyAllowedEmptySelection = tableView.allowsEmptySelection
        tableView.allowsEmptySelection = true
        tableView.deselectAll(nil)
        tableView.allowsEmptySelection = previouslyAllowedEmptySelection
        invalidateResourceTableSelectionDisplay(previousSelectedRows, in: tableView)
        return
    }
    if previousSelectedRows == IndexSet(integer: selectedRow) {
        return
    }
    tableView.selectRowIndexes(IndexSet(integer: selectedRow), byExtendingSelection: false)
    invalidateResourceTableSelectionDisplay(
        previousSelectedRows.union(IndexSet(integer: selectedRow)),
        in: tableView
    )
}

@MainActor
func applyBridgedResourceTableSelection<Row>(
    bridge: inout RuneAppKitResourceTableSelectionBridge,
    publishedSelectedID: String?,
    rows: [Row],
    rowID: (Row) -> String,
    applyGeneration: Int,
    publishedSelectionRevision: UInt64? = nil,
    in tableView: NSTableView
) {
    let pendingID = bridge.pendingUserSelectedID
    let pendingRow = pendingID.flatMap { id in
        rows.firstIndex(where: { rowID($0) == id })
    }
    let selectedID = bridge.projectedSelectedID(
        publishedSelectedID: publishedSelectedID,
        pendingSelectionIsAvailable: pendingRow != nil,
        applyGeneration: applyGeneration,
        publishedSelectionRevision: publishedSelectionRevision
    )
    // Projection may acknowledge and clear the pending ID; reuse its row lookup.
    let selectedRow = selectedID == pendingID ? pendingRow : selectedID.flatMap { id in
        rows.firstIndex(where: { rowID($0) == id })
    }
    applyResourceTableSelection(selectedRow: selectedRow, in: tableView)

    // A selection that came from outside the table (arrow keys in the
    // content pane, the command palette, history) is brought into view. A
    // row the user clicked is in view already, and a refresh that keeps the
    // selection leaves the list where it was scrolled. Before the table has
    // a size there is nothing to scroll; the next apply tries again.
    guard tableView.visibleRect.height > 0 else { return }
    let showsAnotherSelection = bridge.noteShownSelection(selectedID)
    if showsAnotherSelection, selectedID != pendingID, let selectedRow,
       !tableView.rows(in: tableView.visibleRect).contains(selectedRow) {
        tableView.scrollRowToVisible(selectedRow)
    }
}

struct RuneAppKitResourceTableRowSnapshot<Value: Hashable>: Hashable {
    let id: String
    let value: Value
    let cellState: UInt8

    init(id: String, value: Value, cellState: UInt8 = 0) {
        self.id = id
        self.value = value
        self.cellState = cellState
    }
}

func displayedResourceTableRow<Value: Hashable>(
    at row: Int,
    in rows: [RuneAppKitResourceTableRowSnapshot<Value>]?
) -> RuneAppKitResourceTableRowSnapshot<Value>? {
    guard let rows, row >= 0, row < rows.count else { return nil }
    return rows[row]
}

@MainActor
func displayedResourceTableSelectedID<Value: Hashable>(
    in tableView: NSTableView,
    rows: [RuneAppKitResourceTableRowSnapshot<Value>]?
) -> String? {
    displayedResourceTableRow(at: tableView.selectedRow, in: rows)?.id
}

enum RuneAppKitResourceTableRefreshPlan: Equatable {
    case none
    case rows(IndexSet)
    /// Rows were added, removed or reordered after the table was populated.
    case replaceRows
    case reloadAll

    static func resolve<Value: Hashable>(
        previous: [RuneAppKitResourceTableRowSnapshot<Value>]?,
        current: [RuneAppKitResourceTableRowSnapshot<Value>]
    ) -> RuneAppKitResourceTableRefreshPlan {
        guard let previous else { return .reloadAll }
        guard previous.count == current.count else { return .replaceRows }

        var changedRows = IndexSet()
        for index in current.indices {
            guard previous[index].id == current[index].id else { return .replaceRows }
            if previous[index] != current[index] {
                changedRows.insert(index)
            }
        }
        return changedRows.isEmpty ? .none : .rows(changedRows)
    }

    @MainActor
    func apply(to tableView: NSTableView) {
        switch self {
        case .none:
            return
        case let .rows(rows):
            guard !rows.isEmpty, tableView.numberOfColumns > 0 else { return }
            tableView.reloadData(
                forRowIndexes: rows,
                columnIndexes: IndexSet(integersIn: 0..<tableView.numberOfColumns)
            )
        case .reloadAll:
            tableView.reloadData()
        case .replaceRows:
            guard tableView.numberOfColumns > 0 else {
                tableView.reloadData()
                return
            }
            // Keep existing row views and only refresh the rows that have them;
            // a full reload tears down and rebuilds every visible row view.
            tableView.noteNumberOfRowsChanged()
            var loadedRows = IndexSet()
            tableView.enumerateAvailableRowViews { _, row in
                if row >= 0, row < tableView.numberOfRows {
                    loadedRows.insert(row)
                }
            }
            guard !loadedRows.isEmpty else {
                tableView.reloadData()
                return
            }
            tableView.reloadData(
                forRowIndexes: loadedRows,
                columnIndexes: IndexSet(integersIn: 0..<tableView.numberOfColumns)
            )
        }
    }
}

@MainActor
enum RuneAppKitResourceTableStyle {
    static let headerHeight: CGFloat = 24
    static let rowHeight: CGFloat = 34
    static let rowGap: CGFloat = 0
    static let rowHorizontalInset: CGFloat = 0
    static let actionColumnTrailingPadding = RuneAppKitResourceListLayout.viewportTrailingPadding
    static let contentLeadingInset: CGFloat = 10
    static let contentTrailingInset: CGFloat = 10
    static let sortIndicatorGap: CGFloat = 4

    static func apply(to tableView: NSTableView, allowsColumnResizing: Bool) {
        tableView.usesAlternatingRowBackgroundColors = false
        // What `.automatic` gives a list in the content pane, stated so the
        // padding the widths leave for it stays right.
        tableView.style = .inset
        tableView.backgroundColor = .clear
        tableView.gridStyleMask = []
        tableView.rowSizeStyle = .medium
        tableView.rowHeight = rowHeight
        tableView.intercellSpacing = NSSize(width: 0, height: rowGap)
        tableView.allowsMultipleSelection = false
        // User gestures never clear selection (avoids command-click followed by
        // a state-driven snapback): each list's delegate turns an empty
        // proposal down. The table itself may be empty, though. With empty
        // selection disallowed AppKit selects row 0 on its own whenever it
        // re-validates (adding a column while mounting, `reloadData` for a
        // new theme), and that reached the app as a click on the first row.
        tableView.allowsEmptySelection = true
        tableView.allowsColumnResizing = allowsColumnResizing
        tableView.columnAutoresizingStyle = .noColumnAutoresizing
        tableView.selectionHighlightStyle = .none
        tableView.focusRingType = .none
        tableView.autoresizingMask = [.width]
    }

    static func apply(to headerView: RuneAppKitResourceTableHeaderView) {
        headerView.horizontalInset = rowHorizontalInset
        headerView.frame = NSRect(x: 0, y: 0, width: 0, height: headerHeight)
        headerView.autoresizingMask = [.width]
    }

    static func columnContentWidth(in tableView: NSTableView) -> CGFloat {
        tableView.tableColumns.reduce(CGFloat(0)) { width, column in
            column.isHidden ? width : width + column.width
        }
    }

    static func renderedTableWidth(in tableView: NSTableView) -> CGFloat {
        let minimumContentWidth = columnContentWidth(in: tableView)
            + (rowHorizontalInset * 2)
            + actionColumnTrailingPadding
        let viewportWidth = tableView.enclosingScrollView?.widthBesideScroller ?? 0
        return max(minimumContentWidth, viewportWidth.rounded(.toNearestOrAwayFromZero))
    }

    static func updateRenderedTableWidth(on tableView: NSTableView?, updatesVisibleCellsImmediately: Bool = true) {
        guard let tableView else { return }
        let tableWidth = renderedTableWidth(in: tableView)
        var geometryChanged = false
        if abs(tableView.frame.width - tableWidth) >= 1 {
            tableView.setFrameSize(NSSize(width: tableWidth, height: tableView.frame.height))
            geometryChanged = true
        }
        if let headerView = tableView.headerView {
            let headerSize = NSSize(width: tableWidth, height: headerHeight)
            if abs(headerView.frame.width - headerSize.width) >= 1
                || abs(headerView.frame.height - headerSize.height) >= 1 {
                headerView.setFrameSize(headerSize)
                geometryChanged = true
            }
        }
        guard geometryChanged else { return }
        tableView.headerView?.needsDisplay = true
        tableView.needsLayout = true
        tableView.needsDisplay = updatesVisibleCellsImmediately
        tableView.headerView?.needsLayout = true
        guard updatesVisibleCellsImmediately else {
            synchronizeVisibleResizeFrames(on: tableView)
            tableView.headerView?.displayIfNeeded()
            return
        }
        if let scrollView = tableView.enclosingScrollView {
            scrollView.contentView.needsLayout = true
            scrollView.contentView.needsDisplay = true
            // A viewport change is already inside AppKit's resize/layout pass.
            // Reentering tile and drawing every cell here repeats that work
            // before the enclosing split view has finished sizing its panes.
            if let list = scrollView as? RuneAppKitResourceListScrollView, list.isSendingVisibleWidthChange {
                return
            }
            scrollView.contentView.layoutSubtreeIfNeeded()
            scrollView.reflectScrolledClipView(scrollView.contentView)
            scrollView.tile()
        }
        tableView.layoutSubtreeIfNeeded()
        tableView.headerView?.layoutSubtreeIfNeeded()
        let visibleRows = tableView.rows(in: tableView.visibleRect)
        guard visibleRows.location != NSNotFound else { return }
        let upperBound = min(tableView.numberOfRows, visibleRows.location + visibleRows.length)
        guard visibleRows.location < upperBound else { return }
        for row in visibleRows.location..<upperBound {
            if let rowView = tableView.rowView(atRow: row, makeIfNecessary: false) {
                rowView.needsLayout = true
                rowView.needsDisplay = true
                rowView.layoutSubtreeIfNeeded()
            }
            for column in 0..<tableView.numberOfColumns {
                guard let cellView = tableView.view(atColumn: column, row: row, makeIfNecessary: false) else { continue }
                cellView.needsLayout = true
                cellView.needsDisplay = true
                cellView.layoutSubtreeIfNeeded()
            }
        }
        tableView.displayIfNeeded()
        tableView.headerView?.displayIfNeeded()
    }

    static func synchronizeVisibleResizeFrames(on tableView: NSTableView) {
        tableView.enclosingScrollView?.contentView.needsLayout = true
        let visibleRows = tableView.rows(in: tableView.visibleRect)
        guard visibleRows.location != NSNotFound else { return }
        let upperBound = min(tableView.numberOfRows, visibleRows.location + visibleRows.length)
        guard visibleRows.location < upperBound else { return }

        for row in visibleRows.location..<upperBound {
            if let rowView = tableView.rowView(atRow: row, makeIfNecessary: false) {
                let rowFrame = tableView.rect(ofRow: row)
                if abs(rowView.frame.minX - rowFrame.minX) >= 1
                    || abs(rowView.frame.width - rowFrame.width) >= 1 {
                    rowView.frame = rowFrame
                }
                rowView.needsDisplay = true
                rowView.displayIfNeeded()
            }
            for column in 0..<tableView.numberOfColumns {
                guard let cellView = tableView.view(atColumn: column, row: row, makeIfNecessary: false) else { continue }
                let cellFrame = tableView.frameOfCell(atColumn: column, row: row)
                let targetFrame = cellView.superview.map { superview in
                    superview === tableView ? cellFrame : superview.convert(cellFrame, from: tableView)
                } ?? cellFrame
                if abs(cellView.frame.minX - targetFrame.minX) >= 1
                    || abs(cellView.frame.width - targetFrame.width) >= 1 {
                    cellView.frame = targetFrame
                }
            }
        }
    }

    static func invalidateTheme(in scrollView: NSScrollView) {
        guard let tableView = scrollView.documentView as? NSTableView else { return }
        tableView.headerView?.needsDisplay = true
        scrollView.subviews.lazy.compactMap { $0 as? RuneResourceColumnsButton }.first?.needsDisplay = true
        tableView.needsDisplay = true
        let visibleRows = tableView.rows(in: tableView.visibleRect)
        guard visibleRows.location != NSNotFound else { return }
        let upperBound = min(tableView.numberOfRows, visibleRows.location + visibleRows.length)
        guard visibleRows.location < upperBound else { return }
        for row in visibleRows.location..<upperBound {
            tableView.rowView(atRow: row, makeIfNecessary: false)?.needsDisplay = true
        }
    }
}

@MainActor
private enum RuneAppKitResourceTableHost {
    static func make<Coordinator>(
        coordinator: Coordinator,
        resolvedTheme: RuneResolvedTheme,
        columns: [NSTableColumn],
        resizableColumnIdentifiers: Set<String>,
        onResetColumn: @escaping (String) -> Void,
        onColumnResize: @escaping (Notification) -> Void,
        onVisibleWidthChanged: @escaping () -> Void,
        onContextMenu: @escaping (Int, NSTableView) -> NSMenu?,
        onFavoriteToggle: (() -> Void)? = nil
    ) -> NSScrollView where Coordinator: NSObject, Coordinator: NSTableViewDelegate, Coordinator: NSTableViewDataSource {
        let tableView = RuneAppKitResourceTableView()
        tableView.resolvedTheme = resolvedTheme
        tableView.delegate = coordinator
        tableView.dataSource = coordinator
        RuneAppKitResourceTableStyle.apply(to: tableView, allowsColumnResizing: true)

        let headerView = RuneAppKitResourceTableHeaderView()
        RuneAppKitResourceTableStyle.apply(to: headerView)
        headerView.resizableColumnIdentifiers = resizableColumnIdentifiers
        headerView.onResetColumn = onResetColumn
        // The only caller of `onColumnResize`: a drag in the header. The
        // lists must not implement the delegate's `tableViewColumnDidResize`,
        // which AppKit also sends for resizes of its own (aligning fractional
        // widths when the table moves to a Retina display). Those would be
        // stored as widths the user chose, and a stored width stops adapting.
        headerView.onColumnResizeCommitted = { [weak tableView, weak headerView] tableColumn in
            headerView?.columnVisibility?.pin(tableColumn.identifier.rawValue)
            onColumnResize(
                Notification(
                    name: NSTableView.columnDidResizeNotification,
                    object: tableView,
                    userInfo: ["NSTableColumn": tableColumn]
                )
            )
            onVisibleWidthChanged()
            tableView?.enclosingScrollView?.needsLayout = true
        }
        tableView.headerView = headerView
        for column in columns {
            if resizableColumnIdentifiers.contains(column.identifier.rawValue) {
                // Automatic layout ideals must not be hard limits on dragging.
                (column.headerCell as? RuneAppKitResourceTableHeaderCell)?.automaticMinimum = column.minWidth
                column.maxWidth = max(column.maxWidth, 4096)
                column.minWidth = min(column.minWidth, headerView.minimumTitleWidth(for: column))
            }
            tableView.addTableColumn(column)
        }
        tableView.onContextMenu = onContextMenu
        tableView.onFavoriteToggle = onFavoriteToggle

        let scrollView = RuneAppKitResourceListScrollView()
        scrollView.onVisibleWidthChanged = onVisibleWidthChanged
        scrollView.drawsBackground = false
        scrollView.hasVerticalScroller = true
        scrollView.hasHorizontalScroller = true
        scrollView.autohidesScrollers = true
        scrollView.horizontalScrollElasticity = .automatic
        scrollView.verticalScrollElasticity = .automatic
        scrollView.usesPredominantAxisScrolling = true
        scrollView.documentView = tableView
        return scrollView
    }

    static func tableView(in scrollView: NSScrollView) -> NSTableView? {
        scrollView.documentView as? RuneAppKitResourceTableView
    }

    static func invalidateTheme(in scrollView: NSScrollView, resolvedTheme: RuneResolvedTheme) {
        guard let tableView = scrollView.documentView as? RuneAppKitResourceTableView,
              tableView.resolvedTheme.resourceTableRenderSignature
                != resolvedTheme.resourceTableRenderSignature else { return }
        tableView.resolvedTheme = resolvedTheme
        RuneAppKitResourceTableStyle.invalidateTheme(in: scrollView)
    }

    static func configureHorizontalOverflowEdgeGlow(in scrollView: NSScrollView, isEnabled: Bool) {
        (scrollView as? RuneAppKitResourceListScrollView)?.showsHorizontalOverflowEdgeGlow = isEnabled
    }
}

@MainActor
private enum RuneAppKitResourceColumnResizeNotificationGate {
    private static var suppressionDepthByTableID: [ObjectIdentifier: Int] = [:]

    static func withSuppressedNotifications<T>(for tableView: NSTableView, _ work: () throws -> T) rethrows -> T {
        let tableID = ObjectIdentifier(tableView)
        suppressionDepthByTableID[tableID, default: 0] += 1
        defer {
            let nextDepth = (suppressionDepthByTableID[tableID] ?? 1) - 1
            if nextDepth > 0 {
                suppressionDepthByTableID[tableID] = nextDepth
            } else {
                suppressionDepthByTableID.removeValue(forKey: tableID)
            }
        }
        return try work()
    }

    static func isSuppressed(_ notification: Notification) -> Bool {
        guard let tableView = notification.object as? NSTableView else { return false }
        return (suppressionDepthByTableID[ObjectIdentifier(tableView)] ?? 0) > 0
    }
}

@MainActor
func isSuppressedSynchronizedResourceColumnResize(_ notification: Notification) -> Bool {
    RuneAppKitResourceColumnResizeNotificationGate.isSuppressed(notification)
}

/// The widths a list proposes inside `RuneResourceColumnVisibility.setWidths`.
@MainActor
private var stagedResourceColumnWidths: [ObjectIdentifier: CGFloat]?

@MainActor
private func setResourceTableColumnWidthIfNeeded(
    _ width: CGFloat,
    on tableColumn: NSTableColumn
) {
    let clampedWidth = min(max(width, tableColumn.minWidth), tableColumn.maxWidth)
    if stagedResourceColumnWidths != nil {
        stagedResourceColumnWidths?[ObjectIdentifier(tableColumn)] = clampedWidth
        return
    }
    guard abs(tableColumn.width - clampedWidth) >= 1 else { return }
    tableColumn.width = clampedWidth
}

@MainActor
private func resourceTableCellIdentifier(for tableColumn: NSTableColumn) -> NSUserInterfaceItemIdentifier {
    NSUserInterfaceItemIdentifier("rune.resource-cell.\(tableColumn.identifier.rawValue)")
}

@MainActor
private func dequeueResourceTableCell<Cell: NSView>(
    _ identifier: NSUserInterfaceItemIdentifier,
    from tableView: NSTableView,
    make: () -> Cell,
    configure: (Cell) -> Void
) -> Cell {
    let cell = tableView.makeView(withIdentifier: identifier, owner: tableView.delegate) as? Cell
        ?? make()
    cell.identifier = identifier
    configure(cell)
    return cell
}

@MainActor
private func dequeueResourceTableRow(from tableView: NSTableView) -> RuneAppKitResourceTableRowView {
    let identifier = NSUserInterfaceItemIdentifier("rune.resource-row")
    let rowView = tableView.makeView(withIdentifier: identifier, owner: tableView.delegate)
        as? RuneAppKitResourceTableRowView
        ?? RuneAppKitResourceTableRowView(horizontalInset: RuneAppKitResourceTableStyle.rowHorizontalInset)
    rowView.identifier = identifier
    return rowView
}

@MainActor
private func resourceTableLabelCell(
    in tableView: NSTableView,
    column: NSTableColumn,
    text: String,
    font: NSFont,
    alignment: NSTextAlignment,
    textColor: NSColor = .labelColor,
    tooltip: String? = nil,
    lineBreakMode: NSLineBreakMode = .byTruncatingTail
) -> RuneAppKitCenteredLabelCell {
    dequeueResourceTableCell(
        resourceTableCellIdentifier(for: column),
        from: tableView,
        make: { RuneAppKitCenteredLabelCell(frame: .zero) }
    ) { cell in
        cell.configure(
            text: text,
            font: font,
            alignment: alignment,
            textColor: textColor,
            tooltip: tooltip,
            lineBreakMode: lineBreakMode
        )
    }
}

@MainActor
private func resourceTablePillCell(
    in tableView: NSTableView,
    column: NSTableColumn,
    text: String,
    color: NSColor,
    tooltip: String? = nil
) -> RuneAppKitPillCell {
    dequeueResourceTableCell(
        resourceTableCellIdentifier(for: column),
        from: tableView,
        make: { RuneAppKitPillCell(frame: .zero) }
    ) { cell in
        cell.configure(text: text, color: color, tooltip: tooltip)
    }
}

@MainActor
private func resourceTableFavoriteCell(
    in tableView: NSTableView,
    column: NSTableColumn,
    isFavorite: Bool,
    row: Int,
    target: AnyObject,
    action: Selector
) -> RuneAppKitFavoriteButtonCell {
    dequeueResourceTableCell(
        resourceTableCellIdentifier(for: column),
        from: tableView,
        make: { RuneAppKitFavoriteButtonCell(frame: .zero) }
    ) { cell in
        cell.configure(
            isFavorite: isFavorite,
            row: row,
            target: target,
            action: action
        )
    }
}

@MainActor
private func resourceTableCheckboxCell(
    in tableView: NSTableView,
    column: NSTableColumn,
    isSelected: Bool,
    row: Int,
    resourceName: String,
    target: AnyObject,
    action: Selector
) -> RuneAppKitCheckboxCell {
    dequeueResourceTableCell(
        resourceTableCellIdentifier(for: column),
        from: tableView,
        make: { RuneAppKitCheckboxCell(frame: .zero) }
    ) { cell in
        cell.configure(
            isSelected: isSelected,
            row: row,
            resourceName: resourceName,
            target: target,
            action: action
        )
    }
}

@MainActor
private func synchronizeResourceTableSortDescriptors(
    on tableView: NSTableView,
    key: String,
    ascending: Bool
) {
    if tableView.sortDescriptors.count == 1,
       let current = tableView.sortDescriptors.first,
       current.key == key,
       current.ascending == ascending {
        return
    }
    tableView.sortDescriptors = [NSSortDescriptor(key: key, ascending: ascending)]
}

@MainActor
@discardableResult
func applySynchronizedResourceColumnResize(
    _ proposedWidth: CGFloat,
    for tableColumn: NSTableColumn,
    in tableView: NSTableView
) -> CGFloat {
    let width = min(
        max(proposedWidth.rounded(.toNearestOrAwayFromZero), tableColumn.minWidth),
        tableColumn.maxWidth
    )
    guard abs(tableColumn.width - width) >= 1 else { return tableColumn.width }
    RuneAppKitResourceColumnResizeNotificationGate.withSuppressedNotifications(for: tableView) {
        tableColumn.width = width
    }
    RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView, updatesVisibleCellsImmediately: false)
    return width
}

fileprivate struct RuneAppKitResourceTableTheme {
    private static let nativeSelectedRowFill = NSColor(name: nil, dynamicProvider: { appearance in
        var color = NSColor.controlBackgroundColor
        appearance.performAsCurrentDrawingAppearance {
            color = RuneThemeContrast.RGB(.controlAccentColor)
                .over(RuneThemeContrast.RGB(.controlBackgroundColor), opacity: 0.11).nsColor
        }
        return color
    })

    let headerFill: NSColor
    let headerText: NSColor
    let headerDivider: NSColor
    let columnDivider: NSColor
    let columnDividerResizable: NSColor
    let rowFill: NSColor
    let selectedRowFill: NSColor
    let rowStroke: NSColor

    static func resolved(_ theme: RuneResolvedTheme) -> RuneAppKitResourceTableTheme {
        if theme.isNative {
            return RuneAppKitResourceTableTheme(
                headerFill: .controlBackgroundColor,
                headerText: .headerTextColor,
                headerDivider: NSColor.separatorColor.withAlphaComponent(0.24),
                columnDivider: NSColor.gridColor.withAlphaComponent(0.28),
                columnDividerResizable: NSColor.gridColor.withAlphaComponent(0.48),
                // Use the same opaque surfaces as the cell contrast calculation.
                // Vibrancy behind a translucent row otherwise changes its contrast.
                rowFill: .controlBackgroundColor,
                selectedRowFill: nativeSelectedRowFill,
                rowStroke: NSColor.separatorColor.withAlphaComponent(0.20)
            )
        }
        guard let appKit = theme.appKitPalette else {
            return themed(text: "#1f2933", stroke: "#d4d2c9", row: "#f1f0ea", selected: "#3d70b2", selectedAlpha: 0.14)
        }
        return themed(
            text: appKit.foreground,
            stroke: appKit.stroke,
            row: appKit.row,
            selected: appKit.accent,
            selectedAlpha: appKit.selectedAlpha
        )
    }

    @MainActor
    static func resolved(for view: NSView) -> RuneAppKitResourceTableTheme {
        var candidate: NSView? = view
        while let current = candidate {
            if let tableView = current as? RuneAppKitResourceTableView {
                return tableView.resourceTableTheme
            }
            if let headerView = current as? NSTableHeaderView,
               let tableView = headerView.tableView as? RuneAppKitResourceTableView {
                return tableView.resourceTableTheme
            }
            candidate = current.superview
        }
        return resolved(RuneAppearanceTheme.native.resolvedTheme)
    }

    private static func themed(
        text: String,
        stroke: String,
        row: String,
        selected: String,
        selectedAlpha: CGFloat = 0.18
    ) -> RuneAppKitResourceTableTheme {
        let strokeColor = NSColor.runeHex(stroke)
        return RuneAppKitResourceTableTheme(
            headerFill: NSColor.runeHex(row),
            headerText: NSColor.runeHex(text),
            headerDivider: strokeColor.withAlphaComponent(0.40),
            columnDivider: strokeColor.withAlphaComponent(0.32),
            columnDividerResizable: strokeColor.withAlphaComponent(0.56),
            rowFill: NSColor.runeHex(row),
            selectedRowFill: RuneThemeContrast.RGB(NSColor.runeHex(selected)).over(RuneThemeContrast.RGB(NSColor.runeHex(row)), opacity: Double(selectedAlpha)).nsColor,
            rowStroke: strokeColor.withAlphaComponent(0.30)
        )
    }
}

fileprivate extension RuneResolvedTheme {
    var resourceTableRenderSignature: String {
        guard let appKitPalette else { return "\(id)|native:\(isNative)" }
        return [
            id,
            appKitPalette.foreground,
            appKitPalette.accent,
            appKitPalette.stroke,
            appKitPalette.row,
            appKitPalette.success, appKitPalette.warning, appKitPalette.danger, appKitPalette.info,
            palette.map { RuneThemeColorParser.rgbaHex(NSColor($0.secondaryText)) ?? "" } ?? "",
            String(Double(appKitPalette.selectedAlpha))
        ].joined(separator: "|")
    }
}

/// Resolves the SwiftUI-provided Rune theme from either table content or its
/// separate AppKit header hierarchy. `NSTableHeaderView` is hosted in the
/// scroll view's header clip view, so walking only `superview` cannot reach the
/// document table.
@MainActor
func resolvedRuneResourceTableTheme(for view: NSView) -> RuneResolvedTheme {
    var candidate: NSView? = view
    while let current = candidate {
        if let tableView = current as? RuneAppKitResourceTableView {
            return tableView.resolvedTheme
        }
        if let headerView = current as? NSTableHeaderView,
           let tableView = headerView.tableView as? RuneAppKitResourceTableView {
            return tableView.resolvedTheme
        }
        candidate = current.superview
    }
    return RuneAppearanceTheme.native.resolvedTheme
}

/// All resource families share these cells; resolve their ink against both row states.
@MainActor
func runeResourceCellColor(_ requested: NSColor, theme: RuneResolvedTheme, tintOpacity: Double = 0) -> NSColor {
    let palette = theme.palette
    let color: NSColor
    if requested == .labelColor { color = palette.map { NSColor($0.foreground) } ?? requested }
    else if requested == .secondaryLabelColor { color = palette.map { NSColor($0.secondaryText) } ?? requested }
    else if requested == .systemGreen { color = palette.map { NSColor($0.success) } ?? requested }
    else if requested == .systemOrange || requested == .systemYellow { color = palette.map { NSColor($0.warning) } ?? requested }
    else if requested == .systemRed { color = palette.map { NSColor($0.danger) } ?? requested }
    else if requested == .systemBlue { color = palette.map { NSColor($0.info) } ?? requested }
    else { color = requested }
    let row = RuneThemeContrast.RGB(palette.map { NSColor($0.row) } ?? .controlBackgroundColor)
    let accent = RuneThemeContrast.RGB(palette.map { NSColor($0.accentFill) } ?? .controlAccentColor)
    let selected = accent.over(row, opacity: Double(theme.appKitPalette?.selectedAlpha ?? 0.11))
    let backgrounds = [row, selected].map { RuneThemeContrast.RGB(requested).over($0, opacity: tintOpacity).nsColor }
    return RuneThemeContrast.readable(color, over: backgrounds)
}

fileprivate struct RuneResourceCellInkKey: Hashable {
    let requested: NSColor
    let tintOpacity: Double
    let appearance: NSAppearance.Name
}

/// Cached `runeResourceCellColor` for cells inside a resource table. The cache
/// lives on the table and is cleared whenever its theme changes, so scrolling
/// never repeats the contrast search for colors it has already resolved.
@MainActor
func runeResourceCellInk(_ requested: NSColor, for view: NSView, tintOpacity: Double = 0) -> NSColor {
    var candidate: NSView? = view
    var tableView: RuneAppKitResourceTableView?
    while let current = candidate {
        if let table = current as? RuneAppKitResourceTableView { tableView = table; break }
        candidate = current.superview
    }
    guard let tableView else {
        return runeResourceCellColor(requested, theme: resolvedRuneResourceTableTheme(for: view), tintOpacity: tintOpacity)
    }
    let key = RuneResourceCellInkKey(
        requested: requested,
        tintOpacity: tintOpacity,
        appearance: NSAppearance.currentDrawing().name
    )
    if let cached = tableView.cellInkCache[key] { return cached }
    let resolved = runeResourceCellColor(requested, theme: tableView.resolvedTheme, tintOpacity: tintOpacity)
    tableView.cellInkCache[key] = resolved
    return resolved
}

/// What a table's displayed rows were built from, so an update that brings
/// nothing new is recognised without touching the rows. Every list is handed
/// its rows again on each update of the root view, whatever changed.
struct RuneAppKitResourceTableInputMemo<Row> {
    private var rows: [Row]?
    private var marks: AnyHashable?

    /// True when `candidate` is the very array given last time and
    /// `candidateMarks`, everything the row state depends on besides the
    /// rows (bulk selection, favourites), is equal too. Marks are nil when
    /// the caller cannot say; then nothing counts as unchanged.
    func matches(rows candidate: [Row], marks candidateMarks: AnyHashable?) -> Bool {
        guard let candidateMarks, let rows, candidateMarks == marks else { return false }
        return runeArraysShareStorage(candidate, rows)
    }

    mutating func remember(rows: [Row], marks: AnyHashable?) {
        self.rows = rows
        self.marks = marks
    }
}

private func podStatusColor(for status: String) -> NSColor {
    RuneInspectorStatus.tableColor(for: status)
}

struct AppKitPodTableView: NSViewRepresentable {
    let pods: [PodSummary]
    let selectedPodID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let selectedPodIDs: Set<String>
    let sortColumn: PodListSortColumn
    let sortAscending: Bool
    let nameColumnWidth: CGFloat
    let canApplyClusterMutations: Bool
    let isFavorite: (PodSummary) -> Bool
    /// What the row marks depend on besides the rows and the bulk selection:
    /// the favourites. The table gets its rows again on every update of the
    /// root view, whatever changed. With this token, an update that brings
    /// the same array, selection and token skips rebuilding and comparing
    /// every row.
    var rowStateToken: AnyHashable? = nil
    let onSelectPod: (PodSummary) -> Void
    let onToggleBulkSelection: (PodSummary) -> Void
    let onToggleSort: (PodListSortColumn) -> Void
    let onNameColumnWidthChanged: (CGFloat) -> Void
    let onToggleFavorite: (PodSummary) -> Void
    let onOpenLogs: (PodSummary) -> Void
    let onOpenExec: (PodSummary) -> Void
    let onOpenDescribe: (PodSummary) -> Void
    let onOpenYAML: (PodSummary) -> Void
    let onDelete: (PodSummary) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false
    @RuneSetting(RuneSettingsKeys.podColorEnabled) private var colorEnabled = false
    @RuneSetting(RuneSettingsKeys.podColorBasis) private var colorBasis = PodColorRule.Basis.memory.rawValue
    @RuneSetting(RuneSettingsKeys.podColorScope) private var colorScope = PodColorRule.Scope.value.rawValue
    @RuneSetting(RuneSettingsKeys.podColorWarningPercent) private var colorWarningPercent = PodColorRule.defaultWarningPercent
    @RuneSetting(RuneSettingsKeys.podColorCriticalPercent) private var colorCriticalPercent = PodColorRule.defaultCriticalPercent

    /// Which pods stand out as close to what they may use.
    private var colorRule: PodColorRule {
        PodColorRule(
            isEnabled: colorEnabled,
            storedBasis: colorBasis,
            scope: PodColorRule.Scope(rawValue: colorScope) ?? .value,
            warningPercent: colorWarningPercent,
            criticalPercent: colorCriticalPercent
        )
    }

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: PodColumn.allCases.map { $0.tableColumn(nameColumnWidth: nameColumnWidth) },
            resizableColumnIdentifiers: Set(PodColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateTableGeometry() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            },
            onFavoriteToggle: { [weak coordinator = context.coordinator] in
                guard let tableView = coordinator?.tableView else { return }
                coordinator?.toggleFavoriteForSelectedRow(in: tableView)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitPodTableView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var nameColumnPersistWorkItem: DispatchWorkItem?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<PodSummary>]?
        private var hasAppliedDisplayedRows = false
        private var availableShares = (cpu: false, memory: false)
        private var inputMemo = RuneAppKitResourceTableInputMemo<PodSummary>()
        private let tableID = "pods"

        init(_ parent: AppKitPodTableView) {
            self.parent = parent
            let rule = parent.colorRule
            displayedRows = parent.pods.map { Self.snapshot(of: $0, in: parent, rule: rule) }
        }

        /// The marks of a row: selected, favourite, and two bits each for the
        /// levels of its memory, its CPU and the whole row.
        private static func snapshot(
            of pod: PodSummary, in parent: AppKitPodTableView, rule: PodColorRule
        ) -> RuneAppKitResourceTableRowSnapshot<PodSummary> {
            var cellState: UInt8 = 0
            if parent.selectedPodIDs.contains(pod.id) { cellState |= 1 }
            if parent.isFavorite(pod) { cellState |= 2 }
            if rule.basis != .off {
                let memory = rule.memoryLevel(of: pod), cpu = rule.cpuLevel(of: pod)
                switch rule.scope {
                case .value:
                    cellState |= memory.rawValue << 2 | cpu.rawValue << 4
                case .row:
                    let isFailing = rule.basis == .health && podStatusColor(for: pod.displayStatus) == .systemRed
                    cellState |= max(memory, cpu, isFailing ? .critical : .normal).rawValue << 6
                }
            }
            return RuneAppKitResourceTableRowSnapshot(id: pod.id, value: pod, cellState: cellState)
        }

        private static func level(_ cellState: UInt8, shift: UInt8) -> PodColorRule.Level {
            PodColorRule.Level(rawValue: cellState >> shift & 3) ?? .normal
        }

        private static func color(of level: PodColorRule.Level) -> NSColor? {
            switch level {
            case .normal: nil
            case .warning: .systemOrange
            case .critical: .systemRed
            }
        }

        private func updateRowTints(in tableView: NSTableView) {
            tableView.enumerateAvailableRowViews { [displayedRows] rowView, row in
                (rowView as? RuneAppKitResourceTableRowView)?.tint = displayedResourceTableRow(at: row, in: displayedRows)
                    .flatMap { Self.color(of: Self.level($0.cellState, shift: 6)) }
            }
        }

        private func amountCell(
            in tableView: NSTableView, column: NSTableColumn, amount: String?, share: PodResourceShare?,
            text: (Int64) -> String, level: PodColorRule.Level
        ) -> NSView {
            let id = column.identifier.rawValue
            let percentage = id == PodColumn.cpuPercent.rawValue || id == PodColumn.memoryPercent.rawValue
            return resourceTableLabelCell(
                in: tableView,
                column: column,
                text: percentage ? PodResourceText.percentage(amount: amount, share: share) : amount ?? "—",
                font: level == .critical ? criticalMetricsFont : metricsFont,
                alignment: .right,
                textColor: Self.color(of: level) ?? .labelColor,
                tooltip: amount == nil ? nil : PodResourceText.explanation(of: share, amount: text)
            )
        }

        func apply(parent: AppKitPodTableView) {
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks = parent.rowStateToken.map {
                    AnyHashable([$0, AnyHashable(parent.selectedPodIDs), AnyHashable(parent.colorRule)])
                }
                let rows: [RuneAppKitResourceTableRowSnapshot<PodSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.pods, marks: marks) {
                    // The same rows and marks as last time: nothing to
                    // rebuild, compare or reload.
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    let rule = parent.colorRule
                    rows = parent.pods.map { Self.snapshot(of: $0, in: parent, rule: rule) }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.pods, marks: marks)
                    if refreshPlan != .none {
                        self.availableShares = PodShareVisibility.available(in: parent.pods)
                    }
                }
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.updateRowTints(in: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
                self.updateSortIndicator(on: tableView)
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = PodColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .name: return M.widest(displayedRows, font: M.name, \.name)
            case .age: return M.widest(displayedRows, font: metricsFont, \.ageDescription)
            case .restarts: return M.widest(displayedRows, font: metricsFont) { String($0.totalRestarts) }
            case .status: return M.widest(displayedRows, font: M.bold, padding: 30, repeating: true, \.displayStatus)
            case .cpu, .memory:
                return M.widest(displayedRows, font: criticalMetricsFont, monospaced: true) { pod in
                    (column == .cpu ? pod.cpuUsage : pod.memoryUsage) ?? "—"
                }
            case .cpuPercent, .memoryPercent:
                return M.widest(displayedRows, font: criticalMetricsFont, monospaced: true) { pod in
                    column == .cpuPercent
                        ? PodResourceText.percentage(amount: pod.cpuUsage, share: pod.cpuShare)
                        : PodResourceText.percentage(amount: pod.memoryUsage, share: pod.memoryShare)
                }
            case .selection, .favorite: return 0
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn else { return nil }
            let pod = snapshot.value
            guard let column = PodColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }

            switch column {
            case .selection:
                return resourceTableCheckboxCell(
                    in: tableView,
                    column: tableColumn,
                    isSelected: snapshot.cellState & 1 != 0,
                    row: row,
                    resourceName: pod.name,
                    target: self,
                    action: #selector(toggleBulkSelection(_:))
                )

            case .name:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: pod.name,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: pod.name,
                    lineBreakMode: .byTruncatingMiddle
                )

            case .cpu, .cpuPercent:
                return amountCell(
                    in: tableView, column: tableColumn, amount: pod.cpuUsage, share: pod.cpuShare,
                    text: ResourceAmountText.cpu, level: Self.level(snapshot.cellState, shift: 4)
                )

            case .memory, .memoryPercent:
                return amountCell(
                    in: tableView, column: tableColumn, amount: pod.memoryUsage, share: pod.memoryShare,
                    text: ResourceAmountText.memory, level: Self.level(snapshot.cellState, shift: 2)
                )

            case .restarts:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: "\(pod.totalRestarts)",
                    font: metricsFont,
                    alignment: .right
                )

            case .age:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: pod.ageDescription,
                    font: metricsFont,
                    alignment: .right
                )

            case .status:
                return resourceTablePillCell(
                    in: tableView,
                    column: tableColumn,
                    text: pod.displayStatus,
                    color: podStatusColor(for: pod.displayStatus),
                    tooltip: pod.statusReason == nil
                        ? RuneLanguage.current.text(.podStatusPhaseTooltip, ["phase": pod.status])
                        : RuneLanguage.current.text(
                            .podStatusReasonTooltip,
                            ["status": pod.displayStatus, "phase": pod.status]
                        )
                )

            case .favorite:
                return resourceTableFavoriteCell(
                    in: tableView,
                    column: tableColumn,
                    isFavorite: snapshot.cellState & 2 != 0,
                    row: row,
                    target: self,
                    action: #selector(toggleFavoriteButton(_:))
                )
            }
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            let rowView = dequeueResourceTableRow(from: tableView)
            rowView.tint = displayedResourceTableRow(at: row, in: displayedRows)
                .flatMap { Self.color(of: Self.level($0.cellState, shift: 6)) }
            return rowView
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.pods,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedPodID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedPodID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let pod = parent.pods.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectPod(pod)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = PodColumn(rawValue: tableColumn.identifier.rawValue),
                  let sortColumn = column.sortColumn else { return }
            parent.onToggleSort(sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows) else { return }
            let pod = snapshot.value
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard pod.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                pod.id,
                publishedSelectedID: parent.selectedPodID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedPodID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.pods.first(where: { $0.id == pod.id })
                else { return }
                self.parent.onSelectPod(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = PodColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)

            guard column == .name else { return }

            nameColumnPersistWorkItem?.cancel()
            let workItem = DispatchWorkItem { [weak self] in
                self?.parent.onNameColumnWidthChanged(width)
            }
            nameColumnPersistWorkItem = workItem
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.18, execute: workItem)
        }

        @objc private func toggleBulkSelection(_ sender: NSButton) {
            guard let pod = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleBulkSelection(pod)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows) else { return nil }
            let pod = snapshot.value
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(snapshot.cellState & 2 != 0 ? language.text(.menuRemoveFavorite) : language.text(.menuFavoriteResource), action: #selector(toggleFavoriteFromMenu(_:)), pod: pod))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuOpenLogs), action: #selector(openLogsFromMenu(_:)), pod: pod))
            menu.addItem(menuItem(language.text(.menuExecShell), action: #selector(openExecFromMenu(_:)), pod: pod))
            menu.addItem(menuItem(language.text(.menuDescribe), action: #selector(openDescribeFromMenu(_:)), pod: pod))
            menu.addItem(menuItem(language.text(.menuOpenYAML), action: #selector(openYAMLFromMenu(_:)), pod: pod))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuCopyPodName), action: #selector(copyPodNameFromMenu(_:)), pod: pod))
            menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), pod: pod))
            if pod.containerNamesLine != nil {
                menu.addItem(menuItem(language.text(.menuCopyContainerNames), action: #selector(copyContainerNamesFromMenu(_:)), pod: pod))
            }
            if pod.containerImagesLine != nil {
                menu.addItem(menuItem(language.text(.menuCopyImages), action: #selector(copyImagesFromMenu(_:)), pod: pod))
            }
            if !pod.labels.isEmpty {
                menu.addItem(menuItem(language.text(.menuCopyLabels), action: #selector(copyLabelsFromMenu(_:)), pod: pod))
            }
            if pod.ownerReferencesLine != nil {
                menu.addItem(menuItem(language.text(.menuCopyOwnerReference), action: #selector(copyOwnerReferenceFromMenu(_:)), pod: pod))
            }
            if pod.nodeName != nil {
                menu.addItem(menuItem(language.text(.menuCopyNodeName), action: #selector(copyNodeNameFromMenu(_:)), pod: pod))
            }
            if pod.podIP != nil {
                menu.addItem(menuItem(language.text(.menuCopyPodIP), action: #selector(copyPodIPFromMenu(_:)), pod: pod))
            }
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuDeleteKind, ["kind": KubeResourceKind.pod.singularTypeName]), action: #selector(deleteFromMenu(_:)), pod: pod, isEnabled: parent.canApplyClusterMutations))
            return menu
        }

        @objc private func toggleFavoriteFromMenu(_ sender: NSMenuItem) {
            withPod(sender, parent.onToggleFavorite)
        }

        func toggleFavoriteForSelectedRow(in tableView: NSTableView) {
            guard let pod = displayedResourceTableRow(at: tableView.selectedRow, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(pod)
        }

        @objc private func openLogsFromMenu(_ sender: NSMenuItem) {
            withPod(sender, parent.onOpenLogs)
        }

        @objc private func openExecFromMenu(_ sender: NSMenuItem) {
            withPod(sender, parent.onOpenExec)
        }

        @objc private func openDescribeFromMenu(_ sender: NSMenuItem) {
            withPod(sender, parent.onOpenDescribe)
        }

        @objc private func openYAMLFromMenu(_ sender: NSMenuItem) {
            withPod(sender, parent.onOpenYAML)
        }

        @objc private func deleteFromMenu(_ sender: NSMenuItem) {
            withPod(sender, parent.onDelete)
        }

        @objc private func copyPodNameFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in copyToClipboard(pod.name) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in copyToClipboard(pod.namespace) }
        }

        @objc private func copyContainerNamesFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in
                if let containerNamesLine = pod.containerNamesLine {
                    copyToClipboard(containerNamesLine)
                }
            }
        }

        @objc private func copyImagesFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in
                if let containerImagesLine = pod.containerImagesLine {
                    copyToClipboard(containerImagesLine)
                }
            }
        }

        @objc private func copyLabelsFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in
                copyToClipboard(copyLabelSelector(pod.labels))
            }
        }

        @objc private func copyOwnerReferenceFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in
                if let ownerReferencesLine = pod.ownerReferencesLine {
                    copyToClipboard(ownerReferencesLine)
                }
            }
        }

        @objc private func copyNodeNameFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in
                if let nodeName = pod.nodeName {
                    copyToClipboard(nodeName)
                }
            }
        }

        @objc private func copyPodIPFromMenu(_ sender: NSMenuItem) {
            withPod(sender) { pod in
                if let podIP = pod.podIP {
                    copyToClipboard(podIP)
                }
            }
        }

        func resetColumnWidth(_ columnID: String) {
            guard let columnKind = PodColumn(rawValue: columnID) else { return }
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            if columnKind == .name {
                nameColumnPersistWorkItem?.cancel()
                parent.onNameColumnWidthChanged(PodTableLayout.nameColumnDefaultWidth)
            }
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        func updateTableGeometry() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            var unavailable = Set<String>()
            if !availableShares.cpu { unavailable.insert(PodColumn.cpuPercent.rawValue) }
            if !availableShares.memory { unavailable.insert(PodColumn.memoryPercent.rawValue) }
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: "name", unavailable: unavailable
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let shareWidth = tableView.tableColumns.reduce(CGFloat.zero) { total, column in
                let id = column.identifier.rawValue
                guard !column.isHidden, id == "cpuPercent" || id == "memoryPercent" else { return total }
                return total + column.minWidth
            }
            let widths = RuneAppKitResourceListLayout.podColumnWidths(
                visibleWidth: max(0, visibleWidth - shareWidth),
                minimumNameWidth: parent.nameColumnWidth
            )
            var projected: [PodColumn: CGFloat] = [
                .selection: widths.selection,
                .name: widths.name,
                .cpu: widths.cpu,
                .cpuPercent: PodColumn.cpuPercent.minimumWidth,
                .memory: widths.memory,
                .memoryPercent: PodColumn.memoryPercent.minimumWidth,
                .restarts: widths.restarts,
                .age: widths.age,
                .status: widths.status,
                .favorite: widths.favorite
            ]

            // The name takes what the others leave, and at least the width the
            // user gave it.
            var preferredNameWidth = PodTableLayout.clampedNameColumnWidth(parent.nameColumnWidth)
            for column in PodColumn.allCases where column.isUserResizable {
                guard projected[column] != nil,
                      let storedWidth = RuneAppKitColumnWidthStore.shared.width(
                          tableID: tableID,
                          columnID: column.rawValue
                      ) else { continue }
                let width = min(max(storedWidth, column.minimumWidth), column.maximumWidth)
                if column == .name {
                    preferredNameWidth = width
                } else {
                    projected[column] = width
                }
            }
            let occupiedWidth = projected.reduce(CGFloat(0)) { partialResult, element in
                element.key == .name ? partialResult : partialResult + element.value
            }
            projected[.name] = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: preferredNameWidth,
                occupiedWidth: occupiedWidth,
                visibleWidth: visibleWidth,
                minimumWidth: PodColumn.name.minimumWidth,
                maximumWidth: PodColumn.name.maximumWidth
            )

            // The name gives way before the list scrolls, so the metrics stay
            // in view. Narrower still, the metrics scroll, never the pod state.
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = PodColumn(rawValue: tableColumn.identifier.rawValue),
                          let projectedWidth = projected[column] else { continue }
                    setResourceTableColumnWidthIfNeeded(projectedWidth, on: tableColumn)
                }
            }
            updateTableWidth(on: tableView)
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<PodSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedPodID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        private func updateSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            for tableColumn in tableView.tableColumns {
                guard let column = PodColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: column.title,
                        isSorted: column == PodColumn(sortColumn: parent.sortColumn),
                        ascending: parent.sortAscending,
                        reservesSortIndicator: column.sortColumn != nil
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private var metricsFont: NSFont {
            .monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular)
        }

        /// Not by colour alone.
        private var criticalMetricsFont: NSFont {
            .monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .bold)
        }

        @objc private func toggleFavoriteButton(_ sender: NSButton) {
            guard let pod = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(pod)
        }


        private func menuItem(_ title: String, action: Selector, pod: PodSummary, isEnabled: Bool = true) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = pod
            item.isEnabled = isEnabled
            return item
        }

        private func withPod(_ sender: NSMenuItem, _ action: (PodSummary) -> Void) {
            guard let pod = sender.representedObject as? PodSummary else { return }
            action(pod)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

struct AppKitDeploymentListView: NSViewRepresentable {
    let deployments: [DeploymentSummary]
    let selectedDeploymentID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let sortColumn: DeploymentListSortColumn
    let sortAscending: Bool
    let canApplyClusterMutations: Bool
    let isFavorite: (DeploymentSummary) -> Bool
    /// The favourites, as the row marks depend on them. See `AppKitPodTableView.rowStateToken`.
    var rowStateToken: AnyHashable? = nil
    let onSelectDeployment: (DeploymentSummary) -> Void
    let onToggleSort: (DeploymentListSortColumn) -> Void
    let onToggleFavorite: (DeploymentSummary) -> Void
    let onOpenUnifiedLogs: (DeploymentSummary) -> Void
    let onOpenRollout: (DeploymentSummary) -> Void
    let onOpenDescribe: (DeploymentSummary) -> Void
    let onOpenYAML: (DeploymentSummary) -> Void
    let onDelete: (DeploymentSummary) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: DeploymentColumn.allCases.map { $0.tableColumn() },
            resizableColumnIdentifiers: Set(DeploymentColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateColumnWidths() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            },
            onFavoriteToggle: { [weak coordinator = context.coordinator] in
                guard let tableView = coordinator?.tableView else { return }
                coordinator?.toggleFavoriteForSelectedRow(in: tableView)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitDeploymentListView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<DeploymentSummary>]?
        private var hasAppliedDisplayedRows = false
        private var inputMemo = RuneAppKitResourceTableInputMemo<DeploymentSummary>()
        private let tableID = "deployments"

        init(_ parent: AppKitDeploymentListView) {
            self.parent = parent
            displayedRows = parent.deployments.map { deployment in
                RuneAppKitResourceTableRowSnapshot(
                    id: deployment.id,
                    value: deployment,
                    cellState: parent.isFavorite(deployment) ? 1 : 0
                )
            }
        }

        func apply(parent: AppKitDeploymentListView) {
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks: AnyHashable? = parent.rowStateToken
                let rows: [RuneAppKitResourceTableRowSnapshot<DeploymentSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.deployments, marks: marks) {
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    rows = parent.deployments.map { deployment in
                        RuneAppKitResourceTableRowSnapshot(
                            id: deployment.id,
                            value: deployment,
                            cellState: parent.isFavorite(deployment) ? 1 : 0
                        )
                    }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.deployments, marks: marks)
                }
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
                self.updateDeploymentSortIndicator(on: tableView)
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            dequeueResourceTableRow(from: tableView)
        }

        /// The same judgement as the inspector's header pill, so a deployment
        /// that is short of replicas stands out in the list.
        static func readinessColor(_ readiness: WorkloadReadiness) -> NSColor {
            switch readiness {
            case .scaledToZero: return .secondaryLabelColor
            case .ready: return .systemGreen
            case .partial: return .systemOrange
            case .unavailable: return .systemRed
            }
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = DeploymentColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .name: return M.widest(displayedRows, font: M.name, \.name)
            case .replicas: return M.widest(displayedRows, font: M.bold, padding: 30, \.replicaText)
            case .favorite: return 0
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn,
                  let column = DeploymentColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }
            let deployment = snapshot.value
            switch column {
            case .name:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: deployment.name,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: deployment.name,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .replicas:
                return resourceTablePillCell(
                    in: tableView,
                    column: tableColumn,
                    text: deployment.replicaText,
                    color: Self.readinessColor(deployment.readiness)
                )
            case .favorite:
                return resourceTableFavoriteCell(
                    in: tableView,
                    column: tableColumn,
                    isFavorite: snapshot.cellState & 1 != 0,
                    row: row,
                    target: self,
                    action: #selector(toggleFavoriteButton(_:))
                )
            }
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.deployments,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedDeploymentID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedDeploymentID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let deployment = parent.deployments.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectDeployment(deployment)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = DeploymentColumn(rawValue: tableColumn.identifier.rawValue),
                  let sortColumn = column.sortColumn else { return }
            parent.onToggleSort(sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let deployment = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return }
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard deployment.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                deployment.id,
                publishedSelectedID: parent.selectedDeploymentID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedDeploymentID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.deployments.first(where: { $0.id == deployment.id })
                else { return }
                self.parent.onSelectDeployment(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = DeploymentColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows) else { return nil }
            let deployment = snapshot.value
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(snapshot.cellState & 1 != 0 ? language.text(.menuRemoveFavorite) : language.text(.menuFavoriteResource), action: #selector(toggleFavoriteFromMenu(_:)), deployment: deployment))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuOpenUnifiedLogs), action: #selector(openUnifiedLogsFromMenu(_:)), deployment: deployment))
            menu.addItem(menuItem(language.text(.menuOpenRollout), action: #selector(openRolloutFromMenu(_:)), deployment: deployment))
            menu.addItem(menuItem(language.text(.menuDescribe), action: #selector(openDescribeFromMenu(_:)), deployment: deployment))
            menu.addItem(menuItem(language.text(.menuOpenYAML), action: #selector(openYAMLFromMenu(_:)), deployment: deployment))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuCopyDeploymentName), action: #selector(copyDeploymentNameFromMenu(_:)), deployment: deployment))
            menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), deployment: deployment))
            if deployment.selector?.isEmpty == false {
                menu.addItem(menuItem(language.text(.menuCopySelector), action: #selector(copySelectorFromMenu(_:)), deployment: deployment))
            }
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuDeleteKind, ["kind": KubeResourceKind.deployment.singularTypeName]), action: #selector(deleteFromMenu(_:)), deployment: deployment, isEnabled: parent.canApplyClusterMutations))
            return menu
        }

        @objc private func toggleFavoriteFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender, parent.onToggleFavorite)
        }

        func toggleFavoriteForSelectedRow(in tableView: NSTableView) {
            guard let deployment = displayedResourceTableRow(at: tableView.selectedRow, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(deployment)
        }

        @objc private func toggleFavoriteButton(_ sender: NSButton) {
            guard let deployment = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(deployment)
        }

        @objc private func openUnifiedLogsFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender, parent.onOpenUnifiedLogs)
        }

        @objc private func openRolloutFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender, parent.onOpenRollout)
        }

        @objc private func openDescribeFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender, parent.onOpenDescribe)
        }

        @objc private func openYAMLFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender, parent.onOpenYAML)
        }

        @objc private func deleteFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender, parent.onDelete)
        }

        @objc private func copyDeploymentNameFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender) { deployment in copyToClipboard(deployment.name) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender) { deployment in copyToClipboard(deployment.namespace) }
        }

        @objc private func copySelectorFromMenu(_ sender: NSMenuItem) {
            withDeployment(sender) { deployment in
                if let selector = deployment.selector, !selector.isEmpty {
                    copyToClipboard(copyLabelSelector(selector))
                }
            }
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<DeploymentSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedDeploymentID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        func updateColumnWidths() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: "name"
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let widths = RuneAppKitResourceListLayout.deploymentColumnWidths(visibleWidth: visibleWidth)
            let projectedWidth = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
            let storedReplicas = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: DeploymentColumn.replicas.rawValue)
            let replicasWidth = min(max(storedReplicas ?? widths.replicas, DeploymentColumn.replicas.minimumWidth), DeploymentColumn.replicas.maximumWidth)
            let dynamicNameWidth = max(
                RuneAppKitResourceListLayout.deploymentMinimumNameColumnWidth,
                projectedWidth - replicasWidth - widths.favorite
            )
            let storedName = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: DeploymentColumn.name.rawValue)
            let nameWidth = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: storedName ?? dynamicNameWidth,
                occupiedWidth: replicasWidth + widths.favorite,
                visibleWidth: visibleWidth,
                minimumWidth: DeploymentColumn.name.minimumWidth,
                maximumWidth: DeploymentColumn.name.maximumWidth
            )
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = DeploymentColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                    switch column {
                    case .name: setResourceTableColumnWidthIfNeeded(nameWidth, on: tableColumn)
                    case .replicas: setResourceTableColumnWidthIfNeeded(replicasWidth, on: tableColumn)
                    case .favorite: setResourceTableColumnWidthIfNeeded(widths.favorite, on: tableColumn)
                    }
                }
            }
            updateTableWidth(on: tableView)
        }

        func resetColumnWidth(_ columnID: String) {
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            updateColumnWidths()
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        private func updateDeploymentSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            for tableColumn in tableView.tableColumns {
                guard let column = DeploymentColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: column.title,
                        isSorted: column.sortColumn == parent.sortColumn,
                        ascending: parent.sortAscending,
                        reservesSortIndicator: column.sortColumn != nil
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private func menuItem(_ title: String, action: Selector, deployment: DeploymentSummary, isEnabled: Bool = true) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = deployment
            item.isEnabled = isEnabled
            return item
        }

        private func withDeployment(_ sender: NSMenuItem, _ action: (DeploymentSummary) -> Void) {
            guard let deployment = sender.representedObject as? DeploymentSummary else { return }
            action(deployment)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

struct AppKitServiceListView: NSViewRepresentable {
    let services: [ServiceSummary]
    let selectedServiceID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let sortColumn: ServiceListSortColumn
    let sortAscending: Bool
    let canApplyClusterMutations: Bool
    let isFavorite: (ServiceSummary) -> Bool
    /// The favourites, as the row marks depend on them. See `AppKitPodTableView.rowStateToken`.
    var rowStateToken: AnyHashable? = nil
    let onSelectService: (ServiceSummary) -> Void
    let onToggleSort: (ServiceListSortColumn) -> Void
    let onToggleFavorite: (ServiceSummary) -> Void
    let onOpenUnifiedLogs: (ServiceSummary) -> Void
    let onOpenPortForward: (ServiceSummary) -> Void
    let onOpenDescribe: (ServiceSummary) -> Void
    let onOpenYAML: (ServiceSummary) -> Void
    let onDelete: (ServiceSummary) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: ServiceColumn.allCases.map { $0.tableColumn() },
            resizableColumnIdentifiers: Set(ServiceColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateColumnWidths() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            },
            onFavoriteToggle: { [weak coordinator = context.coordinator] in
                guard let tableView = coordinator?.tableView else { return }
                coordinator?.toggleFavoriteForSelectedRow(in: tableView)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitServiceListView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<ServiceSummary>]?
        private var hasAppliedDisplayedRows = false
        private var inputMemo = RuneAppKitResourceTableInputMemo<ServiceSummary>()
        private let tableID = "services"

        init(_ parent: AppKitServiceListView) {
            self.parent = parent
            displayedRows = parent.services.map { service in
                RuneAppKitResourceTableRowSnapshot(
                    id: service.id,
                    value: service,
                    cellState: parent.isFavorite(service) ? 1 : 0
                )
            }
        }

        func apply(parent: AppKitServiceListView) {
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks: AnyHashable? = parent.rowStateToken
                let rows: [RuneAppKitResourceTableRowSnapshot<ServiceSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.services, marks: marks) {
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    rows = parent.services.map { service in
                        RuneAppKitResourceTableRowSnapshot(
                            id: service.id,
                            value: service,
                            cellState: parent.isFavorite(service) ? 1 : 0
                        )
                    }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.services, marks: marks)
                }
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
                self.updateServiceSortIndicator(on: tableView)
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            dequeueResourceTableRow(from: tableView)
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = ServiceColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .name: return M.widest(displayedRows, font: M.name, \.name)
            case .type: return M.widest(displayedRows, font: M.bold, padding: 30, \.type)
            case .clusterIP: return M.widest(displayedRows, font: M.mono, \.clusterIP)
            case .favorite: return 0
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn,
                  let column = ServiceColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }
            let service = snapshot.value
            switch column {
            case .name:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: service.name,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: service.name,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .type:
                return resourceTablePillCell(
                    in: tableView,
                    column: tableColumn,
                    text: service.type,
                    color: .systemPurple
                )
            case .clusterIP:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: service.clusterIP,
                    font: .monospacedSystemFont(
                        ofSize: NSFont.smallSystemFontSize,
                        weight: .regular
                    ),
                    alignment: .right,
                    tooltip: service.clusterIP
                )
            case .favorite:
                return resourceTableFavoriteCell(
                    in: tableView,
                    column: tableColumn,
                    isFavorite: snapshot.cellState & 1 != 0,
                    row: row,
                    target: self,
                    action: #selector(toggleFavoriteButton(_:))
                )
            }
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.services,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedServiceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedServiceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let service = parent.services.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectService(service)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = ServiceColumn(rawValue: tableColumn.identifier.rawValue),
                  let sortColumn = column.sortColumn else { return }
            parent.onToggleSort(sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let service = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return }
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard service.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                service.id,
                publishedSelectedID: parent.selectedServiceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedServiceID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.services.first(where: { $0.id == service.id })
                else { return }
                self.parent.onSelectService(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = ServiceColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows) else { return nil }
            let service = snapshot.value
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(snapshot.cellState & 1 != 0 ? language.text(.menuRemoveFavorite) : language.text(.menuFavoriteResource), action: #selector(toggleFavoriteFromMenu(_:)), service: service))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuOpenUnifiedLogs), action: #selector(openUnifiedLogsFromMenu(_:)), service: service))
            menu.addItem(menuItem(language.text(.menuPortForward), action: #selector(openPortForwardFromMenu(_:)), service: service))
            menu.addItem(menuItem(language.text(.menuDescribe), action: #selector(openDescribeFromMenu(_:)), service: service))
            menu.addItem(menuItem(language.text(.menuOpenYAML), action: #selector(openYAMLFromMenu(_:)), service: service))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuCopyServiceName), action: #selector(copyServiceNameFromMenu(_:)), service: service))
            menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), service: service))
            menu.addItem(menuItem(language.text(.menuCopyClusterIP), action: #selector(copyClusterIPFromMenu(_:)), service: service))
            if service.selector?.isEmpty == false {
                menu.addItem(menuItem(language.text(.menuCopySelector), action: #selector(copySelectorFromMenu(_:)), service: service))
            }
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuDeleteKind, ["kind": KubeResourceKind.service.singularTypeName]), action: #selector(deleteFromMenu(_:)), service: service, isEnabled: parent.canApplyClusterMutations))
            return menu
        }

        @objc private func toggleFavoriteFromMenu(_ sender: NSMenuItem) {
            withService(sender, parent.onToggleFavorite)
        }

        func toggleFavoriteForSelectedRow(in tableView: NSTableView) {
            guard let service = displayedResourceTableRow(at: tableView.selectedRow, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(service)
        }

        @objc private func toggleFavoriteButton(_ sender: NSButton) {
            guard let service = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(service)
        }

        @objc private func openUnifiedLogsFromMenu(_ sender: NSMenuItem) {
            withService(sender, parent.onOpenUnifiedLogs)
        }

        @objc private func openPortForwardFromMenu(_ sender: NSMenuItem) {
            withService(sender, parent.onOpenPortForward)
        }

        @objc private func openDescribeFromMenu(_ sender: NSMenuItem) {
            withService(sender, parent.onOpenDescribe)
        }

        @objc private func openYAMLFromMenu(_ sender: NSMenuItem) {
            withService(sender, parent.onOpenYAML)
        }

        @objc private func deleteFromMenu(_ sender: NSMenuItem) {
            withService(sender, parent.onDelete)
        }

        @objc private func copyServiceNameFromMenu(_ sender: NSMenuItem) {
            withService(sender) { service in copyToClipboard(service.name) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withService(sender) { service in copyToClipboard(service.namespace) }
        }

        @objc private func copyClusterIPFromMenu(_ sender: NSMenuItem) {
            withService(sender) { service in copyToClipboard(service.clusterIP) }
        }

        @objc private func copySelectorFromMenu(_ sender: NSMenuItem) {
            withService(sender) { service in
                if let selector = service.selector, !selector.isEmpty {
                    copyToClipboard(copyLabelSelector(selector))
                }
            }
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<ServiceSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedServiceID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        func updateColumnWidths() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: "name"
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let widths = RuneAppKitResourceListLayout.serviceColumnWidths(visibleWidth: visibleWidth)
            let projectedWidth = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
            let storedType = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: ServiceColumn.type.rawValue)
            let typeWidth = min(max(storedType ?? widths.type, ServiceColumn.type.minimumWidth), ServiceColumn.type.maximumWidth)
            let storedClusterIP = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: ServiceColumn.clusterIP.rawValue)
            let clusterIPWidth = min(max(storedClusterIP ?? widths.clusterIP, ServiceColumn.clusterIP.minimumWidth), ServiceColumn.clusterIP.maximumWidth)
            let dynamicNameWidth = max(
                RuneAppKitResourceListLayout.serviceMinimumNameColumnWidth,
                projectedWidth - typeWidth - clusterIPWidth - widths.favorite
            )
            let storedName = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: ServiceColumn.name.rawValue)
            let nameWidth = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: storedName ?? dynamicNameWidth,
                occupiedWidth: typeWidth + clusterIPWidth + widths.favorite,
                visibleWidth: visibleWidth,
                minimumWidth: ServiceColumn.name.minimumWidth,
                maximumWidth: ServiceColumn.name.maximumWidth
            )
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = ServiceColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                    switch column {
                    case .name: setResourceTableColumnWidthIfNeeded(nameWidth, on: tableColumn)
                    case .type: setResourceTableColumnWidthIfNeeded(typeWidth, on: tableColumn)
                    case .clusterIP: setResourceTableColumnWidthIfNeeded(clusterIPWidth, on: tableColumn)
                    case .favorite: setResourceTableColumnWidthIfNeeded(widths.favorite, on: tableColumn)
                    }
                }
            }
            updateTableWidth(on: tableView)
        }

        func resetColumnWidth(_ columnID: String) {
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            updateColumnWidths()
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        private func updateServiceSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            for tableColumn in tableView.tableColumns {
                guard let column = ServiceColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: column.title,
                        isSorted: column.sortColumn == parent.sortColumn,
                        ascending: parent.sortAscending,
                        reservesSortIndicator: column.sortColumn != nil
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private func menuItem(_ title: String, action: Selector, service: ServiceSummary, isEnabled: Bool = true) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = service
            item.isEnabled = isEnabled
            return item
        }

        private func withService(_ sender: NSMenuItem, _ action: (ServiceSummary) -> Void) {
            guard let service = sender.representedObject as? ServiceSummary else { return }
            action(service)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

struct AppKitGenericResourceListView: NSViewRepresentable {
    var kind: KubeResourceKind? = nil
    let resources: [ClusterResourceSummary]
    let selectedResourceID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let selectedResourceIDs: Set<String>
    let sortColumn: GenericResourceListSortColumn
    let sortAscending: Bool
    let canApplyClusterMutations: Bool
    let isFavorite: (ClusterResourceSummary) -> Bool
    /// The favourites, as the row marks depend on them. See `AppKitPodTableView.rowStateToken`.
    var rowStateToken: AnyHashable? = nil
    let onSelectResource: (ClusterResourceSummary) -> Void
    let onToggleBulkSelection: (ClusterResourceSummary) -> Void
    let onToggleSort: (GenericResourceListSortColumn) -> Void
    let onToggleFavorite: (ClusterResourceSummary) -> Void
    let onOpenDescribe: (ClusterResourceSummary) -> Void
    let onOpenYAML: (ClusterResourceSummary) -> Void
    let onDelete: (ClusterResourceSummary) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false

    var resolvedResourceKind: KubeResourceKind? {
        kind ?? resources.first?.kind
    }

    var columnPresentation: RuneGenericResourceColumnPresentation {
        RuneGenericResourceColumnPresentation.resolve(for: resolvedResourceKind)
    }

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: GenericResourceColumn.allCases.map { $0.tableColumn(presentation: columnPresentation) },
            resizableColumnIdentifiers: Set(GenericResourceColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateColumnWidths() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            },
            onFavoriteToggle: { [weak coordinator = context.coordinator] in
                guard let tableView = coordinator?.tableView else { return }
                coordinator?.toggleFavoriteForSelectedRow(in: tableView)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitGenericResourceListView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var selectionRevisionKind: KubeResourceKind?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<ClusterResourceSummary>]?
        private var hasAppliedDisplayedRows = false
        private var inputMemo = RuneAppKitResourceTableInputMemo<ClusterResourceSummary>()
        private var tableID: String {
            RuneGenericResourceColumnPresentation.tableID(for: parent.resolvedResourceKind)
        }

        init(_ parent: AppKitGenericResourceListView) {
            self.parent = parent
            selectionRevisionKind = parent.resolvedResourceKind
            displayedRows = parent.resources.map { resource in
                var cellState: UInt8 = 0
                if parent.selectedResourceIDs.contains(resource.id) { cellState |= 1 }
                if parent.isFavorite(resource) { cellState |= 2 }
                return RuneAppKitResourceTableRowSnapshot(
                    id: resource.id,
                    value: resource,
                    cellState: cellState
                )
            }
        }

        func apply(parent: AppKitGenericResourceListView) {
            if selectionRevisionKind != parent.resolvedResourceKind {
                selectionRevisionKind = parent.resolvedResourceKind
                selectionBridge.reset()
                proposedUserSelectionIntent = nil
            }
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks: AnyHashable? = parent.rowStateToken.map { AnyHashable([$0, AnyHashable(parent.selectedResourceIDs)]) }
                let rows: [RuneAppKitResourceTableRowSnapshot<ClusterResourceSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.resources, marks: marks) {
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    rows = parent.resources.map { resource in
                        var cellState: UInt8 = 0
                        if parent.selectedResourceIDs.contains(resource.id) { cellState |= 1 }
                        if parent.isFavorite(resource) { cellState |= 2 }
                        return RuneAppKitResourceTableRowSnapshot(
                            id: resource.id,
                            value: resource,
                            cellState: cellState
                        )
                    }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.resources, marks: marks)
                }
                self.updateGenericSortIndicator(on: tableView)
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            dequeueResourceTableRow(from: tableView)
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = GenericResourceColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .name: return M.widest(displayedRows, font: M.name, \.name)
            case .primary: return M.widest(displayedRows, font: M.bold, \.primaryText)
            case .secondary: return M.widest(displayedRows, \.secondaryText)
            case .namespace: return M.widest(displayedRows) { $0.namespace ?? RuneLanguage.current.text(.tableClusterNamespace) }
            case .selection, .favorite: return 0
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn,
                  let column = GenericResourceColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }
            let resource = snapshot.value
            switch column {
            case .selection:
                return resourceTableCheckboxCell(
                    in: tableView,
                    column: tableColumn,
                    isSelected: snapshot.cellState & 1 != 0,
                    row: row,
                    resourceName: resource.name,
                    target: self,
                    action: #selector(toggleBulkSelection(_:))
                )
            case .name:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.name,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: resource.name,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .primary:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.primaryText,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .semibold),
                    alignment: parent.columnPresentation.primaryAlignment,
                    tooltip: resource.primaryText
                )
            case .secondary:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.secondaryText,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: parent.columnPresentation.secondaryAlignment,
                    tooltip: resource.secondaryText
                )
            case .namespace:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.namespace ?? RuneLanguage.current.text(.tableClusterNamespace),
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: resource.namespace ?? RuneLanguage.current.text(.tableClusterScopedTooltip)
                )
            case .favorite:
                return resourceTableFavoriteCell(
                    in: tableView,
                    column: tableColumn,
                    isFavorite: snapshot.cellState & 2 != 0,
                    row: row,
                    target: self,
                    action: #selector(toggleFavoriteButton(_:))
                )
            }
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.resources,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedResourceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedResourceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let resource = parent.resources.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectResource(resource)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = GenericResourceColumn(rawValue: tableColumn.identifier.rawValue),
                  let sortColumn = column.sortColumn else { return }
            parent.onToggleSort(sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let resource = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return }
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard resource.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                resource.id,
                publishedSelectedID: parent.selectedResourceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedResourceID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.resources.first(where: { $0.id == resource.id })
                else { return }
                self.parent.onSelectResource(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = GenericResourceColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows) else { return nil }
            let resource = snapshot.value
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(snapshot.cellState & 2 != 0 ? language.text(.menuRemoveFavorite) : language.text(.menuFavoriteResource), action: #selector(toggleFavoriteFromMenu(_:)), resource: resource))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuDescribe), action: #selector(openDescribeFromMenu(_:)), resource: resource))
            menu.addItem(menuItem(language.text(.menuOpenYAML), action: #selector(openYAMLFromMenu(_:)), resource: resource))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuCopyKindName, ["kind": resource.kind.singularTypeName]), action: #selector(copyResourceNameFromMenu(_:)), resource: resource))
            if resource.namespace != nil {
                menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), resource: resource))
            }
            if !resource.primaryText.isEmpty {
                menu.addItem(menuItem(language.text(.menuCopyPrimaryDetail), action: #selector(copyPrimaryTextFromMenu(_:)), resource: resource))
            }
            if !resource.secondaryText.isEmpty {
                menu.addItem(menuItem(language.text(.menuCopySecondaryDetail), action: #selector(copySecondaryTextFromMenu(_:)), resource: resource))
            }
            if resource.ownerReferencesLine != nil {
                menu.addItem(menuItem(language.text(.menuCopyOwnerReference), action: #selector(copyOwnerReferenceFromMenu(_:)), resource: resource))
            }
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuDeleteKind, ["kind": resource.kind.singularTypeName]), action: #selector(deleteFromMenu(_:)), resource: resource, isEnabled: parent.canApplyClusterMutations))
            return menu
        }

        @objc private func toggleBulkSelection(_ sender: NSButton) {
            guard let resource = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleBulkSelection(resource)
        }

        @objc private func toggleFavoriteButton(_ sender: NSButton) {
            guard let resource = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(resource)
        }

        func toggleFavoriteForSelectedRow(in tableView: NSTableView) {
            guard let resource = displayedResourceTableRow(at: tableView.selectedRow, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(resource)
        }

        @objc private func toggleFavoriteFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onToggleFavorite)
        }

        @objc private func openDescribeFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onOpenDescribe)
        }

        @objc private func openYAMLFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onOpenYAML)
        }

        @objc private func deleteFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onDelete)
        }

        @objc private func copyResourceNameFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.name) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in
                if let namespace = resource.namespace {
                    copyToClipboard(namespace)
                }
            }
        }

        @objc private func copyPrimaryTextFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.primaryText) }
        }

        @objc private func copySecondaryTextFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.secondaryText) }
        }

        @objc private func copyOwnerReferenceFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in
                if let ownerReferencesLine = resource.ownerReferencesLine {
                    copyToClipboard(ownerReferencesLine)
                }
            }
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<ClusterResourceSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedResourceID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        func updateColumnWidths() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: "name"
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let widths = RuneAppKitResourceListLayout.genericColumnWidths(visibleWidth: visibleWidth)
            let projectedWidth = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
            let presentation = parent.columnPresentation
            let storedPrimary = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: GenericResourceColumn.primary.rawValue)
            let primaryWidth = min(
                max(storedPrimary ?? widths.primary, GenericResourceColumn.primary.minimumWidth(presentation: presentation)),
                GenericResourceColumn.primary.maximumWidth
            )
            let storedSecondary = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: GenericResourceColumn.secondary.rawValue)
            let secondaryWidth = min(
                max(storedSecondary ?? widths.secondary, GenericResourceColumn.secondary.minimumWidth(presentation: presentation)),
                GenericResourceColumn.secondary.maximumWidth
            )
            let storedNamespace = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: GenericResourceColumn.namespace.rawValue)
            let namespaceWidth = min(
                max(storedNamespace ?? widths.namespace, GenericResourceColumn.namespace.minimumWidth(presentation: presentation)),
                GenericResourceColumn.namespace.maximumWidth
            )
            let dynamicNameWidth = max(
                RuneAppKitResourceListLayout.genericMinimumNameColumnWidth,
                projectedWidth - widths.selection - primaryWidth - secondaryWidth - namespaceWidth - widths.favorite
            )
            let storedName = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: GenericResourceColumn.name.rawValue)
            let nameWidth = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: storedName ?? dynamicNameWidth,
                occupiedWidth: widths.selection + primaryWidth + secondaryWidth + namespaceWidth + widths.favorite,
                visibleWidth: visibleWidth,
                minimumWidth: GenericResourceColumn.name.minimumWidth(presentation: presentation),
                maximumWidth: GenericResourceColumn.name.maximumWidth
            )
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = GenericResourceColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                    switch column {
                    case .selection: setResourceTableColumnWidthIfNeeded(widths.selection, on: tableColumn)
                    case .name: setResourceTableColumnWidthIfNeeded(nameWidth, on: tableColumn)
                    case .primary: setResourceTableColumnWidthIfNeeded(primaryWidth, on: tableColumn)
                    case .secondary: setResourceTableColumnWidthIfNeeded(secondaryWidth, on: tableColumn)
                    case .namespace: setResourceTableColumnWidthIfNeeded(namespaceWidth, on: tableColumn)
                    case .favorite: setResourceTableColumnWidthIfNeeded(widths.favorite, on: tableColumn)
                    }
                }
            }
            updateTableWidth(on: tableView)
        }

        func resetColumnWidth(_ columnID: String) {
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            updateColumnWidths()
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        private func updateGenericSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            let presentation = parent.columnPresentation
            for tableColumn in tableView.tableColumns {
                guard let column = GenericResourceColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                let title = column.title(presentation: presentation)
                tableColumn.title = title
                tableColumn.headerToolTip = column.headerToolTip(presentation: presentation)
                if column.isUserResizable {
                    (tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell)?.automaticMinimum =
                        column.minimumWidth(presentation: presentation)
                    tableColumn.minWidth = min(
                        column.minimumWidth(presentation: presentation),
                        RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: column.sortColumn != nil)
                    )
                }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: title,
                        isSorted: column.sortColumn == parent.sortColumn,
                        ascending: parent.sortAscending,
                        reservesSortIndicator: column.sortColumn != nil,
                        alignment: column.alignment(presentation: presentation)
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private func menuItem(_ title: String, action: Selector, resource: ClusterResourceSummary, isEnabled: Bool = true) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = resource
            item.isEnabled = isEnabled
            return item
        }

        private func withResource(_ sender: NSMenuItem, _ action: (ClusterResourceSummary) -> Void) {
            guard let resource = sender.representedObject as? ClusterResourceSummary else { return }
            action(resource)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

struct AppKitHelmReleaseListView: NSViewRepresentable {
    let releases: [HelmReleaseSummary]
    let selectedReleaseID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let sortColumn: HelmReleaseListSortColumn
    let sortAscending: Bool
    let onSelectRelease: (HelmReleaseSummary) -> Void
    let onToggleSort: (HelmReleaseListSortColumn) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: HelmReleaseColumn.allCases.map { $0.tableColumn() },
            resizableColumnIdentifiers: Set(HelmReleaseColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateColumnWidths() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitHelmReleaseListView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<HelmReleaseSummary>]?
        private var hasAppliedDisplayedRows = false
        private var inputMemo = RuneAppKitResourceTableInputMemo<HelmReleaseSummary>()
        private let tableID = "helmReleases"

        init(_ parent: AppKitHelmReleaseListView) {
            self.parent = parent
            displayedRows = parent.releases.map {
                RuneAppKitResourceTableRowSnapshot(id: $0.id, value: $0)
            }
        }

        func apply(parent: AppKitHelmReleaseListView) {
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks: AnyHashable? = AnyHashable(0) // rows carry no marks
                let rows: [RuneAppKitResourceTableRowSnapshot<HelmReleaseSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.releases, marks: marks) {
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    rows = parent.releases.map {
                        RuneAppKitResourceTableRowSnapshot(id: $0.id, value: $0)
                    }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.releases, marks: marks)
                }
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
                self.updateHelmSortIndicator(on: tableView)
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            dequeueResourceTableRow(from: tableView)
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = HelmReleaseColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .name: return M.widest(displayedRows, font: M.name, \.name)
            case .status: return M.widest(displayedRows, font: M.bold, padding: 30) { $0.status.capitalized }
            case .namespace: return M.widest(displayedRows, \.namespace)
            case .revision: return M.widest(displayedRows, font: M.mono) { String($0.revision) }
            case .chart: return M.widest(displayedRows, \.chart)
            case .appVersion: return M.widest(displayedRows, \.appVersion)
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn,
                  let column = HelmReleaseColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }
            let release = snapshot.value
            switch column {
            case .name:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: release.name,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: release.name,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .status:
                return resourceTablePillCell(
                    in: tableView,
                    column: tableColumn,
                    text: release.status.capitalized,
                    color: statusColor(for: release.status)
                )
            case .namespace:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: release.namespace,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: release.namespace
                )
            case .revision:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: "\(release.revision)",
                    font: .monospacedDigitSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .right
                )
            case .chart:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: release.chart,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: release.chart
                )
            case .appVersion:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: release.appVersion,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: release.appVersion
                )
            }
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.releases,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedReleaseID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedReleaseID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let release = parent.releases.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectRelease(release)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = HelmReleaseColumn(rawValue: tableColumn.identifier.rawValue) else { return }
            parent.onToggleSort(column.sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let release = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return }
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard release.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                release.id,
                publishedSelectedID: parent.selectedReleaseID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedReleaseID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.releases.first(where: { $0.id == release.id })
                else { return }
                self.parent.onSelectRelease(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = HelmReleaseColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let release = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return nil }
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(language.text(.menuCopyHelmReleaseName), action: #selector(copyReleaseNameFromMenu(_:)), release: release))
            menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), release: release))
            menu.addItem(menuItem(language.text(.menuCopyChart), action: #selector(copyChartFromMenu(_:)), release: release))
            menu.addItem(menuItem(language.text(.menuCopyAppVersion), action: #selector(copyAppVersionFromMenu(_:)), release: release))
            return menu
        }

        @objc private func copyReleaseNameFromMenu(_ sender: NSMenuItem) {
            withRelease(sender) { release in copyToClipboard(release.name) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withRelease(sender) { release in copyToClipboard(release.namespace) }
        }

        @objc private func copyChartFromMenu(_ sender: NSMenuItem) {
            withRelease(sender) { release in copyToClipboard(release.chart) }
        }

        @objc private func copyAppVersionFromMenu(_ sender: NSMenuItem) {
            withRelease(sender) { release in copyToClipboard(release.appVersion) }
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<HelmReleaseSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedReleaseID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        func updateColumnWidths() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: "name"
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let widths = RuneAppKitResourceListLayout.helmColumnWidths(visibleWidth: visibleWidth)
            let projectedWidth = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
            let storedStatus = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: HelmReleaseColumn.status.rawValue)
            let statusWidth = min(max(storedStatus ?? widths.status, HelmReleaseColumn.status.minimumWidth), HelmReleaseColumn.status.maximumWidth)
            let storedNamespace = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: HelmReleaseColumn.namespace.rawValue)
            let namespaceWidth = min(max(storedNamespace ?? widths.namespace, HelmReleaseColumn.namespace.minimumWidth), HelmReleaseColumn.namespace.maximumWidth)
            let storedRevision = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: HelmReleaseColumn.revision.rawValue)
            let revisionWidth = min(max(storedRevision ?? widths.revision, HelmReleaseColumn.revision.minimumWidth), HelmReleaseColumn.revision.maximumWidth)
            let storedChart = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: HelmReleaseColumn.chart.rawValue)
            let chartWidth = min(max(storedChart ?? widths.chart, HelmReleaseColumn.chart.minimumWidth), HelmReleaseColumn.chart.maximumWidth)
            let storedAppVersion = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: HelmReleaseColumn.appVersion.rawValue)
            let appVersionWidth = min(max(storedAppVersion ?? widths.appVersion, HelmReleaseColumn.appVersion.minimumWidth), HelmReleaseColumn.appVersion.maximumWidth)
            let dynamicNameWidth = max(
                RuneAppKitResourceListLayout.helmMinimumNameColumnWidth,
                projectedWidth - statusWidth - namespaceWidth - revisionWidth - chartWidth - appVersionWidth
            )
            let storedName = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: HelmReleaseColumn.name.rawValue)
            let nameWidth = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: storedName ?? dynamicNameWidth,
                occupiedWidth: statusWidth + namespaceWidth + revisionWidth + chartWidth + appVersionWidth,
                visibleWidth: visibleWidth,
                minimumWidth: HelmReleaseColumn.name.minimumWidth,
                maximumWidth: HelmReleaseColumn.name.maximumWidth
            )
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = HelmReleaseColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                    switch column {
                    case .name: setResourceTableColumnWidthIfNeeded(nameWidth, on: tableColumn)
                    case .status: setResourceTableColumnWidthIfNeeded(statusWidth, on: tableColumn)
                    case .namespace: setResourceTableColumnWidthIfNeeded(namespaceWidth, on: tableColumn)
                    case .revision: setResourceTableColumnWidthIfNeeded(revisionWidth, on: tableColumn)
                    case .chart: setResourceTableColumnWidthIfNeeded(chartWidth, on: tableColumn)
                    case .appVersion: setResourceTableColumnWidthIfNeeded(appVersionWidth, on: tableColumn)
                    }
                }
            }
            updateTableWidth(on: tableView)
        }

        func resetColumnWidth(_ columnID: String) {
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            updateColumnWidths()
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        private func updateHelmSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            for tableColumn in tableView.tableColumns {
                guard let column = HelmReleaseColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: column.title,
                        isSorted: column.sortColumn == parent.sortColumn,
                        ascending: parent.sortAscending,
                        reservesSortIndicator: true
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private func statusColor(for status: String) -> NSColor {
            RuneInspectorStatus.tableColor(for: status)
        }

        private func menuItem(_ title: String, action: Selector, release: HelmReleaseSummary) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = release
            return item
        }

        private func withRelease(_ sender: NSMenuItem, _ action: (HelmReleaseSummary) -> Void) {
            guard let release = sender.representedObject as? HelmReleaseSummary else { return }
            action(release)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

struct AppKitEventListView: NSViewRepresentable {
    let events: [EventSummary]
    let selectedEventID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let sortColumn: EventListSortColumn
    let sortAscending: Bool
    let onSelectEvent: (EventSummary) -> Void
    let onToggleSort: (EventListSortColumn) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: EventColumn.allCases.map { $0.tableColumn() },
            resizableColumnIdentifiers: Set(EventColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateColumnWidths() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitEventListView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<EventSummary>]?
        private var hasAppliedDisplayedRows = false
        private var inputMemo = RuneAppKitResourceTableInputMemo<EventSummary>()
        private let tableID = "events"

        init(_ parent: AppKitEventListView) {
            self.parent = parent
            displayedRows = parent.events.map {
                RuneAppKitResourceTableRowSnapshot(id: $0.id, value: $0)
            }
        }

        func apply(parent: AppKitEventListView) {
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks: AnyHashable? = AnyHashable(0) // rows carry no marks
                let rows: [RuneAppKitResourceTableRowSnapshot<EventSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.events, marks: marks) {
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    rows = parent.events.map {
                        RuneAppKitResourceTableRowSnapshot(id: $0.id, value: $0)
                    }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.events, marks: marks)
                }
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
                self.updateEventSortIndicator(on: tableView)
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            dequeueResourceTableRow(from: tableView)
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = EventColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .reason: return M.widest(displayedRows, font: M.name, \.reason)
            case .type: return M.widest(displayedRows, font: M.bold, padding: 30, \.type)
            case .object: return M.widest(displayedRows, \.objectName)
            case .namespace: return M.widest(displayedRows) { $0.involvedNamespace ?? RuneLanguage.current.text(.tableClusterNamespace) }
            case .lastSeen: return M.widest(displayedRows, font: M.mono) { $0.lastTimestamp ?? "-" }
            case .message: return M.widest(displayedRows, \.message)
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn,
                  let column = EventColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }
            let event = snapshot.value
            switch column {
            case .reason:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: event.reason,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: event.reason,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .type:
                return resourceTablePillCell(
                    in: tableView,
                    column: tableColumn,
                    text: event.type,
                    color: eventColor(for: event.type)
                )
            case .object:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: event.objectName,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: event.objectName,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .namespace:
                let namespace = event.involvedNamespace ?? RuneLanguage.current.text(.tableClusterNamespace)
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: namespace,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: namespace
                )
            case .lastSeen:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: event.lastTimestamp ?? "-",
                    font: .monospacedDigitSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .right,
                    tooltip: event.lastTimestamp
                )
            case .message:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: event.message,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: event.message
                )
            }
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.events,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedEventID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedEventID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let event = parent.events.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectEvent(event)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = EventColumn(rawValue: tableColumn.identifier.rawValue),
                  let sortColumn = column.sortColumn else { return }
            parent.onToggleSort(sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let event = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return }
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard event.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                event.id,
                publishedSelectedID: parent.selectedEventID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedEventID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.events.first(where: { $0.id == event.id })
                else { return }
                self.parent.onSelectEvent(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = EventColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let event = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return nil }
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(language.text(.menuCopyEventReason), action: #selector(copyReasonFromMenu(_:)), event: event))
            if event.involvedKind != nil {
                menu.addItem(menuItem(language.text(.menuCopyObjectKind), action: #selector(copyObjectKindFromMenu(_:)), event: event))
            }
            menu.addItem(menuItem(language.text(.menuCopyObjectName), action: #selector(copyObjectNameFromMenu(_:)), event: event))
            if event.involvedNamespace != nil {
                menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), event: event))
            }
            menu.addItem(menuItem(language.text(.menuCopyEventMessage), action: #selector(copyMessageFromMenu(_:)), event: event))
            return menu
        }

        @objc private func copyReasonFromMenu(_ sender: NSMenuItem) {
            withEvent(sender) { event in copyToClipboard(event.reason) }
        }

        @objc private func copyObjectKindFromMenu(_ sender: NSMenuItem) {
            withEvent(sender) { event in
                if let kind = event.involvedKind {
                    copyToClipboard(kind)
                }
            }
        }

        @objc private func copyObjectNameFromMenu(_ sender: NSMenuItem) {
            withEvent(sender) { event in copyToClipboard(event.objectName) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withEvent(sender) { event in
                if let namespace = event.involvedNamespace {
                    copyToClipboard(namespace)
                }
            }
        }

        @objc private func copyMessageFromMenu(_ sender: NSMenuItem) {
            withEvent(sender) { event in copyToClipboard(event.message) }
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<EventSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedEventID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        func updateColumnWidths() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: EventColumn.reason.rawValue
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let widths = RuneAppKitResourceListLayout.eventColumnWidths(visibleWidth: visibleWidth)
            let projectedWidth = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
            let storedType = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: EventColumn.type.rawValue)
            let typeWidth = min(max(storedType ?? widths.type, EventColumn.type.minimumWidth), EventColumn.type.maximumWidth)
            let storedObject = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: EventColumn.object.rawValue)
            let objectWidth = min(max(storedObject ?? widths.object, EventColumn.object.minimumWidth), EventColumn.object.maximumWidth)
            let storedNamespace = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: EventColumn.namespace.rawValue)
            let namespaceWidth = min(max(storedNamespace ?? widths.namespace, EventColumn.namespace.minimumWidth), EventColumn.namespace.maximumWidth)
            let storedLastSeen = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: EventColumn.lastSeen.rawValue)
            let lastSeenWidth = min(max(storedLastSeen ?? widths.lastSeen, EventColumn.lastSeen.minimumWidth), EventColumn.lastSeen.maximumWidth)
            let storedMessage = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: EventColumn.message.rawValue)
            let messageWidth = min(max(storedMessage ?? widths.message, EventColumn.message.minimumWidth), EventColumn.message.maximumWidth)
            let dynamicReasonWidth = max(
                RuneAppKitResourceListLayout.eventMinimumReasonColumnWidth,
                projectedWidth - typeWidth - objectWidth - namespaceWidth - lastSeenWidth - messageWidth
            )
            let storedReason = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: EventColumn.reason.rawValue)
            let reasonWidth = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: storedReason ?? dynamicReasonWidth,
                occupiedWidth: typeWidth + objectWidth + namespaceWidth + lastSeenWidth + messageWidth,
                visibleWidth: visibleWidth,
                minimumWidth: EventColumn.reason.minimumWidth,
                maximumWidth: EventColumn.reason.maximumWidth
            )
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = EventColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                    switch column {
                    case .reason: setResourceTableColumnWidthIfNeeded(reasonWidth, on: tableColumn)
                    case .type: setResourceTableColumnWidthIfNeeded(typeWidth, on: tableColumn)
                    case .object: setResourceTableColumnWidthIfNeeded(objectWidth, on: tableColumn)
                    case .namespace: setResourceTableColumnWidthIfNeeded(namespaceWidth, on: tableColumn)
                    case .lastSeen: setResourceTableColumnWidthIfNeeded(lastSeenWidth, on: tableColumn)
                    case .message: setResourceTableColumnWidthIfNeeded(messageWidth, on: tableColumn)
                    }
                }
            }
            updateTableWidth(on: tableView)
        }

        func resetColumnWidth(_ columnID: String) {
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            updateColumnWidths()
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        private func updateEventSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            for tableColumn in tableView.tableColumns {
                guard let column = EventColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: column.title,
                        isSorted: column.sortColumn == parent.sortColumn,
                        ascending: parent.sortAscending,
                        reservesSortIndicator: column.sortColumn != nil
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private func eventColor(for type: String) -> NSColor {
            type.lowercased() == "warning" ? .systemOrange : .systemGreen
        }

        private func menuItem(_ title: String, action: Selector, event: EventSummary) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = event
            return item
        }

        private func withEvent(_ sender: NSMenuItem, _ action: (EventSummary) -> Void) {
            guard let event = sender.representedObject as? EventSummary else { return }
            action(event)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

struct AppKitOperatorResourceListView: NSViewRepresentable {
    let resources: [OperatorResourceSummary]
    let selectedResourceID: String?
    var selectionRevision: UInt64 = 0
    var selectionRevisionAfterSelect: (() -> UInt64)? = nil
    let sortColumn: OperatorResourceListSortColumn
    let sortAscending: Bool
    let showsPrinterColumns: Bool
    let isFavorite: (OperatorResourceSummary) -> Bool
    /// The favourites, as the row marks depend on them. See `AppKitPodTableView.rowStateToken`.
    var rowStateToken: AnyHashable? = nil
    let onSelectResource: (OperatorResourceSummary) -> Void
    let onToggleSort: (OperatorResourceListSortColumn) -> Void
    let onToggleFavorite: (OperatorResourceSummary) -> Void
    let onOpenDescribe: (OperatorResourceSummary) -> Void
    let onOpenYAML: (OperatorResourceSummary) -> Void
    @Environment(\.runeResolvedTheme) private var resolvedTheme
    @RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow) private var showsHorizontalOverflowEdgeGlow = false

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(self)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneAppKitResourceTableHost.make(
            coordinator: context.coordinator,
            resolvedTheme: resolvedTheme,
            columns: OperatorResourceColumn.allCases.map { $0.tableColumn() },
            resizableColumnIdentifiers: Set(OperatorResourceColumn.allCases.filter(\.isUserResizable).map(\.rawValue)),
            onResetColumn: { [weak coordinator = context.coordinator] in coordinator?.resetColumnWidth($0) },
            onColumnResize: { [weak coordinator = context.coordinator] in coordinator?.commitUserColumnResize($0) },
            onVisibleWidthChanged: { [weak coordinator = context.coordinator] in coordinator?.updateColumnWidths() },
            onContextMenu: { [weak coordinator = context.coordinator] row, tableView in
                coordinator?.selectRowForContextMenu(row, in: tableView)
                return coordinator?.makeMenu(forRow: row)
            },
            onFavoriteToggle: { [weak coordinator = context.coordinator] in
                guard let tableView = coordinator?.tableView else { return }
                coordinator?.toggleFavoriteForSelectedRow(in: tableView)
            }
        )
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return scrollView }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self
        guard let tableView = RuneAppKitResourceTableHost.tableView(in: scrollView) else { return }
        context.coordinator.tableView = tableView
        context.coordinator.apply(parent: self)
        RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)
        RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow(
            in: scrollView,
            isEnabled: showsHorizontalOverflowEdgeGlow
        )
    }

    @MainActor
    final class Coordinator:
        NSObject,
        NSTableViewDataSource,
        NSTableViewDelegate,
        RuneAppKitResourceTableSelectionTrackingDelegate, ResourceColumnMeasuring
    {
        var parent: AppKitOperatorResourceListView
        weak var tableView: NSTableView?
        private var isApplyingSelection = false
        private var selectionBridge = RuneAppKitResourceTableSelectionBridge()
        private var proposedUserSelectionIntent:
            RuneAppKitResourceTableSelectionBridge.UserSelectionIntent?
        private var applyGeneration = 0
        private var displayedRows: [RuneAppKitResourceTableRowSnapshot<OperatorResourceSummary>]?
        private var hasAppliedDisplayedRows = false
        private var inputMemo = RuneAppKitResourceTableInputMemo<OperatorResourceSummary>()
        private let tableID = "operatorResources"

        init(_ parent: AppKitOperatorResourceListView) {
            self.parent = parent
            displayedRows = parent.resources.map { resource in
                RuneAppKitResourceTableRowSnapshot(
                    id: resource.id,
                    value: resource,
                    cellState: parent.isFavorite(resource) ? 1 : 0
                )
            }
        }

        func apply(parent: AppKitOperatorResourceListView) {
            self.parent = parent
            guard let tableView else { return }
            applyGeneration += 1
            let generation = applyGeneration
            RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in
                guard let self,
                      let tableView,
                      generation == self.applyGeneration else { return }
                let parent = self.parent
                let marks: AnyHashable? = parent.rowStateToken
                let rows: [RuneAppKitResourceTableRowSnapshot<OperatorResourceSummary>]
                let refreshPlan: RuneAppKitResourceTableRefreshPlan
                if self.hasAppliedDisplayedRows,
                   let displayedRows = self.displayedRows,
                   self.inputMemo.matches(rows: parent.resources, marks: marks) {
                    rows = displayedRows
                    refreshPlan = .none
                } else {
                    rows = parent.resources.map { resource in
                        RuneAppKitResourceTableRowSnapshot(
                            id: resource.id,
                            value: resource,
                            cellState: parent.isFavorite(resource) ? 1 : 0
                        )
                    }
                    refreshPlan = RuneAppKitResourceTableRefreshPlan.resolve(
                        previous: self.hasAppliedDisplayedRows ? self.displayedRows : nil,
                        current: rows
                    )
                    self.displayedRows = rows
                    self.hasAppliedDisplayedRows = true
                    self.inputMemo.remember(rows: parent.resources, marks: marks)
                }
                self.updateColumnWidths(on: tableView)
                self.isApplyingSelection = true
                refreshPlan.apply(to: tableView)
                self.applySelection(on: tableView, rows: rows, generation: generation)
                self.isApplyingSelection = false
                self.updateOperatorResourceSortIndicator(on: tableView)
            }
        }

        func numberOfRows(in tableView: NSTableView) -> Int {
            displayedRows?.count ?? 0
        }

        func tableView(_ tableView: NSTableView, rowViewForRow row: Int) -> NSTableRowView? {
            dequeueResourceTableRow(from: tableView)
        }

        func contentWidth(for columnID: String) -> CGFloat {
            typealias M = ResourceColumnMeasure
            guard let column = OperatorResourceColumn(rawValue: columnID) else { return 0 }
            switch column {
            case .name: return M.widest(displayedRows, font: M.name, \.name)
            case .family: return M.widest(displayedRows, \.family)
            case .kind: return M.widest(displayedRows, \.kind)
            case .namespace: return M.widest(displayedRows) { $0.namespace ?? RuneLanguage.current.text(.tableClusterNamespace) }
            case .status: return M.widest(displayedRows, font: M.bold, padding: 30, \.status)
            case .printerColumns:
                return M.widest(displayedRows) { resource in
                    resource.printerColumns.map { "\($0.title): \($0.value)" }.joined(separator: "  ")
                }
            case .apiPath: return M.widest(displayedRows, \.apiPath)
            case .favorite: return 0
            }
        }

        func tableView(_ tableView: NSTableView, viewFor tableColumn: NSTableColumn?, row: Int) -> NSView? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows),
                  let tableColumn,
                  let column = OperatorResourceColumn(rawValue: tableColumn.identifier.rawValue) else { return nil }
            let resource = snapshot.value
            switch column {
            case .name:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.name,
                    font: .systemFont(ofSize: NSFont.systemFontSize, weight: .medium),
                    alignment: .left,
                    tooltip: resource.name,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .family:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.family,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: resource.family
                )
            case .kind:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.kind,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: resource.kind
                )
            case .namespace:
                let namespace = resource.namespace ?? RuneLanguage.current.text(.tableClusterNamespace)
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: namespace,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: namespace
                )
            case .status:
                return resourceTablePillCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.status,
                    color: statusColor(for: resource.status)
                )
            case .printerColumns:
                let text = resource.printerColumns
                    .map { "\($0.title): \($0.value)" }
                    .joined(separator: "  ")
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: text.isEmpty ? "—" : text,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: text.isEmpty ? RuneLanguage.current.text(.tableNoCustomColumns) : text,
                    lineBreakMode: .byTruncatingTail
                )
            case .apiPath:
                return resourceTableLabelCell(
                    in: tableView,
                    column: tableColumn,
                    text: resource.apiPath,
                    font: .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    alignment: .left,
                    tooltip: resource.apiPath,
                    lineBreakMode: .byTruncatingMiddle
                )
            case .favorite:
                return resourceTableFavoriteCell(
                    in: tableView,
                    column: tableColumn,
                    isFavorite: snapshot.cellState & 1 != 0,
                    row: row,
                    target: self,
                    action: #selector(toggleFavoriteButton(_:))
                )
            }
        }

        func tableView(
            _ tableView: NSTableView,
            selectionIndexesForProposedSelection proposedSelectionIndexes: IndexSet
        ) -> IndexSet {
            guard !isApplyingSelection else { return proposedSelectionIndexes }
            guard !proposedSelectionIndexes.isEmpty else { return tableView.selectedRowIndexes }
            if let intent = selectionBridge.noteProposedUserSelection(
                proposedSelectionIndexes,
                in: tableView,
                displayedRows: displayedRows,
                latestRows: parent.resources,
                latestRowID: \.id,
                publishedSelectedID: parent.selectedResourceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ) {
                proposedUserSelectionIntent = intent
            }
            return proposedSelectionIndexes
        }

        func tableViewSelectionDidChange(_ notification: Notification) {
            guard !isApplyingSelection,
                  let tableView = notification.object as? NSTableView else { return }
            let proposedIntent = proposedUserSelectionIntent
            proposedUserSelectionIntent = nil
            guard let intent = selectionBridge.userSelectionIntentToPublish(
                proposedIntent: proposedIntent,
                displayedSelectedID: displayedResourceTableSelectedID(
                    in: tableView,
                    rows: displayedRows
                ),
                publishedSelectedID: parent.selectedResourceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            ),
                  let resource = parent.resources.first(where: { $0.id == intent.id })
            else {
                selectionBridge.clearPendingUserSelectedID()
                return
            }
            parent.onSelectResource(resource)
            selectionBridge.confirmPublishedUserSelection(
                intent,
                selectionRevision: parent.selectionRevisionAfterSelect?()
            )
        }

        func resourceTableDidFinishMouseSelection(_ tableView: NSTableView) {
            guard proposedUserSelectionIntent != nil else { return }
            tableViewSelectionDidChange(
                Notification(name: NSTableView.selectionDidChangeNotification, object: tableView)
            )
        }

        func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn) {
            guard let column = OperatorResourceColumn(rawValue: tableColumn.identifier.rawValue),
                  let sortColumn = column.sortColumn else { return }
            parent.onToggleSort(sortColumn)
        }

        func selectRowForContextMenu(_ row: Int, in tableView: NSTableView) {
            guard let resource = displayedResourceTableRow(at: row, in: displayedRows)?.value else { return }
            let previouslyDisplayedSelectedID = displayedResourceTableSelectedID(
                in: tableView,
                rows: displayedRows
            )
            isApplyingSelection = true
            defer { isApplyingSelection = false }
            applyImmediateResourceContextMenuSelection(row: row, in: tableView)
            guard resource.id != previouslyDisplayedSelectedID else { return }
            proposedUserSelectionIntent = nil
            let intent = selectionBridge.noteUserSelectedID(
                resource.id,
                publishedSelectedID: parent.selectedResourceID,
                staleThroughApplyGeneration: applyGeneration,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision
            )
            DispatchQueue.main.async { [weak self] in
                guard let self,
                      let tableView = self.tableView,
                      self.selectionBridge.prepareToPublish(
                          intent,
                          displayedSelectedID: displayedResourceTableSelectedID(
                              in: tableView,
                              rows: self.displayedRows
                          ),
                          staleThroughApplyGeneration: self.applyGeneration,
                          publishedSelectedID: self.parent.selectedResourceID,
                          publishedSelectionRevision: self.parent.selectionRevisionAfterSelect == nil
                              ? nil
                              : self.parent.selectionRevision
                      ),
                      let current = self.parent.resources.first(where: { $0.id == resource.id })
                else { return }
                self.parent.onSelectResource(current)
                self.selectionBridge.confirmPublishedUserSelection(
                    intent,
                    selectionRevision: self.parent.selectionRevisionAfterSelect?()
                )
            }
        }

        func commitUserColumnResize(_ notification: Notification) {
            if isSuppressedSynchronizedResourceColumnResize(notification) { return }
            guard let tableColumn = notification.userInfo?["NSTableColumn"] as? NSTableColumn,
                  let column = OperatorResourceColumn(rawValue: tableColumn.identifier.rawValue),
                  column.isUserResizable else { return }
            let width = min(max(tableColumn.width, tableColumn.minWidth), tableColumn.maxWidth)
            tableColumn.width = width
            RuneAppKitColumnWidthStore.shared.setWidth(width, tableID: tableID, columnID: column.rawValue)
            updateTableWidth(on: tableView)
        }

        func makeMenu(forRow row: Int) -> NSMenu? {
            guard let snapshot = displayedResourceTableRow(at: row, in: displayedRows) else { return nil }
            let resource = snapshot.value
            let menu = NSMenu()
            let language = RuneLanguage.current
            menu.addItem(menuItem(snapshot.cellState & 1 != 0 ? language.text(.menuRemoveFavorite) : language.text(.menuFavoriteResource), action: #selector(toggleFavoriteFromMenu(_:)), resource: resource))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuDescribe), action: #selector(openDescribeFromMenu(_:)), resource: resource))
            menu.addItem(menuItem(language.text(.menuOpenYAML), action: #selector(openYAMLFromMenu(_:)), resource: resource))
            menu.addItem(.separator())
            menu.addItem(menuItem(language.text(.menuCopyResourceName), action: #selector(copyNameFromMenu(_:)), resource: resource))
            menu.addItem(menuItem(language.text(.menuCopyFamily), action: #selector(copyFamilyFromMenu(_:)), resource: resource))
            menu.addItem(menuItem(language.text(.menuCopyKind), action: #selector(copyKindFromMenu(_:)), resource: resource))
            if resource.namespace != nil {
                menu.addItem(menuItem(language.text(.menuCopyNamespace), action: #selector(copyNamespaceFromMenu(_:)), resource: resource))
            }
            menu.addItem(menuItem(language.text(.menuCopyStatus), action: #selector(copyStatusFromMenu(_:)), resource: resource))
            menu.addItem(menuItem(language.text(.menuCopyAPIPath), action: #selector(copyAPIPathFromMenu(_:)), resource: resource))
            return menu
        }

        @objc private func toggleFavoriteFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onToggleFavorite)
        }

        func toggleFavoriteForSelectedRow(in tableView: NSTableView) {
            guard let resource = displayedResourceTableRow(at: tableView.selectedRow, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(resource)
        }

        @objc private func toggleFavoriteButton(_ sender: NSButton) {
            guard let resource = displayedResourceTableRow(at: sender.tag, in: displayedRows)?.value else { return }
            parent.onToggleFavorite(resource)
        }

        @objc private func openDescribeFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onOpenDescribe)
        }

        @objc private func openYAMLFromMenu(_ sender: NSMenuItem) {
            withResource(sender, parent.onOpenYAML)
        }

        @objc private func copyNameFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.name) }
        }

        @objc private func copyFamilyFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.family) }
        }

        @objc private func copyKindFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.kind) }
        }

        @objc private func copyNamespaceFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in
                if let namespace = resource.namespace {
                    copyToClipboard(namespace)
                }
            }
        }

        @objc private func copyStatusFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.status) }
        }

        @objc private func copyAPIPathFromMenu(_ sender: NSMenuItem) {
            withResource(sender) { resource in copyToClipboard(resource.apiPath) }
        }

        private func applySelection(
            on tableView: NSTableView,
            rows: [RuneAppKitResourceTableRowSnapshot<OperatorResourceSummary>],
            generation: Int
        ) {
            applyBridgedResourceTableSelection(
                bridge: &selectionBridge,
                publishedSelectedID: parent.selectedResourceID,
                rows: rows,
                rowID: \.id,
                applyGeneration: generation,
                publishedSelectionRevision: parent.selectionRevisionAfterSelect == nil
                    ? nil
                    : parent.selectionRevision,
                in: tableView
            )
        }

        func updateColumnWidths() {
            guard let tableView else { return }
            updateColumnWidths(on: tableView)
        }

        private func updateColumnWidths(on tableView: NSTableView) {
            RuneResourceColumnVisibility.apply(
                to: tableView, tableID: tableID, flexibleColumn: "name",
                unavailable: parent.showsPrinterColumns ? [] : [OperatorResourceColumn.printerColumns.rawValue]
            )
            let visibleWidth = tableView.enclosingScrollView?.widthBesideScroller ?? tableView.bounds.width
            let widths = RuneAppKitResourceListLayout.operatorColumnWidths(visibleWidth: visibleWidth)
            let projectedWidth = RuneAppKitResourceListLayout.availableColumnWidth(visibleWidth: visibleWidth)
            let storedFamily = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.family.rawValue)
            let familyWidth = min(max(storedFamily ?? widths.family, OperatorResourceColumn.family.minimumWidth), OperatorResourceColumn.family.maximumWidth)
            let storedKind = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.kind.rawValue)
            let kindWidth = min(max(storedKind ?? widths.kind, OperatorResourceColumn.kind.minimumWidth), OperatorResourceColumn.kind.maximumWidth)
            let storedNamespace = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.namespace.rawValue)
            let namespaceWidth = min(max(storedNamespace ?? widths.namespace, OperatorResourceColumn.namespace.minimumWidth), OperatorResourceColumn.namespace.maximumWidth)
            let storedStatus = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.status.rawValue)
            let statusWidth = min(max(storedStatus ?? widths.status, OperatorResourceColumn.status.minimumWidth), OperatorResourceColumn.status.maximumWidth)
            let storedPrinterColumns = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.printerColumns.rawValue)
            let printerColumnsWidth = parent.showsPrinterColumns
                ? min(max(storedPrinterColumns ?? widths.printerColumns, OperatorResourceColumn.printerColumns.minimumWidth), OperatorResourceColumn.printerColumns.maximumWidth)
                : 0
            let storedAPIPath = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.apiPath.rawValue)
            let apiPathWidth = min(max(storedAPIPath ?? widths.apiPath, OperatorResourceColumn.apiPath.minimumWidth), OperatorResourceColumn.apiPath.maximumWidth)
            let dynamicNameWidth = max(
                RuneAppKitResourceListLayout.operatorMinimumNameColumnWidth,
                projectedWidth - familyWidth - kindWidth - namespaceWidth - statusWidth - printerColumnsWidth - apiPathWidth - widths.favorite
            )
            let storedName = RuneAppKitColumnWidthStore.shared.width(tableID: tableID, columnID: OperatorResourceColumn.name.rawValue)
            let nameWidth = RuneAppKitResourceListLayout.viewportFillingFlexibleWidth(
                baseWidth: storedName ?? dynamicNameWidth,
                occupiedWidth: familyWidth + kindWidth + namespaceWidth + statusWidth + printerColumnsWidth + apiPathWidth + widths.favorite,
                visibleWidth: visibleWidth,
                minimumWidth: OperatorResourceColumn.name.minimumWidth,
                maximumWidth: OperatorResourceColumn.name.maximumWidth
            )
            RuneResourceColumnVisibility.setWidths(in: tableView, visibleWidth: visibleWidth) {
                for tableColumn in tableView.tableColumns {
                    guard let column = OperatorResourceColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                    switch column {
                    case .name: setResourceTableColumnWidthIfNeeded(nameWidth, on: tableColumn)
                    case .family: setResourceTableColumnWidthIfNeeded(familyWidth, on: tableColumn)
                    case .kind: setResourceTableColumnWidthIfNeeded(kindWidth, on: tableColumn)
                    case .namespace: setResourceTableColumnWidthIfNeeded(namespaceWidth, on: tableColumn)
                    case .status: setResourceTableColumnWidthIfNeeded(statusWidth, on: tableColumn)
                    case .printerColumns:
                        setResourceTableColumnWidthIfNeeded(printerColumnsWidth, on: tableColumn)
                    case .apiPath: setResourceTableColumnWidthIfNeeded(apiPathWidth, on: tableColumn)
                    case .favorite: setResourceTableColumnWidthIfNeeded(widths.favorite, on: tableColumn)
                    }
                }
            }
            updateTableWidth(on: tableView)
        }

        func resetColumnWidth(_ columnID: String) {
            RuneAppKitColumnWidthStore.shared.removeWidth(tableID: tableID, columnID: columnID)
            updateColumnWidths()
        }

        private func updateTableWidth(on tableView: NSTableView?) {
            RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)
        }

        private func updateOperatorResourceSortIndicator(on tableView: NSTableView) {
            synchronizeResourceTableSortDescriptors(
                on: tableView,
                key: parent.sortColumn.rawValue,
                ascending: parent.sortAscending
            )
            for tableColumn in tableView.tableColumns {
                guard let column = OperatorResourceColumn(rawValue: tableColumn.identifier.rawValue) else { continue }
                if let headerCell = tableColumn.headerCell as? RuneAppKitResourceTableHeaderCell {
                    headerCell.configure(
                        title: column.title,
                        isSorted: column.sortColumn == parent.sortColumn,
                        ascending: parent.sortAscending,
                        reservesSortIndicator: column.sortColumn != nil
                    )
                }
                if column.sortColumn == parent.sortColumn {
                    let imageName = NSImage.Name(parent.sortAscending ? "NSAscendingSortIndicator" : "NSDescendingSortIndicator")
                    tableView.setIndicatorImage(NSImage(named: imageName), in: tableColumn)
                } else {
                    tableView.setIndicatorImage(nil, in: tableColumn)
                }
            }
            tableView.headerView?.needsDisplay = true
        }

        private func statusColor(for status: String) -> NSColor {
            RuneInspectorStatus.tableColor(for: status)
        }

        private func menuItem(_ title: String, action: Selector, resource: OperatorResourceSummary) -> NSMenuItem {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = resource
            return item
        }

        private func withResource(_ sender: NSMenuItem, _ action: (OperatorResourceSummary) -> Void) {
            guard let resource = sender.representedObject as? OperatorResourceSummary else { return }
            action(resource)
        }

        private func copyToClipboard(_ value: String) {
            let pasteboard = NSPasteboard.general
            pasteboard.clearContents()
            pasteboard.setString(value, forType: .string)
        }
    }
}

@MainActor
final class RuneAppKitResourceTableView: NSTableView {
    var resolvedTheme = RuneAppearanceTheme.native.resolvedTheme {
        didSet {
            guard resolvedTheme.resourceTableRenderSignature
                    != oldValue.resourceTableRenderSignature else { return }
            resourceTableTheme = RuneAppKitResourceTableTheme.resolved(resolvedTheme)
            cellInkCache.removeAll()
            // Colors are stored on AppKit cells; repainting the row alone leaves
            // stale ink when switching between themes with the same appearance.
            reloadData()
        }
    }
    fileprivate var resourceTableTheme = RuneAppKitResourceTableTheme.resolved(
        RuneAppearanceTheme.native.resolvedTheme
    )
    fileprivate var cellInkCache: [RuneResourceCellInkKey: NSColor] = [:]
    var onContextMenu: ((Int, NSTableView) -> NSMenu?)?
    var onFavoriteToggle: (() -> Void)?

    override func mouseDown(with event: NSEvent) {
        super.mouseDown(with: event)
        finishMouseSelectionTracking()
    }

    func finishMouseSelectionTracking() {
        (delegate as? RuneAppKitResourceTableSelectionTrackingDelegate)?
            .resourceTableDidFinishMouseSelection(self)
    }

    override func selectRowIndexes(_ indexes: IndexSet, byExtendingSelection extend: Bool) {
        let rowsToRedraw = selectedRowIndexes.union(indexes)
        super.selectRowIndexes(indexes, byExtendingSelection: extend)
        // selectionHighlightStyle is .none, so custom row fills must be invalidated manually.
        invalidateResourceTableSelectionDisplay(rowsToRedraw, in: self)
    }

    override func deselectAll(_ sender: Any?) {
        let rowsToRedraw = selectedRowIndexes
        super.deselectAll(sender)
        invalidateResourceTableSelectionDisplay(rowsToRedraw, in: self)
    }

    override func keyDown(with event: NSEvent) {
        if runeAppKitEventIsFavoriteToggle(event), let onFavoriteToggle {
            onFavoriteToggle()
            return
        }
        super.keyDown(with: event)
    }

    override func menu(for event: NSEvent) -> NSMenu? {
        let point = convert(event.locationInWindow, from: nil)
        let row = row(at: point)
        guard row >= 0 else { return nil }
        let menu = onContextMenu?(row, self)
        // Each item says itself whether it applies (Delete is off in
        // read-only mode and while a list loads). With automatic enabling
        // AppKit turns every item with a target back on.
        menu?.autoenablesItems = false
        return menu
    }
}

private func runeAppKitEventIsFavoriteToggle(_ event: NSEvent) -> Bool {
    let disallowedModifiers: NSEvent.ModifierFlags = [.command, .control, .option]
    guard event.modifierFlags.intersection(disallowedModifiers).isEmpty else { return false }
    return event.charactersIgnoringModifiers?.lowercased() == "f"
}

@MainActor
private protocol ResourceColumnMeasuring: AnyObject {
    func contentWidth(for columnID: String) -> CGFloat
}

/// Adds up the widths of a line's letter pairs, each measured once, so a long
/// list of names is compared without shaping every one of them.
private struct ResourceTextWidthEstimate {
    private let attributes: [NSAttributedString.Key: Any]
    private var single = [CGFloat](repeating: -1, count: 128)
    private var pairs = [CGFloat](repeating: -1, count: 128 * 128)

    init(font: NSFont) { attributes = [.font: font] }

    /// Nil for anything but letters, digits, "-" and ".": their pairs add up
    /// to the exact width, while the system font fits other signs, such as
    /// ":", to what stands around them.
    mutating func width(of text: String) -> CGFloat? {
        guard text.utf8.count <= 4096 else { return nil }
        var total: CGFloat = 0
        var previous: Int?
        for byte in text.utf8 {
            switch byte {
            case 45, 46, 48...57, 65...90, 97...122: break
            default: return nil
            }
            let current = Int(byte)
            if single[current] < 0 { single[current] = measure([byte]) }
            total += single[current]
            if let previous {
                let index = previous * 128 + current
                if pairs[index] < 0 { pairs[index] = measure([UInt8(previous), byte]) }
                total += pairs[index] - single[previous] - single[current]
            }
            previous = current
        }
        return total
    }

    private func measure(_ bytes: [UInt8]) -> CGFloat {
        let line = CTLineCreateWithAttributedString(NSAttributedString(
            string: String(decoding: bytes, as: UTF8.self), attributes: attributes
        ))
        return CGFloat(CTLineGetTypographicBounds(line, nil, nil, nil))
    }
}

/// Measure model values on demand. No offscreen rows or cells are constructed.
@MainActor
private enum ResourceColumnMeasure {
    static let name = NSFont.systemFont(ofSize: NSFont.systemFontSize, weight: .medium)
    static let small = NSFont.systemFont(ofSize: NSFont.smallSystemFontSize)
    static let bold = NSFont.systemFont(ofSize: NSFont.smallSystemFontSize, weight: .semibold)
    static let mono = NSFont.monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular)

    static func widest<Value>(
        _ rows: [RuneAppKitResourceTableRowSnapshot<Value>]?, font: NSFont = small,
        padding: CGFloat = 18, repeating: Bool = false, monospaced: Bool = false, _ text: (Value) -> String
    ) -> CGFloat {
        var widest: CGFloat = 0
        var estimates = monospaced ? nil : ResourceTextWidthEstimate(font: font)
        var longestASCII = 0
        var seen = Set<String>()
        var previous: String?
        let attributes: [NSAttributedString.Key: Any] = [.font: font]
        for row in rows ?? [] {
            let value = text(row.value)
            if value == previous { continue }
            previous = value
            if repeating, seen.count < 64, value.utf8.count <= 128, !seen.insert(value).inserted { continue }
            // Only printable ASCII has the predictable cell width. Let Core
            // Text shape fallback glyphs and arbitrary server text normally.
            if monospaced, value.utf8.count <= 4096, value.utf8.allSatisfy({ (32...126).contains($0) }) {
                guard value.utf8.count > longestASCII else { continue }
                longestASCII = value.utf8.count
            }
            // Shape only what can beat the widest so far.
            if let estimate = estimates?.width(of: value), estimate <= widest { continue }
            // Bound work for a long event or operator field.
            let line = value.utf8.count > 4096 ? String(decoding: value.utf8.prefix(4096), as: UTF8.self) : value
            let attributed = NSAttributedString(string: line, attributes: attributes)
            let measured = CTLineCreateWithAttributedString(attributed)
            widest = max(widest, CGFloat(CTLineGetTypographicBounds(measured, nil, nil, nil)))
            if widest >= 4096 { break }
        }
        return ceil(widest + padding)
    }
}

final class RuneAppKitResourceTableHeaderView: NSTableHeaderView {
    var resizableColumnIdentifiers: Set<String> = []
    var onResetColumn: ((String) -> Void)?
    var onColumnResizeCommitted: ((NSTableColumn) -> Void)?
    var horizontalInset: CGFloat = 0
    /// Which list this is, for the columns its user has hidden.
    fileprivate var columnVisibility: RuneResourceColumnVisibility?
    private var hoverTrackingArea: NSTrackingArea?
    private var hoveredSortableColumnIdentifier: String?

    var hoveredSortableColumnIdentifierForTesting: String? {
        hoveredSortableColumnIdentifier
    }

    func updateHoveredSortableColumnForTesting(at point: NSPoint) {
        updateHoveredColumn(at: point)
    }

    override func updateTrackingAreas() {
        if let hoverTrackingArea {
            removeTrackingArea(hoverTrackingArea)
        }
        let trackingArea = NSTrackingArea(
            rect: .zero,
            options: [.mouseEnteredAndExited, .mouseMoved, .activeInKeyWindow, .inVisibleRect],
            owner: self,
            userInfo: nil
        )
        addTrackingArea(trackingArea)
        hoverTrackingArea = trackingArea
        super.updateTrackingAreas()
    }

    override func mouseEntered(with event: NSEvent) {
        updateHoveredColumn(for: event)
    }

    override func mouseMoved(with event: NSEvent) {
        updateHoveredColumn(for: event)
    }

    override func mouseExited(with event: NSEvent) {
        setHoveredSortableColumnIdentifier(nil)
    }

    private static let firstColumnInset: CGFloat = 6
    static let roomForColumnsButton: CGFloat = 34

    /// The last column when it has a title, which the columns button would
    /// otherwise lie over. Most lists end with the untitled star.
    var lastTitledColumn: NSTableColumn? {
        tableView?.tableColumns.last { !$0.isHidden }.flatMap { $0.headerCell.stringValue.isEmpty ? nil : $0 }
    }

    override func menu(for event: NSEvent) -> NSMenu? {
        makeColumnsMenu()
    }

    /// The columns with a check mark each, and the way back. The column that
    /// names the rows always stays.
    func makeColumnsMenu() -> NSMenu? {
        guard let tableView, let visibility = columnVisibility else { return nil }
        let language = RuneLanguage.current
        let menu = NSMenu(title: language.text(.operatorPrinterColumnsMenu))
        menu.autoenablesItems = false
        menu.addItem(.sectionHeader(title: menu.title))
        for column in tableView.tableColumns where visibility.canHide(column) {
            let item = NSMenuItem(title: column.headerCell.stringValue, action: #selector(toggleColumn(_:)), keyEquivalent: "")
            item.target = self
            item.representedObject = column.identifier.rawValue
            item.state = visibility.isEnabled(column.identifier.rawValue) ? .on : .off
            if visibility.unavailable.contains(column.identifier.rawValue) {
                item.toolTip = language.text(.podShareNone)
            }
            menu.addItem(item)
        }
        menu.addItem(.separator())
        let reset = NSMenuItem(title: language.text(.tableResetColumns), action: #selector(resetColumns(_:)), keyEquivalent: "")
        reset.target = self
        reset.isEnabled = visibility.isCustomized(tableView)
        menu.addItem(reset)
        return menu
    }

    @objc private func toggleColumn(_ sender: NSMenuItem) {
        guard let columnID = sender.representedObject as? String, let visibility = columnVisibility else { return }
        visibility.setHidden(sender.state == .on, columnID: columnID)
        columnsChanged()
    }

    /// Every column shows again, at its own width.
    @objc private func resetColumns(_ sender: NSMenuItem) {
        guard let tableView, let visibility = columnVisibility else { return }
        visibility.showAll()
        visibility.unpinAll()
        for column in tableView.tableColumns where resizableColumnIdentifiers.contains(column.identifier.rawValue) {
            onResetColumn?(column.identifier.rawValue)
        }
        columnsChanged()
    }

    private func columnsChanged() {
        setHoveredSortableColumnIdentifier(nil)
        let scrollView = tableView?.enclosingScrollView as? RuneAppKitResourceListScrollView
        scrollView?.onVisibleWidthChanged?()
        scrollView?.needsLayout = true
        needsDisplay = true
    }

    fileprivate private(set) var trackingDivider = false
    private weak var pressedColumn: NSTableColumn?
    private var pendingSort: DispatchWorkItem?
    fileprivate static let resizeSlop = RuneAppKitResourceListLayout.sortIndicatorTrailingInset
        - RuneAppKitResourceListLayout.sortIndicatorResizeSafetyGap

    fileprivate func minimumTitleWidth(for column: NSTableColumn) -> CGFloat {
        RuneAppKitResourceListLayout.minimumHeaderColumnWidth(
            title: column.headerCell.stringValue,
            reservesSortIndicator: column.sortDescriptorPrototype != nil
        )
    }

    override func resetCursorRects() {
        guard let tableView else { return }
        for (index, column) in tableView.tableColumns.enumerated()
        where !column.isHidden && resizableColumnIdentifiers.contains(column.identifier.rawValue) {
            let rect = headerRect(ofColumn: index)
            let handle = NSRect(
                x: rect.maxX - Self.resizeSlop, y: rect.minY, width: 2 * Self.resizeSlop, height: rect.height
            ).intersection(visibleRect)
            if !handle.isEmpty { addCursorRect(handle, cursor: .resizeLeftRight) }
        }
    }

    private func titleColumn(at event: NSEvent) -> NSTableColumn? {
        guard let tableView else { return nil }
        let index = column(at: convert(event.locationInWindow, from: nil))
        guard tableView.tableColumns.indices.contains(index) else { return nil }
        let column = tableView.tableColumns[index]
        return !column.isHidden && resizableColumnIdentifiers.contains(column.identifier.rawValue) ? column : nil
    }

    override func mouseDown(with event: NSEvent) {
        pressedColumn = nil
        let divider = resizableColumnResizeTarget(near: event)
        if event.clickCount == 2, let column = divider ?? titleColumn(at: event), let tableView {
            pendingSort?.cancel()
            pendingSort = nil
            let content = (tableView.delegate as? ResourceColumnMeasuring)?.contentWidth(for: column.identifier.rawValue) ?? 0
            let title = minimumTitleWidth(for: column) + (column === lastTitledColumn ? Self.roomForColumnsButton : 0)
            applySynchronizedResourceColumnResize(max(content, title), for: column, in: tableView)
            onColumnResizeCommitted?(column)
            window?.invalidateCursorRects(for: self)
            return
        }
        if let divider {
            trackColumnResize(divider, from: event)
        } else if let column = titleColumn(at: event) {
            pressedColumn = column
        } else {
            super.mouseDown(with: event)
        }
    }

    override func mouseUp(with event: NSEvent) {
        guard let column = pressedColumn else { return super.mouseUp(with: event) }
        pressedColumn = nil
        guard titleColumn(at: event) === column, column.sortDescriptorPrototype != nil else { return }
        // A double-click fits a column without first changing the sort order.
        let tableID = columnVisibility?.tableID
        pendingSort?.cancel()
        let work = DispatchWorkItem { [weak self, weak column] in
            guard let self, let tableView = self.tableView, let column, !column.isHidden,
                  self.columnVisibility?.tableID == tableID, column.tableView === tableView else { return }
            tableView.delegate?.tableView?(tableView, didClick: column)
            self.pendingSort = nil
        }
        pendingSort = work
        DispatchQueue.main.asyncAfter(deadline: .now() + NSEvent.doubleClickInterval, execute: work)
    }

    override func draw(_ dirtyRect: NSRect) {
        NSColor.clear.setFill()
        dirtyRect.fill()
        drawHeaderBackground(in: dirtyRect)

        if let tableView {
            let firstVisibleColumn = tableView.tableColumns.first { !$0.isHidden }
            for columnIndex in 0..<tableView.numberOfColumns {
                let column = tableView.tableColumns[columnIndex]
                var rect = headerRect(ofColumn: columnIndex)
                guard !column.isHidden, rect.intersects(dirtyRect) else { continue }
                let dividerX = rect.maxX
                if column === firstVisibleColumn {
                    // The first title starts where its cells do, which the
                    // inset table style moves in.
                    rect.origin.x += Self.firstColumnInset
                    rect.size.width -= Self.firstColumnInset
                }
                if column === lastTitledColumn { rect.size.width -= Self.roomForColumnsButton }
                column.headerCell.draw(withFrame: rect, in: self)
                if let headerCell = column.headerCell as? RuneAppKitResourceTableHeaderCell {
                    let showsHoverPreview = hoveredSortableColumnIdentifier == column.identifier.rawValue
                        && headerCell.reservesSortIndicator
                        && !headerCell.isSorted
                    if headerCell.isSorted || showsHoverPreview {
                        drawSortIndicator(
                            ascending: headerCell.isSorted ? headerCell.sortAscending : true,
                            active: headerCell.isSorted,
                            in: rect,
                            column: column
                        )
                    }
                }
                drawColumnDivider(at: dividerX, isResizable: resizableColumnIdentifiers.contains(column.identifier.rawValue))
            }
        }

        RuneAppKitResourceTableTheme.resolved(for: self).headerDivider.setFill()
        let renderedWidth = tableView.map(RuneAppKitResourceTableStyle.renderedTableWidth(in:)) ?? bounds.width
        NSRect(
            x: bounds.minX + horizontalInset,
            y: bounds.minY,
            width: max(0, min(bounds.width, renderedWidth) - (horizontalInset * 2)),
            height: 1
        ).fill()
    }

    private func drawHeaderBackground(in dirtyRect: NSRect) {
        let renderedWidth = tableView.map(RuneAppKitResourceTableStyle.renderedTableWidth(in:)) ?? bounds.width
        let rect = NSRect(
            x: bounds.minX + horizontalInset,
            y: bounds.minY + 1,
            width: max(0, min(bounds.width, renderedWidth) - (horizontalInset * 2)),
            height: max(0, bounds.height - 2)
        )
        guard rect.intersects(dirtyRect), rect.width > 0, rect.height > 0 else { return }
        RuneAppKitResourceTableTheme.resolved(for: self).headerFill.setFill()
        NSBezierPath(
            roundedRect: rect,
            xRadius: RuneUILayoutMetrics.compactGlyphCornerRadius,
            yRadius: RuneUILayoutMetrics.compactGlyphCornerRadius
        ).fill()
    }

    private func resizableColumnResizeTarget(near event: NSEvent) -> NSTableColumn? {
        guard let tableView else { return nil }
        let point = convert(event.locationInWindow, from: nil)
        let resizeHitSlop = Self.resizeSlop
        for columnIndex in 0..<tableView.tableColumns.count {
            let column = tableView.tableColumns[columnIndex]
            guard !column.isHidden, resizableColumnIdentifiers.contains(column.identifier.rawValue) else { continue }
            let dividerX = headerRect(ofColumn: columnIndex).maxX
            if abs(point.x - dividerX) <= resizeHitSlop {
                return column
            }
        }
        return nil
    }

    private func trackColumnResize(_ column: NSTableColumn, from event: NSEvent) {
        guard let window, let tableView else { return }
        trackingDivider = true
        defer {
            trackingDivider = false
            window.invalidateCursorRects(for: self)
        }
        let initialX = event.locationInWindow.x
        let initialWidth = column.width
        var didResize = false

        func applyWidth(from nextEvent: NSEvent) {
            let currentX = nextEvent.locationInWindow.x
            let proposedWidth = initialWidth + currentX - initialX
            let width = applySynchronizedResourceColumnResize(proposedWidth, for: column, in: tableView)
            if abs(width - initialWidth) >= 1 {
                didResize = true
            }
        }

        func latestResizeEvent(startingWith event: NSEvent) -> NSEvent {
            var latestEvent = event
            while latestEvent.type == .leftMouseDragged,
                  let pendingEvent = window.nextEvent(
                    matching: [.leftMouseDragged, .leftMouseUp],
                    until: Date(),
                    inMode: .eventTracking,
                    dequeue: true
                  ) {
                latestEvent = pendingEvent
            }
            return latestEvent
        }

        while true {
            guard let nextEvent = window.nextEvent(matching: [.leftMouseDragged, .leftMouseUp]) else { break }
            let resizeEvent = latestResizeEvent(startingWith: nextEvent)
            switch resizeEvent.type {
            case .leftMouseDragged:
                applyWidth(from: resizeEvent)
            case .leftMouseUp:
                applyWidth(from: resizeEvent)
                if didResize {
                    trackingDivider = false
                    onColumnResizeCommitted?(column)
                }
                return
            default:
                break
            }
        }
    }

    private func drawColumnDivider(at x: CGFloat, isResizable: Bool) {
        guard x > bounds.minX + horizontalInset, x < bounds.maxX - horizontalInset else { return }
        let tableTheme = RuneAppKitResourceTableTheme.resolved(for: self)
        let color = isResizable ? tableTheme.columnDividerResizable : tableTheme.columnDivider
        color.setFill()
        NSRect(x: x.rounded(.down), y: bounds.minY + 4, width: 1, height: max(0, bounds.height - 8)).fill()
    }

    private func updateHoveredColumn(for event: NSEvent) {
        updateHoveredColumn(at: convert(event.locationInWindow, from: nil))
    }

    private func updateHoveredColumn(at point: NSPoint) {
        guard let tableView else {
            setHoveredSortableColumnIdentifier(nil)
            return
        }
        let resizeHitSlop = Self.resizeSlop
        for columnIndex in 0..<tableView.tableColumns.count {
            let column = tableView.tableColumns[columnIndex]
            let rect = headerRect(ofColumn: columnIndex)
            guard rect.contains(point) else { continue }
            let nearResizeHandle = resizableColumnIdentifiers.contains(column.identifier.rawValue)
                && abs(point.x - rect.maxX) <= resizeHitSlop
            let isSortable = (column.headerCell as? RuneAppKitResourceTableHeaderCell)?.reservesSortIndicator == true
            setHoveredSortableColumnIdentifier(isSortable && !nearResizeHandle ? column.identifier.rawValue : nil)
            return
        }
        setHoveredSortableColumnIdentifier(nil)
    }

    private func setHoveredSortableColumnIdentifier(_ identifier: String?) {
        guard hoveredSortableColumnIdentifier != identifier else { return }
        hoveredSortableColumnIdentifier = identifier
        needsDisplay = true
    }

    private func drawSortIndicator(ascending: Bool, active: Bool, in rect: NSRect, column: NSTableColumn) {
        guard column.identifier.rawValue != PodColumn.selection.rawValue,
              column.identifier.rawValue != PodColumn.favorite.rawValue else { return }
        let indicatorRect = RuneAppKitResourceListLayout.sortIndicatorRect(in: rect)
        let verticalDirection: CGFloat = isFlipped ? -1 : 1
        let apexDirection = ascending ? verticalDirection : -verticalDirection
        let apexY = indicatorRect.midY + (apexDirection * 2)
        let baseY = indicatorRect.midY - (apexDirection * 2)

        let path = NSBezierPath()
        path.move(to: NSPoint(x: indicatorRect.minX + 1, y: baseY))
        path.line(to: NSPoint(x: indicatorRect.midX, y: apexY))
        path.line(to: NSPoint(x: indicatorRect.maxX - 1, y: baseY))
        path.lineWidth = 1.5
        path.lineCapStyle = .round
        path.lineJoinStyle = .round
        let headerColor = RuneAppKitResourceTableTheme.resolved(for: self).headerText
        (active ? headerColor : headerColor.withAlphaComponent(0.48)).setStroke()
        path.stroke()
    }
}

final class RuneAppKitResourceTableHeaderCell: NSTableHeaderCell {
    private var textAlignment: NSTextAlignment
    private var baseTitle = ""
    private(set) var isSorted = false
    private(set) var sortAscending = true
    private(set) var reservesSortIndicator = false
    var automaticMinimum: CGFloat?

    init(alignment: NSTextAlignment) {
        self.textAlignment = alignment
        super.init(textCell: "")
        self.alignment = alignment
    }

    required init(coder: NSCoder) {
        self.textAlignment = .left
        super.init(coder: coder)
    }

    func configure(
        title: String,
        isSorted: Bool,
        ascending: Bool,
        reservesSortIndicator: Bool,
        alignment: NSTextAlignment? = nil
    ) {
        self.baseTitle = title
        self.isSorted = isSorted
        self.sortAscending = ascending
        self.reservesSortIndicator = reservesSortIndicator
        if let alignment {
            textAlignment = alignment
            self.alignment = alignment
        }
        stringValue = title
        setAccessibilityLabel(title)
        if reservesSortIndicator {
            let language = RuneLanguage.current
            setAccessibilityHelp(language.text(.tableHeaderSortHelp, ["column": title]))
            setAccessibilityValue(
                isSorted
                    ? language.text(ascending ? .tableHeaderSortedAscending : .tableHeaderSortedDescending)
                    : language.text(.tableHeaderNotSorted)
            )
            setAccessibilitySortDirection(isSorted ? (ascending ? .ascending : .descending) : .unknown)
        } else {
            setAccessibilityHelp(nil)
            setAccessibilityValue(nil)
            setAccessibilitySortDirection(.unknown)
        }
    }

    override func draw(withFrame cellFrame: NSRect, in controlView: NSView) {
        drawInterior(withFrame: cellFrame, in: controlView)
    }

    override func drawInterior(withFrame cellFrame: NSRect, in controlView: NSView) {
        let paragraph = NSMutableParagraphStyle()
        paragraph.alignment = textAlignment
        paragraph.lineBreakMode = .byTruncatingTail
        let attributes: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: NSFont.smallSystemFontSize, weight: .semibold),
            .foregroundColor: RuneAppKitResourceTableTheme.resolved(for: controlView).headerText,
            .paragraphStyle: paragraph
        ]
        let title = NSAttributedString(string: baseTitle.isEmpty ? stringValue : baseTitle, attributes: attributes)
        let leadingInset = RuneAppKitResourceTableStyle.contentLeadingInset
            + (textAlignment == .center && reservesSortIndicator
                ? RuneAppKitResourceListLayout.sortIndicatorSize.width + RuneAppKitResourceTableStyle.sortIndicatorGap
                : 0)
        let trailingInset = RuneAppKitResourceTableStyle.contentTrailingInset
            + (reservesSortIndicator ? RuneAppKitResourceListLayout.sortIndicatorSize.width + RuneAppKitResourceTableStyle.sortIndicatorGap : 0)
        let textSize = title.size()
        let textRect = NSRect(
            x: cellFrame.minX + leadingInset,
            y: cellFrame.midY - (textSize.height / 2),
            width: max(0, cellFrame.width - leadingInset - trailingInset),
            height: textSize.height
        )
        title.draw(in: textRect)
    }
}

final class RuneAppKitResourceTableRowView: NSTableRowView {
    private let horizontalInset: CGFloat
    /// Laid over the row's own fill, faintly.
    var tint: NSColor? {
        didSet { if tint != oldValue { needsDisplay = true } }
    }

    init(horizontalInset: CGFloat = RuneAppKitResourceTableStyle.rowHorizontalInset) {
        self.horizontalInset = horizontalInset
        super.init(frame: .zero)
    }

    required init?(coder: NSCoder) {
        self.horizontalInset = RuneAppKitResourceTableStyle.rowHorizontalInset
        super.init(coder: coder)
    }

    override var isEmphasized: Bool {
        get { false }
        set {}
    }

    override func drawSelection(in dirtyRect: NSRect) {}

    override func drawBackground(in dirtyRect: NSRect) {
        let contentWidth = (superview as? NSTableView)
            .map(RuneAppKitResourceTableStyle.renderedTableWidth(in:)) ?? bounds.width
        let rowRect = NSRect(
            x: bounds.minX + horizontalInset,
            y: bounds.minY,
            width: max(0, min(bounds.width, contentWidth) - (horizontalInset * 2)),
            height: bounds.height
        )
        let tableTheme = RuneAppKitResourceTableTheme.resolved(for: self)
        let fill = isSelected
            ? tableTheme.selectedRowFill
            : tableTheme.rowFill
        fill.setFill()
        rowRect.fill()
        if let tint {
            let palette = resolvedRuneResourceTableTheme(for: self).palette
            let ink = palette.map { NSColor(tint == .systemRed ? $0.danger : $0.warning) } ?? tint
            ink.withAlphaComponent(0.14).setFill()
            rowRect.fill(using: .sourceOver)
        }

        if !isSelected {
            tableTheme.rowStroke.setFill()
            NSRect(
                x: rowRect.minX,
                y: max(rowRect.minY, rowRect.maxY - 1),
                width: rowRect.width,
                height: 1
            ).fill()
        }
    }
}

struct RuneHorizontalTableOverflowState: Equatable, Sendable {
    let hasOverflow: Bool
    let showsLeadingIndicator: Bool
    let showsTrailingIndicator: Bool

    static func resolve(
        visibleOriginX: CGFloat,
        visibleWidth: CGFloat,
        documentWidth: CGFloat,
        tolerance: CGFloat = 1
    ) -> RuneHorizontalTableOverflowState {
        let maximumOffset = max(0, documentWidth - visibleWidth)
        guard maximumOffset > tolerance else {
            return RuneHorizontalTableOverflowState(
                hasOverflow: false,
                showsLeadingIndicator: false,
                showsTrailingIndicator: false
            )
        }

        let offset = min(max(visibleOriginX, 0), maximumOffset)
        return RuneHorizontalTableOverflowState(
            hasOverflow: true,
            showsLeadingIndicator: offset > tolerance,
            showsTrailingIndicator: offset < maximumOffset - tolerance
        )
    }
}

final class RuneHorizontalTableOverflowIndicatorView: NSView {
    var isEnabled = true {
        didSet {
            guard isEnabled != oldValue else { return }
            updateVisibility()
            needsDisplay = true
        }
    }

    var state = RuneHorizontalTableOverflowState.resolve(
        visibleOriginX: 0,
        visibleWidth: 0,
        documentWidth: 0
    ) {
        didSet {
            guard state != oldValue else { return }
            updateVisibility()
            needsDisplay = true
        }
    }

    override var isOpaque: Bool { false }

    override func hitTest(_ point: NSPoint) -> NSView? {
        nil
    }

    override func draw(_ dirtyRect: NSRect) {
        if state.showsLeadingIndicator {
            drawIndicator(atLeadingEdge: true)
        }
        if state.showsTrailingIndicator {
            drawIndicator(atLeadingEdge: false)
        }
    }

    override func isAccessibilityElement() -> Bool {
        false
    }

    private func updateVisibility() {
        isHidden = !isEnabled || !(state.showsLeadingIndicator || state.showsTrailingIndicator)
    }

    private func drawIndicator(atLeadingEdge: Bool) {
        let indicatorWidth: CGFloat = 18
        let rect = NSRect(
            x: atLeadingEdge ? bounds.minX : bounds.maxX - indicatorWidth,
            y: bounds.minY,
            width: indicatorWidth,
            height: bounds.height
        )
        let edgeColor = NSColor.separatorColor.withAlphaComponent(0.22)
        let colors = atLeadingEdge
            ? [edgeColor, NSColor.clear]
            : [NSColor.clear, edgeColor]
        NSGradient(colors: colors)?.draw(in: rect, angle: 0)
    }
}

private extension NSScrollView {
    /// The width content can use. A table's clip view goes on under the
    /// vertical scroller and has an inset there instead.
    var widthBesideScroller: CGFloat {
        contentView.bounds.width - contentView.contentInsets.left - contentView.contentInsets.right
    }
}

@MainActor
final class RuneAppKitResourceListScrollView: RuneScrollView {
    var onVisibleWidthChanged: (() -> Void)?

    override func scrollWheel(with event: NSEvent) {
        RuneLiveScrollActivity.shared.noteScrollEvent()
        super.scrollWheel(with: event)
    }
    var showsHorizontalOverflowEdgeGlow = true {
        didSet {
            guard showsHorizontalOverflowEdgeGlow != oldValue else { return }
            horizontalOverflowIndicator.isEnabled = showsHorizontalOverflowEdgeGlow
        }
    }
    var horizontalOverflowStateForTesting: RuneHorizontalTableOverflowState {
        horizontalOverflowIndicator.state
    }
    var isHorizontalOverflowEdgeGlowVisibleForTesting: Bool {
        !horizontalOverflowIndicator.isHidden
    }
    private(set) var horizontalOverflowResolutionCountForTesting = 0
    private(set) var accessibilityOverflowUpdateCountForTesting = 0
    private var lastVisibleWidth: CGFloat = -1
    private var lastHorizontalOverflowInput: HorizontalOverflowInput?
    private var lastAccessibilityOverflowState: Bool?
    fileprivate private(set) var isSendingVisibleWidthChange = false
    private let horizontalOverflowIndicator = RuneHorizontalTableOverflowIndicatorView()
    private let columnsButton = RuneResourceColumnsButton()
    private static let columnsButtonWidth: CGFloat = 24

    private struct HorizontalOverflowInput: Equatable {
        let visibleOriginX: CGFloat
        let visibleWidth: CGFloat
        let documentWidth: CGFloat
    }

    override init(frame frameRect: NSRect) {
        super.init(frame: frameRect)
        installHorizontalOverflowIndicator()
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        installHorizontalOverflowIndicator()
    }

    override func layout() {
        super.layout()
        horizontalOverflowIndicator.frame = contentView.frame
        layOutColumnsButton()
        updateHorizontalOverflowIndicator()
        notifyVisibleWidthChangedIfNeeded()
    }

    override func tile() {
        super.tile()
        // The vertical scroller comes and goes with the number of rows.
        notifyVisibleWidthChangedIfNeeded()
    }

    override func reflectScrolledClipView(_ clipView: NSClipView) {
        super.reflectScrolledClipView(clipView)
        if clipView === contentView, clipView.bounds.minX != lastButtonScrollX {
            layOutColumnsButton()
        }
        updateHorizontalOverflowIndicator()
    }

    override func setFrameSize(_ newSize: NSSize) {
        super.setFrameSize(newSize)
        notifyVisibleWidthChangedIfNeeded()
    }

    override func setBoundsSize(_ newSize: NSSize) {
        super.setBoundsSize(newSize)
        notifyVisibleWidthChangedIfNeeded()
    }

    override func resizeSubviews(withOldSize oldSize: NSSize) {
        super.resizeSubviews(withOldSize: oldSize)
        notifyVisibleWidthChangedIfNeeded()
    }

    override func viewWillStartLiveResize() {
        super.viewWillStartLiveResize()
        notifyVisibleWidthChangedIfNeeded(force: true)
    }

    override func viewDidEndLiveResize() {
        super.viewDidEndLiveResize()
        notifyVisibleWidthChangedIfNeeded(force: true)
    }

    private func installHorizontalOverflowIndicator() {
        horizontalOverflowIndicator.isHidden = true
        addSubview(horizontalOverflowIndicator, positioned: .above, relativeTo: contentView)
        addSubview(columnsButton, positioned: .above, relativeTo: horizontalOverflowIndicator)
    }

    private var lastButtonScrollX: CGFloat = 0

    private func layOutColumnsButton() {
        guard let tableView = documentView as? NSTableView, let header = tableView.headerView else {
            columnsButton.isHidden = true
            return
        }
        columnsButton.isHidden = false
        columnsButton.tableView = tableView
        columnsButton.refreshLabel()
        lastButtonScrollX = contentView.bounds.minX
        // AppKit's inset header ends inside the viewport. Keep the menu clear
        // of the actual divider, including when a different column scrolls under it.
        var right = contentView.frame.minX + widthBesideScroller - RuneAppKitResourceTableStyle.rowHorizontalInset
        let clearance = RuneAppKitResourceTableHeaderView.resizeSlop + 1
        for index in tableView.tableColumns.indices.reversed() {
            let column = tableView.tableColumns[index]
            guard !column.isHidden, column.resizingMask.contains(.userResizingMask) else { continue }
            let divider = header.convert(header.headerRect(ofColumn: index), to: self).maxX
            if divider + clearance < right - Self.columnsButtonWidth { break }
            if divider - clearance < right { right = divider - clearance }
        }
        let frame = NSRect(
            x: max(contentView.frame.minX, right - Self.columnsButtonWidth),
            y: 0, width: Self.columnsButtonWidth, height: header.frame.height
        )
        if columnsButton.frame != frame { columnsButton.frame = frame }
    }

    private func updateHorizontalOverflowIndicator() {
        let visibleRect = contentView.documentVisibleRect
        let input = HorizontalOverflowInput(
            visibleOriginX: visibleRect.minX.rounded(.toNearestOrAwayFromZero),
            visibleWidth: widthBesideScroller.rounded(.toNearestOrAwayFromZero),
            documentWidth: (documentView?.frame.width ?? visibleRect.width)
                .rounded(.toNearestOrAwayFromZero)
        )
        guard input != lastHorizontalOverflowInput else { return }
        lastHorizontalOverflowInput = input
        horizontalOverflowResolutionCountForTesting += 1
        let state = RuneHorizontalTableOverflowState.resolve(
            visibleOriginX: input.visibleOriginX,
            visibleWidth: input.visibleWidth,
            documentWidth: input.documentWidth
        )
        horizontalOverflowIndicator.state = state
        if state.hasOverflow != lastAccessibilityOverflowState {
            lastAccessibilityOverflowState = state.hasOverflow
            accessibilityOverflowUpdateCountForTesting += 1
            setAccessibilityHelp(
                state.hasOverflow
                    ? RuneLanguage.current.text(.tableMoreColumnsHelp)
                    : nil
            )
        }
    }

    private func notifyVisibleWidthChangedIfNeeded(force: Bool = false) {
        guard !isSendingVisibleWidthChange else { return }
        let visibleWidth = widthBesideScroller.rounded(.toNearestOrAwayFromZero)
        guard force || abs(visibleWidth - lastVisibleWidth) >= 1 else { return }
        lastVisibleWidth = visibleWidth
        isSendingVisibleWidthChange = true
        onVisibleWidthChanged?()
        isSendingVisibleWidthChange = false
    }
}

private final class RuneAppKitCenteredLabelCell: NSView {
    private let label = NSTextField(labelWithString: "")
    private var requestedTextColor: NSColor = .labelColor
    private var leadingConstraint: NSLayoutConstraint!
    private var trailingConstraint: NSLayoutConstraint!

    override init(frame frameRect: NSRect) {
        super.init(frame: frameRect)
        configureLabelLayout()
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        configureLabelLayout()
    }

    private func configureLabelLayout() {
        label.maximumNumberOfLines = 1
        label.translatesAutoresizingMaskIntoConstraints = false
        addSubview(label)
        leadingConstraint = label.leadingAnchor.constraint(equalTo: leadingAnchor)
        trailingConstraint = label.trailingAnchor.constraint(equalTo: trailingAnchor)
        NSLayoutConstraint.activate([
            leadingConstraint,
            trailingConstraint,
            label.centerYAnchor.constraint(equalTo: centerYAnchor)
        ])
    }

    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        refreshTextColor()
    }

    override func viewDidChangeEffectiveAppearance() {
        super.viewDidChangeEffectiveAppearance()
        refreshTextColor()
    }

    private func refreshTextColor() {
        effectiveAppearance.performAsCurrentDrawingAppearance {
            label.textColor = runeResourceCellInk(requestedTextColor, for: self)
        }
    }

    func configure(
        text: String,
        font: NSFont,
        alignment: NSTextAlignment,
        textColor: NSColor = .labelColor,
        tooltip: String? = nil,
        lineBreakMode: NSLineBreakMode = .byTruncatingTail
    ) {
        if label.stringValue != text { label.stringValue = text }
        if label.font != font { label.font = font }
        if label.alignment != alignment { label.alignment = alignment }
        requestedTextColor = textColor
        refreshTextColor()
        if label.lineBreakMode != lineBreakMode { label.lineBreakMode = lineBreakMode }
        if label.toolTip != tooltip { label.toolTip = tooltip }
        let leading = alignment == .left ? RuneAppKitResourceTableStyle.contentLeadingInset : 0
        if leadingConstraint.constant != leading { leadingConstraint.constant = leading }
        let trailing = alignment == .right ? -RuneAppKitResourceTableStyle.contentTrailingInset : 0
        if trailingConstraint.constant != trailing { trailingConstraint.constant = trailing }
    }
}

private final class RuneAppKitPillCell: NSView {
    private let pill = RuneAppKitResourceStatusPillView(
        text: "",
        color: .secondaryLabelColor,
        minimumWidth: 34
    )

    override init(frame frameRect: NSRect) {
        super.init(frame: frameRect)
        configurePillLayout()
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        configurePillLayout()
    }

    private func configurePillLayout() {
        clipsToBounds = true
        pill.translatesAutoresizingMaskIntoConstraints = false
        addSubview(pill)
        NSLayoutConstraint.activate([
            pill.centerXAnchor.constraint(equalTo: centerXAnchor),
            pill.centerYAnchor.constraint(equalTo: centerYAnchor),
            pill.leadingAnchor.constraint(greaterThanOrEqualTo: leadingAnchor, constant: RuneSpacing.xxs),
            pill.trailingAnchor.constraint(lessThanOrEqualTo: trailingAnchor, constant: -RuneSpacing.xxs)
        ])
    }

    func configure(text: String, color: NSColor, tooltip: String? = nil) {
        pill.configure(text: text, color: color)
        let resolvedTooltip = tooltip ?? text
        if pill.toolTip != resolvedTooltip { pill.toolTip = resolvedTooltip }
    }
}

private final class RuneAppKitFavoriteButtonCell: NSView {
    private let button = NSButton()
    private var requestedTint: NSColor = .secondaryLabelColor

    override init(frame frameRect: NSRect) {
        super.init(frame: frameRect)
        configureButtonLayout()
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        configureButtonLayout()
    }

    private static let favoriteImage = NSImage(systemSymbolName: "star.fill", accessibilityDescription: "Favorite Resource") ?? NSImage()
    private static let notFavoriteImage = NSImage(systemSymbolName: "star", accessibilityDescription: "Favorite Resource") ?? NSImage()
    private var configuredFavoriteState: Bool?

    func configure(isFavorite: Bool, row: Int, target: AnyObject, action: Selector) {
        button.target = target
        button.action = action
        button.tag = row
        requestedTint = isFavorite ? .systemYellow : .secondaryLabelColor
        refreshTint()
        guard configuredFavoriteState != isFavorite else { return }
        configuredFavoriteState = isFavorite
        button.image = isFavorite ? Self.favoriteImage : Self.notFavoriteImage
        let language = RuneLanguage.current
        button.toolTip = language.text(isFavorite ? .favoriteButtonRemoveHelp : .favoriteButtonAddHelp)
        button.setAccessibilityLabel(language.text(isFavorite ? .menuRemoveFavorite : .menuFavoriteResource))
        button.setAccessibilityValue(language.text(isFavorite ? .tableToggleSelected : .tableToggleNotSelected))
        button.setAccessibilityHelp(button.toolTip)
    }

    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        refreshTint()
    }

    override func viewDidChangeEffectiveAppearance() {
        super.viewDidChangeEffectiveAppearance()
        refreshTint()
    }

    private func refreshTint() {
        effectiveAppearance.performAsCurrentDrawingAppearance {
            button.contentTintColor = runeResourceCellInk(requestedTint, for: self)
        }
    }

    private func configureButtonLayout() {
        button.isBordered = false
        button.imagePosition = .imageOnly
        button.symbolConfiguration = .init(pointSize: NSFont.smallSystemFontSize, weight: .semibold)
        button.translatesAutoresizingMaskIntoConstraints = false
        addSubview(button)
        NSLayoutConstraint.activate([
            button.centerXAnchor.constraint(equalTo: centerXAnchor),
            button.centerYAnchor.constraint(equalTo: centerYAnchor),
            button.widthAnchor.constraint(equalToConstant: RuneUILayoutMetrics.iconButtonSize),
            button.heightAnchor.constraint(equalToConstant: RuneUILayoutMetrics.iconButtonSize)
        ])
    }
}

private final class RuneAppKitCheckboxCell: NSView {
    private let checkbox = NSButton()

    override init(frame frameRect: NSRect) {
        super.init(frame: frameRect)
        configureCheckboxLayout()
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        configureCheckboxLayout()
    }

    func configure(
        isSelected: Bool,
        row: Int,
        resourceName: String,
        target: AnyObject,
        action: Selector
    ) {
        checkbox.target = target
        checkbox.action = action
        checkbox.tag = row
        let state: NSControl.StateValue = isSelected ? .on : .off
        if checkbox.state != state { checkbox.state = state }
        let language = RuneLanguage.current
        let toolTip = language.text(isSelected ? .bulkSelectionRemoveHelp : .bulkSelectionAddHelp)
        if checkbox.toolTip != toolTip {
            checkbox.toolTip = toolTip
            checkbox.setAccessibilityValue(language.text(isSelected ? .tableToggleSelected : .tableToggleNotSelected))
            checkbox.setAccessibilityHelp(toolTip)
        }
        checkbox.setAccessibilityLabel(language.text(.bulkSelectionSelectResource, ["name": resourceName]))
    }

    private func configureCheckboxLayout() {
        checkbox.setButtonType(.switch)
        checkbox.title = ""
        checkbox.controlSize = .small
        checkbox.translatesAutoresizingMaskIntoConstraints = false
        addSubview(checkbox)
        NSLayoutConstraint.activate([
            checkbox.centerXAnchor.constraint(equalTo: centerXAnchor),
            checkbox.centerYAnchor.constraint(equalTo: centerYAnchor)
        ])
    }
}

private final class RuneAppKitResourceStatusPillView: NSView {
    private let label: NSTextField
    private var color: NSColor
    private let minimumWidth: CGFloat

    init(text: String, color: NSColor, minimumWidth: CGFloat = 86) {
        self.color = color
        self.minimumWidth = minimumWidth
        self.label = NSTextField(labelWithString: text)
        super.init(frame: .zero)
        wantsLayer = true
        layer?.masksToBounds = true
        translatesAutoresizingMaskIntoConstraints = false
        label.font = .systemFont(ofSize: NSFont.smallSystemFontSize, weight: .semibold)
        label.textColor = color
        label.alignment = .center
        label.lineBreakMode = .byTruncatingTail
        label.maximumNumberOfLines = 1
        label.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        label.translatesAutoresizingMaskIntoConstraints = false
        addSubview(label)
        NSLayoutConstraint.activate([
            label.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 8),
            label.trailingAnchor.constraint(equalTo: trailingAnchor, constant: -8),
            label.topAnchor.constraint(equalTo: topAnchor, constant: 2),
            label.bottomAnchor.constraint(equalTo: bottomAnchor, constant: -2),
            widthAnchor.constraint(greaterThanOrEqualToConstant: minimumWidth)
        ])
    }

    func configure(text: String, color: NSColor) {
        if label.stringValue != text { label.stringValue = text }
        self.color = color
        effectiveAppearance.performAsCurrentDrawingAppearance {
            label.textColor = runeResourceCellInk(color, for: self, tintOpacity: 0.12)
            layer?.backgroundColor = color.withAlphaComponent(0.12).cgColor
        }
    }

    required init?(coder: NSCoder) {
        nil
    }

    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        configure(text: label.stringValue, color: color)
    }

    override func viewDidChangeEffectiveAppearance() {
        super.viewDidChangeEffectiveAppearance()
        configure(text: label.stringValue, color: color)
    }

    override func layout() {
        super.layout()
        layer?.cornerRadius = bounds.height / 2
        layer?.backgroundColor = color.withAlphaComponent(0.12).cgColor
    }
}

private enum DeploymentColumn: String, CaseIterable {
    case name
    case replicas
    case favorite

    @MainActor
    func tableColumn() -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: sortColumn != nil)
        column.headerCell = headerCell
        column.title = title
        if let sortColumn {
            column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        }
        column.resizingMask = isUserResizable ? .userResizingMask : []
        column.width = width
        column.minWidth = minimumWidth
        column.maxWidth = maximumWidth
        return column
    }

    var sortColumn: DeploymentListSortColumn? {
        switch self {
        case .name: return .name
        case .replicas: return .replicas
        case .favorite: return nil
        }
    }

    var title: String {
        switch self {
        case .name: return RuneLanguage.current.text(.columnName)
        case .replicas: return RuneLanguage.current.text(.columnReady)
        case .favorite: return ""
        }
    }

    var alignment: NSTextAlignment {
        switch self {
        case .name, .favorite: return .left
        case .replicas: return .center
        }
    }

    var width: CGFloat {
        switch self {
        case .name: return 320
        case .replicas: return RuneAppKitResourceListLayout.deploymentReplicaColumnWidth
        case .favorite: return PodTableLayout.favoriteColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        switch self {
        case .name:
            return max(
                RuneAppKitResourceListLayout.deploymentMinimumNameColumnWidth,
                RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
            )
        case .replicas:
            return max(
                RuneAppKitResourceListLayout.deploymentReplicaColumnWidth,
                RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
            )
        case .favorite: return width
        }
    }

    var maximumWidth: CGFloat {
        switch self {
        case .name: return 10_000
        case .replicas: return 180
        case .favorite: return width
        }
    }

    var isUserResizable: Bool {
        switch self {
        case .favorite: return false
        case .name, .replicas: return true
        }
    }
}

private enum ServiceColumn: String, CaseIterable {
    case name
    case type
    case clusterIP
    case favorite

    @MainActor
    func tableColumn() -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: sortColumn != nil)
        column.headerCell = headerCell
        column.title = title
        if let sortColumn {
            column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        }
        column.resizingMask = isUserResizable ? .userResizingMask : []
        column.width = width
        column.minWidth = minimumWidth
        column.maxWidth = maximumWidth
        return column
    }

    var sortColumn: ServiceListSortColumn? {
        switch self {
        case .name: return .name
        case .type: return .type
        case .clusterIP: return .clusterIP
        case .favorite: return nil
        }
    }

    var title: String {
        switch self {
        case .name: return RuneLanguage.current.text(.columnName)
        case .type: return RuneLanguage.current.text(.columnType)
        case .clusterIP: return RuneLanguage.current.text(.columnClusterIP)
        case .favorite: return ""
        }
    }

    var alignment: NSTextAlignment {
        switch self {
        case .name, .favorite: return .left
        case .type: return .center
        case .clusterIP: return .right
        }
    }

    var width: CGFloat {
        switch self {
        case .name: return 300
        case .type: return RuneAppKitResourceListLayout.serviceTypeColumnWidth
        case .clusterIP: return RuneAppKitResourceListLayout.serviceClusterIPColumnWidth
        case .favorite: return RuneAppKitResourceListLayout.serviceFavoriteColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        switch self {
        case .name:
            return max(
                RuneAppKitResourceListLayout.serviceMinimumNameColumnWidth,
                RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
            )
        case .type, .clusterIP:
            return max(
                width,
                RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
            )
        case .favorite: return width
        }
    }

    var maximumWidth: CGFloat {
        switch self {
        case .name: return 10_000
        case .type: return 220
        case .clusterIP: return 260
        case .favorite: return width
        }
    }

    var isUserResizable: Bool {
        switch self {
        case .favorite: return false
        case .name, .type, .clusterIP: return true
        }
    }
}

private enum GenericResourceColumn: String, CaseIterable {
    case selection
    case name
    case primary
    case secondary
    case namespace
    case favorite

    @MainActor
    func tableColumn(presentation: RuneGenericResourceColumnPresentation) -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let alignment = alignment(presentation: presentation)
        let title = title(presentation: presentation)
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: sortColumn != nil)
        column.headerCell = headerCell
        column.title = title
        column.headerToolTip = headerToolTip(presentation: presentation)
        if let sortColumn {
            column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        }
        column.resizingMask = isUserResizable ? .userResizingMask : []
        column.width = width
        column.minWidth = minimumWidth(presentation: presentation)
        column.maxWidth = maximumWidth
        return column
    }

    var sortColumn: GenericResourceListSortColumn? {
        switch self {
        case .name: return .name
        case .primary: return .primary
        case .secondary: return .secondary
        case .namespace: return .namespace
        case .selection, .favorite: return nil
        }
    }

    func title(presentation: RuneGenericResourceColumnPresentation) -> String {
        switch self {
        case .selection: return ""
        case .name: return RuneLanguage.current.text(.columnName)
        case .primary: return presentation.primaryTitle
        case .secondary: return presentation.secondaryTitle
        case .namespace: return RuneLanguage.current.text(.columnNamespace)
        case .favorite: return ""
        }
    }

    func alignment(presentation: RuneGenericResourceColumnPresentation) -> NSTextAlignment {
        switch self {
        case .primary: return presentation.primaryAlignment
        case .secondary: return presentation.secondaryAlignment
        case .namespace, .selection, .favorite, .name: return .left
        }
    }

    func headerToolTip(presentation: RuneGenericResourceColumnPresentation) -> String? {
        switch self {
        case .selection:
            return RuneLanguage.current.text(.columnSelectionHelp)
        case .name:
            return RuneLanguage.current.text(.columnResourceNameHelp)
        case .primary:
            return RuneLanguage.current.text(.columnDetailHelp, ["column": presentation.primaryTitle])
        case .secondary:
            return RuneLanguage.current.text(.columnDetailHelp, ["column": presentation.secondaryTitle])
        case .namespace:
            return RuneLanguage.current.text(.columnNamespaceHelp)
        case .favorite:
            return RuneLanguage.current.text(.columnFavoriteHelp)
        }
    }

    var width: CGFloat {
        switch self {
        case .selection: return RuneAppKitResourceListLayout.genericSelectionColumnWidth
        case .name: return 260
        case .primary: return RuneAppKitResourceListLayout.genericPrimaryColumnWidth
        case .secondary: return RuneAppKitResourceListLayout.genericSecondaryColumnWidth
        case .namespace: return RuneAppKitResourceListLayout.genericNamespaceColumnWidth
        case .favorite: return RuneAppKitResourceListLayout.genericFavoriteColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        switch self {
        case .name: return RuneAppKitResourceListLayout.genericMinimumNameColumnWidth
        case .primary:
            return RuneAppKitResourceListLayout.genericPrimaryMinimumColumnWidth
        case .secondary:
            return RuneAppKitResourceListLayout.genericSecondaryMinimumColumnWidth
        case .namespace:
            return RuneAppKitResourceListLayout.genericNamespaceMinimumColumnWidth
        case .selection, .favorite:
            return width
        }
    }

    func minimumWidth(presentation: RuneGenericResourceColumnPresentation) -> CGFloat {
        guard sortColumn != nil else { return minimumWidth }
        return max(
            minimumWidth,
            RuneAppKitResourceListLayout.minimumHeaderColumnWidth(
                title: title(presentation: presentation),
                reservesSortIndicator: true
            )
        )
    }

    var maximumWidth: CGFloat {
        switch self {
        case .name: return 10_000
        case .primary: return 260
        case .secondary: return 360
        case .namespace: return 280
        case .selection, .favorite: return width
        }
    }

    var isUserResizable: Bool {
        switch self {
        case .selection, .favorite: return false
        case .name, .primary, .secondary, .namespace: return true
        }
    }
}

private enum HelmReleaseColumn: String, CaseIterable {
    case name
    case status
    case namespace
    case revision
    case chart
    case appVersion

    @MainActor
    func tableColumn() -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: true)
        column.headerCell = headerCell
        column.title = title
        column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        column.resizingMask = isUserResizable ? .userResizingMask : []
        column.width = width
        column.minWidth = minimumWidth
        column.maxWidth = maximumWidth
        return column
    }

    var sortColumn: HelmReleaseListSortColumn {
        switch self {
        case .name: return .name
        case .status: return .status
        case .namespace: return .namespace
        case .revision: return .revision
        case .chart: return .chart
        case .appVersion: return .appVersion
        }
    }

    var title: String {
        switch self {
        case .name: return RuneLanguage.current.text(.columnName)
        case .status: return RuneLanguage.current.text(.columnStatus)
        case .namespace: return RuneLanguage.current.text(.columnNamespace)
        case .revision: return RuneLanguage.current.text(.columnRevisionShort)
        case .chart: return RuneLanguage.current.text(.columnChart)
        case .appVersion: return RuneLanguage.current.text(.columnAppVersionShort)
        }
    }

    var alignment: NSTextAlignment {
        switch self {
        case .name, .namespace, .chart, .appVersion: return .left
        case .status: return .center
        case .revision: return .right
        }
    }

    var width: CGFloat {
        switch self {
        case .name: return 260
        case .status: return RuneAppKitResourceListLayout.helmStatusColumnWidth
        case .namespace: return RuneAppKitResourceListLayout.helmNamespaceColumnWidth
        case .revision: return RuneAppKitResourceListLayout.helmRevisionColumnWidth
        case .chart: return RuneAppKitResourceListLayout.helmChartColumnWidth
        case .appVersion: return RuneAppKitResourceListLayout.helmAppVersionColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        let base: CGFloat = switch self {
        case .name: RuneAppKitResourceListLayout.helmMinimumNameColumnWidth
        case .status:
            RuneAppKitResourceListLayout.helmStatusMinimumColumnWidth
        case .namespace:
            RuneAppKitResourceListLayout.helmNamespaceMinimumColumnWidth
        case .revision:
            RuneAppKitResourceListLayout.helmRevisionMinimumColumnWidth
        case .chart:
            RuneAppKitResourceListLayout.helmChartMinimumColumnWidth
        case .appVersion:
            RuneAppKitResourceListLayout.helmAppVersionMinimumColumnWidth
        }
        return max(
            base,
            RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
        )
    }

    var maximumWidth: CGFloat {
        switch self {
        case .name: return 10_000
        case .status: return 220
        case .namespace: return 280
        case .revision: return 150
        case .chart: return 420
        case .appVersion: return 240
        }
    }

    var isUserResizable: Bool {
        true
    }
}

private enum EventColumn: String, CaseIterable {
    case reason
    case type
    case object
    case namespace
    case lastSeen
    case message

    @MainActor
    func tableColumn() -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: sortColumn != nil)
        column.headerCell = headerCell
        column.title = title
        if let sortColumn {
            column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        }
        column.resizingMask = isUserResizable ? .userResizingMask : []
        column.width = width
        column.minWidth = minimumWidth
        column.maxWidth = maximumWidth
        return column
    }

    var sortColumn: EventListSortColumn? {
        switch self {
        case .reason: return .reason
        case .type: return .type
        case .object: return .object
        case .namespace: return .namespace
        case .lastSeen: return .lastSeen
        case .message: return nil
        }
    }

    var title: String {
        switch self {
        case .reason: return RuneLanguage.current.text(.columnReason)
        case .type: return RuneLanguage.current.text(.columnType)
        case .object: return RuneLanguage.current.text(.columnObject)
        case .namespace: return RuneLanguage.current.text(.columnNamespace)
        case .lastSeen: return RuneLanguage.current.text(.columnLastSeen)
        case .message: return RuneLanguage.current.text(.columnMessage)
        }
    }

    var alignment: NSTextAlignment {
        switch self {
        case .type: return .center
        case .lastSeen: return .right
        case .reason, .object, .namespace, .message: return .left
        }
    }

    var width: CGFloat {
        switch self {
        case .reason: return 220
        case .type: return RuneAppKitResourceListLayout.eventTypeColumnWidth
        case .object: return RuneAppKitResourceListLayout.eventObjectColumnWidth
        case .namespace: return RuneAppKitResourceListLayout.eventNamespaceColumnWidth
        case .lastSeen: return RuneAppKitResourceListLayout.eventLastSeenColumnWidth
        case .message: return RuneAppKitResourceListLayout.eventMessageColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        let base: CGFloat = switch self {
        case .reason:
            RuneAppKitResourceListLayout.eventMinimumReasonColumnWidth
        case .type:
            RuneAppKitResourceListLayout.eventTypeMinimumColumnWidth
        case .object:
            RuneAppKitResourceListLayout.eventObjectMinimumColumnWidth
        case .namespace:
            RuneAppKitResourceListLayout.eventNamespaceMinimumColumnWidth
        case .lastSeen:
            RuneAppKitResourceListLayout.eventLastSeenMinimumColumnWidth
        case .message:
            RuneAppKitResourceListLayout.eventMessageMinimumColumnWidth
        }
        return max(
            base,
            RuneAppKitResourceListLayout.minimumHeaderColumnWidth(
                title: title,
                reservesSortIndicator: sortColumn != nil
            )
        )
    }

    var maximumWidth: CGFloat {
        switch self {
        case .reason: return 10_000
        case .type: return 220
        case .object: return 420
        case .namespace: return 280
        case .lastSeen: return 320
        case .message: return 10_000
        }
    }

    var isUserResizable: Bool {
        true
    }
}

private enum OperatorResourceColumn: String, CaseIterable {
    case name
    case family
    case kind
    case namespace
    case status
    case printerColumns
    case apiPath
    case favorite

    @MainActor
    func tableColumn() -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: sortColumn != nil)
        column.headerCell = headerCell
        column.title = title
        if let sortColumn {
            column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        }
        column.resizingMask = isUserResizable ? .userResizingMask : []
        column.width = width
        column.minWidth = minimumWidth
        column.maxWidth = maximumWidth
        return column
    }

    var sortColumn: OperatorResourceListSortColumn? {
        switch self {
        case .name: return .name
        case .family: return .family
        case .kind: return .kind
        case .namespace: return .namespace
        case .status: return .status
        case .printerColumns: return nil
        case .apiPath: return .apiPath
        case .favorite: return nil
        }
    }

    var title: String {
        switch self {
        case .name: return RuneLanguage.current.text(.columnName)
        case .family: return RuneLanguage.current.text(.columnFamily)
        case .kind: return RuneLanguage.current.text(.kind)
        case .namespace: return RuneLanguage.current.text(.columnNamespace)
        case .status: return RuneLanguage.current.text(.columnStatus)
        case .printerColumns: return RuneLanguage.current.text(.columnPrinterColumns)
        case .apiPath: return RuneLanguage.current.text(.columnAPIPath)
        case .favorite: return ""
        }
    }

    var alignment: NSTextAlignment {
        switch self {
        case .status: return .center
        case .favorite, .name, .family, .kind, .namespace, .printerColumns, .apiPath: return .left
        }
    }

    var width: CGFloat {
        switch self {
        case .name: return 260
        case .family: return RuneAppKitResourceListLayout.operatorFamilyColumnWidth
        case .kind: return RuneAppKitResourceListLayout.operatorKindColumnWidth
        case .namespace: return RuneAppKitResourceListLayout.operatorNamespaceColumnWidth
        case .status: return RuneAppKitResourceListLayout.operatorStatusColumnWidth
        case .printerColumns: return RuneAppKitResourceListLayout.operatorPrinterColumnsColumnWidth
        case .apiPath: return RuneAppKitResourceListLayout.operatorAPIPathColumnWidth
        case .favorite: return RuneAppKitResourceListLayout.operatorFavoriteColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        let base: CGFloat = switch self {
        case .name:
            RuneAppKitResourceListLayout.operatorMinimumNameColumnWidth
        case .family:
            RuneAppKitResourceListLayout.operatorFamilyMinimumColumnWidth
        case .kind:
            RuneAppKitResourceListLayout.operatorKindMinimumColumnWidth
        case .namespace:
            RuneAppKitResourceListLayout.operatorNamespaceMinimumColumnWidth
        case .status:
            RuneAppKitResourceListLayout.operatorStatusMinimumColumnWidth
        case .printerColumns:
            120
        case .apiPath:
            RuneAppKitResourceListLayout.operatorAPIPathMinimumColumnWidth
        case .favorite:
            width
        }
        guard self != .favorite else { return base }
        return max(
            base,
            RuneAppKitResourceListLayout.minimumHeaderColumnWidth(
                title: title,
                reservesSortIndicator: sortColumn != nil
            )
        )
    }

    var maximumWidth: CGFloat {
        switch self {
        case .name: return 10_000
        case .family: return 280
        case .kind: return 300
        case .namespace: return 280
        case .status: return 260
        case .printerColumns: return 360
        case .apiPath: return 10_000
        case .favorite: return width
        }
    }

    var isUserResizable: Bool {
        switch self {
        case .favorite: return false
        case .name, .family, .kind, .namespace, .status, .printerColumns, .apiPath: return true
        }
    }
}

/// kubectl order: status stays next to the name, so narrow tables clip the
/// metrics columns instead of the pod state.
private enum PodColumn: String, CaseIterable {
    case selection
    case name
    case status
    case restarts
    case age
    case cpu
    case cpuPercent
    case memory
    case memoryPercent
    case favorite

    init?(sortColumn: PodListSortColumn) {
        switch sortColumn {
        case .name: self = .name
        case .cpu: self = .cpu
        case .cpuPercent: self = .cpuPercent
        case .memory: self = .memory
        case .memoryPercent: self = .memoryPercent
        case .restarts: self = .restarts
        case .age: self = .age
        case .status: self = .status
        }
    }

    var sortColumn: PodListSortColumn? {
        switch self {
        case .name: return .name
        case .cpu: return .cpu
        case .cpuPercent: return .cpuPercent
        case .memory: return .memory
        case .memoryPercent: return .memoryPercent
        case .restarts: return .restarts
        case .age: return .age
        case .status: return .status
        case .selection, .favorite: return nil
        }
    }

    @MainActor
    func tableColumn(nameColumnWidth: CGFloat) -> NSTableColumn {
        let column = NSTableColumn(identifier: NSUserInterfaceItemIdentifier(rawValue))
        let headerCell = RuneAppKitResourceTableHeaderCell(alignment: alignment)
        headerCell.configure(title: title, isSorted: false, ascending: true, reservesSortIndicator: sortColumn != nil)
        column.headerCell = headerCell
        column.title = title
        if let sortColumn {
            column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)
        }
        column.width = width(nameColumnWidth: nameColumnWidth)
        column.minWidth = minimumWidth
        column.maxWidth = maximumWidth
        column.resizingMask = isUserResizable ? .userResizingMask : []
        return column
    }

    var title: String {
        switch self {
        case .selection: return ""
        case .name: return RuneLanguage.current.text(.columnName)
        case .cpu: return RuneLanguage.current.text(.columnCPU)
        case .cpuPercent: return RuneLanguage.current.text(.columnCPU) + " %"
        case .memory: return RuneLanguage.current.text(.columnMemoryShort)
        case .memoryPercent: return RuneLanguage.current.text(.columnMemoryShort) + " %"
        case .restarts: return RuneLanguage.current.text(.columnRestarts)
        case .age: return RuneLanguage.current.text(.columnAge)
        case .status: return RuneLanguage.current.text(.columnStatus)
        case .favorite: return ""
        }
    }

    private var alignment: NSTextAlignment {
        switch self {
        case .cpu, .cpuPercent, .memory, .memoryPercent, .restarts, .age:
            return .right
        case .status:
            return .center
        case .selection, .favorite, .name:
            return .left
        }
    }

    func width(nameColumnWidth: CGFloat) -> CGFloat {
        switch self {
        case .selection: return PodTableLayout.selectionColumnWidth
        case .name: return PodTableLayout.clampedNameColumnWidth(nameColumnWidth)
        case .cpu: return PodTableLayout.cpuWidth
        case .cpuPercent, .memoryPercent: return PodTableLayout.shareWidth
        case .memory: return PodTableLayout.memoryWidth
        case .restarts: return PodTableLayout.restartsWidth
        case .age: return PodTableLayout.ageWidth
        case .status: return PodTableLayout.statusTotalWidth
        case .favorite: return PodTableLayout.favoriteColumnWidth
        }
    }

    var minimumWidth: CGFloat {
        switch self {
        case .name:
            return max(
                PodTableLayout.nameColumnMinimumWidth,
                RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
            )
        case .cpu, .cpuPercent, .memory, .memoryPercent, .restarts, .age, .status:
            return max(
                width(nameColumnWidth: PodTableLayout.nameColumnDefaultWidth),
                RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)
            )
        case .selection, .favorite:
            return width(nameColumnWidth: PodTableLayout.nameColumnDefaultWidth)
        }
    }

    var maximumWidth: CGFloat {
        switch self {
        case .name: return PodTableLayout.nameColumnMaximumWidth
        case .cpu: return 160
        case .cpuPercent, .memoryPercent: return 160
        case .memory: return 180
        case .restarts: return 180
        case .age: return 140
        case .status: return 240
        case .selection, .favorite:
            return width(nameColumnWidth: PodTableLayout.nameColumnDefaultWidth)
        }
    }

    var isUserResizable: Bool {
        switch self {
        case .selection, .favorite: return false
        case .name, .cpu, .cpuPercent, .memory, .memoryPercent, .restarts, .age, .status: return true
        }
    }
}
