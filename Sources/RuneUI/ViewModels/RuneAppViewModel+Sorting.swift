import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    struct PodSortRecord {
        let pod: PodSummary
        let isFavorite: Bool
        let cpuMilli: Int?
        let memoryBytes: Int64?
        let sharePercent: Int?
        let ageSeconds: Int?
    }

    struct PodSortKey: Equatable {
        let isFavorite: Bool
        let text: String?
        let number: Int64?
    }

    /// Order from the last pod sort plus the keys it was computed from. Live
    /// updates usually change fields the list is not sorted by, so the order is
    /// reused instead of re-sorting thousands of pods per update.
    struct PodSortMemo {
        let column: PodListSortColumn
        let ascending: Bool
        let keys: [String: PodSortKey]
        let orderedIDs: [String]
    }

    func sortedPods(_ values: [PodSummary]) -> [PodSummary] {
        // Only the active column's key is parsed; the comparator reads no other.
        let column = podSortColumn
        let ascending = podSortAscending
        let isFavorite = podFavoriteMatcher()
        let records = values.map { pod in
            PodSortRecord(
                pod: pod,
                isFavorite: isFavorite(pod),
                cpuMilli: column == .cpu ? cpuMilliValue(pod.cpuUsage) : nil,
                memoryBytes: column == .memory ? memoryByteValue(pod.memoryUsage) : nil,
                sharePercent: sharePercent(of: pod, column: column),
                ageSeconds: column == .age ? ageSeconds(pod.ageDescription) : nil
            )
        }
        var keys: [String: PodSortKey] = [:]
        keys.reserveCapacity(records.count)
        var idsAreUnique = true
        for record in records {
            let key = podSortKey(record, column: column)
            if keys.updateValue(key, forKey: record.pod.id) != nil {
                idsAreUnique = false
            }
        }
        if idsAreUnique,
           let memo = podSortMemo,
           memo.column == column,
           memo.ascending == ascending,
           memo.keys == keys {
            var byID: [String: PodSummary] = [:]
            byID.reserveCapacity(records.count)
            for record in records {
                byID[record.pod.id] = record.pod
            }
            return memo.orderedIDs.compactMap { byID[$0] }
        }
        let sorted = stablySorted(records) { lhs, rhs in
            podSortRecordComparator(lhs, rhs, column: column, ascending: ascending)
        }.map(\.pod)
        podSortMemo = idsAreUnique
            ? PodSortMemo(column: column, ascending: ascending, keys: keys, orderedIDs: sorted.map(\.id))
            : nil
        return sorted
    }

    private func sharePercent(of pod: PodSummary, column: PodListSortColumn) -> Int? {
        switch column {
        case .cpuPercent: pod.cpuShare?.percent
        case .memoryPercent: pod.memoryShare?.percent
        default: nil
        }
    }

    private func podSortKey(_ record: PodSortRecord, column: PodListSortColumn) -> PodSortKey {
        switch column {
        case .name:
            return PodSortKey(isFavorite: record.isFavorite, text: record.pod.name, number: nil)
        case .status:
            return PodSortKey(isFavorite: record.isFavorite, text: record.pod.displayStatus, number: nil)
        case .restarts:
            return PodSortKey(isFavorite: record.isFavorite, text: nil, number: Int64(record.pod.totalRestarts))
        case .cpu:
            return PodSortKey(isFavorite: record.isFavorite, text: nil, number: record.cpuMilli.map(Int64.init))
        case .memory:
            return PodSortKey(isFavorite: record.isFavorite, text: nil, number: record.memoryBytes)
        case .cpuPercent, .memoryPercent:
            return PodSortKey(isFavorite: record.isFavorite, text: nil, number: record.sharePercent.map(Int64.init))
        case .age:
            return PodSortKey(isFavorite: record.isFavorite, text: nil, number: record.ageSeconds.map(Int64.init))
        }
    }

    func podComparator(_ lhs: PodSummary, _ rhs: PodSummary) -> Bool {
        podSortRecordComparator(
            PodSortRecord(
                pod: lhs,
                isFavorite: isFavoriteResource(kind: .pod, namespace: lhs.namespace, name: lhs.name),
                cpuMilli: cpuMilliValue(lhs.cpuUsage),
                memoryBytes: memoryByteValue(lhs.memoryUsage),
                sharePercent: sharePercent(of: lhs, column: podSortColumn),
                ageSeconds: ageSeconds(lhs.ageDescription)
            ),
            PodSortRecord(
                pod: rhs,
                isFavorite: isFavoriteResource(kind: .pod, namespace: rhs.namespace, name: rhs.name),
                cpuMilli: cpuMilliValue(rhs.cpuUsage),
                memoryBytes: memoryByteValue(rhs.memoryUsage),
                sharePercent: sharePercent(of: rhs, column: podSortColumn),
                ageSeconds: ageSeconds(rhs.ageDescription)
            )
        )
    }

    private func podSortRecordComparator(_ lhs: PodSortRecord, _ rhs: PodSortRecord) -> Bool {
        podSortRecordComparator(lhs, rhs, column: podSortColumn, ascending: podSortAscending)
    }

    private func podSortRecordComparator(
        _ lhs: PodSortRecord,
        _ rhs: PodSortRecord,
        column: PodListSortColumn,
        ascending: Bool
    ) -> Bool {
        if lhs.isFavorite != rhs.isFavorite {
            return lhs.isFavorite && !rhs.isFavorite
        }

        let identityOrder = { self.podIdentityComparison(lhs.pod, rhs.pod) }

        switch column {
        case .name:
            return orderedBefore(
                caseInsensitiveComparison(lhs.pod.name, rhs.pod.name),
                ascending: ascending,
                tieBreak: identityOrder()
            )
        case .status:
            return orderedBefore(
                caseInsensitiveComparison(lhs.pod.displayStatus, rhs.pod.displayStatus),
                ascending: ascending,
                tieBreak: identityOrder()
            )
        case .restarts:
            return comparePodsMetric(
                ascending: ascending,
                lhsValue: lhs.pod.totalRestarts,
                rhsValue: rhs.pod.totalRestarts,
                tieBreak: identityOrder()
            )
        case .cpu:
            return comparePodsOptionalMetric(
                ascending: ascending,
                lhsValue: lhs.cpuMilli,
                rhsValue: rhs.cpuMilli,
                tieBreak: identityOrder()
            )
        case .memory:
            return comparePodsOptionalMetric(
                ascending: ascending,
                lhsValue: lhs.memoryBytes,
                rhsValue: rhs.memoryBytes,
                tieBreak: identityOrder()
            )
        case .cpuPercent, .memoryPercent:
            return comparePodsOptionalMetric(
                ascending: ascending,
                lhsValue: lhs.sharePercent,
                rhsValue: rhs.sharePercent,
                tieBreak: identityOrder()
            )
        case .age:
            return comparePodsOptionalMetric(
                ascending: ascending,
                lhsValue: lhs.ageSeconds,
                rhsValue: rhs.ageSeconds,
                tieBreak: identityOrder()
            )
        }
    }

    func deploymentComparator(_ lhs: DeploymentSummary, _ rhs: DeploymentSummary) -> Bool {
        if let favoriteOrder = resourceFavoriteOrder(
            kind: .deployment,
            lhsNamespace: lhs.namespace,
            lhsName: lhs.name,
            rhsNamespace: rhs.namespace,
            rhsName: rhs.name
        ) {
            return favoriteOrder
        }

        let ascending = deploymentSortAscending
        let identityOrder = { self.deploymentIdentityComparison(lhs, rhs) }

        switch deploymentSortColumn {
        case .name:
            return orderedBefore(
                caseInsensitiveComparison(lhs.name, rhs.name),
                ascending: ascending,
                tieBreak: identityOrder()
            )
        case .replicas:
            let lhsRatio = replicaReadinessRatio(lhs)
            let rhsRatio = replicaReadinessRatio(rhs)
            if lhsRatio != rhsRatio {
                return orderedBefore(comparableComparison(lhsRatio, rhsRatio), ascending: ascending)
            }
            if lhs.readyReplicas != rhs.readyReplicas {
                return orderedBefore(comparableComparison(lhs.readyReplicas, rhs.readyReplicas), ascending: ascending)
            }
            if lhs.desiredReplicas != rhs.desiredReplicas {
                return orderedBefore(comparableComparison(lhs.desiredReplicas, rhs.desiredReplicas), ascending: ascending)
            }
            return orderedBefore(identityOrder())
        }
    }

    func serviceComparator(_ lhs: ServiceSummary, _ rhs: ServiceSummary) -> Bool {
        if let favoriteOrder = resourceFavoriteOrder(
            kind: .service,
            lhsNamespace: lhs.namespace,
            lhsName: lhs.name,
            rhsNamespace: rhs.namespace,
            rhsName: rhs.name
        ) {
            return favoriteOrder
        }

        let ascending = serviceSortAscending
        let identityOrder = { self.serviceIdentityComparison(lhs, rhs) }

        let selectedOrder: ComparisonResult
        switch serviceSortColumn {
        case .name:
            selectedOrder = caseInsensitiveComparison(lhs.name, rhs.name)
        case .type:
            selectedOrder = caseInsensitiveComparison(lhs.type, rhs.type)
        case .clusterIP:
            selectedOrder = ipv4Comparison(lhs.clusterIP, rhs.clusterIP)
                ?? standardComparison(lhs.clusterIP, rhs.clusterIP)
        }

        return orderedBefore(selectedOrder, ascending: ascending, tieBreak: identityOrder())
    }

    private func ipv4Comparison(_ lhs: String, _ rhs: String) -> ComparisonResult? {
        let left = lhs.split(separator: ".").compactMap { Int($0) }
        let right = rhs.split(separator: ".").compactMap { Int($0) }
        guard left.count == 4, right.count == 4 else { return nil }
        for (leftPart, rightPart) in zip(left, right) where leftPart != rightPart {
            return leftPart < rightPart ? .orderedAscending : .orderedDescending
        }
        return .orderedSame
    }

    func invalidateVisibleResourceCaches() {
        visiblePodsCache = nil
        visibleDeploymentsCache = nil
        visibleServicesCache = nil
        visibleGenericResourceCaches.removeAll(keepingCapacity: true)
    }

    func visibleGenericResources(
        _ values: [ClusterResourceSummary],
        kind: KubeResourceKind
    ) -> [ClusterResourceSummary] {
        if let cached = visibleGenericResourceCaches[kind] {
            return cached
        }
        let result = genericResourceSorted(filtered(values) { summaryText(for: $0) })
        visibleGenericResourceCaches[kind] = result
        return result
    }

    func genericResourceSorted(_ values: [ClusterResourceSummary]) -> [ClusterResourceSummary] {
        let records = values.map { resource in
            (
                resource: resource,
                isFavorite: isFavoriteResource(kind: resource.kind, namespace: resource.namespace, name: resource.name)
            )
        }
        return stablySorted(records) { lhs, rhs in
            if lhs.isFavorite != rhs.isFavorite {
                return lhs.isFavorite && !rhs.isFavorite
            }
            return genericResourceComparator(lhs.resource, rhs.resource)
        }
            .map(\.resource)
    }

    func genericResourceComparator(_ lhs: ClusterResourceSummary, _ rhs: ClusterResourceSummary) -> Bool {
        let ascending = genericResourceSortAscending
        let identityOrder = { self.clusterResourceIdentityComparison(lhs, rhs) }

        let selectedOrder: ComparisonResult
        switch genericResourceSortColumn {
        case .name:
            selectedOrder = caseInsensitiveComparison(lhs.name, rhs.name)
        case .primary:
            if let primaryOrder = numericPrefixOrder(lhs.primaryText, rhs.primaryText), primaryOrder != .orderedSame {
                selectedOrder = primaryOrder
            } else {
                selectedOrder = standardComparison(lhs.primaryText, rhs.primaryText)
            }
        case .secondary:
            if lhs.kind == .persistentVolume, rhs.kind == .persistentVolume {
                // Capacity is a quantity: 500Mi comes before 1Gi, which text order gets wrong.
                switch (memoryByteValue(lhs.secondaryText), memoryByteValue(rhs.secondaryText)) {
                case let (lhsBytes?, rhsBytes?) where lhsBytes != rhsBytes:
                    selectedOrder = comparableComparison(lhsBytes, rhsBytes)
                case (.some, .none):
                    selectedOrder = .orderedAscending
                case (.none, .some):
                    selectedOrder = .orderedDescending
                default:
                    selectedOrder = standardComparison(lhs.secondaryText, rhs.secondaryText)
                }
            } else {
                selectedOrder = standardComparison(lhs.secondaryText, rhs.secondaryText)
            }
        case .namespace:
            let lhsNamespace = lhs.namespace ?? ""
            let rhsNamespace = rhs.namespace ?? ""
            selectedOrder = caseInsensitiveComparison(lhsNamespace, rhsNamespace)
        }

        return orderedBefore(selectedOrder, ascending: ascending, tieBreak: identityOrder())
    }

    func helmReleaseComparator(_ lhs: HelmReleaseSummary, _ rhs: HelmReleaseSummary) -> Bool {
        let ascending = helmReleaseSortAscending
        let identityOrder = { self.helmReleaseIdentityComparison(lhs, rhs) }

        let selectedOrder: ComparisonResult
        switch helmReleaseSortColumn {
        case .name:
            selectedOrder = caseInsensitiveComparison(lhs.name, rhs.name)
        case .status:
            selectedOrder = caseInsensitiveComparison(lhs.status, rhs.status)
        case .namespace:
            selectedOrder = caseInsensitiveComparison(lhs.namespace, rhs.namespace)
        case .revision:
            selectedOrder = comparableComparison(lhs.revision, rhs.revision)
        case .chart:
            selectedOrder = standardComparison(lhs.chart, rhs.chart)
        case .appVersion:
            selectedOrder = standardComparison(lhs.appVersion, rhs.appVersion)
        }

        return orderedBefore(selectedOrder, ascending: ascending, tieBreak: identityOrder())
    }

    /// Events in the chosen order. By last seen, each event's time is read
    /// once. The comparator alone parses two timestamps per comparison:
    /// hundreds of thousands of parses for a long list.
    func sortedEvents(_ values: [EventSummary]) -> [EventSummary] {
        guard eventSortColumn == .lastSeen else {
            return stablySorted(values, by: eventComparator)
        }
        let ascending = eventSortAscending
        let timed = values.map { (event: $0, time: resourceTimestamp($0.lastTimestamp)) }
        return timed.sorted { lhs, rhs in
            comparePodsOptionalMetric(
                ascending: ascending,
                lhsValue: lhs.time,
                rhsValue: rhs.time,
                tieBreak: eventIdentityComparison(lhs.event, rhs.event)
            )
        }.map(\.event)
    }

    func eventComparator(_ lhs: EventSummary, _ rhs: EventSummary) -> Bool {
        let ascending = eventSortAscending
        let identityOrder = { self.eventIdentityComparison(lhs, rhs) }

        let selectedOrder: ComparisonResult
        switch eventSortColumn {
        case .reason:
            selectedOrder = caseInsensitiveComparison(lhs.reason, rhs.reason)
        case .type:
            selectedOrder = caseInsensitiveComparison(lhs.type, rhs.type)
        case .object:
            selectedOrder = standardComparison(lhs.objectName, rhs.objectName)
        case .namespace:
            let lhsNamespace = lhs.involvedNamespace ?? ""
            let rhsNamespace = rhs.involvedNamespace ?? ""
            selectedOrder = caseInsensitiveComparison(lhsNamespace, rhsNamespace)
        case .lastSeen:
            return comparePodsOptionalMetric(
                ascending: ascending,
                lhsValue: resourceTimestamp(lhs.lastTimestamp),
                rhsValue: resourceTimestamp(rhs.lastTimestamp),
                tieBreak: identityOrder()
            )
        }

        return orderedBefore(selectedOrder, ascending: ascending, tieBreak: identityOrder())
    }

    private func resourceTimestamp(_ value: String?) -> Date? {
        guard let value, !value.isEmpty else { return nil }
        return (try? Date.ISO8601FormatStyle(includingFractionalSeconds: true).parse(value))
            ?? (try? Date.ISO8601FormatStyle().parse(value))
    }

    private func numericPrefixOrder(_ lhs: String, _ rhs: String) -> ComparisonResult? {
        guard let lhsNumber = leadingInteger(lhs), let rhsNumber = leadingInteger(rhs) else { return nil }
        if lhsNumber == rhsNumber { return .orderedSame }
        return lhsNumber < rhsNumber ? .orderedAscending : .orderedDescending
    }

    private func leadingInteger(_ value: String) -> Int? {
        let digits = value.trimmingCharacters(in: .whitespacesAndNewlines).prefix { $0.isNumber }
        guard !digits.isEmpty else { return nil }
        return Int(digits)
    }

    private func replicaReadinessRatio(_ deployment: DeploymentSummary) -> Double {
        guard deployment.desiredReplicas > 0 else {
            return deployment.readyReplicas > 0 ? 1 : 0
        }
        return Double(deployment.readyReplicas) / Double(deployment.desiredReplicas)
    }

    private func orderedBefore(
        _ comparison: ComparisonResult,
        ascending: Bool = true,
        tieBreak: @autoclosure () -> ComparisonResult = .orderedSame
    ) -> Bool {
        if comparison == .orderedSame {
            // Keep identity tie-breaks canonical so changing direction does not reshuffle equal values.
            return tieBreak() == .orderedAscending
        }
        return ascending ? comparison == .orderedAscending : comparison == .orderedDescending
    }

    private func comparableComparison<T: Comparable>(_ lhs: T, _ rhs: T) -> ComparisonResult {
        if lhs == rhs { return .orderedSame }
        return lhs < rhs ? .orderedAscending : .orderedDescending
    }

    private func deterministicStringComparison(_ lhs: String, _ rhs: String) -> ComparisonResult {
        if lhs == rhs { return .orderedSame }
        return lhs < rhs ? .orderedAscending : .orderedDescending
    }

    private func caseInsensitiveComparison(_ lhs: String, _ rhs: String) -> ComparisonResult {
        let comparison = lhs.localizedStandardCompare(rhs)
        guard comparison == .orderedSame else { return comparison }
        return deterministicStringComparison(lhs, rhs)
    }

    private func standardComparison(_ lhs: String, _ rhs: String) -> ComparisonResult {
        let comparison = lhs.localizedStandardCompare(rhs)
        guard comparison == .orderedSame else { return comparison }
        return deterministicStringComparison(lhs, rhs)
    }

    /// A chain of comparisons where each one is evaluated only if the ones
    /// before it tied. Built as an array they were all computed for every
    /// tie-break, and most are localized string comparisons.
    private struct TieBreak {
        private(set) var result: ComparisonResult = .orderedSame

        mutating func then(_ next: @autoclosure () -> ComparisonResult) {
            if result == .orderedSame {
                result = next()
            }
        }
    }

    private func podIdentityComparison(_ lhs: PodSummary, _ rhs: PodSummary) -> ComparisonResult {
        var order = TieBreak()
        order.then(caseInsensitiveComparison(lhs.name, rhs.name))
        order.then(caseInsensitiveComparison(lhs.namespace, rhs.namespace))
        order.then(deterministicStringComparison(lhs.id, rhs.id))
        return order.result
    }

    private func deploymentIdentityComparison(_ lhs: DeploymentSummary, _ rhs: DeploymentSummary) -> ComparisonResult {
        var order = TieBreak()
        order.then(caseInsensitiveComparison(lhs.name, rhs.name))
        order.then(caseInsensitiveComparison(lhs.namespace, rhs.namespace))
        order.then(deterministicStringComparison(lhs.id, rhs.id))
        return order.result
    }

    private func serviceIdentityComparison(_ lhs: ServiceSummary, _ rhs: ServiceSummary) -> ComparisonResult {
        var order = TieBreak()
        order.then(caseInsensitiveComparison(lhs.name, rhs.name))
        order.then(caseInsensitiveComparison(lhs.namespace, rhs.namespace))
        order.then(deterministicStringComparison(lhs.id, rhs.id))
        return order.result
    }

    private func clusterResourceIdentityComparison(
        _ lhs: ClusterResourceSummary,
        _ rhs: ClusterResourceSummary
    ) -> ComparisonResult {
        var order = TieBreak()
        order.then(caseInsensitiveComparison(lhs.name, rhs.name))
        order.then(caseInsensitiveComparison(lhs.namespace ?? "", rhs.namespace ?? ""))
        order.then(deterministicStringComparison(lhs.id, rhs.id))
        order.then(deterministicStringComparison(lhs.kind.rawValue, rhs.kind.rawValue))
        order.then(standardComparison(lhs.primaryText, rhs.primaryText))
        order.then(standardComparison(lhs.secondaryText, rhs.secondaryText))
        return order.result
    }

    private func helmReleaseIdentityComparison(_ lhs: HelmReleaseSummary, _ rhs: HelmReleaseSummary) -> ComparisonResult {
        var order = TieBreak()
        order.then(caseInsensitiveComparison(lhs.name, rhs.name))
        order.then(caseInsensitiveComparison(lhs.namespace, rhs.namespace))
        order.then(deterministicStringComparison(lhs.id, rhs.id))
        order.then(comparableComparison(lhs.revision, rhs.revision))
        order.then(caseInsensitiveComparison(lhs.status, rhs.status))
        order.then(standardComparison(lhs.chart, rhs.chart))
        order.then(standardComparison(lhs.appVersion, rhs.appVersion))
        order.then(standardComparison(lhs.updated, rhs.updated))
        return order.result
    }

    private func eventIdentityComparison(_ lhs: EventSummary, _ rhs: EventSummary) -> ComparisonResult {
        var order = TieBreak()
        order.then(standardComparison(lhs.objectName, rhs.objectName))
        order.then(caseInsensitiveComparison(lhs.involvedNamespace ?? "", rhs.involvedNamespace ?? ""))
        order.then(caseInsensitiveComparison(lhs.involvedKind ?? "", rhs.involvedKind ?? ""))
        order.then(caseInsensitiveComparison(lhs.reason, rhs.reason))
        order.then(caseInsensitiveComparison(lhs.type, rhs.type))
        order.then(standardComparison(lhs.lastTimestamp ?? "", rhs.lastTimestamp ?? ""))
        order.then(deterministicStringComparison(lhs.message, rhs.message))
        return order.result
    }

    private func operatorResourceIdentityComparison(
        _ lhs: OperatorResourceSummary,
        _ rhs: OperatorResourceSummary
    ) -> ComparisonResult {
        func printerColumnsText(_ resource: OperatorResourceSummary) -> String {
            resource.printerColumns.map { "\($0.title)|\($0.value)" }.joined(separator: "|")
        }
        var order = TieBreak()
        order.then(caseInsensitiveComparison(lhs.family, rhs.family))
        order.then(caseInsensitiveComparison(lhs.kind, rhs.kind))
        order.then(caseInsensitiveComparison(lhs.name, rhs.name))
        order.then(caseInsensitiveComparison(lhs.namespace ?? "", rhs.namespace ?? ""))
        order.then(deterministicStringComparison(lhs.id, rhs.id))
        order.then(standardComparison(lhs.apiPath, rhs.apiPath))
        order.then(caseInsensitiveComparison(lhs.status, rhs.status))
        order.then(deterministicStringComparison(lhs.message, rhs.message))
        order.then(deterministicStringComparison(printerColumnsText(lhs), printerColumnsText(rhs)))
        return order.result
    }

    /// Missing metrics sort last regardless of ascending/descending direction.
    private func comparePodsOptionalMetric<T: Comparable>(
        ascending: Bool,
        lhsValue: T?,
        rhsValue: T?,
        tieBreak: @autoclosure () -> ComparisonResult
    ) -> Bool {
        switch (lhsValue, rhsValue) {
        case let (l?, r?):
            if l != r {
                return orderedBefore(comparableComparison(l, r), ascending: ascending)
            }
            return orderedBefore(tieBreak())
        case (_?, nil):
            return true
        case (nil, _?):
            return false
        case (nil, nil):
            return orderedBefore(tieBreak())
        }
    }

    private func comparePodsMetric(
        ascending: Bool,
        lhsValue: Int,
        rhsValue: Int,
        tieBreak: @autoclosure () -> ComparisonResult
    ) -> Bool {
        if lhsValue != rhsValue {
            return orderedBefore(comparableComparison(lhsValue, rhsValue), ascending: ascending)
        }
        return orderedBefore(tieBreak())
    }

    private func cpuMilliValue(_ raw: String?) -> Int? {
        guard let raw else { return nil }
        let token = raw.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        guard !token.isEmpty, token != "—", token != "-" else { return nil }
        if token.hasSuffix("m"), let milli = Int(token.dropLast()) {
            return milli
        }
        if let cores = Double(token), cores.isFinite, cores.magnitude < 1.0e12 {
            return Int((cores * 1000.0).rounded())
        }
        return nil
    }

    private func memoryByteValue(_ raw: String?) -> Int64? {
        guard let raw else { return nil }
        let token = raw.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        guard !token.isEmpty, token != "—", token != "-" else { return nil }

        let suffixes: [(String, Double)] = [
            ("KI", 1024),
            ("MI", 1024 * 1024),
            ("GI", 1024 * 1024 * 1024),
            ("TI", 1024 * 1024 * 1024 * 1024),
            ("PI", 1024 * 1024 * 1024 * 1024 * 1024),
            ("K", 1_000),
            ("M", 1_000_000),
            ("G", 1_000_000_000),
            ("T", 1_000_000_000_000)
        ]

        for (suffix, multiplier) in suffixes {
            if token.hasSuffix(suffix) {
                let number = String(token.dropLast(suffix.count))
                guard let value = Double(number) else { return nil }
                let bytes = (value * multiplier).rounded()
                guard bytes.isFinite, bytes.magnitude < 9.0e18 else { return nil }
                return Int64(bytes)
            }
        }

        if let rawInt = Int64(token) {
            return rawInt
        }

        return nil
    }

    private func ageSeconds(_ raw: String?) -> Int? {
        guard let raw else { return nil }
        let token = raw.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        guard !token.isEmpty, token != "—", token != "-" else { return nil }

        var total = 0
        var digits = ""
        for character in token {
            if character.isNumber {
                digits.append(character)
                continue
            }

            guard let value = Int(digits) else {
                return nil
            }
            digits.removeAll(keepingCapacity: true)

            let unitSeconds: Int
            switch character {
            case "s": unitSeconds = 1
            case "m": unitSeconds = 60
            case "h": unitSeconds = 3600
            case "d": unitSeconds = 86_400
            case "w": unitSeconds = 604_800
            case "y": unitSeconds = 31_536_000
            default: return nil
            }
            let seconds = value.multipliedReportingOverflow(by: unitSeconds)
            let sum = total.addingReportingOverflow(seconds.partialValue)
            guard !seconds.overflow, !sum.overflow else { return nil }
            total = sum.partialValue
        }

        if !digits.isEmpty, let trailing = Int(digits) {
            let sum = total.addingReportingOverflow(trailing)
            guard !sum.overflow else { return nil }
            total = sum.partialValue
        }

        return total == 0 ? nil : total
    }

    func stablySorted<T>(
        _ values: [T],
        by areInIncreasingOrder: (T, T) -> Bool
    ) -> [T] {
        values.sorted(by: areInIncreasingOrder)
    }

    func filtered<T>(_ values: [T], text: (T) -> String) -> [T] {
        let query = state.resourceSearchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !query.isEmpty else {
            return values
        }

        return values.filter { value in
            matches(text(value), query: query)
        }
    }

    private func favoriteSorted(_ values: [ClusterResourceSummary]) -> [ClusterResourceSummary] {
        values.sorted { lhs, rhs in
            let lhsFavorite = isFavoriteResource(kind: lhs.kind, namespace: lhs.namespace, name: lhs.name)
            let rhsFavorite = isFavoriteResource(kind: rhs.kind, namespace: rhs.namespace, name: rhs.name)
            if lhsFavorite != rhsFavorite {
                return lhsFavorite && !rhsFavorite
            }
            return lhs.name.localizedCaseInsensitiveCompare(rhs.name) == .orderedAscending
        }
    }

    private func favoriteSorted<T>(
        _ values: [T],
        kind: KubeResourceKind,
        name: (T) -> String
    ) -> [T] {
        values.sorted { lhs, rhs in
            let lhsFavorite = isFavoriteResource(kind: kind, namespace: state.selectedNamespace, name: name(lhs))
            let rhsFavorite = isFavoriteResource(kind: kind, namespace: state.selectedNamespace, name: name(rhs))
            if lhsFavorite != rhsFavorite {
                return lhsFavorite && !rhsFavorite
            }
            return name(lhs).localizedCaseInsensitiveCompare(name(rhs)) == .orderedAscending
        }
    }

    func operatorResourceSorted(_ values: [OperatorResourceSummary]) -> [OperatorResourceSummary] {
        stablySorted(values, by: operatorResourceComparator)
    }

    public static func isGitOpsOperatorResource(_ resource: OperatorResourceSummary) -> Bool {
        isFluxOperatorResource(resource) || isArgoCDOperatorResource(resource)
    }

    public static func isFluxOperatorResource(_ resource: OperatorResourceSummary) -> Bool {
        let family = resource.family.lowercased()
        let kind = resource.kind.lowercased()
        return family.contains("flux")
            || kind.contains("kustomization")
            || kind.contains("helmrelease")
            || kind.contains("gitrepositor")
    }

    public static func isArgoCDOperatorResource(_ resource: OperatorResourceSummary) -> Bool {
        let family = resource.family.lowercased()
        let kind = resource.kind.lowercased()
        return family.contains("argo")
            || kind.contains("application")
            || kind.contains("appproject")
    }

    public static func isUnhealthyGitOpsOperatorResource(_ resource: OperatorResourceSummary) -> Bool {
        guard isGitOpsOperatorResource(resource) else { return false }
        let text = ([resource.status, resource.message] + resource.printerColumns.flatMap { [$0.title, $0.value] })
            .joined(separator: " ")
            .trimmingCharacters(in: .whitespacesAndNewlines)
            .lowercased()
        guard !text.isEmpty else { return false }
        return text.contains("ready false")
            || text.contains("ready:false")
            || text.contains("not ready")
            || text.contains("failed")
            || text.contains("error")
            || text.contains("synced false")
            || text.contains("sync false")
            || text.contains("outofsync")
            || text.contains("out of sync")
            || text.contains("degraded")
            || (text.contains("reconcil") && text.contains("failed"))
            || text.contains("stalled")
            || text.contains("suspended")
    }

    private func resourceFavoriteOrder(
        kind: KubeResourceKind,
        lhsNamespace: String?,
        lhsName: String,
        rhsNamespace: String?,
        rhsName: String
    ) -> Bool? {
        let lhsFavorite = isFavoriteResource(kind: kind, namespace: lhsNamespace, name: lhsName)
        let rhsFavorite = isFavoriteResource(kind: kind, namespace: rhsNamespace, name: rhsName)
        guard lhsFavorite != rhsFavorite else { return nil }
        return lhsFavorite && !rhsFavorite
    }

    func operatorResourceComparator(_ lhs: OperatorResourceSummary, _ rhs: OperatorResourceSummary) -> Bool {
        let lhsFavorite = isFavoriteOperatorResource(lhs)
        let rhsFavorite = isFavoriteOperatorResource(rhs)
        if lhsFavorite != rhsFavorite {
            return lhsFavorite && !rhsFavorite
        }

        let ascending = operatorResourceSortAscending
        let identityOrder = { self.operatorResourceIdentityComparison(lhs, rhs) }

        let selectedOrder: ComparisonResult
        switch operatorResourceSortColumn {
        case .family:
            selectedOrder = caseInsensitiveComparison(lhs.family, rhs.family)
        case .kind:
            selectedOrder = caseInsensitiveComparison(lhs.kind, rhs.kind)
        case .name:
            selectedOrder = caseInsensitiveComparison(lhs.name, rhs.name)
        case .namespace:
            let lhsNamespace = lhs.namespace ?? ""
            let rhsNamespace = rhs.namespace ?? ""
            selectedOrder = caseInsensitiveComparison(lhsNamespace, rhsNamespace)
        case .status:
            selectedOrder = caseInsensitiveComparison(lhs.status, rhs.status)
        case .apiPath:
            selectedOrder = standardComparison(lhs.apiPath, rhs.apiPath)
        }

        return orderedBefore(selectedOrder, ascending: ascending, tieBreak: identityOrder())
    }

    func favoriteResourceID(kind: KubeResourceKind, namespace: String?, name: String) -> String? {
        guard let contextName = state.selectedContext?.name.trimmingCharacters(in: .whitespacesAndNewlines),
              !contextName.isEmpty
        else { return nil }
        let normalizedName = name.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalizedName.isEmpty else { return nil }
        let normalizedNamespace = (namespace ?? (kind.isNamespaced ? state.selectedNamespace : "_cluster"))
            .trimmingCharacters(in: .whitespacesAndNewlines)
        return [
            contextName,
            kind.rawValue,
            normalizedNamespace.isEmpty ? "_cluster" : normalizedNamespace,
            normalizedName
        ].joined(separator: "|")
    }

    /// Favorite check for many pods at once: the context and kind part of the
    /// favorite ID is resolved once instead of per pod.
    func podFavoriteMatcher() -> (PodSummary) -> Bool {
        guard !state.favoriteResourceIDs.isEmpty,
              let contextName = state.selectedContext?.name.trimmingCharacters(in: .whitespacesAndNewlines),
              !contextName.isEmpty
        else { return { _ in false } }
        let prefix = [contextName, KubeResourceKind.pod.rawValue].joined(separator: "|") + "|"
        let suffixes = Set(state.favoriteResourceIDs.compactMap { id in
            id.hasPrefix(prefix) ? String(id.dropFirst(prefix.count)) : nil
        })
        guard !suffixes.isEmpty else { return { _ in false } }
        func normalized(_ value: String) -> String {
            value.contains(where: \.isWhitespace) ? value.trimmingCharacters(in: .whitespacesAndNewlines) : value
        }
        return { pod in
            let name = normalized(pod.name)
            guard !name.isEmpty else { return false }
            let namespace = normalized(pod.namespace)
            return suffixes.contains((namespace.isEmpty ? "_cluster" : namespace) + "|" + name)
        }
    }

    func favoriteNamespaceID(_ namespace: String) -> String? {
        guard let contextName = state.selectedContext?.name.trimmingCharacters(in: .whitespacesAndNewlines),
              !contextName.isEmpty
        else { return nil }
        let normalizedNamespace = namespace.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !normalizedNamespace.isEmpty else { return nil }
        return [contextName, "namespace", normalizedNamespace].joined(separator: "|")
    }

    func productionContextID(for context: KubeContext) -> String? {
        let normalized = context.name.trimmingCharacters(in: .whitespacesAndNewlines)
        return normalized.isEmpty ? nil : normalized
    }

    func favoriteOperatorResourceID(_ resource: OperatorResourceSummary) -> String {
        let contextName = state.selectedContext?.name.trimmingCharacters(in: .whitespacesAndNewlines) ?? "_context"
        let namespace = resource.namespace?.trimmingCharacters(in: .whitespacesAndNewlines) ?? "_cluster"
        return [
            contextName.isEmpty ? "_context" : contextName,
            "crd",
            resource.apiPath,
            resource.kind,
            namespace.isEmpty ? "_cluster" : namespace,
            resource.name
        ].joined(separator: "|")
    }
}
