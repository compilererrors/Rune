import Foundation

/// What a container asked for, may use and uses. CPU is in millicores and
/// memory in bytes; what the pod does not say, or metrics do not tell, is nil.
public struct ContainerResourceUse: Hashable, Codable, Sendable {
    public struct Amounts: Hashable, Codable, Sendable {
        public var request: Int64?
        public var limit: Int64?
        public var used: Int64?

        public init(request: Int64? = nil, limit: Int64? = nil, used: Int64? = nil) {
            self.request = request
            self.limit = limit
            self.used = used
        }
    }

    public let name: String
    public var cpu: Amounts
    public var memory: Amounts

    public init(name: String, cpu: Amounts = Amounts(), memory: Amounts = Amounts()) {
        self.name = name
        self.cpu = cpu
        self.memory = memory
    }

    /// `containers` with the use that `other` knows of containers with the
    /// same name.
    public static func merging(_ containers: [ContainerResourceUse]?, useFrom other: [ContainerResourceUse]?) -> [ContainerResourceUse]? {
        guard let containers, let other else { return containers ?? other }
        return containers.map { container in
            guard let known = other.first(where: { $0.name == container.name }) else { return container }
            var merged = container
            merged.cpu.used = known.cpu.used ?? container.cpu.used
            merged.memory.used = known.memory.used ?? container.memory.used
            return merged
        }
    }
}

/// How much of what it may use a container uses.
public struct PodResourceShare: Hashable, Sendable {
    public let container: String
    public let used: Int64
    public let allowed: Int64
    /// False when the container has no limit and is held against its request.
    public let isOfLimit: Bool

    public init(container: String, used: Int64, allowed: Int64, isOfLimit: Bool) {
        self.container = container
        self.used = used
        self.allowed = allowed
        self.isOfLimit = isOfLimit
    }

    public var percent: Int {
        guard used > 0, allowed > 0 else { return 0 }
        // Floor exactly at colour thresholds, even for large byte counts.
        let (scaled, overflow) = used.multipliedReportingOverflow(by: 100)
        if !overflow { return Int(min(scaled / allowed, 9_999)) }
        let product = UInt64(used).multipliedFullWidth(by: 100)
        guard product.high < UInt64(allowed) else { return 9_999 }
        return Int(min(UInt64(allowed).dividingFullWidth(product).quotient, 9_999))
    }
}

extension PodSummary {
    /// CPU and memory of the container closest to its limit. A pod's sum can
    /// look fine while one of its containers is about to be stopped. Without
    /// any limit, the container furthest into its request.
    public var cpuShare: PodResourceShare? { share(of: \.cpu) }
    public var memoryShare: PodResourceShare? { share(of: \.memory) }

    private func share(of amounts: KeyPath<ContainerResourceUse, ContainerResourceUse.Amounts>) -> PodResourceShare? {
        var closest: PodResourceShare?
        for container in containerResources ?? [] {
            let amount = container[keyPath: amounts]
            guard let used = amount.used, let allowed = amount.limit ?? amount.request, allowed > 0 else { continue }
            let share = PodResourceShare(container: container.name, used: used, allowed: allowed, isOfLimit: amount.limit != nil)
            guard let current = closest else {
                closest = share
                continue
            }
            let isCloser = share.isOfLimit == current.isOfLimit
                ? Double(share.used) / Double(share.allowed) > Double(current.used) / Double(current.allowed)
                : share.isOfLimit
            if isCloser { closest = share }
        }
        return closest
    }
}

/// Which pods the table colours, and from when.
public struct PodColorRule: Hashable, Sendable {
    public enum Basis: String, CaseIterable, Sendable {
        case off, memory, cpu, health
    }

    public enum Scope: String, CaseIterable, Sendable {
        case value, row
    }

    public enum Level: UInt8, Comparable, Sendable {
        case normal, warning, critical

        public static func < (lhs: Level, rhs: Level) -> Bool {
            lhs.rawValue < rhs.rawValue
        }
    }

    public static let defaultWarningPercent = 70
    public static let defaultCriticalPercent = 90

    public let basis: Basis
    public let scope: Scope
    public let warningPercent: Int
    public let criticalPercent: Int

    /// Colours are off until someone turns them on. Turned on, an older
    /// saved "off" means memory, the first choice.
    public init(
        isEnabled: Bool, storedBasis: String, scope: Scope = .value,
        warningPercent: Int = defaultWarningPercent, criticalPercent: Int = defaultCriticalPercent
    ) {
        let basis = Basis(rawValue: storedBasis).flatMap { $0 == .off ? nil : $0 } ?? .memory
        self.init(basis: isEnabled ? basis : .off, scope: scope, warningPercent: warningPercent, criticalPercent: criticalPercent)
    }

    public init(
        basis: Basis = .memory, scope: Scope = .value,
        warningPercent: Int = defaultWarningPercent, criticalPercent: Int = defaultCriticalPercent
    ) {
        self.basis = basis
        self.scope = scope
        self.warningPercent = min(100, max(1, warningPercent))
        self.criticalPercent = min(100, max(1, criticalPercent))
    }

    /// Only a limit is a ceiling. Using more than was requested is ordinary.
    public func level(of share: PodResourceShare?) -> Level {
        guard let share, share.isOfLimit else { return .normal }
        let percent = share.percent
        if percent >= criticalPercent { return .critical }
        return percent >= warningPercent ? .warning : .normal
    }

    public func memoryLevel(of pod: PodSummary) -> Level {
        basis == .memory || basis == .health ? level(of: pod.memoryShare) : .normal
    }

    public func cpuLevel(of pod: PodSummary) -> Level {
        basis == .cpu || basis == .health ? level(of: pod.cpuShare) : .normal
    }
}

/// Amounts as the pod table writes them.
public enum ResourceAmountText {
    public static func cpu(_ millicores: Int64) -> String {
        "\(millicores)m"
    }

    public static func memory(_ bytes: Int64) -> String {
        let mebibytes = Double(bytes) / 1_048_576
        return mebibytes > 0 && mebibytes < 1 ? "\(Int((Double(bytes) / 1_024).rounded()))Ki" : "\(Int(mebibytes.rounded()))Mi"
    }
}
