import Foundation
import RuneCore
import Yams

public struct SupportBundleRequest: Codable, Sendable {
    public let generatedAt: String
    public let contextName: String?
    public let namespace: String
    public let sectionTitle: String
    public let readOnlyMode: Bool
    public let resourceCounts: [String: Int]
    public let selectedResourceKind: String?
    public let selectedResourceName: String?
    public let resourceYAML: String
    public let resourceDescribe: String
    public let podLogs: String
    public let unifiedLogs: String
    public let unifiedLogPods: [String]
    public let deploymentRolloutHistory: String
    public let recentEvents: [EventSummary]
    public let portForwardSessions: [PortForwardSession]
    public let lastExecResult: PodExecResult?
    public let authDoctorChecks: [RuneHealthCheck]
    public let writeAuditLog: [WriteAuditEntry]
    public let requestMetrics: [SupportBundleRequestMetric]
    public let requestMetricsSummary: SupportBundleRequestMetricsSummary?
    public let requestMetricGroups: [SupportBundleRequestMetricGroup]
    public let resourceListFreshness: [SupportBundleResourceListFreshness]
    public let cloudImportDiagnostic: SupportBundleCloudImportDiagnostic?

    private enum CodingKeys: String, CodingKey {
        case generatedAt
        case contextName
        case namespace
        case sectionTitle
        case readOnlyMode
        case resourceCounts
        case selectedResourceKind
        case selectedResourceName
        case resourceYAML
        case resourceDescribe
        case podLogs
        case unifiedLogs
        case unifiedLogPods
        case deploymentRolloutHistory
        case recentEvents
        case portForwardSessions
        case lastExecResult
        case authDoctorChecks
        case writeAuditLog
        case requestMetrics
        case requestMetricsSummary
        case requestMetricGroups
        case resourceListFreshness
        case cloudImportDiagnostic
    }

    public init(
        generatedAt: String,
        contextName: String?,
        namespace: String,
        sectionTitle: String,
        readOnlyMode: Bool,
        resourceCounts: [String: Int],
        selectedResourceKind: String?,
        selectedResourceName: String?,
        resourceYAML: String,
        resourceDescribe: String,
        podLogs: String,
        unifiedLogs: String,
        unifiedLogPods: [String],
        deploymentRolloutHistory: String,
        recentEvents: [EventSummary],
        portForwardSessions: [PortForwardSession],
        lastExecResult: PodExecResult?,
        authDoctorChecks: [RuneHealthCheck],
        writeAuditLog: [WriteAuditEntry],
        requestMetrics: [SupportBundleRequestMetric] = [],
        requestMetricsSummary: SupportBundleRequestMetricsSummary? = nil,
        requestMetricGroups: [SupportBundleRequestMetricGroup] = [],
        resourceListFreshness: [SupportBundleResourceListFreshness] = [],
        cloudImportDiagnostic: SupportBundleCloudImportDiagnostic? = nil
    ) {
        self.generatedAt = generatedAt
        self.contextName = contextName
        self.namespace = namespace
        self.sectionTitle = sectionTitle
        self.readOnlyMode = readOnlyMode
        self.resourceCounts = resourceCounts
        self.selectedResourceKind = selectedResourceKind
        self.selectedResourceName = selectedResourceName
        self.resourceYAML = resourceYAML
        self.resourceDescribe = resourceDescribe
        self.podLogs = podLogs
        self.unifiedLogs = unifiedLogs
        self.unifiedLogPods = unifiedLogPods
        self.deploymentRolloutHistory = deploymentRolloutHistory
        self.recentEvents = recentEvents
        self.portForwardSessions = portForwardSessions
        self.lastExecResult = lastExecResult
        self.authDoctorChecks = authDoctorChecks
        self.writeAuditLog = writeAuditLog
        self.requestMetrics = requestMetrics
        self.requestMetricsSummary = requestMetricsSummary
        self.requestMetricGroups = requestMetricGroups
        self.resourceListFreshness = resourceListFreshness
        self.cloudImportDiagnostic = cloudImportDiagnostic
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        generatedAt = try container.decode(String.self, forKey: .generatedAt)
        contextName = try container.decodeIfPresent(String.self, forKey: .contextName)
        namespace = try container.decode(String.self, forKey: .namespace)
        sectionTitle = try container.decode(String.self, forKey: .sectionTitle)
        readOnlyMode = try container.decode(Bool.self, forKey: .readOnlyMode)
        resourceCounts = try container.decode([String: Int].self, forKey: .resourceCounts)
        selectedResourceKind = try container.decodeIfPresent(String.self, forKey: .selectedResourceKind)
        selectedResourceName = try container.decodeIfPresent(String.self, forKey: .selectedResourceName)
        resourceYAML = try container.decode(String.self, forKey: .resourceYAML)
        resourceDescribe = try container.decode(String.self, forKey: .resourceDescribe)
        podLogs = try container.decode(String.self, forKey: .podLogs)
        unifiedLogs = try container.decode(String.self, forKey: .unifiedLogs)
        unifiedLogPods = try container.decode([String].self, forKey: .unifiedLogPods)
        deploymentRolloutHistory = try container.decode(String.self, forKey: .deploymentRolloutHistory)
        recentEvents = try container.decode([EventSummary].self, forKey: .recentEvents)
        portForwardSessions = try container.decode([PortForwardSession].self, forKey: .portForwardSessions)
        lastExecResult = try container.decodeIfPresent(PodExecResult.self, forKey: .lastExecResult)
        authDoctorChecks = try container.decode([RuneHealthCheck].self, forKey: .authDoctorChecks)
        writeAuditLog = try container.decode([WriteAuditEntry].self, forKey: .writeAuditLog)
        requestMetrics = try container.decodeIfPresent([SupportBundleRequestMetric].self, forKey: .requestMetrics) ?? []
        requestMetricsSummary = try container.decodeIfPresent(SupportBundleRequestMetricsSummary.self, forKey: .requestMetricsSummary)
        requestMetricGroups = try container.decodeIfPresent([SupportBundleRequestMetricGroup].self, forKey: .requestMetricGroups) ?? []
        resourceListFreshness = try container.decodeIfPresent([SupportBundleResourceListFreshness].self, forKey: .resourceListFreshness) ?? []
        cloudImportDiagnostic = try container.decodeIfPresent(
            SupportBundleCloudImportDiagnostic.self,
            forKey: .cloudImportDiagnostic
        )
    }
}

public struct SupportBundleCloudImportDiagnostic: Codable, Sendable, Equatable {
    public let title: String
    public let classification: String
    public let message: String
    public let operationShape: String
    public let nextAction: String

    public init(
        title: String,
        classification: String,
        message: String,
        operationShape: String,
        nextAction: String
    ) {
        self.title = title
        self.classification = classification
        self.message = message
        self.operationShape = operationShape
        self.nextAction = nextAction
    }
}

public struct SupportBundleResourceListFreshness: Codable, Sendable, Equatable {
    public let family: String
    public let status: String
    public let updatedAt: Date?
    public let message: String

    public init(family: String, status: String, updatedAt: Date?, message: String) {
        self.family = family
        self.status = status
        self.updatedAt = updatedAt
        self.message = message
    }
}

public struct SupportBundleRequestMetricsSummary: Codable, Sendable, Equatable {
    public let requestCount: Int
    public let successCount: Int
    public let failureCount: Int
    public let cancelledCount: Int
    public let responseBytes: Int
    public let totalDurationSeconds: Double
    public let retainedMetricCount: Int
    public let omittedMetricCount: Int

    public init(
        requestCount: Int,
        successCount: Int,
        failureCount: Int,
        cancelledCount: Int,
        responseBytes: Int,
        totalDurationSeconds: Double,
        retainedMetricCount: Int,
        omittedMetricCount: Int? = nil
    ) {
        self.requestCount = requestCount
        self.successCount = successCount
        self.failureCount = failureCount
        self.cancelledCount = cancelledCount
        self.responseBytes = responseBytes
        self.totalDurationSeconds = totalDurationSeconds
        self.retainedMetricCount = retainedMetricCount
        self.omittedMetricCount = omittedMetricCount ?? max(0, requestCount - retainedMetricCount)
    }

    private enum CodingKeys: String, CodingKey {
        case requestCount
        case successCount
        case failureCount
        case cancelledCount
        case responseBytes
        case totalDurationSeconds
        case retainedMetricCount
        case omittedMetricCount
    }

    public init(from decoder: Decoder) throws {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        requestCount = try container.decode(Int.self, forKey: .requestCount)
        successCount = try container.decode(Int.self, forKey: .successCount)
        failureCount = try container.decode(Int.self, forKey: .failureCount)
        cancelledCount = try container.decode(Int.self, forKey: .cancelledCount)
        responseBytes = try container.decode(Int.self, forKey: .responseBytes)
        totalDurationSeconds = try container.decode(Double.self, forKey: .totalDurationSeconds)
        retainedMetricCount = try container.decode(Int.self, forKey: .retainedMetricCount)
        omittedMetricCount = try container.decodeIfPresent(Int.self, forKey: .omittedMetricCount)
            ?? max(0, requestCount - retainedMetricCount)
    }

    public func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(requestCount, forKey: .requestCount)
        try container.encode(successCount, forKey: .successCount)
        try container.encode(failureCount, forKey: .failureCount)
        try container.encode(cancelledCount, forKey: .cancelledCount)
        try container.encode(responseBytes, forKey: .responseBytes)
        try container.encode(totalDurationSeconds, forKey: .totalDurationSeconds)
        try container.encode(retainedMetricCount, forKey: .retainedMetricCount)
        try container.encode(omittedMetricCount, forKey: .omittedMetricCount)
    }
}

public struct SupportBundleRequestMetric: Codable, Sendable, Equatable {
    public let sourcePath: String
    public let method: String
    public let apiPath: String
    public let statusCode: Int?
    public let responseBytes: Int
    public let durationSeconds: Double
    public let attempt: Int
    public let outcome: String
    public let cancellationReason: String?

    public init(
        sourcePath: String,
        method: String,
        apiPath: String,
        statusCode: Int?,
        responseBytes: Int,
        durationSeconds: Double,
        attempt: Int,
        outcome: String,
        cancellationReason: String?
    ) {
        self.sourcePath = sourcePath
        self.method = method
        self.apiPath = apiPath
        self.statusCode = statusCode
        self.responseBytes = responseBytes
        self.durationSeconds = durationSeconds
        self.attempt = attempt
        self.outcome = outcome
        self.cancellationReason = cancellationReason
    }
}

public struct SupportBundleRequestMetricGroup: Codable, Sendable, Equatable {
    public let sourcePath: String
    public let method: String
    public let apiPath: String
    public let requestCount: Int
    public let successCount: Int
    public let failureCount: Int
    public let cancelledCount: Int
    public let responseBytes: Int
    public let totalDurationSeconds: Double
    public let maxDurationSeconds: Double
    public let latestStatusCode: Int?
    public let latestOutcome: String

    public init(
        sourcePath: String,
        method: String,
        apiPath: String,
        requestCount: Int,
        successCount: Int,
        failureCount: Int,
        cancelledCount: Int,
        responseBytes: Int,
        totalDurationSeconds: Double,
        maxDurationSeconds: Double,
        latestStatusCode: Int?,
        latestOutcome: String
    ) {
        self.sourcePath = sourcePath
        self.method = method
        self.apiPath = apiPath
        self.requestCount = requestCount
        self.successCount = successCount
        self.failureCount = failureCount
        self.cancelledCount = cancelledCount
        self.responseBytes = responseBytes
        self.totalDurationSeconds = totalDurationSeconds
        self.maxDurationSeconds = maxDurationSeconds
        self.latestStatusCode = latestStatusCode
        self.latestOutcome = latestOutcome
    }
}

public protocol SupportBundleBuilding: Sendable {
    func buildBundle(from request: SupportBundleRequest) throws -> Data
}

public struct JSONSupportBundleBuilder: SupportBundleBuilding {
    public init() {}

    public func buildBundle(from request: SupportBundleRequest) throws -> Data {
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.prettyPrinted, .sortedKeys, .withoutEscapingSlashes]
        return try encoder.encode(request)
    }
}

public extension SupportBundleRequest {
    /// Builds a snapshot from current app state. **Add new persisted fields here** when `SupportBundleRequest` or `RuneAppState` grows, so call sites stay a single line.
    @MainActor
    static func snapshot(
        state: RuneAppState,
        generatedAt: String,
        resourceCounts: [String: Int],
        selectedResourceKind: String?,
        selectedResourceName: String?,
        requestMetrics: [SupportBundleRequestMetric] = [],
        requestMetricsSummary: SupportBundleRequestMetricsSummary? = nil,
        requestMetricGroups: [SupportBundleRequestMetricGroup] = [],
        cloudImportDiagnostic: SupportBundleCloudImportDiagnostic? = nil,
        englishText: @escaping (String) -> String = { $0 }
    ) -> SupportBundleRequest {
        // The audit log and port-forwards outlive a context switch, so the
        // names of the other contexts are redacted with the selected one.
        let sanitizer = SupportBundleSanitizer(
            redactedIdentifiers: [state.selectedContext?.name].compactMap { $0 },
            otherContextNames: state.contexts.map(\.name)
                + state.writeAuditLog.map(\.contextName)
                + state.portForwardSessions.map(\.contextName),
            englishText: englishText
        )
        let selectedSecret = selectedResourceKind?.lowercased() == "secret"

        return SupportBundleRequest(
            generatedAt: generatedAt,
            contextName: state.selectedContext.map { sanitizer.sanitizedContextName($0.name) },
            namespace: sanitizer.sanitizedText(state.selectedNamespace),
            sectionTitle: state.selectedSection.title,
            readOnlyMode: state.isReadOnlyMode,
            resourceCounts: resourceCounts,
            selectedResourceKind: selectedResourceKind.map(sanitizer.sanitizedText),
            selectedResourceName: selectedResourceName.map(sanitizer.sanitizedText),
            resourceYAML: sanitizer.sanitizedText(sanitizer.redactingSecretYAML(state.resourceYAML, selectedSecret: selectedSecret)),
            resourceDescribe: sanitizer.sanitizedText(sanitizer.redactingSecretDescribe(state.resourceDescribe, selectedSecret: selectedSecret)),
            podLogs: sanitizer.sanitizedText(state.podLogs),
            unifiedLogs: sanitizer.sanitizedText(state.unifiedServiceLogs),
            unifiedLogPods: state.unifiedServiceLogPods.map(sanitizer.sanitizedText),
            deploymentRolloutHistory: sanitizer.sanitizedText(state.deploymentRolloutHistory),
            recentEvents: Array(state.events.prefix(25)).map(sanitizer.sanitizedEvent),
            portForwardSessions: state.portForwardSessions.map(sanitizer.sanitizedPortForwardSession),
            lastExecResult: state.lastExecResult.map(sanitizer.sanitizedPodExecResult),
            authDoctorChecks: state.authDoctorChecks.map(sanitizer.sanitizedAuthDoctorCheck),
            writeAuditLog: state.writeAuditLog.map(sanitizer.sanitizedWriteAuditEntry),
            requestMetrics: requestMetrics.map(sanitizer.sanitizedRequestMetric),
            requestMetricsSummary: requestMetricsSummary,
            requestMetricGroups: requestMetricGroups.map(sanitizer.sanitizedRequestMetricGroup),
            resourceListFreshness: state.resourceListFreshness
                .sorted { $0.key.rawValue < $1.key.rawValue }
                .map { sanitizer.sanitizedResourceListFreshness($0, selectedNamespace: state.selectedNamespace) },
            cloudImportDiagnostic: cloudImportDiagnostic.map(sanitizer.sanitizedCloudImportDiagnostic)
        )
    }

    internal struct SupportBundleSanitizer {
        static let selectedContextPlaceholder = "<context-name>"
        static let otherContextPlaceholder = "<other-context>"

        let redactedIdentifiers: [String]
        /// Every name to replace with its placeholder, longest first, so a
        /// name that contains another is replaced whole.
        private let contextNameReplacements: [(name: String, placeholder: String)]
        /// Turns text Rune wrote in the interface language back into English:
        /// support reads the bundle, whatever language the app shows.
        private let englishText: (String) -> String

        init(
            redactedIdentifiers: [String],
            otherContextNames: [String] = [],
            englishText: @escaping (String) -> String = { $0 }
        ) {
            self.redactedIdentifiers = redactedIdentifiers
            self.englishText = englishText
            let selected = Set(redactedIdentifiers.filter { !$0.isEmpty })
            let others = Set(otherContextNames.filter { !$0.isEmpty }).subtracting(selected)
            contextNameReplacements = (
                selected.map { (name: $0, placeholder: Self.selectedContextPlaceholder) }
                    + others.map { (name: $0, placeholder: Self.otherContextPlaceholder) }
            ).sorted { ($0.name.count, $0.name) > ($1.name.count, $1.name) }
        }

        /// A key and its value in the forms they are written in: YAML
        /// (`token: x`), JSON (`"token" : "x"`), environment and flags
        /// (`DB_PASSWORD=x`, `--token=x`). The key may be the end of a longer
        /// name (`DB_PASSWORD`) but never its start (`secretKeyRef:` stays).
        private static let sensitiveAssignmentRegex = try! NSRegularExpression(
            pattern: #"(?i)(?<![A-Za-z0-9])(["']?)((?:client-certificate-data|client-key-data|certificate-authority-data|refresh[-_]?token|access[-_]?token|id[-_]?token|client[-_]?secret|secret[-_]?(?:access[-_]?)?key|api[-_]?key|password|passwd|token|secret))\1([ \t]*[:=][ \t]*)(?:(")[^"\n]*"|(')[^'\n]*'|[^\s,;"']+)"#
        )
        /// `Authorization: Bearer …` and `Basic …` as they appear in logs.
        private static let authorizationSchemeRegex = try! NSRegularExpression(
            pattern: #"(?i)\b(bearer|basic)[ \t]+[A-Za-z0-9._~+/-]{16,}=*"#
        )
        private static let sensitiveArgumentRegex = try! NSRegularExpression(
            pattern: #"(?i)\b(client-certificate-data|client-key-data|refresh-token|access-token|id-token|password|token)\s+[^ \n\r\t,;]+"#
        )
        private static let pathTrimCharacters = CharacterSet(charactersIn: ".,;:()[]{}\"'")

        private let sensitiveKeys: Set<String> = [
            "authorization",
            "token",
            "id-token",
            "refresh-token",
            "access-token",
            "password",
            "username",
            "client-certificate-data",
            "client-key-data",
            "certificate-authority-data",
            "client-certificate",
            "client-key",
            "certificate-authority"
        ]

        /// A context name identifies a cluster (an EKS name is the ARN with
        /// the account ID), so none goes into the bundle.
        func sanitizedContextName(_ name: String) -> String {
            if redactedIdentifiers.contains(name) { return Self.selectedContextPlaceholder }
            return name.isEmpty ? name : Self.otherContextPlaceholder
        }

        func redactingContextNames(in text: String) -> String {
            var sanitized = text
            for replacement in contextNameReplacements {
                sanitized = Self.replacingName(replacement.name, in: sanitized, with: replacement.placeholder)
            }
            return sanitized
        }

        /// Replaces `name` where it is not part of a longer word, so a
        /// context called `default` or `dev` leaves `defaultMode` and
        /// `devices` alone. It is still replaced inside a host name or path
        /// (`api.name.example`), where dots, dashes and slashes surround it.
        static func replacingName(_ name: String, in text: String, with placeholder: String) -> String {
            guard !name.isEmpty, text.contains(name) else { return text }
            var result = ""
            result.reserveCapacity(text.count)
            var cursor = text.startIndex
            while let range = text.range(of: name, range: cursor..<text.endIndex) {
                let before = range.lowerBound > text.startIndex ? text[text.index(before: range.lowerBound)] : nil
                let after = range.upperBound < text.endIndex ? text[range.upperBound] : nil
                let insideWord = (before.map { $0.isLetter || $0.isNumber } ?? false)
                    || (after.map { $0.isLetter || $0.isNumber } ?? false)
                result += text[cursor..<range.lowerBound]
                result += insideWord ? String(text[range]) : placeholder
                cursor = range.upperBound
            }
            result += text[cursor...]
            return result
        }

        func sanitizedText(_ text: String) -> String {
            guard !text.isEmpty else { return text }

            var sanitized = redactingContextNames(in: text)

            sanitized = Self.sensitiveAssignmentRegex.stringByReplacingMatches(
                in: sanitized,
                range: NSRange(sanitized.startIndex..., in: sanitized),
                // The value keeps its quotes, so redacted JSON stays JSON.
                withTemplate: "$1$2$1$3$4$5<redacted>$4$5"
            )
            sanitized = Self.authorizationSchemeRegex.stringByReplacingMatches(
                in: sanitized,
                range: NSRange(sanitized.startIndex..., in: sanitized),
                withTemplate: "$1 <redacted>"
            )
            sanitized = Self.sensitiveArgumentRegex.stringByReplacingMatches(
                in: sanitized,
                range: NSRange(sanitized.startIndex..., in: sanitized),
                withTemplate: "$1 <redacted>"
            )

            return sanitized
                .split(separator: "\n", omittingEmptySubsequences: false)
                .map { sanitizedLine(String($0)) }
                .joined(separator: "\n")
        }

        private static let omittedManifest = "[manifest omitted from support bundle]"
        private static let lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

        func redactingSecretYAML(_ text: String, selectedSecret: Bool) -> String {
            guard !text.isEmpty else { return text }
            do {
                let parser = try Parser(yaml: text)
                var documents: [(node: Node, containsSecret: Bool, hasReferences: Bool)] = []
                while let node = try parser.nextRoot() {
                    let containsSecret = Self.containsSecret(node)
                    documents.append((node, containsSecret, Self.hasYAMLReferences(node)))
                }
                guard selectedSecret || documents.contains(where: \.containsSecret) else { return text }
                return try documents.map { node, containsSecret, hasReferences in
                    let kindChanged = selectedSecret && node["kind"]?.string != "Secret"
                    // Aliases and merge keys can repeat Secret material outside the data mapping.
                    if kindChanged || hasReferences {
                        return Self.omittedManifest
                    }
                    let safe = containsSecret ? Self.redactedSecretTree(node) : node
                    return try Yams.serialize(node: safe).trimmingCharacters(in: .newlines)
                }.joined(separator: "\n---\n")
            } catch {
                // A draft may be invalid midway through editing, including its kind line.
                return Self.omittedManifest
            }
        }

        func redactingSecretDescribe(_ text: String, selectedSecret: Bool) -> String {
            guard !text.isEmpty else { return text }
            let manifestHeader = "\nManifest JSON:\n"
            let eventsHeader = "\n\nEvents:\n"
            let expectsSecret = selectedSecret || text.contains("\nKind: Secret\n")
            guard let start = text.range(of: manifestHeader),
                  let end = text.range(of: eventsHeader, range: start.upperBound..<text.endIndex) else {
                return expectsSecret ? Self.omittedManifest : text
            }

            let raw = String(text[start.upperBound..<end.lowerBound])
            let manifest: String
            guard let parser = try? Parser(yaml: raw), let node = try? parser.singleRoot() else {
                return Self.omittedManifest
            }
            let containsSecret = Self.containsSecret(node)
            guard expectsSecret || containsSecret else { return text }
            let hasReferences = withExtendedLifetime(parser) { Self.hasYAMLReferences(node) }
            if (expectsSecret && node["kind"]?.string != "Secret") || hasReferences {
                manifest = Self.omittedManifest
            } else {
                let safe = Self.redactedSecretTree(node)
                let data = try? JSONSerialization.data(
                    withJSONObject: safe.any,
                    options: [.prettyPrinted, .sortedKeys, .withoutEscapingSlashes]
                )
                manifest = data.map { String(decoding: $0, as: UTF8.self) } ?? Self.omittedManifest
            }
            return String(text[..<start.upperBound]) + manifest + String(text[end.lowerBound...])
        }

        private static func containsSecret(_ node: Node) -> Bool {
            if let mapping = node.mapping {
                let kind = mapping["kind"]?.string
                return kind == "Secret" || kind == "SecretList" || mapping.values.contains(where: containsSecret)
            }
            return node.sequence?.contains(where: containsSecret) ?? false
        }

        private static func hasYAMLReferences(_ node: Node) -> Bool {
            if node.anchor != nil { return true }
            if let mapping = node.mapping {
                return mapping.contains { key, value in
                    key.scalar?.string == "<<" || hasYAMLReferences(key) || hasYAMLReferences(value)
                }
            }
            return node.sequence?.contains(where: hasYAMLReferences) ?? false
        }

        private static func redactedSecretTree(_ node: Node, secretItem: Bool = false) -> Node {
            if let mapping = node.mapping {
                let kind = mapping["kind"]?.string
                let isSecret = secretItem || kind == "Secret"
                return Node(mapping.map { key, value in
                    if isSecret, key.string == "data" || key.string == "stringData" {
                        let redacted: Node = "<redacted>"
                        return (key, value.mapping.map { Node($0.keys.map { ($0, redacted) }) } ?? redacted)
                    }
                    if isSecret, key.string == "metadata", var annotations = value["annotations"]?.mapping {
                        if annotations[lastAppliedAnnotation] != nil {
                            annotations[lastAppliedAnnotation] = "<redacted>"
                        }
                        var metadata = value
                        metadata["annotations"] = .mapping(annotations)
                        return (key, metadata)
                    }
                    return (key, redactedSecretTree(value, secretItem: kind == "SecretList" && key.string == "items"))
                }, mapping.tag, mapping.style)
            }
            if let sequence = node.sequence {
                return Node(sequence.map { redactedSecretTree($0, secretItem: secretItem) }, sequence.tag, sequence.style)
            }
            return node
        }

        func sanitizedEvent(_ event: EventSummary) -> EventSummary {
            EventSummary(
                type: sanitizedText(event.type),
                reason: sanitizedText(event.reason),
                objectName: sanitizedText(event.objectName),
                message: sanitizedText(event.message),
                lastTimestamp: event.lastTimestamp,
                involvedKind: event.involvedKind.map(sanitizedText),
                involvedNamespace: event.involvedNamespace.map(sanitizedText)
            )
        }

        func sanitizedPortForwardSession(_ session: PortForwardSession) -> PortForwardSession {
            PortForwardSession(
                id: session.id,
                contextName: sanitizedContextName(session.contextName),
                namespace: sanitizedText(session.namespace),
                targetKind: session.targetKind,
                targetName: sanitizedText(session.targetName),
                localPort: session.localPort,
                remotePort: session.remotePort,
                address: session.address,
                status: session.status,
                lastMessage: sanitizedText(englishText(session.lastMessage))
            )
        }

        func sanitizedPodExecResult(_ result: PodExecResult) -> PodExecResult {
            PodExecResult(
                podName: sanitizedText(result.podName),
                namespace: sanitizedText(result.namespace),
                command: result.command.map(sanitizedText),
                stdout: sanitizedText(result.stdout),
                stderr: sanitizedText(result.stderr),
                exitCode: result.exitCode
            )
        }

        func sanitizedAuthDoctorCheck(_ check: RuneHealthCheck) -> RuneHealthCheck {
            RuneHealthCheck(
                id: check.id,
                title: sanitizedText(englishText(check.title)),
                status: check.status,
                message: sanitizedText(englishText(check.message))
            )
        }

        func sanitizedCloudImportDiagnostic(
            _ diagnostic: SupportBundleCloudImportDiagnostic
        ) -> SupportBundleCloudImportDiagnostic {
            SupportBundleCloudImportDiagnostic(
                title: sanitizedText(diagnostic.title),
                classification: sanitizedText(diagnostic.classification),
                message: sanitizedText(diagnostic.message),
                operationShape: sanitizedText(diagnostic.operationShape),
                nextAction: sanitizedText(diagnostic.nextAction)
            )
        }

        func sanitizedWriteAuditEntry(_ entry: WriteAuditEntry) -> WriteAuditEntry {
            WriteAuditEntry(
                id: entry.id,
                timestamp: entry.timestamp,
                action: sanitizedText(entry.action),
                contextName: sanitizedContextName(entry.contextName),
                namespace: sanitizedText(entry.namespace),
                resource: sanitizedText(entry.resource),
                status: sanitizedText(entry.status),
                message: sanitizedText(entry.message)
            )
        }

        func sanitizedRequestMetric(_ metric: SupportBundleRequestMetric) -> SupportBundleRequestMetric {
            SupportBundleRequestMetric(
                sourcePath: sanitizedText(metric.sourcePath),
                method: sanitizedText(metric.method),
                apiPath: sanitizedMetricAPIPath(metric.apiPath),
                statusCode: metric.statusCode,
                responseBytes: metric.responseBytes,
                durationSeconds: metric.durationSeconds,
                attempt: metric.attempt,
                outcome: sanitizedText(metric.outcome),
                cancellationReason: metric.cancellationReason.map(sanitizedText)
            )
        }

        func sanitizedRequestMetricGroup(_ group: SupportBundleRequestMetricGroup) -> SupportBundleRequestMetricGroup {
            SupportBundleRequestMetricGroup(
                sourcePath: sanitizedText(group.sourcePath),
                method: sanitizedText(group.method),
                apiPath: sanitizedMetricAPIPath(group.apiPath),
                requestCount: group.requestCount,
                successCount: group.successCount,
                failureCount: group.failureCount,
                cancelledCount: group.cancelledCount,
                responseBytes: group.responseBytes,
                totalDurationSeconds: group.totalDurationSeconds,
                maxDurationSeconds: group.maxDurationSeconds,
                latestStatusCode: group.latestStatusCode,
                latestOutcome: sanitizedText(group.latestOutcome)
            )
        }

        func sanitizedResourceListFreshness(
            _ entry: (key: RuneResourceListFamily, value: RuneResourceListFreshness),
            selectedNamespace: String
        ) -> SupportBundleResourceListFreshness {
            var message = englishText(entry.value.message).replacingOccurrences(of: " / ", with: " namespace ")
            let namespace = selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines)
            if !namespace.isEmpty {
                message = message.replacingOccurrences(of: namespace, with: "<namespace>")
            }
            message = sanitizedText(message)
            return SupportBundleResourceListFreshness(
                family: entry.key.rawValue,
                status: entry.value.status.rawValue,
                updatedAt: entry.value.updatedAt,
                message: message
            )
        }

        private func sanitizedMetricAPIPath(_ apiPath: String) -> String {
            KubernetesAPIPathSanitizer.sanitizedPath(redactingContextNames(in: apiPath))
        }

        private func sanitizedLine(_ line: String) -> String {
            let lineWithRedactedPath = sanitizedLocalPaths(in: line)

            guard let colonIndex = lineWithRedactedPath.firstIndex(of: ":") else {
                return lineWithRedactedPath
            }

            // Quotes come off too: pretty-printed JSON writes `"password" : "x"`.
            let key = lineWithRedactedPath[..<colonIndex]
                .trimmingCharacters(in: .whitespacesAndNewlines)
                .trimmingCharacters(in: CharacterSet(charactersIn: "- \"'"))
                .lowercased()

            guard sensitiveKeys.contains(key) else {
                return lineWithRedactedPath
            }

            let prefix = lineWithRedactedPath[...colonIndex]
            return "\(prefix) <redacted>"
        }

        private func sanitizedLocalPaths(in text: String) -> String {
            guard text.contains("/") || text.contains("~") else { return text }

            var result = ""
            result.reserveCapacity(text.count)
            var token = ""

            // A home path with a space in it is cut into several tokens. The
            // pieces after the first still read as path (`doe/Library/…`), so
            // they go with it.
            var continuesHomePath = false
            func flushToken() {
                guard !token.isEmpty else { return }
                let sanitized = sanitizedPathToken(token)
                if continuesHomePath, sanitized == token, Self.looksLikePathContinuation(token) {
                    // Already covered by the placeholder before it.
                    while let last = result.last, last == " " || last == "\t" {
                        result.removeLast()
                    }
                } else {
                    result += sanitized
                    continuesHomePath = sanitized != token && Self.startsHomePath(token)
                }
                token.removeAll(keepingCapacity: true)
            }

            for character in text {
                if character.isWhitespace {
                    flushToken()
                    if character == "\n" { continuesHomePath = false }
                    result.append(character)
                } else {
                    token.append(character)
                }
            }
            flushToken()
            return result
        }

        private static func startsHomePath(_ token: String) -> Bool {
            token.contains("/Users/") || token.contains("/Volumes/") || token.contains("~/")
        }

        private static func looksLikePathContinuation(_ token: String) -> Bool {
            token.contains("/") && !token.hasPrefix("-") && !token.contains("=") && !token.contains("://")
        }

        private func sanitizedPathToken(_ token: String) -> String {
            var leading = ""
            var trailing = ""
            var core = token

            while let first = core.first, Self.pathTrimCharacters.contains(first) {
                leading.append(first)
                core.removeFirst()
            }

            while let last = core.last, Self.pathTrimCharacters.contains(last) {
                trailing.insert(last, at: trailing.startIndex)
                core.removeLast()
            }

            if core.hasPrefix("/") || core.hasPrefix("~") {
                return leading + "<local-path>" + trailing
            }
            // A path can also follow `KEY=`, `--flag=` or `file://` in one token.
            if let scheme = core.range(of: "file://") {
                return leading + core[..<scheme.upperBound] + "<local-path>" + trailing
            }
            if let equals = core.firstIndex(of: "=") {
                let value = core[core.index(after: equals)...]
                    .trimmingCharacters(in: CharacterSet(charactersIn: "\"'"))
                if value.hasPrefix("/") || value.hasPrefix("~") {
                    return leading + core[...equals] + "<local-path>" + trailing
                }
            }
            return token
        }
    }
}

private extension CharacterSet {
    func contains(_ character: Character) -> Bool {
        character.unicodeScalars.allSatisfy { contains($0) }
    }
}
