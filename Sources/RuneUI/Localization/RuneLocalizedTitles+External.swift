import Foundation
import RuneCore
import RuneSecurity

/// Text other modules write in English (RuneCore notices and errors,
/// RuneSecurity's kubeconfig review), shown in the interface language. Each
/// key's English matches the module's text exactly; text that matches none
/// of them, such as a server's message, is shown as it came.
extension RuneLocalizedStrings {
    func localized(english text: String, keys: [RuneLocalizedStringKey], language: RuneLanguage) -> String {
        guard language != .english, !text.isEmpty else { return text }
        for key in keys {
            let template = string(key, language: .english)
            guard template.contains("{") else {
                if template == text { return string(key, language: language) }
                continue
            }
            guard let match = RuneEnglishTemplateCache.shared.match(text, template: template) else { continue }
            return string(key, language: language, arguments: match)
        }
        return text
    }
}

private final class RuneEnglishTemplateCache: @unchecked Sendable {
    static let shared = RuneEnglishTemplateCache()

    private let lock = NSLock()
    private var patterns: [String: (regex: NSRegularExpression, slots: [String])] = [:]

    func match(_ text: String, template: String) -> [String: String]? {
        guard let pattern = pattern(for: template) else { return nil }
        let range = NSRange(text.startIndex..., in: text)
        guard let match = pattern.regex.firstMatch(in: text, range: range) else { return nil }
        var values: [String: String] = [:]
        for (offset, slot) in pattern.slots.enumerated() {
            if let valueRange = Range(match.range(at: offset + 1), in: text) {
                values[slot] = String(text[valueRange])
            }
        }
        return values
    }

    private func pattern(for template: String) -> (regex: NSRegularExpression, slots: [String])? {
        lock.lock()
        defer { lock.unlock() }
        if let pattern = patterns[template] { return pattern }
        var regex = "^"
        var slots: [String] = []
        var rest = Substring(template)
        while let open = rest.firstIndex(of: "{"), let close = rest[open...].firstIndex(of: "}") {
            regex += NSRegularExpression.escapedPattern(for: String(rest[..<open]))
            slots.append(String(rest[rest.index(after: open)..<close]))
            regex += "(.+?)"
            rest = rest[rest.index(after: close)...]
        }
        regex += NSRegularExpression.escapedPattern(for: String(rest)) + "$"
        guard let compiled = try? NSRegularExpression(pattern: regex, options: [.dotMatchesLineSeparators]) else { return nil }
        patterns[template] = (compiled, slots)
        return (compiled, slots)
    }
}

extension RuneUserNotice {
    private static let titleKeys: [RuneLocalizedStringKey] = [
        .noticeTitleActionFailed, .noticeTitleKubeconfigNeeded, .noticeTitleKubernetesCommandFailed,
        .noticeTitleCouldNotReadData, .readOnlyMode, .noticeTitleCheckTheAction,
        .noticeTitleActionCancelled, .noticeTitleClusterDataNeedsAttention
    ]
    /// RuneError's descriptions. A message from Kubernetes or a command stays
    /// unchanged in its slot.
    private static let messageKeys: [RuneLocalizedStringKey] = [
        .errorMissingKubeConfig, .errorInvalidInput, .errorCommandFailed,
        .errorParseData, .errorReadOnlyMode, .errorUserCancelled
    ]

    func localizedTitle(_ language: RuneLanguage) -> String {
        RuneLocalizedStrings.shared.localized(english: title, keys: Self.titleKeys, language: language)
    }

    func localizedMessage(_ language: RuneLanguage) -> String {
        RuneLocalizedStrings.shared.localized(english: message, keys: Self.messageKeys, language: language)
    }
}

extension KubeConfigImportIssue {
    private static let messageKeys: [RuneLocalizedStringKey] = [
        .reviewIssueContextMissingServer, .reviewIssueContextMissingCluster, .reviewIssueContextMissingExecCommand,
        .reviewIssueItemInWrongSection, .reviewIssueClusterWithoutName, .reviewIssueContextWithoutName,
        .reviewIssueListItemOutsideSections, .reviewIssueUserWithoutName, .reviewIssueDuplicateClusterName,
        .reviewIssueDuplicateContextName, .reviewIssueDuplicateUserName, .reviewIssueMalformedYAML,
        .reviewIssueCurrentContextNotFound, .reviewIssueNoContexts, .reviewIssueEmpty,
        .reviewIssueMissingCurrentContext, .reviewIssueMultipleDocuments, .reviewIssueUnknownAlias
    ]

    func localizedMessage(_ language: RuneLanguage) -> String {
        RuneLocalizedStrings.shared.localized(english: message, keys: Self.messageKeys, language: language)
    }
}

extension KubeConfigDuplicateHandlingChoice {
    func localizedTitle(_ language: RuneLanguage) -> String {
        switch self {
        case .updateExisting: return language.text(.duplicateChoiceUpdateExisting)
        case .importAsCopy: return language.text(.duplicateChoiceImportAsCopy)
        case .skipDuplicate: return language.text(.duplicateChoiceSkipDuplicate)
        }
    }

    func localizedDetail(_ language: RuneLanguage) -> String {
        switch self {
        case .updateExisting: return language.text(.duplicateChoiceUpdateExistingDetail)
        case .importAsCopy: return language.text(.duplicateChoiceImportAsCopyDetail)
        case .skipDuplicate: return language.text(.duplicateChoiceSkipDuplicateDetail)
        }
    }
}

/// The write history keeps English action and status words: they are
/// exported, and the status is compared. These show them translated.
enum RuneWriteAuditDisplay {
    private static let actionKeys: [RuneLocalizedStringKey] = [
        .delete, .writeAuditActionBulkDelete, .applyYAML, .writeAuditActionScale,
        .writeAuditActionRolloutRestart, .writeAuditActionRolloutUndo, .writeAuditActionControllerRolloutUndo,
        .writeAuditActionHelmRollback, .exec, .writeAuditActionCreateJob
    ]
    private static let statusKeys: [RuneLocalizedStringKey] = [
        .writeAuditStatusSucceeded, .writeAuditStatusFailed, .writeAuditStatusBlocked
    ]

    static func action(_ action: String, _ language: RuneLanguage) -> String {
        RuneLocalizedStrings.shared.localized(english: action, keys: actionKeys, language: language)
    }

    static func status(_ status: String, _ language: RuneLanguage) -> String {
        RuneLocalizedStrings.shared.localized(english: status, keys: statusKeys, language: language)
    }
}
