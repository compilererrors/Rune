import Foundation
import RuneCore

/// The failed and warning Auth Doctor checks as plain text, to paste into a ticket or a chat.
/// Rune's summaries can be shared without including raw server or client errors.
/// It copies what the panel shows, so it is in the interface language like the checks themselves.
enum AuthDoctorIssueReport {
    static func text(
        checks: [RuneHealthCheck],
        context: String?,
        namespace: String?,
        language: RuneLanguage = .current
    ) -> String? {
        let issues = checks.filter { $0.status == .failed || $0.status == .warning }
        guard !issues.isEmpty else { return nil }

        let context = context?.isEmpty == false ? context : nil
        let namespace = namespace?.isEmpty == false ? namespace : nil
        let header: String
        switch (context, namespace) {
        case let (context?, namespace?):
            header = language.text(.authDoctorReportHeaderContextNamespace, ["context": context, "namespace": namespace])
        case let (context?, nil):
            header = language.text(.authDoctorReportHeaderContext, ["context": context])
        case let (nil, namespace?):
            header = language.text(.authDoctorReportHeaderNamespace, ["namespace": namespace])
        case (nil, nil):
            header = language.text(.authDoctorReportHeader)
        }

        var lines = [header]
        for check in issues {
            lines.append("")
            lines.append(language.text(
                check.status == .failed ? .authDoctorReportFailedCheck : .authDoctorReportWarningCheck,
                ["title": check.title]
            ))
            lines.append(check.message)
        }
        return lines.joined(separator: "\n")
    }
}
