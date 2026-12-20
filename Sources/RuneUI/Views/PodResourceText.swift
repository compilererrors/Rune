import RuneCore

/// How the pod table and the inspector write what a pod uses of what it may.
enum PodResourceText {
    /// "96Mi  75%", with the percentages under each other in a column of a
    /// monospaced font. An asterisk marks a share of the request.
    static func cell(amount: String?, share: PodResourceShare?) -> String {
        guard let amount else { return "—" }
        guard let share else { return amount + nonBreaking("     — ") }
        let percent = "\(share.percent)%"
        let padding = String(repeating: " ", count: max(1, 6 - percent.count))
        return amount + nonBreaking(padding + percent + (share.isOfLimit ? " " : "*"))
    }

    /// "75% of the limit: 96Mi of 128Mi (app)".
    static func explanation(
        of share: PodResourceShare?, amount: (Int64) -> String, language: RuneLanguage = .current
    ) -> String {
        guard let share else { return language.text(.podShareNone) }
        return language.text(share.isOfLimit ? .podShareOfLimit : .podShareOfRequest, [
            "percent": "\(share.percent)", "used": amount(share.used), "allowed": amount(share.allowed), "container": share.container
        ])
    }

    /// Spaces at the end of a right-aligned cell are dropped otherwise.
    private static func nonBreaking(_ text: String) -> String {
        text.replacingOccurrences(of: " ", with: "\u{00A0}")
    }
}
