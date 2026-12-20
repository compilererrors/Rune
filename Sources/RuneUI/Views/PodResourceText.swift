import RuneCore

/// How the pod table and the inspector write what a pod uses of what it may.
enum PodResourceText {
    /// "96Mi  75%", with the percentages under each other in a column of a
    /// monospaced font. An asterisk marks a share of the request. A pod with
    /// neither a limit nor a request shows its amount alone. The text never
    /// ends in a space, which a right-aligned label would drop: the cell
    /// leaves `trailingRoom` characters empty instead, so the amounts and the
    /// percentages stay in line.
    static func cell(amount: String?, share: PodResourceShare?, showsShare: Bool = true) -> String {
        guard let amount else { return "—" }
        guard showsShare, let share else { return amount }
        let percent = "\(share.percent)%"
        let padding = String(repeating: " ", count: max(1, 6 - percent.count))
        return amount + nonBreaking(padding + percent) + (share.isOfLimit ? "" : "*")
    }

    /// The characters at the end of the cell that `cell` leaves empty: the
    /// whole percentage when there is none, or the asterisk's place.
    static func trailingRoom(amount: String?, share: PodResourceShare?, showsShare: Bool) -> Int {
        guard amount != nil, showsShare else { return 0 }
        guard let share else { return 7 }
        return share.isOfLimit ? 1 : 0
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
