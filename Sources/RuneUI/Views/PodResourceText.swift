import RuneCore

/// How the pod table and the inspector write what a pod uses of what it may.
enum PodResourceText {
    /// An asterisk distinguishes a share of the request from one of the limit.
    static func percentage(amount: String?, share: PodResourceShare?) -> String {
        guard amount != nil, let share else { return "—" }
        return "\(share.percent)%" + (share.isOfLimit ? "" : "*")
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
}
