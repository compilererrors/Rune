import RuneCore

extension RuneSection {
    /// The section title in `language`, for menus and text built outside a view.
    public func displayTitle(in language: RuneLanguage) -> String {
        localizedTitle { language.text($0) }
    }
}

extension KubeResourceKind {
    /// The plural list title in `language` (Pods, PVCs), for text built outside a view.
    func displayTitle(in language: RuneLanguage) -> String {
        localizedTitle { language.text($0) }
    }
}
