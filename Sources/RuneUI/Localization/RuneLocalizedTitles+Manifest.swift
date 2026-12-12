import RuneCore

extension YAMLValidationIssue.Source {
    /// Where a YAML problem was found, as shown next to its line number.
    func localizedTitle(_ language: RuneLanguage) -> String {
        switch self {
        case .syntax: return language.text(.yamlIssueSourceSyntax)
        case .kubernetes: return "Kubernetes"
        case .transport: return language.text(.yamlIssueSourceTransport)
        }
    }
}
