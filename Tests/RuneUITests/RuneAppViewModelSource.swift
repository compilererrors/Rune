import Foundation

/// Source text of the view model, which is split by feature across
/// `Sources/RuneUI/ViewModels`. Files are joined in reading order: the class
/// with its state first, then each feature, then the types beside it.
enum RuneAppViewModelSource {
    static let fileNames = [
        "RuneAppViewModel.swift",
        "RuneAppViewModel+Bootstrap.swift",
        "RuneAppViewModel+Contexts.swift",
        "RuneAppViewModel+KubeConfigImport.swift",
        "RuneAppViewModel+CloudImport.swift",
        "RuneAppViewModel+LiveRefresh.swift",
        "RuneAppViewModel+SnapshotLoading.swift",
        "RuneAppViewModel+OverviewCache.swift",
        "RuneAppViewModel+Navigation.swift",
        "RuneAppViewModel+Selection.swift",
        "RuneAppViewModel+BulkSelection.swift",
        "RuneAppViewModel+VisibleResources.swift",
        "RuneAppViewModel+Sorting.swift",
        "RuneAppViewModel+Relationships.swift",
        "RuneAppViewModel+ResourceDetails.swift",
        "RuneAppViewModel+ResourceYAML.swift",
        "RuneAppViewModel+Logs.swift",
        "RuneAppViewModel+HelmAndOperators.swift",
        "RuneAppViewModel+Terminal.swift",
        "RuneAppViewModel+PortForward.swift",
        "RuneAppViewModel+PendingWrites.swift",
        "RuneAppViewModel+Exports.swift",
        "RuneAppViewModel+AuthDoctor.swift",
        "RuneAppViewModel+DemoCluster.swift",
        "RuneAppViewModel+Workspaces.swift",
        "RuneAppViewModel+CommandPalette.swift",
        "RuneAppViewModelTypes.swift",
        "RuneAppViewModelSupport.swift"
    ]

    static var directory: URL {
        URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/ViewModels", isDirectory: true)
    }

    static func text() throws -> String {
        try fileNames
            .map { try String(contentsOf: directory.appendingPathComponent($0), encoding: .utf8) }
            .joined(separator: "\n")
    }
}
