import Foundation
import RuneCore

enum ResourceListStateAction: Sendable, Equatable {
    case clearFilter
    case retry
}

enum ResourceListPresentation: Sendable, Equatable {
    case content
    case state(RuneContentState, action: ResourceListStateAction?)

    static func project(
        isLoading: Bool,
        visibleCount: Int,
        kindTitle: String,
        filterQuery: String,
        scopeDescription: String,
        freshness: RuneResourceListFreshness? = nil,
        language: RuneLanguage? = nil
    ) -> ResourceListPresentation {
        if visibleCount > 0 {
            return .content
        }

        let language = language ?? .current

        let resourceName = kindTitle.lowercased()
        if isLoading || freshness?.status == .refreshing || freshness?.status == .reconnecting {
            return .state(
                .loading(
                    title: language.text(.resourceListLoadingTitle, ["kind": kindTitle]),
                    message: language.text(
                        .resourceListLoadingMessage,
                        ["resources": resourceName, "scope": scopeDescription]
                    )
                ),
                action: nil
            )
        }

        if freshness?.status == .failed {
            let failureMessage = freshness?.message.trimmingCharacters(in: .whitespacesAndNewlines)
            let message = failureMessage.flatMap { $0.isEmpty ? nil : $0 }
                ?? language.text(.resourceListRefreshFailedMessage, ["scope": scopeDescription])
            return .state(
                .retryableError(
                    title: language.text(.resourceListLoadFailedTitle, ["resources": resourceName]),
                    message: message
                ),
                action: .retry
            )
        }

        let query = filterQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        if !query.isEmpty {
            return .state(
                .filteredEmpty(
                    title: language.text(
                        .resourceListFilteredEmptyTitle,
                        ["resources": resourceName, "query": query]
                    ),
                    message: language.text(
                        .resourceListFilteredEmptyMessage,
                        ["resources": resourceName, "scope": scopeDescription]
                    )
                ),
                action: .clearFilter
            )
        }

        return .state(
            .empty(
                title: language.text(.resourceListEmptyTitle, ["resources": resourceName]),
                message: language.text(
                    .resourceListEmptyMessage,
                    ["resources": resourceName, "scope": scopeDescription]
                )
            ),
            action: nil
        )
    }
}
