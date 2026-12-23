import RuneCore
import SwiftUI

enum ResourceRelationshipLayoutMetrics {
    static let rowSpacing: CGFloat = 6
    static let minimumRowHeight: CGFloat = 34
    static let maximumVisibleRows = 3

    static var maximumListHeight: CGFloat {
        minimumRowHeight * CGFloat(maximumVisibleRows)
            + rowSpacing * CGFloat(maximumVisibleRows - 1)
    }
}

struct ResourceRelationshipSection<Content: View>: View {
    let title: String
    let rowCount: Int?
    @ViewBuilder var content: Content

    init(
        title: String,
        rowCount: Int? = nil,
        @ViewBuilder content: () -> Content
    ) {
        self.title = title
        self.rowCount = rowCount
        self.content = content()
    }

    var body: some View {
        // A section like the fact grids: header, then rows divided by
        // hairlines, with no card around them.
        VStack(alignment: .leading, spacing: RuneSpacing.xxs) {
            RuneSectionLabel(title)

            if usesBoundedInnerScroll {
                ScrollView(.vertical) {
                    relationshipRows
                }
                .frame(
                    maxWidth: .infinity,
                    maxHeight: ResourceRelationshipLayoutMetrics.maximumListHeight,
                    alignment: .topLeading
                )
            } else {
                relationshipRows
            }
        }
    }

    private var usesBoundedInnerScroll: Bool {
        guard let rowCount else { return false }
        return rowCount > ResourceRelationshipLayoutMetrics.maximumVisibleRows
    }

    private var relationshipRows: some View {
        LazyVStack(alignment: .leading, spacing: 0) {
            content
        }
        // Rows draw the hairline above them; hide the first one.
        .mask {
            Rectangle().padding(.top, 1)
        }
        .frame(maxWidth: .infinity, alignment: .topLeading)
    }
}

struct RelatedPodsRelationshipSection: View {
    let pods: [PodSummary]
    let open: (PodSummary) -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        ResourceRelationshipSection(title: language.text(.relatedPods), rowCount: pods.count) {
            ForEach(pods) { pod in
                ResourceRelationshipLinkButton(
                    title: pod.name,
                    subtitle: "\(pod.namespace) · \(pod.displayStatus)",
                    symbol: "cube.box"
                ) {
                    open(pod)
                }
            }
        }
    }
}

struct RelatedEventsRelationshipSection: View {
    let events: [EventSummary]
    let open: (EventSummary) -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        ResourceRelationshipSection(title: language.text(.relatedEvents), rowCount: events.count) {
            ForEach(events) { event in
                ResourceRelationshipLinkButton(
                    title: event.reason,
                    subtitle: subtitle(for: event),
                    symbol: event.type.caseInsensitiveCompare("Warning") == .orderedSame ? "exclamationmark.triangle" : "clock.badge"
                ) {
                    open(event)
                }
            }
        }
    }

    private func subtitle(for event: EventSummary) -> String {
        // Every event here is about the object the inspector names already.
        let type = event.type.caseInsensitiveCompare("Normal") == .orderedSame ? "" : event.type
        return [type, event.lastTimestamp ?? "", event.message]
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .filter { !$0.isEmpty }
            .joined(separator: " · ")
    }
}

struct ResourceRelationshipLinkButton: View {
    static let minimumHeight = ResourceRelationshipLayoutMetrics.minimumRowHeight

    let title: String
    let subtitle: String
    let symbol: String
    let action: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        Button(action: action) {
            HStack(spacing: RuneSpacing.xs) {
                Image(systemName: symbol)
                    .frame(width: 16)
                    .foregroundStyle(.runeSecondary)
                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    Text(title)
                        .runeText(.microEmphasis)
                        .lineLimit(1)
                    Text(subtitle)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .lineLimit(1)
                }
                Spacer(minLength: 0)
                Image(systemName: "chevron.right")
                    .runeText(.microEmphasis)
                    .foregroundStyle(.runeTertiary)
            }
            .frame(maxWidth: .infinity, minHeight: Self.minimumHeight, alignment: .leading)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .overlay(alignment: .top) {
            RuneHairline()
        }
        .accessibilityLabel(title)
        .accessibilityValue(subtitle)
        .accessibilityHint(language.text(.openRelatedResourceHint))
        .help(language.text(.openRelatedHelp, ["title": title, "subtitle": subtitle]))
    }
}

struct ResourceRelationshipEmptyRow: View {
    let title: String
    let subtitle: String

    var body: some View {
        HStack(spacing: RuneSpacing.xs) {
            Image(systemName: "tray")
                .frame(width: 16)
                .foregroundStyle(.runeSecondary)
            VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                Text(title)
                    .runeText(.microEmphasis)
                Text(subtitle)
                    .runeText(.micro)
                    .foregroundStyle(.runeSecondary)
                    .lineLimit(2)
            }
            Spacer(minLength: 0)
        }
        .frame(
            maxWidth: .infinity,
            minHeight: ResourceRelationshipLinkButton.minimumHeight,
            alignment: .leading
        )
        .overlay(alignment: .top) {
            RuneHairline()
        }
        .accessibilityElement(children: .combine)
    }
}
