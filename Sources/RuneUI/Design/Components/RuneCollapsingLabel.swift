import SwiftUI

/// A label that shows whole or, where it does not fit, as its symbol alone
/// with the text in the tooltip. It never truncates, wraps or changes
/// height, so a status line stays one line at any width.
struct RuneCollapsingLabel: View {
    private let text: String
    private let systemImage: String

    init(_ text: String, systemImage: String) {
        self.text = text
        self.systemImage = systemImage
    }

    var body: some View {
        ViewThatFits(in: .horizontal) {
            Label(text, systemImage: systemImage)
                .labelStyle(.titleAndIcon)
                .lineLimit(1)
            Label(text, systemImage: systemImage)
                .labelStyle(.iconOnly)
        }
        .help(text)
        .accessibilityLabel(text)
    }
}
