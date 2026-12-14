import AppKit
import SwiftUI

/// The trailing end of the log search field: clear, the match count and
/// previous and next. Every option (match case, regular expression, the line
/// filter and levels) is a labelled item in the field's options menu at its
/// leading edge, so nothing here is an unexplained glyph.
/// The native controls stay alive while queries alternate between pending
/// and current results, and always receive the latest action closure.
struct ResourceLogSearchAccessories: NSViewRepresentable {
    enum Action: Int {
        case clear, previous, next, jump
    }

    static let clearWidth: CGFloat = 20
    static let stepWidth: CGFloat = 20
    static let width: CGFloat = clearWidth + ResourceLogsLayoutMetrics.searchMatchStatusWidth + 2 * stepWidth

    let hasQuery: Bool
    let hasMatches: Bool
    let status: String
    let statusLabel: String
    let statusColor: Color
    /// Explains the status, such as why a pattern cannot be used.
    var statusHelp: String? = nil
    /// A shorter status, used when the full one would not fit.
    var compactStatus: String? = nil
    let action: (Action) -> Void
    @Environment(\.runeThemePalette) private var palette

    func makeNSView(context: Context) -> Controls {
        Controls()
    }

    func updateNSView(_ view: Controls, context: Context) {
        view.update(from: self, language: context.environment.runeLanguage)
    }

    static func dismantleNSView(_ view: Controls, coordinator: ()) {
        view.invalidate()
    }

    final class Controls: NSView {
        let statusButton = NSButton(title: "", target: nil, action: nil)
        private(set) var buttons: [Action: NSButton] = [:]
        private var performAction: ((Action) -> Void)?
        private var statusInk: NSColor?
        private var labelLanguage: RuneLanguage?

        init() {
            super.init(frame: .zero)
            setAccessibilityElement(false)
            let unit = RuneUILayoutMetrics.iconButtonSize
            let clear = ResourceLogSearchAccessories.clearWidth
            let status = ResourceLogsLayoutMetrics.searchMatchStatusWidth
            let step = ResourceLogSearchAccessories.stepWidth
            for (action, symbol, x, width) in [
                (Action.clear, "xmark.circle.fill", CGFloat(0), clear),
                (.previous, "chevron.up", clear + status, step),
                (.next, "chevron.down", clear + status + step, step)
            ] {
                let button = NSButton(title: "", target: nil, action: nil)
                configure(button, action: action, symbol: symbol)
                button.frame = NSRect(x: x, y: 0, width: width, height: unit)
            }
            configure(statusButton, action: .jump, symbol: nil)
            statusButton.frame = NSRect(x: clear, y: 0, width: status, height: unit)
            statusButton.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
            statusButton.alignment = .right
            (statusButton.cell as? NSButtonCell)?.lineBreakMode = .byTruncatingMiddle
            statusButton.setAccessibilityIdentifier("resource-log-search-match-status")
            buttons[.clear]?.setAccessibilityIdentifier("resource-log-search-clear")
            applyLabels(RuneLanguage.current)
        }

        required init?(coder: NSCoder) { nil }

        /// Names the controls in `language`; again whenever it changes.
        private func applyLabels(_ language: RuneLanguage) {
            guard labelLanguage != language else { return }
            labelLanguage = language
            let labels: [Action: String] = [
                .clear: language.text(.logsClearSearch),
                .previous: language.text(.findPreviousMatch),
                .next: language.text(.findNextMatch),
                .jump: language.text(.logsSearchMatchPosition)
            ]
            for (action, button) in buttons {
                button.setAccessibilityLabel(labels[action])
                button.toolTip = labels[action]
            }
            statusButton.toolTip = language.text(.logsGoToMatchNumber)
        }

        func invalidate() { performAction = nil }

        override var intrinsicContentSize: NSSize {
            NSSize(width: ResourceLogSearchAccessories.width, height: RuneUILayoutMetrics.iconButtonSize)
        }

        private func configure(_ button: NSButton, action: Action, symbol: String?) {
            button.tag = action.rawValue
            button.target = self
            button.action = #selector(buttonAction(_:))
            button.isBordered = false
            button.setButtonType(.momentaryChange)
            button.font = .systemFont(ofSize: 11, weight: .semibold)
            if let symbol {
                button.image = NSImage(systemSymbolName: symbol, accessibilityDescription: nil)
                button.imagePosition = .imageOnly
                button.symbolConfiguration = .init(pointSize: 11, weight: .semibold)
            }
            buttons[action] = button
            addSubview(button)
        }

        private static func isEnabled(_ action: Action, for value: ResourceLogSearchAccessories) -> Bool {
            switch action {
            case .clear: value.hasQuery
            case .previous, .next, .jump: value.hasMatches
            }
        }

        func update(from value: ResourceLogSearchAccessories, language: RuneLanguage = .current) {
            applyLabels(language)
            performAction = value.action
            let secondary = NSColor(value.palette?.secondaryText ?? Color(nsColor: RuneThemeContrast.nativeInk(.secondaryLabelColor)))
            let muted = NSColor(value.palette?.mutedText ?? Color(nsColor: RuneThemeContrast.nativeInk(.secondaryLabelColor)))
            for (action, button) in buttons {
                let enabled = Self.isEnabled(action, for: value)
                if button.isEnabled != enabled { button.isEnabled = enabled }
                let tint = action == .jump ? NSColor(value.statusColor) : enabled ? secondary : muted
                if button.contentTintColor != tint { button.contentTintColor = tint }
            }
            // Clear keeps its slot, so the count and the arrows never move.
            if let clear = buttons[.clear], clear.isHidden == value.hasQuery { clear.isHidden = !value.hasQuery }
            let statusInk = NSColor(value.statusColor)
            let status = value.compactStatus ?? value.status
            if statusButton.title != status || self.statusInk != statusInk {
                self.statusInk = statusInk
                statusButton.attributedTitle = NSAttributedString(string: status, attributes: [
                    .foregroundColor: statusInk,
                    .font: NSFont.monospacedDigitSystemFont(ofSize: 11, weight: .medium)
                ])
            }
            let statusTip = value.statusHelp ?? language.text(.logsGoToMatchNumber)
            if statusButton.toolTip != statusTip { statusButton.toolTip = statusTip }
            if statusButton.accessibilityLabel() != value.statusLabel { statusButton.setAccessibilityLabel(value.statusLabel) }
        }

        @objc private func buttonAction(_ sender: NSButton) {
            guard sender.isEnabled, let action = Action(rawValue: sender.tag) else { return }
            performAction?(action)
        }
    }
}
