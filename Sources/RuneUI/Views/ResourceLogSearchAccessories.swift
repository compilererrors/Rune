import AppKit
import SwiftUI

/// Keep the native controls alive while queries alternate between pending and current results.
/// The view always receives the latest action closure, including after a resource change.
/// One view holds both forms and shows the one its width fits, so resizing
/// a pane never creates or tears down controls.
struct ResourceLogSearchAccessories: NSViewRepresentable {
    enum Action: Int { case clear, matchCase, previous, next, jump }

    static let regularWidth: CGFloat = 4 * RuneUILayoutMetrics.iconButtonSize + ResourceLogsLayoutMetrics.searchMatchStatusWidth + 12
    /// Previous and next stay visible in the compact form too; only clear
    /// and match case move into its menu.
    static let compactStepWidth: CGFloat = 20
    static let compactWidth: CGFloat = RuneUILayoutMetrics.iconButtonSize + ResourceLogsLayoutMetrics.compactSearchMatchStatusWidth
        + 2 * compactStepWidth

    let hasQuery: Bool
    let matchCase: Bool
    let hasMatches: Bool
    let status: String
    let statusLabel: String
    let statusColor: Color
    let matchCaseHelp: String
    let action: (Action) -> Void
    @Environment(\.runeThemePalette) private var palette

    func makeNSView(context: Context) -> Adaptive {
        Adaptive()
    }

    func updateNSView(_ view: Adaptive, context: Context) {
        view.update(from: self, language: context.environment.runeLanguage)
    }

    static func dismantleNSView(_ view: Adaptive, coordinator: ()) {
        view.invalidate()
    }

    /// The regular controls when they fit, else the compact ones, trailing.
    final class Adaptive: NSView {
        let regular = Controls(compact: false)
        let compact = Controls(compact: true)

        init() {
            super.init(frame: .zero)
            setAccessibilityElement(false)
            addSubview(regular)
            addSubview(compact)
            compact.isHidden = true
        }

        required init?(coder: NSCoder) { nil }

        var showsRegular: Bool { !regular.isHidden }

        override var intrinsicContentSize: NSSize {
            NSSize(width: NSView.noIntrinsicMetric, height: RuneUILayoutMetrics.iconButtonSize)
        }

        override func layout() {
            super.layout()
            let fitsRegular = bounds.width >= ResourceLogSearchAccessories.regularWidth - 0.5
            if regular.isHidden == fitsRegular { regular.isHidden = !fitsRegular }
            if compact.isHidden != fitsRegular { compact.isHidden = fitsRegular }
            let height = RuneUILayoutMetrics.iconButtonSize
            let regularFrame = NSRect(x: bounds.width - ResourceLogSearchAccessories.regularWidth, y: (bounds.height - height) / 2,
                                      width: ResourceLogSearchAccessories.regularWidth, height: height)
            let compactFrame = NSRect(x: bounds.width - ResourceLogSearchAccessories.compactWidth, y: (bounds.height - height) / 2,
                                      width: ResourceLogSearchAccessories.compactWidth, height: height)
            if regular.frame != regularFrame { regular.frame = regularFrame }
            if compact.frame != compactFrame { compact.frame = compactFrame }
        }

        func update(from value: ResourceLogSearchAccessories, language: RuneLanguage = .current) {
            regular.update(from: value, language: language)
            compact.update(from: value, language: language)
        }

        func invalidate() {
            regular.invalidate()
            compact.invalidate()
        }
    }

    final class Controls: NSView {
        let compact: Bool
        let statusButton = NSButton(title: "", target: nil, action: nil)
        private(set) var buttons: [Action: NSButton] = [:]
        private(set) var menuButton: NSPopUpButton?
        private var performAction: ((Action) -> Void)?
        private var statusInk: NSColor?
        private var labelLanguage: RuneLanguage?

        init(compact: Bool) {
            self.compact = compact
            super.init(frame: .zero)
            setAccessibilityElement(false)
            let unit = RuneUILayoutMetrics.iconButtonSize
            let statusWidth = ResourceLogsLayoutMetrics.searchMatchStatusWidth
            let compactStatusWidth = ResourceLogsLayoutMetrics.compactSearchMatchStatusWidth
            if compact {
                configure(statusButton, action: .jump, label: "", symbol: nil)
                statusButton.frame = NSRect(x: 0, y: 0, width: compactStatusWidth, height: unit)
                let step = ResourceLogSearchAccessories.compactStepWidth
                for (action, symbol, x) in [
                    (Action.previous, "chevron.up", compactStatusWidth),
                    (.next, "chevron.down", compactStatusWidth + step)
                ] {
                    let button = NSButton(title: "", target: nil, action: nil)
                    configure(button, action: action, label: "", symbol: symbol)
                    button.frame = NSRect(x: x, y: 0, width: step, height: unit)
                }
                let menu = NSPopUpButton(frame: NSRect(x: compactStatusWidth + 2 * step, y: 0, width: unit, height: unit), pullsDown: true)
                menu.isBordered = false
                menu.imagePosition = .imageOnly
                (menu.cell as? NSPopUpButtonCell)?.arrowPosition = .noArrow
                menu.menu?.autoenablesItems = false
                menu.addItem(withTitle: "")
                menu.item(at: 0)?.image = NSImage(systemSymbolName: "ellipsis.circle", accessibilityDescription: nil)
                for action in [Action.clear, .matchCase] {
                    let item = NSMenuItem(title: "", action: #selector(menuAction(_:)), keyEquivalent: "")
                    item.tag = action.rawValue
                    item.target = self
                    menu.menu?.addItem(item)
                }
                menu.setAccessibilityIdentifier("resource-log-search-compact-controls")
                menuButton = menu
                addSubview(menu)
            } else {
                for (action, symbol, x) in [
                    (Action.clear, "xmark.circle.fill", CGFloat(0)),
                    (.matchCase, "textformat", unit + 2),
                    (.previous, "chevron.up", 2 * unit + statusWidth + 12),
                    (.next, "chevron.down", 3 * unit + statusWidth + 12)
                ] {
                    let button = NSButton(title: "", target: nil, action: nil)
                    configure(button, action: action, label: "", symbol: symbol)
                    button.frame = NSRect(x: x, y: 0, width: unit, height: unit)
                }
                let separator = NSBox(frame: NSRect(x: 2 * unit + 6, y: (unit - 16) / 2, width: 1, height: 16))
                separator.boxType = .separator
                addSubview(separator)
                configure(statusButton, action: .jump, label: "", symbol: nil)
                statusButton.frame = NSRect(x: 2 * unit + 12, y: 0, width: statusWidth, height: unit)
            }
            statusButton.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
            statusButton.alignment = .right
            (statusButton.cell as? NSButtonCell)?.lineBreakMode = .byTruncatingMiddle
            statusButton.setAccessibilityIdentifier("resource-log-search-match-status")
            applyLabels(RuneLanguage.current)
        }

        /// Names the controls in `language`; again whenever it changes.
        private func applyLabels(_ language: RuneLanguage) {
            guard labelLanguage != language else { return }
            labelLanguage = language
            let labels: [Action: String] = [
                .clear: language.text(compact ? .logsClearSearch : .logsClearLogSearch),
                .matchCase: language.text(.matchCase),
                .previous: language.text(.findPreviousMatch),
                .next: language.text(.findNextMatch),
                .jump: language.text(.logsSearchMatchPosition)
            ]
            for (action, button) in buttons {
                button.setAccessibilityLabel(labels[action])
                button.toolTip = labels[action]
            }
            statusButton.toolTip = language.text(.logsGoToMatchNumber)
            if let menuButton {
                menuButton.item(at: 0)?.title = language.text(.logsSearchOptions)
                for item in menuButton.itemArray.dropFirst() {
                    guard let action = Action(rawValue: item.tag) else { continue }
                    item.title = labels[action] ?? ""
                }
                menuButton.setAccessibilityLabel(language.text(.logsSearchOptionsAccessibility))
                menuButton.toolTip = language.text(.logsSearchOptions)
            }
        }

        required init?(coder: NSCoder) { nil }

        func invalidate() { performAction = nil }

        override var intrinsicContentSize: NSSize {
            NSSize(width: compact ? ResourceLogSearchAccessories.compactWidth : ResourceLogSearchAccessories.regularWidth, height: RuneUILayoutMetrics.iconButtonSize)
        }

        private func configure(_ button: NSButton, action: Action, label: String, symbol: String?) {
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
            button.setAccessibilityLabel(label)
            button.toolTip = label
            buttons[action] = button
            addSubview(button)
        }

        func update(from value: ResourceLogSearchAccessories, language: RuneLanguage = .current) {
            applyLabels(language)
            performAction = value.action
            let secondary = NSColor(value.palette?.secondaryText ?? Color(nsColor: RuneThemeContrast.nativeInk(.secondaryLabelColor)))
            let muted = NSColor(value.palette?.mutedText ?? Color(nsColor: RuneThemeContrast.nativeInk(.secondaryLabelColor)))
            let accent = NSColor(value.palette?.accent ?? Color(nsColor: RuneThemeContrast.nativeInk(.controlAccentColor)))
            for (action, button) in buttons {
                let enabled = action == .clear ? value.hasQuery : action == .matchCase || value.hasMatches
                if button.isEnabled != enabled { button.isEnabled = enabled }
                let tint = action == .jump ? NSColor(value.statusColor)
                    : action == .matchCase && value.matchCase ? accent : enabled ? secondary : muted
                if button.contentTintColor != tint { button.contentTintColor = tint }
            }
            if let clear = buttons[.clear], clear.isHidden == value.hasQuery { clear.isHidden = !value.hasQuery }
            if let match = buttons[.matchCase] {
                match.toolTip = value.matchCaseHelp
                match.setAccessibilityValue(language.text(value.matchCase ? .logsToggleOn : .logsToggleOff))
                match.wantsLayer = true
                match.layer?.cornerRadius = RuneUILayoutMetrics.compactGlyphCornerRadius
                match.layer?.backgroundColor = value.matchCase ? accent.withAlphaComponent(0.16).cgColor : nil
            }
            let statusInk = NSColor(value.statusColor)
            if statusButton.title != value.status || self.statusInk != statusInk {
                self.statusInk = statusInk
                statusButton.attributedTitle = NSAttributedString(string: value.status, attributes: [
                    .foregroundColor: statusInk,
                    .font: NSFont.monospacedDigitSystemFont(ofSize: 11, weight: .medium)
                ])
            }
            if statusButton.accessibilityLabel() != value.statusLabel { statusButton.setAccessibilityLabel(value.statusLabel) }
            if let menuButton {
                if menuButton.contentTintColor != secondary { menuButton.contentTintColor = secondary }
                for item in menuButton.itemArray.dropFirst() {
                    guard let action = Action(rawValue: item.tag) else { continue }
                    item.isEnabled = action == .clear ? value.hasQuery : action == .matchCase || value.hasMatches
                    item.state = action == .matchCase && value.matchCase ? .on : .off
                }
            }
        }

        @objc private func buttonAction(_ sender: NSButton) {
            guard sender.isEnabled, let action = Action(rawValue: sender.tag) else { return }
            performAction?(action)
        }

        @objc private func menuAction(_ sender: NSMenuItem) {
            guard sender.isEnabled, let action = Action(rawValue: sender.tag) else { return }
            performAction?(action)
        }
    }
}
