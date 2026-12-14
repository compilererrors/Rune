import AppKit
import SwiftUI

/// Keep the native controls alive while queries alternate between pending and current results.
/// The view always receives the latest action closure, including after a resource change.
/// One view holds both forms and shows the one its width fits, so resizing
/// a pane never creates or tears down controls.
struct ResourceLogSearchAccessories: NSViewRepresentable {
    enum Action: Int {
        case clear, matchCase, previous, next, jump
        case regex, highlightMatches, showMatchingLines, hideMatchingLines

        /// The line filter a menu action picks.
        var lineFilter: ResourceLogLineFilterMode? {
            switch self {
            case .highlightMatches: .highlight
            case .showMatchingLines: .showMatching
            case .hideMatchingLines: .hideMatching
            default: nil
            }
        }

        static let lineFilterActions: [Action] = [.highlightMatches, .showMatchingLines, .hideMatchingLines]
    }

    /// Clear, match case, regex and the line filter, a divider, the match
    /// count, previous and next.
    static let regularWidth: CGFloat = 6 * RuneUILayoutMetrics.iconButtonSize + ResourceLogsLayoutMetrics.searchMatchStatusWidth + 12
    /// Previous and next stay visible in the compact form too; the options
    /// move into its menu.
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
    var usesRegex = false
    var lineFilter: ResourceLogLineFilterMode = .highlight
    /// Explains the status, such as why a pattern cannot be used.
    var statusHelp: String? = nil
    /// A shorter status for the compact form, when the full one would not fit.
    var compactStatus: String? = nil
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
        /// The compact form's options menu.
        private(set) var menuButton: NSPopUpButton?
        /// The regular form's line filter menu.
        private(set) var lineFilterButton: NSPopUpButton?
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
                let menu = makePullDown(
                    frame: NSRect(x: compactStatusWidth + 2 * step, y: 0, width: unit, height: unit),
                    symbol: "ellipsis.circle",
                    actions: [.clear, .matchCase, .regex, nil] + Action.lineFilterActions
                )
                menu.setAccessibilityIdentifier("resource-log-search-compact-controls")
                menuButton = menu
            } else {
                for (action, symbol, x) in [
                    (Action.clear, "xmark.circle.fill", CGFloat(0)),
                    (.matchCase, "textformat", unit + 2),
                    (.regex, nil, 2 * unit + 2),
                    (.previous, "chevron.up", 4 * unit + statusWidth + 12),
                    (.next, "chevron.down", 5 * unit + statusWidth + 12)
                ] {
                    let button = NSButton(title: "", target: nil, action: nil)
                    configure(button, action: action, label: "", symbol: symbol)
                    button.frame = NSRect(x: x, y: 0, width: unit, height: unit)
                }
                if let regex = buttons[.regex] {
                    // ".*", the regular expression mark Xcode and VS Code use.
                    regex.attributedTitle = Self.regexTitle(color: .secondaryLabelColor)
                    regex.setAccessibilityIdentifier("resource-log-search-regex")
                }
                let filter = makePullDown(
                    frame: NSRect(x: 3 * unit + 2, y: 0, width: unit, height: unit),
                    symbol: "line.3.horizontal.decrease",
                    actions: Action.lineFilterActions
                )
                filter.wantsLayer = true
                filter.layer?.cornerRadius = RuneUILayoutMetrics.compactGlyphCornerRadius
                filter.setAccessibilityIdentifier("resource-log-search-line-filter")
                lineFilterButton = filter
                let separator = NSBox(frame: NSRect(x: 4 * unit + 6, y: (unit - 16) / 2, width: 1, height: 16))
                separator.boxType = .separator
                addSubview(separator)
                configure(statusButton, action: .jump, label: "", symbol: nil)
                statusButton.frame = NSRect(x: 4 * unit + 12, y: 0, width: statusWidth, height: unit)
            }
            statusButton.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
            statusButton.alignment = .right
            (statusButton.cell as? NSButtonCell)?.lineBreakMode = .byTruncatingMiddle
            statusButton.setAccessibilityIdentifier("resource-log-search-match-status")
            applyLabels(RuneLanguage.current)
        }

        private static func regexTitle(color: NSColor) -> NSAttributedString {
            NSAttributedString(string: ".*", attributes: [
                .foregroundColor: color,
                .font: NSFont.monospacedSystemFont(ofSize: 11, weight: .bold)
            ])
        }

        /// A borderless pull-down showing `symbol`; nil in `actions` is a divider.
        private func makePullDown(frame: NSRect, symbol: String, actions: [Action?]) -> NSPopUpButton {
            let menu = NSPopUpButton(frame: frame, pullsDown: true)
            menu.isBordered = false
            menu.imagePosition = .imageOnly
            (menu.cell as? NSPopUpButtonCell)?.arrowPosition = .noArrow
            menu.menu?.autoenablesItems = false
            menu.addItem(withTitle: "")
            menu.item(at: 0)?.image = NSImage(systemSymbolName: symbol, accessibilityDescription: nil)?
                .withSymbolConfiguration(.init(pointSize: 11, weight: .semibold))
            for action in actions {
                guard let action else {
                    menu.menu?.addItem(.separator())
                    continue
                }
                let item = NSMenuItem(title: "", action: #selector(menuAction(_:)), keyEquivalent: "")
                item.tag = action.rawValue
                item.target = self
                menu.menu?.addItem(item)
            }
            addSubview(menu)
            return menu
        }

        /// Names the controls in `language`; again whenever it changes.
        private func applyLabels(_ language: RuneLanguage) {
            guard labelLanguage != language else { return }
            labelLanguage = language
            let labels: [Action: String] = [
                .clear: language.text(compact ? .logsClearSearch : .logsClearLogSearch),
                .matchCase: language.text(.matchCase),
                .regex: language.text(.logsRegularExpression),
                .previous: language.text(.findPreviousMatch),
                .next: language.text(.findNextMatch),
                .jump: language.text(.logsSearchMatchPosition),
                .highlightMatches: language.text(.logsHighlightMatches),
                .showMatchingLines: language.text(.logsShowMatchingLines),
                .hideMatchingLines: language.text(.logsHideMatchingLines)
            ]
            for (action, button) in buttons {
                button.setAccessibilityLabel(labels[action])
                button.toolTip = labels[action]
            }
            statusButton.toolTip = language.text(.logsGoToMatchNumber)
            for pullDown in [menuButton, lineFilterButton].compactMap({ $0 }) {
                for item in pullDown.itemArray.dropFirst() where !item.isSeparatorItem {
                    guard let action = Action(rawValue: item.tag) else { continue }
                    item.title = labels[action] ?? ""
                }
            }
            if let menuButton {
                menuButton.item(at: 0)?.title = language.text(.logsSearchOptions)
                menuButton.setAccessibilityLabel(language.text(.logsSearchOptionsAccessibility))
                menuButton.toolTip = language.text(.logsSearchOptions)
            }
            if let lineFilterButton {
                lineFilterButton.item(at: 0)?.title = language.text(.logsLineFilter)
                lineFilterButton.setAccessibilityLabel(language.text(.logsLineFilter))
                lineFilterButton.toolTip = language.text(.logsLineFilterHelp)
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

        private static func isEnabled(_ action: Action, for value: ResourceLogSearchAccessories) -> Bool {
            switch action {
            case .clear: value.hasQuery
            case .previous, .next, .jump: value.hasMatches
            case .matchCase, .regex, .highlightMatches, .showMatchingLines, .hideMatchingLines: true
            }
        }

        private static func isOn(_ action: Action, for value: ResourceLogSearchAccessories) -> Bool {
            switch action {
            case .matchCase: value.matchCase
            case .regex: value.usesRegex
            default: action.lineFilter.map { $0 == value.lineFilter } ?? false
            }
        }

        func update(from value: ResourceLogSearchAccessories, language: RuneLanguage = .current) {
            applyLabels(language)
            performAction = value.action
            let secondary = NSColor(value.palette?.secondaryText ?? Color(nsColor: RuneThemeContrast.nativeInk(.secondaryLabelColor)))
            let muted = NSColor(value.palette?.mutedText ?? Color(nsColor: RuneThemeContrast.nativeInk(.secondaryLabelColor)))
            let accent = NSColor(value.palette?.accent ?? Color(nsColor: RuneThemeContrast.nativeInk(.controlAccentColor)))
            for (action, button) in buttons {
                let enabled = Self.isEnabled(action, for: value)
                if button.isEnabled != enabled { button.isEnabled = enabled }
                let tint = action == .jump ? NSColor(value.statusColor)
                    : Self.isOn(action, for: value) ? accent : enabled ? secondary : muted
                if button.contentTintColor != tint { button.contentTintColor = tint }
            }
            if let clear = buttons[.clear], clear.isHidden == value.hasQuery { clear.isHidden = !value.hasQuery }
            if let match = buttons[.matchCase] {
                match.toolTip = value.matchCaseHelp
                showToggleState(match, isOn: value.matchCase, accent: accent, language: language)
            }
            if let regex = buttons[.regex] {
                showToggleState(regex, isOn: value.usesRegex, accent: accent, language: language)
                let title = Self.regexTitle(color: value.usesRegex ? accent : secondary)
                if regex.attributedTitle != title { regex.attributedTitle = title }
            }
            if let lineFilterButton {
                let isFiltering = value.lineFilter != .highlight
                let tint = isFiltering ? accent : secondary
                if lineFilterButton.contentTintColor != tint { lineFilterButton.contentTintColor = tint }
                lineFilterButton.layer?.backgroundColor = isFiltering ? accent.withAlphaComponent(0.16).cgColor : nil
                let selected = lineFilterButton.itemArray.first { $0.tag == Self.filterAction(value.lineFilter).rawValue }?.title
                lineFilterButton.setAccessibilityValue(selected)
            }
            let statusInk = NSColor(value.statusColor)
            let status = compact ? value.compactStatus ?? value.status : value.status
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
            for pullDown in [menuButton, lineFilterButton].compactMap({ $0 }) {
                if pullDown === menuButton, pullDown.contentTintColor != secondary { pullDown.contentTintColor = secondary }
                for item in pullDown.itemArray.dropFirst() where !item.isSeparatorItem {
                    guard let action = Action(rawValue: item.tag) else { continue }
                    item.isEnabled = Self.isEnabled(action, for: value)
                    item.state = Self.isOn(action, for: value) ? .on : .off
                }
            }
        }

        private static func filterAction(_ mode: ResourceLogLineFilterMode) -> Action {
            switch mode {
            case .highlight: .highlightMatches
            case .showMatching: .showMatchingLines
            case .hideMatching: .hideMatchingLines
            }
        }

        private func showToggleState(_ button: NSButton, isOn: Bool, accent: NSColor, language: RuneLanguage) {
            button.setAccessibilityValue(language.text(isOn ? .logsToggleOn : .logsToggleOff))
            button.wantsLayer = true
            button.layer?.cornerRadius = RuneUILayoutMetrics.compactGlyphCornerRadius
            button.layer?.backgroundColor = isOn ? accent.withAlphaComponent(0.16).cgColor : nil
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
