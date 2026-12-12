import AppKit
import SwiftUI

struct CommandPalettePrefixShortcut: Identifiable, Equatable, Sendable {
    let queryPrefix: String
    let titleKey: RuneLocalizedStringKey

    var id: String { queryPrefix }
}

enum CommandPalettePresentation {
    static let commonPrefixShortcuts = [
        CommandPalettePrefixShortcut(queryPrefix: ":po", titleKey: .pods),
        CommandPalettePrefixShortcut(queryPrefix: ":deploy", titleKey: .deployments),
        CommandPalettePrefixShortcut(queryPrefix: ":svc", titleKey: .services),
        CommandPalettePrefixShortcut(queryPrefix: ":logs", titleKey: .paletteOpenLogs),
        CommandPalettePrefixShortcut(queryPrefix: ":so", titleKey: .paletteSaveAndOpenShort),
        CommandPalettePrefixShortcut(queryPrefix: ":ns", titleKey: .namespaces)
    ]

    static func prefillQuery(for prefix: String) -> String {
        let trimmed = prefix.trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.isEmpty ? "" : "\(trimmed) "
    }

    static func prefillQuery(fromCheatSheetTitle title: String) -> String? {
        let trimmed = title.trimmingCharacters(in: .whitespacesAndNewlines)
        guard trimmed.hasPrefix(":") else { return nil }
        let prefix = trimmed.prefix { character in
            !character.isWhitespace && character != "/"
        }
        guard prefix.count > 1 else { return nil }
        return prefillQuery(for: String(prefix))
    }
}

@MainActor
final class CommandPaletteActivationGate {
    private(set) var isExecuting = false

    @discardableResult
    func perform(
        isPalettePresented: () -> Bool,
        action: () -> Void
    ) -> Bool {
        guard !isExecuting else { return false }
        isExecuting = true
        action()

        // A rejected/no-op command leaves the palette open and must not lock it.
        // A successful command closes it synchronously; keep the gate closed until
        // this view disappears so queued Return events or a double-click cannot
        // execute the same command a second time.
        if isPalettePresented() {
            isExecuting = false
        }
        return true
    }

    func reset() {
        isExecuting = false
    }
}

struct CommandPaletteView: View {
    private enum FocusTarget: Hashable {
        case input
        case results
    }

    @ObservedObject var viewModel: RuneAppViewModel
    @State private var query: String = ""
    @State private var selectedItemID: String?
    @State private var localKeyMonitor: Any?
    @State private var isPrefixHelpPresented = false
    @State private var activationGate = CommandPaletteActivationGate()
    @FocusState private var focusedTarget: FocusTarget?
    @FocusState private var prefixHelpFocusedItemID: String?
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language
    @Environment(\.dismiss) private var dismiss

    var body: some View {
        let items = viewModel.commandPaletteItems(query: query)

        VStack(alignment: .leading, spacing: RuneUILayoutMetrics.dialogSectionSpacing) {
            HStack(alignment: .top, spacing: RuneSpacing.sm) {
                VStack(alignment: .leading, spacing: RuneSpacing.tight) {
                    Text(language.text(.commandPalette))
                        .runeText(.title)
                        .accessibilityAddTraits(.isHeader)
                    Text(language.text(.paletteInstructions))
                        .runeText(.micro)
                        .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                }
                Spacer(minLength: 0)
                RuneDialogCloseButton(language.text(.paletteClose)) {
                    dismiss()
                }
            }

            HStack(spacing: RuneSpacing.inset) {
                Image(systemName: query.trimmingCharacters(in: .whitespacesAndNewlines).hasPrefix(":") ? "terminal" : "magnifyingglass")
                    .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                TextField(language.text(.paletteSearchPlaceholder), text: $query)
                    .textFieldStyle(.plain)
                    .accessibilityIdentifier("rune.command-palette.input")
                    .focused($focusedTarget, equals: .input)
                    .runeTextInputCursor()
                    .onMoveCommand { direction in
                        handleMoveCommand(direction: direction, items: items)
                    }
                    .onSubmit {
                        executePrimaryAction(items: items)
                    }
            }
            .padding(.horizontal, RuneSpacing.sm)
            .padding(.vertical, RuneSpacing.xs)
            .frame(minHeight: 44)
            .background(
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous)
                    .fill(runeThemePalette?.inset.opacity(0.94) ?? Color(nsColor: .controlBackgroundColor).opacity(0.76))
            )
            .overlay(
                RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous)
                    .strokeBorder(runeThemePalette?.stroke.opacity(0.42) ?? Color(nsColor: .separatorColor).opacity(0.20), lineWidth: 1)
            )

            ScrollView(.horizontal, showsIndicators: false) {
                HStack(spacing: RuneSpacing.xs) {
                    ForEach(CommandPalettePresentation.commonPrefixShortcuts) { shortcut in
                        prefixShortcut(shortcut)
                    }
                    fullPrefixHelpButton
                    keyboardHint()
                }
            }

            ScrollViewReader { proxy in
                ScrollView {
                    LazyVStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                        if items.isEmpty {
                            RuneContentStateView(
                                query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                                    ? .empty(
                                        title: language.text(.paletteNoCommandsFound),
                                        message: language.text(.paletteNoCommandsYet)
                                    )
                                    : .filteredEmpty(
                                        title: language.text(.paletteNoCommandsFound),
                                        message: language.text(.paletteTryAnotherNameOrPrefix)
                                    ),
                                variant: .centered,
                                action: query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                                    ? nil
                                    : RuneContentStateAction(language.text(.clearSearch), systemImage: "xmark.circle") {
                                        query = ""
                                        focusedTarget = .input
                                    }
                            )
                            .frame(maxWidth: .infinity, minHeight: 240)
                        } else {
                            ForEach(items) { item in
                                Button {
                                    selectedItemID = item.id
                                    activate {
                                        viewModel.executeCommandPaletteItem(item)
                                    }
                                } label: {
                                    HStack(spacing: RuneSpacing.inset) {
                                        Image(systemName: item.symbolName)
                                            .frame(width: 18)
                                            .foregroundStyle(runeThemePalette?.accent ?? Color.accentColor)
                                        VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                                            Text(item.title)
                                                .runeText(.headline)
                                            Text(item.subtitle)
                                                .runeText(.micro)
                                                .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                                        }
                                        Spacer()
                                    }
                                    .padding(.horizontal, RuneSpacing.xs)
                                    .padding(.vertical, RuneSpacing.tight)
                                    .frame(maxWidth: .infinity, alignment: .leading)
                                    .background(
                                        RoundedRectangle(cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius, style: .continuous)
                                            .fill(selectedItemID == item.id ? selectionFill : Color.clear)
                                    )
                                    .overlay(
                                        RoundedRectangle(cornerRadius: RuneUILayoutMetrics.interactiveRowCornerRadius, style: .continuous)
                                            .stroke(selectedItemID == item.id ? selectionStroke : Color.clear, lineWidth: 1)
                                    )
                                    .contentShape(Rectangle())
                                }
                                .buttonStyle(.plain)
                                .disabled(activationGate.isExecuting)
                                .id(item.id)
                            }
                        }
                    }
                    .padding(RuneSpacing.tight)
                }
                .focusable(true)
                .focused($focusedTarget, equals: .results)
                .background(
                    RoundedRectangle(cornerRadius: RuneUILayoutMetrics.groupedContentCornerRadius, style: .continuous)
                        .fill(runeThemePalette?.panel.opacity(0.94) ?? Color(nsColor: .controlBackgroundColor).opacity(0.72))
                )
                .overlay(
                    RoundedRectangle(cornerRadius: RuneUILayoutMetrics.groupedContentCornerRadius, style: .continuous)
                        .strokeBorder(runeThemePalette?.stroke.opacity(0.36) ?? Color(nsColor: .separatorColor).opacity(0.18), lineWidth: 1)
                )
                .onChange(of: selectedItemID) { _, newID in
                    guard let newID else { return }
                    DispatchQueue.main.async {
                        withAnimation(.easeOut(duration: 0.12)) {
                            proxy.scrollTo(newID, anchor: .center)
                        }
                    }
                }
            }

            keyboardActionBridge(items: items)
        }
        .padding(RuneUILayoutMetrics.dialogContentPadding)
        .frame(
            minWidth: RuneUILayoutMetrics.commandPaletteMinWidth,
            idealWidth: RuneUILayoutMetrics.commandPaletteIdealWidth,
            maxWidth: RuneUILayoutMetrics.commandPaletteMaxWidth,
            minHeight: RuneUILayoutMetrics.commandPaletteMinHeight,
            idealHeight: RuneUILayoutMetrics.commandPaletteIdealHeight,
            maxHeight: RuneUILayoutMetrics.commandPaletteMaxHeight
        )
        .background(runeThemePalette?.content.opacity(0.98) ?? Color(nsColor: .windowBackgroundColor).opacity(0.82))
        .runePointerCursor()
        .onAppear {
            activationGate.reset()
            let prefill = viewModel.consumeCommandPalettePrefillQuery()
            if !prefill.isEmpty {
                query = prefill
            }
            focusedTarget = .input
            selectedItemID = viewModel.commandPaletteItems(query: query).first?.id
            installLocalKeyMonitor()
        }
        .onDisappear {
            removeLocalKeyMonitor()
        }
        .onChange(of: query) { _, _ in
            let refreshedItems = viewModel.commandPaletteItems(query: query)
            selectedItemID = refreshedItems.first?.id
        }
        .onChange(of: items.map(\.id)) { _, newIDs in
            if selectedItemID == nil || !newIDs.contains(selectedItemID ?? "") {
                selectedItemID = newIDs.first
            }
        }
        .onMoveCommand { direction in
            handleMoveCommand(direction: direction, items: items)
        }
    }

    private func prefixShortcut(_ shortcut: CommandPalettePrefixShortcut) -> some View {
        let title = language.text(shortcut.titleKey)
        // English lowercases the list name mid-sentence; other languages keep
        // their own capitalization (German nouns stay capitalized).
        let inlineTitle = language == .english ? title.lowercased() : title
        return Button {
            applyPrefix(shortcut.queryPrefix)
        } label: {
            HStack(spacing: RuneSpacing.tight) {
                Text(shortcut.queryPrefix)
                    .runeText(.micro, weight: .bold, design: .monospaced)
                Text(title)
                    .runeText(.micro, weight: .medium)
            }
            .padding(.horizontal, RuneSpacing.inset)
            .padding(.vertical, RuneSpacing.tight)
            .background(runeThemePalette?.chipFill ?? Color.secondary.opacity(0.12), in: Capsule())
            .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
            .contentShape(Capsule())
        }
        .buttonStyle(.plain)
        .help(language.text(.palettePrefixHelp, ["prefix": shortcut.queryPrefix, "title": inlineTitle]))
        .accessibilityLabel(language.text(.palettePrefixAccessibilityLabel, ["prefix": shortcut.queryPrefix, "title": title]))
    }

    private var fullPrefixHelpButton: some View {
        Button {
            if !isPrefixHelpPresented {
                focusedTarget = nil
            }
            isPrefixHelpPresented.toggle()
        } label: {
            Label(language.text(.paletteAllPrefixes), systemImage: "questionmark.circle")
                .runeMinimumInteractiveTarget()
        }
        .buttonStyle(RuneToolbarButtonStyle())
        .controlSize(.small)
        .help(language.text(.paletteAllPrefixesHelp))
        .popover(isPresented: $isPrefixHelpPresented, arrowEdge: .bottom) {
            fullPrefixHelp
        }
    }

    private var fullPrefixHelp: some View {
        let prefixItems = viewModel.commandPaletteItems(query: ":")

        return VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            Text(language.text(.paletteCommandPrefixes))
                .runeText(.headline)
                .accessibilityAddTraits(.isHeader)

            ScrollView {
                LazyVStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    ForEach(prefixItems) { item in
                        Button {
                            guard let prefill = CommandPalettePresentation.prefillQuery(
                                fromCheatSheetTitle: item.title
                            ) else { return }
                            query = prefill
                            focusedTarget = .input
                            isPrefixHelpPresented = false
                        } label: {
                            HStack(spacing: RuneSpacing.inset) {
                                Image(systemName: item.symbolName)
                                    .frame(width: 18)
                                    .foregroundStyle(runeThemePalette?.accent ?? Color.accentColor)
                                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                                    Text(item.title)
                                        .runeText(.microEmphasis)
                                    Text(item.subtitle)
                                        .runeText(.micro)
                                        .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
                                }
                                Spacer(minLength: 0)
                            }
                            .padding(.horizontal, RuneSpacing.xs)
                            .padding(.vertical, RuneSpacing.tight)
                            .frame(maxWidth: .infinity, alignment: .leading)
                            .contentShape(Rectangle())
                        }
                        .buttonStyle(.plain)
                        .focused($prefixHelpFocusedItemID, equals: item.id)
                    }
                }
            }
            .frame(minHeight: 220, idealHeight: 320, maxHeight: 420)
        }
        .padding(RuneSpacing.md)
        .frame(minWidth: 320, idealWidth: 380, maxWidth: 440)
        .runePointerCursor()
        .onAppear {
            focusedTarget = nil
            DispatchQueue.main.async {
                prefixHelpFocusedItemID = prefixItems.first?.id
            }
        }
        .onDisappear {
            prefixHelpFocusedItemID = nil
            guard viewModel.state.isCommandPalettePresented else { return }
            DispatchQueue.main.async {
                focusedTarget = .input
            }
        }
    }

    private func applyPrefix(_ prefix: String) {
        query = CommandPalettePresentation.prefillQuery(for: prefix)
        focusedTarget = .input
    }

    private func keyboardHint() -> some View {
        HStack(spacing: RuneSpacing.tight) {
            Text(language.text(.paletteTabKey))
                .runeText(.micro, weight: .bold)
                .padding(.horizontal, RuneSpacing.tight)
                .padding(.vertical, RuneSpacing.xxs)
                .background(runeThemePalette?.chipFill ?? Color.secondary.opacity(0.12), in: RoundedRectangle(cornerRadius: RuneUILayoutMetrics.compactGlyphCornerRadius, style: .continuous))
            Text(language.text(.paletteKeyboardHint))
                .runeText(.micro, weight: .medium)
                .foregroundStyle(runeThemePalette?.secondaryText ?? Color.secondary)
        }
        .padding(.horizontal, RuneSpacing.xxs)
    }

    private var selectionFill: Color {
        runeThemePalette?.selectionFill ?? Color.accentColor.opacity(0.22)
    }

    private var selectionStroke: Color {
        runeThemePalette?.selectionStroke ?? Color.accentColor.opacity(0.45)
    }

    private func executePrimaryAction(items: [CommandPaletteItem]) {
        if focusedTarget == .input {
            if let selectedItemID,
               let selectedItem = items.first(where: { $0.id == selectedItemID }) {
                activate {
                    viewModel.executeCommandPaletteItem(selectedItem)
                }
                return
            }
            activate {
                viewModel.executeCommandPaletteQuery(query)
            }
            return
        }

        if let selectedItemID,
           let selectedItem = items.first(where: { $0.id == selectedItemID }) {
            activate {
                viewModel.executeCommandPaletteItem(selectedItem)
            }
            return
        }

        activate {
            viewModel.executeCommandPaletteQuery(query)
        }
    }

    private func activate(_ action: () -> Void) {
        activationGate.perform(
            isPalettePresented: { viewModel.state.isCommandPalettePresented },
            action: action
        )
    }

    @ViewBuilder
    private func keyboardActionBridge(items: [CommandPaletteItem]) -> some View {
        if !isPrefixHelpPresented {
            VStack(spacing: 0) {
                Button("") {
                    focusResults(items: items)
                }
                .keyboardShortcut(.tab, modifiers: [])

                Button("") {
                    focusedTarget = .input
                }
                .keyboardShortcut(.tab, modifiers: [.shift])

                Button("") {
                    guard focusedTarget == .results else { return }
                    executePrimaryAction(items: items)
                }
                .keyboardShortcut(.return, modifiers: [])
            }
            .frame(width: 0, height: 0)
            .opacity(0)
            .accessibilityHidden(true)
        }
    }

    private func focusResults(items: [CommandPaletteItem]) {
        focusedTarget = .results
        if selectedItemID == nil || !items.contains(where: { $0.id == selectedItemID }) {
            selectedItemID = items.first?.id
        }
    }

    private func moveSelection(direction: MoveCommandDirection, items: [CommandPaletteItem]) {
        guard !items.isEmpty else {
            selectedItemID = nil
            return
        }

        guard let currentID = selectedItemID,
              let currentIndex = items.firstIndex(where: { $0.id == currentID }) else {
            selectedItemID = items.first?.id
            return
        }

        let nextIndex: Int
        switch direction {
        case .down, .right:
            nextIndex = min(currentIndex + 1, items.count - 1)
        case .up, .left:
            nextIndex = max(currentIndex - 1, 0)
        @unknown default:
            nextIndex = currentIndex
        }

        selectedItemID = items[nextIndex].id
    }

    private func handleMoveCommand(direction: MoveCommandDirection, items: [CommandPaletteItem]) {
        guard !isPrefixHelpPresented else { return }
        switch direction {
        case .down, .up:
            if focusedTarget == .input {
                focusResults(items: items)
                return
            }
            if focusedTarget == .results {
                moveSelection(direction: direction, items: items)
                return
            }
        default:
            return
        }
    }

    private func installLocalKeyMonitor() {
        removeLocalKeyMonitor()
        localKeyMonitor = NSEvent.addLocalMonitorForEvents(matching: .keyDown) { event in
            let items = viewModel.commandPaletteItems(query: query)
            if handleLocalKeyEvent(event, items: items) {
                return nil
            }
            return event
        }
    }

    private func removeLocalKeyMonitor() {
        guard let localKeyMonitor else { return }
        NSEvent.removeMonitor(localKeyMonitor)
        self.localKeyMonitor = nil
    }

    private func handleLocalKeyEvent(_ event: NSEvent, items: [CommandPaletteItem]) -> Bool {
        guard !isPrefixHelpPresented else { return false }
        guard !activationGate.isExecuting else {
            return event.keyCode == 36 || event.keyCode == 76
        }
        let flags = event.modifierFlags.intersection(.deviceIndependentFlagsMask)
        let hasBlockingModifiers = flags.contains(.command) || flags.contains(.option) || flags.contains(.control)
        if hasBlockingModifiers {
            return false
        }

        switch event.keyCode {
        case 125: // down arrow
            handleMoveCommand(direction: .down, items: items)
            return focusedTarget == .input || focusedTarget == .results
        case 126: // up arrow
            handleMoveCommand(direction: .up, items: items)
            return focusedTarget == .input || focusedTarget == .results
        case 36, 76: // return / keypad enter
            if focusedTarget == .input || focusedTarget == .results {
                executePrimaryAction(items: items)
                return true
            }
            return false
        default:
            return false
        }
    }
}
