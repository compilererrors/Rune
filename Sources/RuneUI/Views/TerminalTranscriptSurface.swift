import AppKit
import Combine
import SwiftUI
import RuneCore
import struct RuneSharedCore.RuneLargeTextIndex
import enum RuneSharedCore.RuneTextGrowth
import struct RuneSharedUI.RuneLargeTextSurface

@MainActor
struct TerminalTranscriptSource {
    let transcripts: TerminalTranscripts
    let sessionID: String?
}

/// Holds only weak references to the mounted surface. A tab change or an
/// unmounted view falls back to rendering a fresh snapshot through SwiftUI.
@MainActor
private final class TerminalOutputTarget {
    weak var coordinator: TerminalTranscriptTextView.Coordinator?
    weak var scrollView: NSScrollView?
    var resetID: String?

    func deliver(_ text: String, for id: String) -> Bool {
        guard id == resetID, let coordinator, let scrollView, scrollView.window != nil,
              let view = scrollView.documentView as? NSTextView,
              coordinator.activeSearchHighlightRange == nil,
              coordinator.passiveSearchHighlightRanges.isEmpty else { return false }
        TerminalTranscriptTextView.updateOutput(text, in: view, scrollView: scrollView, coordinator: coordinator)
        return true
    }
}

private struct TerminalOutputSnapshot: Equatable {
    let text: String

    static func == (lhs: Self, rhs: Self) -> Bool {
        RuneTextGrowth.isSame(lhs.text, rhs.text)
    }
}

struct TerminalTranscriptSurface: View {
    private static let smallTextLimit = 250_000
    let text: String
    let height: CGFloat
    let resetID: String
    let fontSize: CGFloat
    var onPasteText: (String) -> Void = { _ in }
    var onInputSequence: (String) -> Void = { _ in }
    var onResizeGrid: (Int, Int) -> Void = { _, _ in }
    var live: TerminalTranscriptSource? = nil
    @State private var outputTarget = TerminalOutputTarget()
    @State private var outputRevision = 0
    @State private var isSearchVisible = false
    @State private var searchQuery = ""
    @State private var searchMatchCase = false
    @State private var selectedSearchMatchIndex = 0
    @State private var searchNavigationRevision = 0
    @State private var publishedRenderModel: TerminalTranscriptRenderModel?
    @State private var publishedSearchRevision = 0
    @State private var searchTask: Task<Void, Never>?
    @State private var searchLifecycleGeneration = 0
    @State private var searchWorkLane =
        RuneSingleFlightLatestPendingWorkLane<TerminalTranscriptRenderModel>()
    @State private var gridReporter = TerminalGridReporter()
    @Environment(\.accessibilityReduceMotion) private var accessibilityReduceMotion
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    private var currentText: String {
        guard let live else { return text }
        let output = live.transcripts.text(forSessionID: live.sessionID)
        return output.isEmpty ? text : output
    }

    private func outputChanges(snapshot: String, trimmed: Bool) -> AnyPublisher<Void, Never> {
        guard let live else { return Empty().eraseToAnyPublisher() }
        // Read the latest text after the write so a burst edits TextKit once.
        // Consume plain output before SwiftUI schedules a transaction. Search,
        // renderer and trimmed indicator changes still need a fresh snapshot.
        let target = outputTarget
        let id = resetID
        let sessionID = live.sessionID
        let placeholder = text
        let plain = snapshot.utf8.count <= Self.smallTextLimit && searchQuery.isEmpty
        return live.transcripts.objectWillChange
            .receive(on: DispatchQueue.main)
            .filter { [weak transcripts = live.transcripts] in
                guard let transcripts else { return false }
                let output = transcripts.text(forSessionID: sessionID)
                let latest = output.isEmpty ? placeholder : output
                if plain, latest.utf8.count <= Self.smallTextLimit,
                   trimmed == Self.hasTrimmedScrollback(latest),
                   target.deliver(latest, for: id) { return false }
                return !RuneTextGrowth.isSame(snapshot, latest)
            }
            .eraseToAnyPublisher()
    }

    var body: some View {
        let _ = outputRevision
        let text = currentText
        let shouldUseLargeTextSurface = text.utf8.count > Self.smallTextLimit
        let hasTrimmedScrollback = Self.hasTrimmedScrollback(text)
        let activeModel = publishedRenderModel.flatMap { model in
            model.isSearchNavigableSnapshot(
                for: text,
                query: searchQuery,
                matchCase: searchMatchCase
            )
                ? model
                : nil
        }
        let activeSearchIndex = activeModel?.searchIndex
        let resolvedSearchMatchIndex = activeSearchIndex?.clampedIndex(selectedSearchMatchIndex) ?? 0
        let displayedTextIndex = publishedRenderModel.flatMap { model in
            model.isRenderableSnapshot(for: text) ? model.textIndex : nil
        }
        let normalizedQuery = searchQuery.trimmingCharacters(in: .whitespacesAndNewlines)
        let largeTextScrollTargetLine: Int? = if !normalizedQuery.isEmpty {
            activeModel?.scrollTargetLine(
                selectedIndex: resolvedSearchMatchIndex,
                isPinnedToBottom: false
            )
        } else {
            nil
        }

        InspectorTextSurface(minHeight: height, role: .terminal) {
            Group {
                if shouldUseLargeTextSurface {
                    if let displayedTextIndex {
                        RuneLargeTextSurface(
                            index: displayedTextIndex,
                            placeholder: language.text(.terminalNoOutput),
                            scrollTargetLine: largeTextScrollTargetLine,
                            scrollTargetRevision: Self.largeTextSearchNavigationRevision(
                                normalizedQuery: normalizedQuery,
                                searchIndex: activeSearchIndex,
                                navigationRevision: searchNavigationRevision
                            ),
                            scrollsOnTargetLineChange: false,
                            searchMatchRanges: activeSearchIndex?.ranges ?? [],
                            selectedSearchMatchIndex: resolvedSearchMatchIndex,
                            horizontalContentInset: RuneUILayoutMetrics.inspectorDocumentHorizontalInset,
                            verticalContentInset: RuneUILayoutMetrics.inspectorDocumentVerticalInset,
                            showsLineNumbers: false,
                            fontSize: fontSize,
                            followsEnd: true
                        )
                    } else {
                        ProgressView()
                            .controlSize(.small)
                            .frame(maxWidth: .infinity, maxHeight: .infinity)
                            .accessibilityLabel(language.text(.terminalPreparingOutput))
                    }
                } else {
                    TerminalTranscriptTextView(
                        outputTarget: outputTarget,
                        resetID: resetID,
                        text: text,
                        fontSize: fontSize,
                        searchIndex: activeSearchIndex,
                        searchResultRevision: publishedSearchRevision,
                        selectedSearchMatchIndex: resolvedSearchMatchIndex,
                        searchNavigationRevision: searchNavigationRevision,
                        reduceMotion: accessibilityReduceMotion,
                        onPasteText: onPasteText,
                        onInputSequence: onInputSequence
                    )
                }
            }
                .id(resetID)
                .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
        }
        .frame(height: height)
        .background {
            GeometryReader { proxy in
                Color.clear
                    .onAppear {
                        reportGridSize(proxy.size)
                    }
                    .onChange(of: proxy.size) { _, newSize in
                        reportGridSize(newSize)
                    }
                    .onChange(of: fontSize) { _, _ in
                        reportGridSize(proxy.size)
                    }
            }
        }
        .overlay(alignment: .topTrailing) {
            if isSearchVisible {
                TerminalTranscriptSearchBar(
                    searchIndex: activeSearchIndex,
                    resolvedSearchMatchIndex: resolvedSearchMatchIndex,
                    query: $searchQuery,
                    matchCase: $searchMatchCase,
                    onPrevious: { advanceSearch(by: -1, in: activeSearchIndex) },
                    onNext: { advanceSearch(by: 1, in: activeSearchIndex) },
                    onClose: {
                        isSearchVisible = false
                        searchQuery = ""
                    }
                )
                    .padding(RuneUILayoutMetrics.inspectorOverlayInset)
            } else {
                RuneIconButton(language.text(.terminalFindInTerminal), systemImage: "magnifyingglass") {
                    isSearchVisible = true
                }
                .background(
                    RoundedRectangle(cornerRadius: RuneUILayoutMetrics.compactGlyphCornerRadius, style: .continuous)
                        .fill(Color(nsColor: .controlBackgroundColor).opacity(0.76))
                )
                .overlay(
                    RoundedRectangle(cornerRadius: RuneUILayoutMetrics.compactGlyphCornerRadius, style: .continuous)
                        .stroke(Color.primary.opacity(0.16), lineWidth: 1)
                )
                .padding(RuneUILayoutMetrics.inspectorOverlayInset)
                .keyboardShortcut("f", modifiers: [.command])
                .runePointerCursor()
            }
        }
        .overlay(alignment: .topLeading) {
            if hasTrimmedScrollback {
                RuneBadge(language.text(.terminalScrollbackTrimmed), systemImage: "scissors", tone: .warning)
                    .padding(RuneUILayoutMetrics.inspectorOverlayInset)
                    .help(language.text(.terminalScrollbackTrimmedHelp))
                    .accessibilityLabel(language.text(.terminalScrollbackTrimmed))
                    .runePointerCursor()
            }
        }
        .onChange(of: searchQuery) { _, _ in
            selectedSearchMatchIndex = 0
            searchNavigationRevision &+= 1
            scheduleSearch(debounceNanoseconds: TerminalTranscriptSearchWork.queryDebounceNanoseconds)
        }
        .onChange(of: searchMatchCase) { _, _ in
            selectedSearchMatchIndex = 0
            searchNavigationRevision &+= 1
            scheduleSearch(debounceNanoseconds: TerminalTranscriptSearchWork.queryDebounceNanoseconds)
        }
        .onReceive(outputChanges(snapshot: text, trimmed: hasTrimmedScrollback)) { _ in
            if !RuneTextGrowth.isSame(text, currentText) { outputRevision &+= 1 }
        }
        .onChange(of: TerminalOutputSnapshot(text: text)) { _, _ in
            scheduleSearch(debounceNanoseconds: TerminalTranscriptSearchWork.textDebounceNanoseconds)
        }
        .onAppear {
            scheduleSearch(debounceNanoseconds: 0)
        }
        .onDisappear {
            searchLifecycleGeneration &+= 1
            searchTask?.cancel()
            Task {
                await searchWorkLane.cancel()
            }
        }
    }

    private func advanceSearch(by delta: Int, in searchIndex: TerminalTranscriptSearchIndex?) {
        guard let searchIndex else { return }
        let resolvedSearchMatchIndex = searchIndex.clampedIndex(selectedSearchMatchIndex)
        let count = searchIndex.ranges.count
        guard count > 0 else { return }
        selectedSearchMatchIndex = (resolvedSearchMatchIndex + delta + count) % count
        searchNavigationRevision &+= 1
    }

    private func scheduleSearch(debounceNanoseconds: UInt64) {
        searchTask?.cancel()
        let requestedText = currentText
        let requestedQuery = searchQuery
        let requestedMatchCase = searchMatchCase
        let usesLargeTextSurface = requestedText.utf8.count > Self.smallTextLimit
        if !usesLargeTextSurface, requestedQuery.isEmpty {
            searchLifecycleGeneration &+= 1
            if publishedRenderModel != nil { publishedRenderModel = nil }
            return
        }
        let lifecycleGeneration = searchLifecycleGeneration
        let reusableTextIndex = publishedRenderModel.map { RuneTextGrowth.isSame($0.originalText, requestedText) } == true
            ? publishedRenderModel?.textIndex
            : nil

        let task = Task { @MainActor in
            if debounceNanoseconds > 0 {
                try? await Task.sleep(nanoseconds: debounceNanoseconds)
            }
            guard !Task.isCancelled,
                  searchLifecycleGeneration == lifecycleGeneration else {
                return
            }
            if debounceNanoseconds > 0 {
                searchTask = nil
            }

            guard let result = await searchWorkLane.submit(
                priority: .userInitiated,
                operation: {
                    try TerminalTranscriptRenderModel(
                        text: requestedText,
                        query: requestedQuery,
                        matchCase: requestedMatchCase,
                        usesLargeTextSurface: usesLargeTextSurface,
                        reusableTextIndex: reusableTextIndex,
                        cancellationCheck: { try Task.checkCancellation() }
                    )
                }
            ) else {
                return
            }

            guard searchLifecycleGeneration == lifecycleGeneration,
                  searchQuery == requestedQuery,
                  searchMatchCase == requestedMatchCase else {
                return
            }
            publishedRenderModel = result
            publishedSearchRevision &+= 1
            selectedSearchMatchIndex = result.searchIndex.clampedIndex(selectedSearchMatchIndex)
        }
        if debounceNanoseconds > 0 {
            searchTask = task
        }
    }

    private func reportGridSize(_ size: CGSize) {
        let grid = TerminalTranscriptSurface.terminalGridSize(surfaceSize: size, fontSize: fontSize)
        gridReporter.report(columns: grid.columns, rows: grid.rows, to: onResizeGrid)
    }

    static func largeTextSearchNavigationRevision(
        normalizedQuery: String,
        searchIndex: TerminalTranscriptSearchIndex?,
        navigationRevision: Int
    ) -> Int? {
        guard !normalizedQuery.isEmpty, searchIndex != nil else { return nil }
        return navigationRevision
    }

    nonisolated static func terminalGridSize(surfaceSize: CGSize, fontSize: CGFloat) -> (columns: Int, rows: Int) {
        let innerWidth = max(0, surfaceSize.width - 24)
        let innerHeight = max(0, surfaceSize.height - 20)
        let characterWidth = max(1, fontSize * 0.62)
        let lineHeight = max(1, fontSize * 1.34)
        return (
            columns: max(20, Int(innerWidth / characterWidth)),
            rows: max(4, Int(innerHeight / lineHeight))
        )
    }

    nonisolated static func hasTrimmedScrollback(_ text: String) -> Bool {
        text.hasPrefix(TerminalScrollbackRetention.truncationMarker)
    }
}

struct TerminalTranscriptSearchBar: View {
    let searchIndex: TerminalTranscriptSearchIndex?
    let resolvedSearchMatchIndex: Int
    @Binding var query: String
    @Binding var matchCase: Bool
    let onPrevious: () -> Void
    let onNext: () -> Void
    let onClose: () -> Void
    @FocusState private var isSearchFieldFocused: Bool
    @Environment(\.runeLanguage) private var language

    var body: some View {
        RuneFindBarChrome(language.text(.terminalFindControls)) {
            searchField
        } secondary: {
            navigationControls
        }
        .onExitCommand(perform: onClose)
        .onAppear {
            focusSearchField()
        }
        .onChange(of: matchCase) { _, _ in
            focusSearchField()
        }
    }

    private var searchField: some View {
        RuneInspectorControlGridRow {
            Image(systemName: "magnifyingglass")
                .foregroundStyle(.runeSecondary)
        } content: {
            TextField(language.text(.terminalFindInTerminal), text: $query)
                .textFieldStyle(RuneControlTextFieldStyle())
                .frame(
                    minWidth: RuneFindBarMetrics.minimumSearchFieldWidth,
                    idealWidth: RuneFindBarMetrics.idealSearchFieldWidth,
                    maxWidth: .infinity
                )
                .focused($isSearchFieldFocused)
                .onSubmit {
                    navigate(onNext)
                }
                .runeTextInputCursor()
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private var navigationControls: some View {
        HStack(spacing: 8) {
            Text(statusText)
                .runeText(.micro, weight: .medium)
                .foregroundStyle(.runeSecondary)
                .monospacedDigit()
                .frame(minWidth: 56, alignment: .trailing)

            RuneIconButton(
                language.text(.findPreviousMatch),
                systemImage: "chevron.up",
                isDisabled: searchIndex?.ranges.isEmpty != false,
                action: { navigate(onPrevious) }
            )

            RuneIconButton(
                language.text(.findNextMatch),
                systemImage: "chevron.down",
                isDisabled: searchIndex?.ranges.isEmpty != false,
                action: { navigate(onNext) }
            )

            RuneMatchCaseButton(isSelected: $matchCase)

            RuneIconButton(language.text(.findCloseFind), systemImage: "xmark", action: onClose)
        }
        .fixedSize(horizontal: true, vertical: false)
    }

    private var statusText: String {
        guard !query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return "" }
        guard let searchIndex else { return "…" }
        return searchIndex.statusText(selectedIndex: resolvedSearchMatchIndex, language: language)
    }

    private func navigate(_ action: () -> Void) {
        action()
        focusSearchField()
    }

    private func focusSearchField() {
        isSearchFieldFocused = true
        DispatchQueue.main.async {
            isSearchFieldFocused = true
        }
    }
}

struct TerminalTranscriptRenderModel: Equatable, Sendable {
    let originalText: String
    let query: String
    let matchCase: Bool
    let textIndex: RuneLargeTextIndex?
    let searchIndex: TerminalTranscriptSearchIndex

    init(text: String, query: String, matchCase: Bool, usesLargeTextSurface: Bool) {
        self.init(
            text: text,
            query: query,
            matchCase: matchCase,
            usesLargeTextSurface: usesLargeTextSurface,
            reusableTextIndex: nil,
            cancellationCheck: {}
        )
    }

    init(
        text: String,
        query: String,
        matchCase: Bool,
        usesLargeTextSurface: Bool,
        reusableTextIndex: RuneLargeTextIndex?,
        cancellationCheck: () throws -> Void
    ) rethrows {
        let trimmedQuery = query.trimmingCharacters(in: .whitespacesAndNewlines)
        originalText = text
        self.query = trimmedQuery
        self.matchCase = matchCase
        let shouldBuildLineIndex = usesLargeTextSurface || !trimmedQuery.isEmpty
        let textIndex: RuneLargeTextIndex?
        if !shouldBuildLineIndex {
            textIndex = nil
        } else if let reusableTextIndex, RuneTextGrowth.isSame(reusableTextIndex.text, text) {
            try cancellationCheck()
            textIndex = reusableTextIndex
        } else {
            textIndex = try RuneLargeTextIndex(
                text: text,
                cancellationCheck: cancellationCheck
            )
        }
        self.textIndex = textIndex
        self.searchIndex = try TerminalTranscriptSearchIndex(
            text: text,
            textIndex: textIndex,
            normalizedQuery: trimmedQuery,
            matchCase: matchCase,
            cancellationCheck: cancellationCheck
        )
    }

    func isCurrent(text: String, query: String, matchCase: Bool) -> Bool {
        RuneTextGrowth.isSame(originalText, text)
            && self.query == query.trimmingCharacters(in: .whitespacesAndNewlines)
            && self.matchCase == matchCase
    }

    /// Asked on the main thread with every piece of output, so the bytes
    /// are compared in one call.
    func isRenderableSnapshot(for text: String) -> Bool {
        originalText.isEmpty ? text.isEmpty : RuneTextGrowth.starts(text, with: originalText)
    }

    func isSearchNavigableSnapshot(
        for text: String,
        query: String,
        matchCase: Bool
    ) -> Bool {
        isRenderableSnapshot(for: text)
            && self.query == query.trimmingCharacters(in: .whitespacesAndNewlines)
            && self.matchCase == matchCase
    }

    func scrollTargetLine(selectedIndex: Int, isPinnedToBottom: Bool = true) -> Int? {
        if let matchLineNumber = searchIndex.matchLineNumber(selectedIndex: selectedIndex) {
            return matchLineNumber
        }
        guard isPinnedToBottom else { return nil }
        return textIndex?.lineCount
    }
}

struct TerminalTranscriptSearchIndex: Equatable, Sendable {
    let textIndex: RuneLargeTextIndex?
    let ranges: [NSRange]
    private let hasQuery: Bool

    init(text: String, query: String, matchCase: Bool) {
        let trimmedQuery = query.trimmingCharacters(in: .whitespacesAndNewlines)
        self.init(text: text, textIndex: nil, normalizedQuery: trimmedQuery, matchCase: matchCase)
    }

    init(
        text: String,
        textIndex providedTextIndex: RuneLargeTextIndex?,
        normalizedQuery trimmedQuery: String,
        matchCase: Bool
    ) {
        self.init(
            text: text,
            textIndex: providedTextIndex,
            normalizedQuery: trimmedQuery,
            matchCase: matchCase,
            cancellationCheck: {}
        )
    }

    init(
        text: String,
        textIndex providedTextIndex: RuneLargeTextIndex?,
        normalizedQuery trimmedQuery: String,
        matchCase: Bool,
        cancellationCheck: () throws -> Void
    ) rethrows {
        hasQuery = !trimmedQuery.isEmpty
        guard !trimmedQuery.isEmpty else {
            textIndex = providedTextIndex
            ranges = []
            return
        }

        let index: RuneLargeTextIndex
        if let providedTextIndex {
            try cancellationCheck()
            index = providedTextIndex
        } else {
            index = try RuneLargeTextIndex(
                text: text,
                cancellationCheck: cancellationCheck
            )
        }
        textIndex = index
        let options: NSString.CompareOptions = matchCase ? [] : [.caseInsensitive]
        ranges = try index.searchRanges(
            query: trimmedQuery,
            options: options,
            cancellationCheck: cancellationCheck
        )
    }

    func clampedIndex(_ index: Int) -> Int {
        guard !ranges.isEmpty else { return 0 }
        return min(max(index, 0), ranges.count - 1)
    }

    func statusText(selectedIndex: Int, language: RuneLanguage = .current) -> String {
        guard hasQuery else { return "" }
        guard !ranges.isEmpty else { return language.text(.findNoMatches) }
        return language.text(.matchPosition, ["index": "\(clampedIndex(selectedIndex) + 1)", "total": "\(ranges.count)"])
    }

    func matchLineNumber(selectedIndex: Int) -> Int? {
        guard let textIndex, !ranges.isEmpty else { return nil }
        return textIndex.lineNumber(
            containingUTF16Location: ranges[clampedIndex(selectedIndex)].location
        )
    }
}

private enum TerminalTranscriptSearchWork {
    static let queryDebounceNanoseconds: UInt64 = 35_000_000
    static let textDebounceNanoseconds: UInt64 = 0
}

private struct TerminalTranscriptTextView: NSViewRepresentable {
    let outputTarget: TerminalOutputTarget
    let resetID: String
    @Environment(\.runeThemePalette) private var palette
    let text: String
    let fontSize: CGFloat
    let searchIndex: TerminalTranscriptSearchIndex?
    let searchResultRevision: Int
    let selectedSearchMatchIndex: Int
    let searchNavigationRevision: Int
    let reduceMotion: Bool
    let onPasteText: (String) -> Void
    let onInputSequence: (String) -> Void

    func makeCoordinator() -> Coordinator {
        Coordinator()
    }

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = RuneScrollView(frame: .zero)
        scrollView.hasVerticalScroller = true
        scrollView.hasHorizontalScroller = true
        scrollView.autohidesScrollers = true
        scrollView.borderType = .noBorder
        scrollView.drawsBackground = false
        scrollView.automaticallyAdjustsContentInsets = false
        scrollView.scrollerInsets = NSEdgeInsets()
        scrollView.contentInsets = NSEdgeInsets()
        scrollView.horizontalScrollElasticity = .allowed
        scrollView.verticalScrollElasticity = .allowed

        // TextKit 1 with non-contiguous layout lays out only the lines on
        // screen. TextKit 2 laid out the whole transcript to size it, on every
        // tab switch, and the search highlights need the layout manager anyway.
        let textView = TerminalTranscriptInteractionTextView(usingTextLayoutManager: false)
        textView.layoutManager?.allowsNonContiguousLayout = true
        textView.onPasteText = onPasteText
        textView.onInputSequence = onInputSequence
        textView.isEditable = false
        textView.isSelectable = true
        textView.isRichText = false
        textView.importsGraphics = false
        textView.usesFindBar = true
        textView.usesFontPanel = false
        textView.allowsUndo = false
        textView.isAutomaticQuoteSubstitutionEnabled = false
        textView.isAutomaticDashSubstitutionEnabled = false
        textView.isAutomaticDataDetectionEnabled = false
        textView.isAutomaticLinkDetectionEnabled = false
        textView.isAutomaticSpellingCorrectionEnabled = false
        textView.isAutomaticTextCompletionEnabled = false
        textView.isGrammarCheckingEnabled = false
        textView.isContinuousSpellCheckingEnabled = false
        textView.isHorizontallyResizable = true
        textView.isVerticallyResizable = true
        textView.minSize = .zero
        textView.maxSize = NSSize(width: CGFloat.greatestFiniteMagnitude, height: CGFloat.greatestFiniteMagnitude)
        textView.autoresizingMask = [.width, .height]
        textView.textContainerInset = NSSize(
            width: RuneUILayoutMetrics.inspectorDocumentHorizontalInset,
            height: RuneUILayoutMetrics.inspectorDocumentVerticalInset
        )
        textView.backgroundColor = .clear
        textView.drawsBackground = false
        textView.font = terminalFont
        textView.textColor = palette.map { NSColor($0.foreground) } ?? .labelColor

        if let container = textView.textContainer {
            container.widthTracksTextView = false
            container.heightTracksTextView = false
            container.containerSize = NSSize(
                width: CGFloat.greatestFiniteMagnitude,
                height: CGFloat.greatestFiniteMagnitude
            )
            container.lineFragmentPadding = 0
        }

        textView.string = text
        // The first update then finds the font, colour and text applied
        // already, instead of restyling and comparing the whole transcript.
        context.coordinator.lastFontSize = fontSize
        context.coordinator.lastTextColor = textView.textColor
        context.coordinator.displayedText = text
        context.coordinator.lineBreakCount = Self.lineBreaks(in: text.utf8)
        scrollView.documentView = textView
        Self.applyDocumentHeight(to: textView, coordinator: context.coordinator)
        // The clip view has no final size until the first layout pass.
        DispatchQueue.main.async { [weak scrollView, weak coordinator = context.coordinator] in
            guard let scrollView, scrollView.window != nil, let coordinator,
                  coordinator.activeSearchHighlightRange == nil,
                  scrollView.contentView.bounds.minY == 0 else { return }
            scrollView.layoutSubtreeIfNeeded()
            guard let view = scrollView.documentView as? NSTextView else { return }
            Self.applyDocumentHeight(to: view, coordinator: coordinator)
            Self.followEnd(in: scrollView)
        }
        return scrollView
    }

    /// Only the lines on screen are laid out, and AppKit guesses how tall the
    /// rest is: the scroll bar's knob then changed size and place under the
    /// pointer. No line wraps and all are as high, so the height is known.
    private static func applyDocumentHeight(to textView: NSTextView, coordinator: Coordinator) {
        guard let layoutManager = textView.layoutManager, let font = textView.font else { return }
        let height = CGFloat(coordinator.lineBreakCount + 1) * layoutManager.defaultLineHeight(for: font)
            + textView.textContainerInset.height * 2
        let previous = textView.minSize.height
        guard previous != height else { return }
        textView.minSize = NSSize(width: 0, height: height)
        // Taller text needs the room now; a cleared shell gives it back.
        if textView.frame.height < height || height < previous {
            let visible = textView.enclosingScrollView?.contentSize.height ?? 0
            textView.setFrameSize(NSSize(width: textView.frame.width, height: max(height, visible)))
        }
    }

    private static func lineBreaks(in text: some Sequence<UInt8>) -> Int {
        text.reduce(into: 0) { count, byte in if byte == 0x0A { count += 1 } }
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        guard let textView = scrollView.documentView as? NSTextView else { return }
        if let terminalTextView = textView as? TerminalTranscriptInteractionTextView {
            terminalTextView.onPasteText = onPasteText
            terminalTextView.onInputSequence = onInputSequence
        }
        let coordinator = context.coordinator
        let textColor = palette.map { NSColor($0.foreground) } ?? .labelColor
        if coordinator.lastTextColor != textColor {
            coordinator.lastTextColor = textColor
            textView.textColor = textColor
        }
        updateFontIfNeeded(in: textView, coordinator: coordinator)
        Self.applyDocumentHeight(to: textView, coordinator: coordinator)

        if let container = textView.textContainer {
            let contentSize = NSSize(
                width: CGFloat.greatestFiniteMagnitude,
                height: CGFloat.greatestFiniteMagnitude
            )
            if container.containerSize != contentSize {
                container.containerSize = contentSize
            }
        }

        outputTarget.scrollView = scrollView
        outputTarget.coordinator = coordinator
        outputTarget.resetID = resetID
        Self.updateOutput(text, in: textView, scrollView: scrollView, coordinator: coordinator) {
            clearSearchHighlights(in: textView, coordinator: coordinator)
        } highlight: {
            applySearchHighlights(in: textView, coordinator: coordinator)
        }
    }

    static func updateOutput(
        _ text: String, in textView: NSTextView, scrollView: NSScrollView, coordinator: Coordinator,
        clear: () -> Void = {}, highlight: () -> Bool = { false }
    ) {
        let displayed = coordinator.displayedText ?? textView.string
        if !RuneTextGrowth.isSame(displayed, text) {
            let shouldStickToBottom = isNearBottom(scrollView)
            clear()
            if let textStorage = textView.textStorage,
               !displayed.isEmpty,
               text.utf8.count > displayed.utf8.count,
               RuneTextGrowth.starts(text, with: displayed) {
                // Output appends: add only the new text, styled like the rest.
                let suffix = String(decoding: text.utf8.dropFirst(displayed.utf8.count), as: UTF8.self)
                textStorage.append(
                    NSAttributedString(
                        string: suffix,
                        attributes: [
                            .font: textView.font ?? NSFont.monospacedSystemFont(ofSize: coordinator.lastFontSize ?? 12, weight: .regular),
                            .foregroundColor: coordinator.lastTextColor ?? NSColor.labelColor
                        ]
                    )
                )
                coordinator.lineBreakCount += Self.lineBreaks(in: suffix.utf8)
            } else {
                textView.string = text
                coordinator.lineBreakCount = Self.lineBreaks(in: text.utf8)
            }
            coordinator.displayedText = text
            Self.applyDocumentHeight(to: textView, coordinator: coordinator)
            let hasActiveSearchMatch = highlight()
            if shouldStickToBottom, !hasActiveSearchMatch {
                followEnd(in: scrollView)
            }
        } else {
            _ = highlight()
        }
    }

    // Non-contiguous TextKit layout estimates the position of an offscreen
    // character. Use the same measured document height as the scrollbar.
    private static func followEnd(in scrollView: NSScrollView) {
        guard let document = scrollView.documentView else { return }
        let clip = scrollView.contentView
        let y = max(0, document.frame.maxY - clip.bounds.height)
        guard y != clip.bounds.minY else { return }
        clip.scroll(to: NSPoint(x: clip.bounds.minX, y: y))
        // Laying out the previously unseen tail can revise TextKit's estimate.
        if document.frame.maxY != y + clip.bounds.height {
            clip.scroll(to: NSPoint(x: clip.bounds.minX, y: max(0, document.frame.maxY - clip.bounds.height)))
        }
        scrollView.reflectScrolledClipView(clip)
    }

    private static func isNearBottom(_ scrollView: NSScrollView) -> Bool {
        guard let documentView = scrollView.documentView else { return true }
        let clipBounds = scrollView.contentView.bounds
        let maxOffset = max(0, documentView.frame.maxY - clipBounds.height)
        return maxOffset - clipBounds.origin.y < 28
    }

    @discardableResult
    private func applySearchHighlights(
        in textView: NSTextView,
        coordinator: Coordinator
    ) -> Bool {
        guard let storage = textView.textStorage,
              let layoutManager = textView.layoutManager else {
            return false
        }
        guard let searchIndex else {
            clearSearchHighlights(in: textView, coordinator: coordinator)
            return false
        }

        if coordinator.appliedSearchResultRevision != searchResultRevision {
            clearSearchHighlights(in: textView, coordinator: coordinator)
            coordinator.appliedSearchResultRevision = searchResultRevision

            let passiveRanges = searchIndex.ranges.prefix(Coordinator.passiveHighlightLimit)
            coordinator.passiveSearchHighlightRanges.reserveCapacity(passiveRanges.count)
            for range in passiveRanges where NSMaxRange(range) <= storage.length {
                applyPassiveSearchHighlight(range, layoutManager: layoutManager)
                coordinator.passiveSearchHighlightRanges.append(range)
            }
        }

        guard !searchIndex.ranges.isEmpty else {
            coordinator.activeSearchHighlightRange = nil
            coordinator.lastCenteredNavigationRevision = searchNavigationRevision
            return false
        }

        let activeIndex = searchIndex.clampedIndex(selectedSearchMatchIndex)
        let activeRange = searchIndex.ranges[activeIndex]
        guard NSMaxRange(activeRange) <= storage.length else { return false }

        if coordinator.activeSearchHighlightRange != activeRange {
            if let previousRange = coordinator.activeSearchHighlightRange {
                removeSearchHighlightAttributes(previousRange, layoutManager: layoutManager)
                if coordinator.passiveSearchHighlightRanges.contains(previousRange) {
                    applyPassiveSearchHighlight(previousRange, layoutManager: layoutManager)
                }
            }
            applyActiveSearchHighlight(activeRange, layoutManager: layoutManager)
            coordinator.activeSearchHighlightRange = activeRange
        }

        let shouldCenter =
            coordinator.lastCenteredNavigationRevision != searchNavigationRevision
        if shouldCenter {
            coordinator.lastCenteredNavigationRevision = searchNavigationRevision
            centerSearchRange(activeRange, in: textView, animated: !reduceMotion)
        }
        return true
    }

    private func clearSearchHighlights(in textView: NSTextView, coordinator: Coordinator) {
        guard let layoutManager = textView.layoutManager else {
            coordinator.resetSearchHighlights()
            return
        }
        let textLength = textView.textStorage?.length ?? 0
        for range in coordinator.passiveSearchHighlightRanges where NSMaxRange(range) <= textLength {
            removeSearchHighlightAttributes(range, layoutManager: layoutManager)
        }
        if let activeRange = coordinator.activeSearchHighlightRange,
           NSMaxRange(activeRange) <= textLength,
           !coordinator.passiveSearchHighlightRanges.contains(activeRange) {
            removeSearchHighlightAttributes(activeRange, layoutManager: layoutManager)
        }
        coordinator.resetSearchHighlights()
    }

    private func applyPassiveSearchHighlight(_ range: NSRange, layoutManager: NSLayoutManager) {
        let highlightColor = NSColor.systemYellow.withAlphaComponent(0.56)
        layoutManager.addTemporaryAttributes([
            .backgroundColor: highlightColor,
            .underlineColor: NSColor.systemYellow,
            .underlineStyle: NSUnderlineStyle.single.rawValue
        ], forCharacterRange: range)
    }

    private func applyActiveSearchHighlight(_ range: NSRange, layoutManager: NSLayoutManager) {
        layoutManager.addTemporaryAttributes([
            .backgroundColor: NSColor.selectedContentBackgroundColor.withAlphaComponent(0.90),
            .foregroundColor: NSColor.selectedTextColor,
            .underlineColor: NSColor.selectedTextColor,
            .underlineStyle: NSUnderlineStyle.thick.rawValue
        ], forCharacterRange: range)
    }

    private func removeSearchHighlightAttributes(_ range: NSRange, layoutManager: NSLayoutManager) {
        layoutManager.removeTemporaryAttribute(.backgroundColor, forCharacterRange: range)
        layoutManager.removeTemporaryAttribute(.foregroundColor, forCharacterRange: range)
        layoutManager.removeTemporaryAttribute(.underlineColor, forCharacterRange: range)
        layoutManager.removeTemporaryAttribute(.underlineStyle, forCharacterRange: range)
    }

    private func centerSearchRange(_ activeRange: NSRange, in textView: NSTextView, animated: Bool) {
        guard let layoutManager = textView.layoutManager,
              let textContainer = textView.textContainer,
              let scrollView = textView.enclosingScrollView else {
            textView.scrollRangeToVisible(activeRange)
            return
        }

        layoutManager.ensureLayout(forCharacterRange: activeRange)
        let glyphRange = layoutManager.glyphRange(
            forCharacterRange: activeRange,
            actualCharacterRange: nil
        )
        guard glyphRange.location < layoutManager.numberOfGlyphs else {
            textView.scrollRangeToVisible(activeRange)
            return
        }

        var targetRect = layoutManager.boundingRect(forGlyphRange: glyphRange, in: textContainer)
        let textOrigin = textView.textContainerOrigin
        targetRect.origin.x += textOrigin.x
        targetRect.origin.y += textOrigin.y

        let clipView = scrollView.contentView
        let visibleBounds = clipView.bounds
        let documentBounds = scrollView.documentView?.bounds ?? textView.bounds
        var targetOrigin = visibleBounds.origin
        targetOrigin.y = targetRect.midY - visibleBounds.height / 2
        if targetRect.minX < visibleBounds.minX || targetRect.maxX > visibleBounds.maxX {
            targetOrigin.x = targetRect.midX - visibleBounds.width / 2
        }
        targetOrigin.x = min(
            max(documentBounds.minX, targetOrigin.x),
            max(documentBounds.minX, documentBounds.maxX - visibleBounds.width)
        )
        targetOrigin.y = min(
            max(documentBounds.minY, targetOrigin.y),
            max(documentBounds.minY, documentBounds.maxY - visibleBounds.height)
        )

        if animated, textView.window != nil {
            NSAnimationContext.runAnimationGroup { context in
                context.duration = 0.10
                clipView.animator().setBoundsOrigin(targetOrigin)
            }
        } else {
            clipView.scroll(to: targetOrigin)
        }
        scrollView.reflectScrolledClipView(clipView)
    }

    final class Coordinator {
        static let passiveHighlightLimit = 4_096

        var appliedSearchResultRevision: Int?
        var passiveSearchHighlightRanges: [NSRange] = []
        var activeSearchHighlightRange: NSRange?
        var lastCenteredNavigationRevision: Int?
        var lastFontSize: CGFloat?
        /// The colour last applied to the whole transcript. Setting
        /// `textColor` re-styles every character, so it is set only when the
        /// theme's colour actually changes, never per update.
        var lastTextColor: NSColor?
        /// The text the view shows, so an update compares strings that share
        /// storage (cheap) instead of bridging the whole NSTextView string.
        var displayedText: String?
        /// Line breaks in `displayedText`, counted as the text arrives.
        var lineBreakCount = 0

        func resetSearchHighlights() {
            appliedSearchResultRevision = nil
            passiveSearchHighlightRanges.removeAll(keepingCapacity: true)
            activeSearchHighlightRange = nil
        }
    }

    private var terminalFont: NSFont {
        NSFont.monospacedSystemFont(ofSize: fontSize, weight: .regular)
    }

    private func updateFontIfNeeded(in textView: NSTextView, coordinator: Coordinator) {
        guard coordinator.lastFontSize != fontSize else { return }
        coordinator.lastFontSize = fontSize
        let font = terminalFont
        textView.font = font
        if let storage = textView.textStorage {
            storage.addAttribute(.font, value: font, range: NSRange(location: 0, length: storage.length))
        }
        textView.needsLayout = true
    }
}

private final class TerminalTranscriptInteractionTextView: NSTextView, RuneKeyboardTypingSurface, RuneTerminalInputSurface {
    var onPasteText: ((String) -> Void)?
    var onInputSequence: ((String) -> Void)?

    override var acceptsFirstResponder: Bool {
        true
    }

    override func resetCursorRects() {
        if !resetTextCursorRectsAroundScrollers() {
            super.resetCursorRects()
        }
    }

    override func mouseMoved(with event: NSEvent) {
        guard !isPointerOverReachableScroller(event) else {
            NSCursor.arrow.set()
            return
        }
        super.mouseMoved(with: event)
    }

    override func cursorUpdate(with event: NSEvent) {
        guard !isPointerOverReachableScroller(event) else {
            NSCursor.arrow.set()
            return
        }
        super.cursorUpdate(with: event)
    }

    override func keyDown(with event: NSEvent) {
        guard let sequence = Self.terminalInputSequence(for: event) else {
            super.keyDown(with: event)
            return
        }
        onInputSequence?(sequence)
    }

    static func terminalInputSequence(for event: NSEvent) -> String? {
        TerminalKeyEncoding.sequence(for: event)
    }

    override func performKeyEquivalent(with event: NSEvent) -> Bool {
        let flags = event.modifierFlags.intersection(.deviceIndependentFlagsMask)
        guard flags.contains(.command),
              let key = event.charactersIgnoringModifiers?.lowercased() else {
            return super.performKeyEquivalent(with: event)
        }

        switch key {
        case "a":
            selectAll(nil)
            return true
        case "c":
            guard selectedRange().length > 0 else { return false }
            copy(nil)
            return true
        case "v":
            guard let paste = NSPasteboard.general.string(forType: .string),
                  !paste.isEmpty else {
                return false
            }
            onPasteText?(paste)
            return true
        default:
            return super.performKeyEquivalent(with: event)
        }
    }

    override func paste(_ sender: Any?) {
        guard let paste = NSPasteboard.general.string(forType: .string),
              !paste.isEmpty else {
            NSSound.beep()
            return
        }
        onPasteText?(paste)
    }

    override func menu(for event: NSEvent) -> NSMenu? {
        let menu = NSMenu()
        let language = RuneLanguage.current
        let hasSelection = selectedRange().length > 0
        let hasPasteText = NSPasteboard.general.string(forType: .string)?.isEmpty == false

        let copyItem = NSMenuItem(title: language.text(.copy), action: #selector(NSText.copy(_:)), keyEquivalent: "")
        copyItem.target = self
        copyItem.isEnabled = hasSelection
        menu.addItem(copyItem)

        let pasteItem = NSMenuItem(title: language.text(.terminalPasteToPrompt), action: #selector(paste(_:)), keyEquivalent: "")
        pasteItem.target = self
        pasteItem.isEnabled = hasPasteText && onPasteText != nil
        menu.addItem(pasteItem)

        menu.addItem(.separator())

        let selectAllItem = NSMenuItem(title: language.text(.selectAll), action: #selector(NSText.selectAll(_:)), keyEquivalent: "")
        selectAllItem.target = self
        selectAllItem.isEnabled = !string.isEmpty
        menu.addItem(selectAllItem)

        let clearSelectionItem = NSMenuItem(title: language.text(.clearSelection), action: #selector(clearSelection(_:)), keyEquivalent: "")
        clearSelectionItem.target = self
        clearSelectionItem.isEnabled = hasSelection
        menu.addItem(clearSelectionItem)

        return menu
    }

    @objc private func clearSelection(_ sender: Any?) {
        setSelectedRange(NSRange(location: selectedRange().location, length: 0))
    }
}

/// Tells the shell its grid size once a resize settles. While a pane is
/// dragged the size changes every frame; resizing the emulator, re-rendering
/// the transcript and messaging the pod on each of those made the drag lag.
/// A reference, so a changing size never re-renders the surface itself.
@MainActor
final class TerminalGridReporter {
    static let settleDelay: Duration = .milliseconds(150)

    private var lastReported: (columns: Int, rows: Int)?
    private var pending: Task<Void, Never>?

    func report(columns: Int, rows: Int, to onResize: @escaping (Int, Int) -> Void) {
        pending?.cancel()
        pending = nil
        guard lastReported?.columns != columns || lastReported?.rows != rows else { return }
        // The first size is the one the shell starts with: report it now.
        guard lastReported != nil else {
            lastReported = (columns, rows)
            onResize(columns, rows)
            return
        }
        pending = Task { @MainActor [weak self] in
            try? await Task.sleep(for: Self.settleDelay)
            guard let self, !Task.isCancelled else { return }
            pending = nil
            lastReported = (columns, rows)
            onResize(columns, rows)
        }
    }
}
