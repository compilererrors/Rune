import AppKit
import SwiftUI
import RuneCore
import RuneSharedCore

struct AppKitManifestTextView: NSViewRepresentable {
    enum ContentStyle: Sendable {
        case yaml
        case describe
        case plainText
        case ansiLogs
    }

    @Binding var text: String
    var isEditable: Bool
    var resetScrollOnExternalChange = false
    var contentStyle: ContentStyle = .plainText
    var externalValidationIssues: [YAMLValidationIssue] = []
    var navigationRequest: YAMLTextNavigationRequest?
    var showsLineNumbers = false
    var searchQuery = ""
    var searchMatchCase = false
    var selectedSearchMatchIndex = 0
    var searchMatchRanges: [NSRange]?
    var searchNavigationRevision = 0
    /// Logs: a faint band behind error and warning lines.
    var tintsLogLevels = false
    /// A followed log: stays at its end while lines are added, until someone
    /// scrolls away from it.
    var followsEnd = false
    var editorRestorationRequest: ResourceYAMLEditorRestorationRequest?
    var onEditorEdit: ((String, ResourceYAMLEditorPresentation?) -> Void)?
    var onUndoCommand: (() -> Void)?
    @RuneSetting(RuneSettingsKeys.yamlShowsHiddenCharacters) private var yamlMarkers = false
    @RuneSetting(RuneSettingsKeys.describeShowsHiddenCharacters) private var describeMarkers = false
    @RuneSetting(RuneSettingsKeys.terminalFontSize) private var appFontSize = RuneSettingsKeys.terminalFontSizeDefault
    @Environment(\.runeResolvedTheme) private var resolvedTheme

    final class Coordinator: NSObject, NSTextViewDelegate {
        var parent: AppKitManifestTextView
        var isUpdatingFromSwiftUI = false
        var appliedEditorRestorationSequence: UInt64?

        init(parent: AppKitManifestTextView) {
            self.parent = parent
        }

        func textDidChange(_ notification: Notification) {
            guard !isUpdatingFromSwiftUI,
                  let textView = notification.object as? PlainManifestTextView
            else { return }

            let presentation = textView.consumePendingEditPresentation()
            // The very same string the text view holds, so updateNSView's
            // comparison with it is instant instead of a scan of the document.
            if let onEditorEdit = parent.onEditorEdit {
                onEditorEdit(textView.representedText, presentation)
            } else {
                parent.text = textView.representedText
            }
        }
    }

    func makeCoordinator() -> Coordinator {
        Coordinator(parent: self)
    }

    func sizeThatFits(_ proposal: ProposedViewSize, nsView: NSScrollView, context: Context) -> CGSize? {
        RuneRepresentableSizing.filling(proposal)
    }

    func makeNSView(context: Context) -> NSScrollView {
        let scrollView = ManifestTextScrollView(frame: .zero)
        scrollView.hasVerticalScroller = true
        scrollView.hasHorizontalScroller = true
        // Keep the clip size independent of the text. With legacy scroll bars
        // an auto-hide transition inside NSTextView layout retiles the clip,
        // invalidating SwiftUI's constraints during the same window pass.
        scrollView.autohidesScrollers = false
        scrollView.borderType = .noBorder
        scrollView.drawsBackground = false
        scrollView.automaticallyAdjustsContentInsets = false
        scrollView.scrollerInsets = NSEdgeInsets()
        scrollView.contentInsets = NSEdgeInsets()
        scrollView.horizontalScrollElasticity = .allowed
        scrollView.verticalScrollElasticity = .allowed

        let textView = PlainManifestTextView(frame: .zero)
        textView.onUndoCommand = onUndoCommand
        textView.configure(
            isEditable: isEditable,
            fontSize: clampedFontSize,
            contentStyle: contentStyle,
            externalValidationIssues: externalValidationIssues,
            showsLineNumbers: showsLineNumbers,
            manifestTheme: resolvedTheme
        )
        textView.delegate = context.coordinator
        textView.setStringKeepingSelection(text)
        textView.showsHiddenCharacters = contentStyle == .yaml ? yamlMarkers : contentStyle == .describe && describeMarkers
        textView.setTintsLogLevels(tintsLogLevels)

        scrollView.documentView = textView
        scrollView.followsEnd = followsEnd
        scrollView.configureLineNumberGutter(textView: textView, isVisible: contentStyle == .yaml && showsLineNumbers)
        applyEditorRestorationIfNeeded(
            to: textView,
            coordinator: context.coordinator
        )
        textView.applySearchHighlights(
            query: searchQuery,
            matchCase: searchMatchCase,
            selectedIndex: selectedSearchMatchIndex,
            precomputedRanges: searchMatchRanges,
            navigationRevision: searchNavigationRevision
        )
        return scrollView
    }

    func updateNSView(_ scrollView: NSScrollView, context: Context) {
        context.coordinator.parent = self

        guard let textView = scrollView.documentView as? PlainManifestTextView else { return }
        let manifestScrollView = scrollView as? ManifestTextScrollView
        manifestScrollView?.followsEnd = followsEnd
        manifestScrollView?.isChangingDocument = true
        textView.onUndoCommand = onUndoCommand
        textView.configure(
            isEditable: isEditable,
            fontSize: clampedFontSize,
            contentStyle: contentStyle,
            externalValidationIssues: externalValidationIssues,
            showsLineNumbers: showsLineNumbers,
            manifestTheme: resolvedTheme
        )

        if !RuneTextGrowth.isSame(textView.representedText, text) {
            context.coordinator.isUpdatingFromSwiftUI = true
            textView.setStringKeepingSelection(text)
            context.coordinator.isUpdatingFromSwiftUI = false

            if resetScrollOnExternalChange {
                textView.scrollRangeToVisible(NSRange(location: 0, length: 0))
            }
        }

        textView.showsHiddenCharacters = contentStyle == .yaml ? yamlMarkers : contentStyle == .describe && describeMarkers
        textView.setTintsLogLevels(tintsLogLevels)
        // Keep scroll/document geometry in sync even when the text itself is unchanged.
        textView.refreshViewportGeometry()
        manifestScrollView?.isChangingDocument = false
        manifestScrollView?.keepAtEnd()
        applyEditorRestorationIfNeeded(
            to: textView,
            coordinator: context.coordinator
        )
        textView.navigateIfNeeded(navigationRequest)
        textView.applySearchHighlights(
            query: searchQuery,
            matchCase: searchMatchCase,
            selectedIndex: selectedSearchMatchIndex,
            precomputedRanges: searchMatchRanges,
            navigationRevision: searchNavigationRevision
        )
        (scrollView as? ManifestTextScrollView)?.configureLineNumberGutter(
            textView: textView,
            isVisible: contentStyle == .yaml && showsLineNumbers
        )
    }

    static func dismantleNSView(_ scrollView: NSScrollView, coordinator _: Coordinator) {
        guard let textView = scrollView.documentView as? PlainManifestTextView else { return }
        textView.prepareForDismantling()
    }

    private var clampedFontSize: CGFloat {
        CGFloat(RuneSettingsKeys.clampedTerminalFontSize(appFontSize))
    }

    private func applyEditorRestorationIfNeeded(
        to textView: PlainManifestTextView,
        coordinator: Coordinator
    ) {
        guard let request = editorRestorationRequest,
              request.sequence != coordinator.appliedEditorRestorationSequence,
              request.yaml == text
        else {
            return
        }
        coordinator.appliedEditorRestorationSequence = request.sequence
        textView.restoreEditorPresentation(request.presentation)
    }
}

struct YAMLLineNumberGutterMetrics {
    let font: NSFont
    let lineCount: Int

    private var digitCount: Int {
        max(2, String(max(1, lineCount)).count)
    }

    var leadingPadding: CGFloat {
        ceil(font.pointSize * 0.35)
    }

    var trailingPadding: CGFloat {
        ceil(font.pointSize * 0.55)
    }

    var textPadding: CGFloat {
        ceil(font.pointSize * 0.55)
    }

    var numberColumnWidth: CGFloat {
        let sample = String(repeating: "8", count: digitCount) as NSString
        return ceil(sample.size(withAttributes: [.font: numberFont]).width)
    }

    var gutterWidth: CGFloat {
        ceil(leadingPadding + numberColumnWidth + trailingPadding)
    }

    var textInset: CGFloat {
        gutterWidth + textPadding
    }

    var numberFont: NSFont {
        NSFont.monospacedDigitSystemFont(ofSize: max(NSFont.smallSystemFontSize, font.pointSize - 1), weight: .regular)
    }
}

/// Keeps documents at their leading edge while the enclosing pane resizes, so
/// text never looks horizontally scrolled unless the user scrolled it.
final class ManifestTextClipView: NSClipView {
    override func setFrameSize(_ newSize: NSSize) {
        let wasAtLeadingEdge = bounds.origin.x <= 0.5
        super.setFrameSize(newSize)
        guard wasAtLeadingEdge, bounds.origin.x > 0.5 else { return }
        scroll(to: NSPoint(x: 0, y: bounds.origin.y))
    }
}

final class ManifestTextScrollView: RuneScrollView {
    let lineNumberGutterView = YAMLLineNumberGutterOverlayView(frame: .zero)
    private weak var manifestTextView: PlainManifestTextView?

    /// Whether the document is a followed log. Turning it on goes to the end.
    var followsEnd = false {
        didSet {
            guard followsEnd != oldValue else { return }
            staysAtEnd = followsEnd
        }
    }
    /// The document's own changes move or clamp the view too; only a scroll
    /// says where someone wants to be.
    var isChangingDocument = false
    private var staysAtEnd = false
    private var navigations = 0
    private var lastOffset: CGFloat = 0

    /// Shows the end of a followed log, unless someone scrolled away from it.
    func keepAtEnd() {
        guard followsEnd, staysAtEnd, !isChangingDocument, let documentView else { return }
        let end = max(0, documentView.frame.maxY - contentView.bounds.height)
        guard abs(contentView.bounds.minY - end) > 0.5 else { return }
        contentView.scroll(to: NSPoint(x: contentView.bounds.minX, y: end))
        reflectScrolledClipView(contentView)
    }

    /// A jump to a search match leaves the end; where it lands decides
    /// whether the log is followed from there.
    func beginNavigation() {
        navigations += 1
        staysAtEnd = false
    }

    func endNavigation() {
        navigations -= 1
        noteScrollPosition()
    }

    private func noteScrollPosition() {
        guard followsEnd, navigations == 0, let documentView else { return }
        // The margin below the last line, and a line of slack.
        staysAtEnd = documentView.frame.maxY - contentView.bounds.maxY < 40
    }

    override init(frame frameRect: NSRect) {
        super.init(frame: frameRect)
        contentView = ManifestTextClipView()
        configureGutterView()
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        configureGutterView()
    }

    private func configureGutterView() {
        lineNumberGutterView.isHidden = true
        lineNumberGutterView.autoresizingMask = [.height]
        addSubview(lineNumberGutterView)
    }

    fileprivate func configureLineNumberGutter(textView: PlainManifestTextView, isVisible: Bool) {
        manifestTextView = textView
        lineNumberGutterView.textView = textView
        lineNumberGutterView.isHidden = !isVisible
        refreshLineNumberGutter()
    }

    func refreshLineNumberGutter() {
        guard let textView = manifestTextView, !lineNumberGutterView.isHidden else {
            lineNumberGutterView.needsDisplay = true
            return
        }

        let metrics = textView.currentLineNumberGutterMetrics
        let contentFrame = contentView.frame
        lineNumberGutterView.frame = NSRect(
            x: contentFrame.minX,
            y: contentFrame.minY,
            width: metrics.gutterWidth,
            height: contentFrame.height
        )
        lineNumberGutterView.needsDisplay = true
    }

    override func layout() {
        super.layout()
        refreshLineNumberGutter()
        keepAtEnd()
    }

    override func reflectScrolledClipView(_ clipView: NSClipView) {
        super.reflectScrolledClipView(clipView)
        if clipView.bounds.minY != lastOffset {
            lastOffset = clipView.bounds.minY
            if !isChangingDocument { noteScrollPosition() }
        }
        manifestTextView?.scheduleViewportHighlighting()
        lineNumberGutterView.needsDisplay = true
    }
}

final class YAMLLineNumberGutterOverlayView: NSView {
    fileprivate weak var textView: PlainManifestTextView?
    private var cursorTrackingArea: NSTrackingArea?

    override var isOpaque: Bool { true }
    override var isFlipped: Bool { true }

    override func updateTrackingAreas() {
        super.updateTrackingAreas()

        if let cursorTrackingArea {
            removeTrackingArea(cursorTrackingArea)
        }

        let trackingArea = NSTrackingArea(
            rect: .zero,
            options: [.cursorUpdate, .activeInKeyWindow, .inVisibleRect],
            owner: self,
            userInfo: nil
        )
        addTrackingArea(trackingArea)
        cursorTrackingArea = trackingArea
    }

    override func cursorUpdate(with event: NSEvent) {
        NSCursor.arrow.set()
    }

    override func draw(_ dirtyRect: NSRect) {
        guard let textView else { return }

        let metrics = textView.currentLineNumberGutterMetrics
        gutterBackgroundColor.setFill()
        bounds.fill()
        NSColor.separatorColor.withAlphaComponent(0.22).setStroke()
        NSBezierPath.strokeLine(
            from: NSPoint(x: bounds.maxX - 0.5, y: bounds.minY),
            to: NSPoint(x: bounds.maxX - 0.5, y: bounds.maxY)
        )

        let attributes: [NSAttributedString.Key: Any] = [
            .font: metrics.numberFont,
            .foregroundColor: textView.lineNumberTextColor
        ]
        for label in visibleLineNumberLabels() {
            let text = "\(label.number)" as NSString
            let size = text.size(withAttributes: attributes)
            let x = metrics.leadingPadding + max(0, metrics.numberColumnWidth - size.width)
            text.draw(at: NSPoint(x: x, y: label.y), withAttributes: attributes)
        }
    }

    var gutterBackgroundColor: NSColor {
        textView?.lineNumberBackgroundColor ?? .controlBackgroundColor
    }

    func visibleLineNumberLabels() -> [(number: Int, y: CGFloat)] {
        guard let textView,
              let layoutManager = textView.layoutManager,
              let textContainer = textView.textContainer,
              let scrollView = textView.enclosingScrollView
        else { return [] }

        let visibleRect = scrollView.contentView.bounds
        let textOrigin = textView.textContainerOrigin
        let glyphRange = layoutManager.glyphRange(
            forBoundingRect: visibleRect.offsetBy(dx: -textOrigin.x, dy: -textOrigin.y),
            in: textContainer
        )
        guard glyphRange.length > 0 else { return [] }

        let nsString = textView.string as NSString
        let characterRange = layoutManager.characterRange(forGlyphRange: glyphRange, actualGlyphRange: nil)
        let lineSearchRange = nsString.lineRange(for: characterRange)
        var lineNumber = textView.lineNumber(atUTF16Offset: lineSearchRange.location)
        var labels: [(number: Int, y: CGFloat)] = []

        nsString.enumerateSubstrings(in: lineSearchRange, options: [.byLines, .substringNotRequired]) { _, lineRange, enclosingRange, _ in
            let layoutRange = enclosingRange.length > 0 ? enclosingRange : lineRange
            let lineGlyphRange = layoutManager.glyphRange(forCharacterRange: layoutRange, actualCharacterRange: nil)
            defer { lineNumber += 1 }

            guard lineGlyphRange.length > 0,
                  NSIntersectionRange(lineGlyphRange, glyphRange).length > 0
            else { return }

            let lineRect = layoutManager.lineFragmentRect(forGlyphAt: lineGlyphRange.location, effectiveRange: nil)
            labels.append((
                number: lineNumber,
                y: textOrigin.y + lineRect.minY - visibleRect.minY + max(0, (textView.currentBaseFont.pointSize - textView.currentLineNumberGutterMetrics.numberFont.pointSize) * 0.5)
            ))
        }

        return labels
    }
}

enum ManifestViewport {
    /// Both windows start and end on line boundaries. A jump or an expansion
    /// at both edges is handled by the normal full-window rendering path.
    static func enteringRange(previous: NSRange, next: NSRange) -> NSRange {
        let overlap = NSIntersectionRange(previous, next)
        if overlap.length == 0 { return next }
        if overlap.location == next.location {
            return NSRange(location: NSMaxRange(overlap), length: NSMaxRange(next) - NSMaxRange(overlap))
        }
        if NSMaxRange(overlap) == NSMaxRange(next) {
            return NSRange(location: next.location, length: overlap.location - next.location)
        }
        return next
    }
}

private final class PlainManifestTextView: NSTextView {
    private static let yamlIndentWidth = 2
    private static let largeDocumentRenderPadding = 8_000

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

    private struct DocumentLineMetrics {
        let lineCount: Int
        let maxLineUTF16Length: Int
        let lineStartUTF16Offsets: [Int]
    }

    private struct DocumentSizeCacheKey: Equatable {
        let revision: Int
        let fontSizeTenths: Int
        let visibleWidth: Int
        let visibleHeight: Int
        let usesEstimatedLargeYAMLSize: Bool
    }

    private var contentStyle: AppKitManifestTextView.ContentStyle = .plainText
    var representedText = ""
    var showsHiddenCharacters = false {
        didSet { if oldValue != showsHiddenCharacters { needsDisplay = true } }
    }
    private var styledViewport: NSRange?
    private var viewportUpdateScheduled = false
    private var configuredFontSize = CGFloat(RuneSettingsKeys.terminalFontSizeDefault)
    private var externalValidationIssues: [YAMLValidationIssue] = []
    private var activeValidationIssues: [YAMLValidationIssue] = []
    private var lastNavigationRequest: YAMLTextNavigationRequest?
    private var didApplyStaticConfiguration = false
    private var tabKeyMonitor: Any?
    private var documentRevision = 0
    private var documentLineMetricsCache: (revision: Int, metrics: DocumentLineMetrics)?
    private var documentSizeCache: (key: DocumentSizeCacheKey, size: NSSize)?
    private var showsLineNumbers = false
    private var manifestTheme = RuneAppearanceTheme.native.resolvedTheme
    private var manifestPalette = ManifestPalette.resolved(RuneAppearanceTheme.native.resolvedTheme)
    var lineNumberTextColor: NSColor { manifestPalette.comment }
    var lineNumberBackgroundColor: NSColor { manifestPalette.background }
    private var searchHighlightRanges: [NSRange] = []
    /// Room past the laid-out text, so the last column and line clear the
    /// scrollers. Every document size adds it.
    private static let documentEdgeAllowance = NSSize(width: 40, height: 24)
    /// The SGR colour and weight the log's text leaves open at its end, for
    /// lines appended later (see `appendLogLines`).
    private var logOpenSGR = ""
    private var activeSearchHighlightRange: NSRange?
    private var lastAppliedSearchKey = ""
    private var lastSearchNavigationRevision: Int?
    private var pendingEditPresentation: ResourceYAMLEditorPresentation?
    /// Log header separator lines ("────…"), drawn as rules across the full
    /// surface width instead of a fixed run of characters.
    private var separatorLineRanges: [NSRange] = []
    /// Error and warning lines of a log, in order, when tints are on.
    private var tintsLogLevels = false
    private var levelLineRanges: [(range: NSRange, level: RuneLogLineLevel)] = []
    var onUndoCommand: (() -> Void)?

    override var isOpaque: Bool { false }

    override func drawBackground(in rect: NSRect) {
        NSColor.clear.setFill()
        rect.fill()
        if contentStyle == .ansiLogs, !levelLineRanges.isEmpty {
            drawLevelTints(in: rect)
        }
        if contentStyle == .ansiLogs, !separatorLineRanges.isEmpty {
            drawSeparatorRules(in: rect)
        }
        if contentStyle == .yaml {
            if showsHiddenCharacters { drawIndentGuides(in: rect) }
            drawIssueMarkers(in: rect)
        }
        if showsHiddenCharacters && (contentStyle == .describe || contentStyle == .yaml) {
            drawWhitespaceMarkers(in: rect)
        }
    }

    func configure(
        isEditable: Bool,
        fontSize: CGFloat,
        contentStyle: AppKitManifestTextView.ContentStyle,
        externalValidationIssues: [YAMLValidationIssue],
        showsLineNumbers: Bool,
        manifestTheme: RuneResolvedTheme
    ) {
        let styleChanged = self.contentStyle != contentStyle
        let fontSizeChanged = self.configuredFontSize != fontSize
        let issuesChanged = self.externalValidationIssues != externalValidationIssues
        let lineNumbersChanged = self.showsLineNumbers != showsLineNumbers
        var nextPalette = ManifestPalette.resolved(manifestTheme)
        effectiveAppearance.performAsCurrentDrawingAppearance { nextPalette = ManifestPalette.resolved(manifestTheme) }
        let themeChanged = self.manifestTheme.id != manifestTheme.id || nextPalette != manifestPalette
        self.contentStyle = contentStyle
        self.configuredFontSize = fontSize
        self.externalValidationIssues = externalValidationIssues
        self.showsLineNumbers = showsLineNumbers
        self.manifestTheme = manifestTheme
        manifestPalette = nextPalette

        if self.isEditable != isEditable {
            self.isEditable = isEditable
        }
        applyStaticConfigurationIfNeeded()
        let allowsNativeUndo = isEditable && onUndoCommand == nil
        if allowsUndo != allowsNativeUndo {
            allowsUndo = allowsNativeUndo
            if !allowsNativeUndo {
                undoManager?.removeAllActions()
            }
        }
        applyThemeConfiguration()
        let shouldUseRichText = contentStyle == .ansiLogs
        if isRichText != shouldUseRichText {
            isRichText = shouldUseRichText
        }
        if fontSizeChanged || lineNumbersChanged || themeChanged {
            documentSizeCache = nil
            applyFontConfiguration()
            applyTextContainerInsets()
        }

        // A text size step on logs only resizes the fonts in place: parsing
        // every ANSI colour again took seconds on long logs.
        let onlyFontSizeChanged = fontSizeChanged && !styleChanged && !issuesChanged && !lineNumbersChanged && !themeChanged
        if onlyFontSizeChanged, contentStyle == .ansiLogs {
            resizeFontsInPlace()
        } else if styleChanged || fontSizeChanged || issuesChanged || lineNumbersChanged || themeChanged {
            refreshLayout()
        } else {
            refreshViewportGeometry()
        }
    }

    override func viewDidChangeEffectiveAppearance() {
        super.viewDidChangeEffectiveAppearance()
        guard manifestTheme.isNative else { return }
        effectiveAppearance.performAsCurrentDrawingAppearance {
            manifestPalette = ManifestPalette.resolved(manifestTheme)
            applyThemeConfiguration()
            applyFontConfiguration()
            refreshLayout()
        }
    }

    private func applyStaticConfigurationIfNeeded() {
        guard !didApplyStaticConfiguration else { return }
        didApplyStaticConfiguration = true

        isSelectable = true
        isRichText = false
        importsGraphics = false
        usesFindBar = true
        usesFontPanel = false
        allowsUndo = false
        isAutomaticQuoteSubstitutionEnabled = false
        isAutomaticDashSubstitutionEnabled = false
        isAutomaticDataDetectionEnabled = false
        isAutomaticLinkDetectionEnabled = false
        isAutomaticSpellingCorrectionEnabled = false
        isAutomaticTextCompletionEnabled = false
        isGrammarCheckingEnabled = false
        isContinuousSpellCheckingEnabled = false
        isHorizontallyResizable = true
        isVerticallyResizable = true
        // Large manifests and logs scroll to far offsets; lay out only what is shown.
        layoutManager?.allowsNonContiguousLayout = true
        minSize = .zero
        maxSize = NSSize(width: CGFloat.greatestFiniteMagnitude, height: CGFloat.greatestFiniteMagnitude)
        autoresizingMask = [.height]
        applyTextContainerInsets()
        backgroundColor = .clear
        drawsBackground = false
        applyThemeConfiguration()
        applyFontConfiguration()

        if let container = textContainer {
            container.widthTracksTextView = false
            container.heightTracksTextView = false
            container.containerSize = NSSize(
                width: CGFloat.greatestFiniteMagnitude,
                height: CGFloat.greatestFiniteMagnitude
            )
            container.lineFragmentPadding = 0
        }
    }

    private func applyFontConfiguration() {
        let baseFont = currentBaseFont
        // Setting `font` or `textColor` restyles every character. Logs carry
        // their own fonts and ANSI colours: they are resized in place, and
        // recoloured when the theme changes.
        if contentStyle != .ansiLogs || (textStorage?.length ?? 0) == 0 {
            font = baseFont
            textColor = manifestPalette.foreground
        }
        defaultParagraphStyle = Self.yamlParagraphStyle(font: baseFont)
        typingAttributes = [
            .font: baseFont,
            .foregroundColor: manifestPalette.foreground,
            .paragraphStyle: Self.yamlParagraphStyle(font: baseFont)
        ]
    }

    private func applyThemeConfiguration() {
        insertionPointColor = manifestPalette.accent
        selectedTextAttributes = [
            .backgroundColor: manifestPalette.selection
        ]
        needsDisplay = true
    }

    private func applyTextContainerInsets() {
        let baseHorizontalInset = showsLineNumbers
            ? currentLineNumberGutterMetrics.textInset
            : RuneUILayoutMetrics.inspectorDocumentHorizontalInset
        let targetInset = NSSize(
            width: baseHorizontalInset,
            height: RuneUILayoutMetrics.inspectorDocumentVerticalInset
        )
        guard abs(textContainerInset.width - targetInset.width) > 0.5
            || abs(textContainerInset.height - targetInset.height) > 0.5
        else {
            refreshLineNumberGutterOverlay()
            return
        }
        textContainerInset = targetInset
        documentSizeCache = nil
        refreshLineNumberGutterOverlay()
    }

    private func refreshLineNumberGutterOverlay() {
        (enclosingScrollView as? ManifestTextScrollView)?.refreshLineNumberGutter()
    }

    func setStringKeepingSelection(_ newValue: String) {
        if contentStyle == .ansiLogs, appendLogLines(from: newValue) { return }
        let selected = selectedRanges
        pendingEditPresentation = nil
        representedText = newValue
        if contentStyle != .ansiLogs {
            string = newValue
        }
        invalidateDocumentMetrics()
        applyTextContainerInsets()
        refreshLayout()
        if !selected.isEmpty {
            selectedRanges = selected.map {
                NSValue(range: clampedSelectionRange($0.rangeValue))
            }
        }
    }

    /// Follow mode adds lines at the end of the log. Format, store and lay
    /// out only those: an update then costs one comparison of the old text's
    /// bytes, not a new format and layout of the whole log.
    /// Returns false when the new text is not the old text plus whole lines.
    private func appendLogLines(from newValue: String) -> Bool {
        let old = representedText
        let oldCount = old.utf8.count
        guard let storage = textStorage, storage.length > 0, oldCount > 0,
              newValue.utf8.count > oldCount,
              Self.hasUTF8Prefix(newValue, old) else { return false }
        let start = newValue.utf8.index(newValue.startIndex, offsetBy: oldCount)
        let added = String(newValue[start...])
        // Only split the text at a line break, never inside an escape code.
        guard old.utf8.last == 0x0A || added.utf8.first == 0x0A else { return false }

        // A colour the old text left open carries into the added lines.
        let (formatted, openSGR) = ResourceLogANSIFormatter.formatted(
            added,
            continuing: logOpenSGR,
            font: currentBaseFont,
            foreground: manifestPalette.foreground,
            backgrounds: manifestPalette.textBackgrounds
        )
        logOpenSGR = openSGR
        let offset = storage.length
        representedText = newValue
        pendingEditPresentation = nil
        storage.beginEditing()
        storage.append(formatted)
        let addedSeparators = Self.separatorLineRanges(in: formatted.string).map {
            NSRange(location: $0.location + offset, length: $0.length)
        }
        for range in addedSeparators {
            storage.addAttribute(.foregroundColor, value: NSColor.clear, range: range)
        }
        storage.endEditing()
        separatorLineRanges += addedSeparators
        if tintsLogLevels {
            // The storage's own string; `storage.string` would copy the whole log.
            levelLineRanges += ResourceLogLevelTintRanges.lines(in: storage.mutableString, from: offset)
        }
        invalidateDocumentMetrics()
        updateDocumentSize()
        needsDisplay = true
        return true
    }

    /// Whether `text` starts with `prefix`, comparing the bytes in one call
    /// when both strings are native.
    private static func hasUTF8Prefix(_ text: String, _ prefix: String) -> Bool {
        let fast = text.utf8.withContiguousStorageIfAvailable { textBytes in
            prefix.utf8.withContiguousStorageIfAvailable { prefixBytes -> Bool in
                guard prefixBytes.count <= textBytes.count else { return false }
                guard let textBase = textBytes.baseAddress, let prefixBase = prefixBytes.baseAddress else {
                    return prefixBytes.isEmpty
                }
                return memcmp(textBase, prefixBase, prefixBytes.count) == 0
            }
        }
        if let fast, let result = fast { return result }
        return text.utf8.starts(with: prefix.utf8)
    }

    override func shouldChangeText(
        in affectedCharRange: NSRange,
        replacementString: String?
    ) -> Bool {
        guard super.shouldChangeText(
            in: affectedCharRange,
            replacementString: replacementString
        ) else {
            return false
        }
        guard isEditable,
              let replacementString
        else {
            return true
        }

        let source = string as NSString
        let boundedRange = NSIntersectionRange(
            affectedCharRange,
            NSRange(location: 0, length: source.length)
        )
        guard source.substring(with: boundedRange) != replacementString else {
            return true
        }

        if pendingEditPresentation == nil {
            let viewportOrigin = enclosingScrollView?.contentView.bounds.origin ?? .zero
            pendingEditPresentation = ResourceYAMLEditorPresentation(
                selections: selectedRanges.map {
                    ResourceYAMLEditorSelection(
                        location: $0.rangeValue.location,
                        length: $0.rangeValue.length
                    )
                },
                viewportX: Double(viewportOrigin.x),
                viewportY: Double(viewportOrigin.y),
                hadKeyboardFocus: window?.firstResponder === self
            )
        }
        return true
    }

    func consumePendingEditPresentation() -> ResourceYAMLEditorPresentation? {
        defer { pendingEditPresentation = nil }
        return pendingEditPresentation
    }

    private func clampedSelectionRange(_ range: NSRange) -> NSRange {
        let textLength = string.utf16.count
        let location = max(0, min(range.location, textLength))
        return NSRange(
            location: location,
            length: max(0, min(range.length, textLength - location))
        )
    }

    func restoreEditorPresentation(_ presentation: ResourceYAMLEditorPresentation) {
        let restoredRanges = presentation.selections.map {
            NSValue(range: clampedSelectionRange(NSRange(
                location: $0.location,
                length: $0.length
            )))
        }
        if !restoredRanges.isEmpty {
            selectedRanges = restoredRanges
        }

        guard let scrollView = enclosingScrollView else { return }
        if let layoutManager, let textContainer {
            layoutManager.ensureLayout(for: textContainer)
        }
        scrollView.layoutSubtreeIfNeeded()

        let clipView = scrollView.contentView
        let proposedBounds = NSRect(
            origin: NSPoint(
                x: CGFloat(presentation.viewportX),
                y: CGFloat(presentation.viewportY)
            ),
            size: clipView.bounds.size
        )
        clipView.scroll(to: clipView.constrainBoundsRect(proposedBounds).origin)
        scrollView.reflectScrolledClipView(clipView)

        if presentation.hadKeyboardFocus, isEditable {
            DispatchQueue.main.async { [weak self] in
                guard let self, self.isEditable else { return }
                self.window?.makeFirstResponder(self)
            }
        }
    }

    func refreshLayout() {
        guard let storage = textStorage else { return }
        clearSearchHighlights(in: storage)
        lastAppliedSearchKey = ""

        let fullRange = NSRange(location: 0, length: storage.length)
        let source = storage.string
        styledViewport = nil
        if contentStyle == .ansiLogs {
            let (formatted, openSGR) = ResourceLogANSIFormatter.formatted(
                representedText,
                font: currentBaseFont,
                foreground: manifestPalette.foreground,
                backgrounds: manifestPalette.textBackgrounds
            )
            storage.setAttributedString(formatted)
            logOpenSGR = openSGR
            separatorLineRanges = Self.separatorLineRanges(in: storage.string)
            levelLineRanges = tintsLogLevels ? ResourceLogLevelTintRanges.lines(in: storage.mutableString, from: 0) : []
            for range in separatorLineRanges {
                // The characters stay for copy and save; the rule is drawn instead.
                storage.addAttribute(.foregroundColor, value: NSColor.clear, range: range)
            }
            activeValidationIssues = []
            updateDocumentSize()
            invalidateIntrinsicContentSize()
            needsDisplay = true
            return
        }

        let usesViewportAnalysis = usesYAMLViewportAnalysis(source)
        let styleRange = usesViewportAnalysis
            ? yamlViewportAnalysisRange(in: storage.mutableString, visible: visibleCharacterRange)
            : fullRange
        styledViewport = usesViewportAnalysis ? styleRange : nil
        let baseFont = currentBaseFont
        let baseAttributes: [NSAttributedString.Key: Any] = [
            .font: baseFont,
            .foregroundColor: manifestPalette.foreground,
            .paragraphStyle: Self.yamlParagraphStyle(font: baseFont)
        ]
        storage.beginEditing()
        if contentStyle == .yaml, storage.length > 0 {
            let highlights = usesViewportAnalysis
                ? YAMLLanguageService.highlights(in: (source as NSString).substring(with: styleRange), offset: styleRange.location)
                : YAMLLanguageService.analyze(source).highlights
            // One source of truth: the issues the view model validated for
            // this text (YAMLValidator), never a second, partial analysis of
            // the visible fragment, so markers match the status line.
            let issues = locatedIssues(deduplicatedIssues(externalValidationIssues), in: storage.string as NSString)
            activeValidationIssues = issues
            applyYAMLStyle(in: storage, range: styleRange, base: baseAttributes, highlights: highlights, issues: issues)
        } else {
            storage.setAttributes(baseAttributes, range: styleRange)
            activeValidationIssues = []
            if contentStyle == .describe, storage.length > 0 {
                applyDescribeHighlighting(in: storage, range: styleRange)
            }
        }
        storage.endEditing()

        updateDocumentSize()
        invalidateIntrinsicContentSize()
        needsDisplay = true
        refreshLineNumberGutterOverlay()
    }

    func applySearchHighlights(
        query: String,
        matchCase: Bool,
        selectedIndex: Int,
        precomputedRanges: [NSRange]?,
        navigationRevision: Int
    ) {
        guard let storage = textStorage, let layoutManager else { return }
        let trimmedQuery = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedQuery.isEmpty else {
            clearSearchHighlights(in: storage)
            lastAppliedSearchKey = ""
            lastSearchNavigationRevision = navigationRevision
            return
        }

        let ranges = precomputedRanges ?? InspectorFindIndex(
            text: storage.string,
            query: trimmedQuery,
            matchCase: matchCase
        ).ranges
        let firstRange = ranges.first ?? NSRange(location: 0, length: 0)
        let lastRange = ranges.last ?? NSRange(location: 0, length: 0)
        let searchKey = [
            "\(documentRevision)",
            trimmedQuery,
            matchCase ? "case" : "folded",
            "\(ranges.count)",
            "\(firstRange.location):\(firstRange.length)",
            "\(lastRange.location):\(lastRange.length)"
        ].joined(separator: ":")

        if lastAppliedSearchKey != searchKey {
            clearSearchHighlights(in: storage)
            lastAppliedSearchKey = searchKey
            let passiveLimit = min(ranges.count, 4_096)
            searchHighlightRanges.reserveCapacity(passiveLimit)
            for range in ranges.prefix(passiveLimit) where NSMaxRange(range) <= storage.length {
                applyPassiveSearchHighlight(range, layoutManager: layoutManager)
                searchHighlightRanges.append(range)
            }
        }

        guard !ranges.isEmpty else {
            activeSearchHighlightRange = nil
            lastSearchNavigationRevision = navigationRevision
            return
        }

        let activeIndex = min(max(selectedIndex, 0), ranges.count - 1)
        let activeRange = ranges[activeIndex]
        guard NSMaxRange(activeRange) <= storage.length else { return }

        if activeSearchHighlightRange != activeRange {
            if let previousActiveRange = activeSearchHighlightRange {
                if searchHighlightRanges.contains(previousActiveRange) {
                    applyPassiveSearchHighlight(previousActiveRange, layoutManager: layoutManager)
                } else {
                    removeSearchHighlightAttributes(previousActiveRange, layoutManager: layoutManager)
                }
            }
            applyActiveSearchHighlight(activeRange, layoutManager: layoutManager)
            activeSearchHighlightRange = activeRange
        }

        guard navigationRevision != lastSearchNavigationRevision else { return }
        if !isEditable {
            setSelectedRange(activeRange)
        }
        guard enclosingScrollView != nil else { return }
        lastSearchNavigationRevision = navigationRevision
        centerSearchRange(
            activeRange,
            animated: !NSWorkspace.shared.accessibilityDisplayShouldReduceMotion
        )
    }

    private func clearSearchHighlights(in storage: NSTextStorage) {
        guard let layoutManager else {
            searchHighlightRanges.removeAll(keepingCapacity: true)
            activeSearchHighlightRange = nil
            return
        }
        for range in searchHighlightRanges where NSMaxRange(range) <= storage.length {
            removeSearchHighlightAttributes(range, layoutManager: layoutManager)
        }
        if let activeSearchHighlightRange,
           NSMaxRange(activeSearchHighlightRange) <= storage.length,
           !searchHighlightRanges.contains(activeSearchHighlightRange) {
            removeSearchHighlightAttributes(activeSearchHighlightRange, layoutManager: layoutManager)
        }
        searchHighlightRanges.removeAll(keepingCapacity: true)
        activeSearchHighlightRange = nil
    }

    private func applyPassiveSearchHighlight(_ range: NSRange, layoutManager: NSLayoutManager) {
        layoutManager.addTemporaryAttributes([
            .backgroundColor: manifestPalette.searchMatchBackground,
            .underlineColor: manifestPalette.searchMatchUnderline,
            .underlineStyle: NSUnderlineStyle.single.rawValue
        ], forCharacterRange: range)
    }

    private func applyActiveSearchHighlight(_ range: NSRange, layoutManager: NSLayoutManager) {
        layoutManager.addTemporaryAttributes([
            .backgroundColor: manifestPalette.activeSearchMatchBackground,
            .underlineColor: manifestPalette.activeSearchMatchUnderline,
            .underlineStyle: NSUnderlineStyle.thick.rawValue
        ], forCharacterRange: range)
    }

    private func removeSearchHighlightAttributes(_ range: NSRange, layoutManager: NSLayoutManager) {
        layoutManager.removeTemporaryAttribute(.backgroundColor, forCharacterRange: range)
        layoutManager.removeTemporaryAttribute(.underlineColor, forCharacterRange: range)
        layoutManager.removeTemporaryAttribute(.underlineStyle, forCharacterRange: range)
    }

    private func centerSearchRange(_ range: NSRange, animated: Bool) {
        guard let layoutManager,
              let textContainer,
              let scrollView = enclosingScrollView,
              range.location <= string.utf16.count
        else {
            return
        }

        // With non-contiguous layout a range laid out on its own sits at an
        // estimated height until the text above it is laid out; logs lay out
        // up to the match so the jump lands on it (a text size step skips
        // laying the whole log out).
        let layoutRange = contentStyle == .ansiLogs ? NSRange(location: 0, length: NSMaxRange(range)) : range
        layoutManager.ensureLayout(forCharacterRange: layoutRange)
        let glyphRange = layoutManager.glyphRange(
            forCharacterRange: range,
            actualCharacterRange: nil
        )
        guard glyphRange.location < layoutManager.numberOfGlyphs else { return }

        var targetRect = layoutManager.boundingRect(
            forGlyphRange: glyphRange,
            in: textContainer
        )
        let textOrigin = textContainerOrigin
        targetRect.origin.x += textOrigin.x
        targetRect.origin.y += textOrigin.y

        let clipView = scrollView.contentView
        let visibleBounds = clipView.bounds
        let documentBounds = scrollView.documentView?.bounds ?? bounds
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

        let manifestScrollView = scrollView as? ManifestTextScrollView
        manifestScrollView?.beginNavigation()
        if animated, window != nil {
            NSAnimationContext.runAnimationGroup { context in
                context.duration = 0.12
                context.allowsImplicitAnimation = true
                clipView.animator().setBoundsOrigin(targetOrigin)
            } completionHandler: {
                MainActor.assumeIsolated { manifestScrollView?.endNavigation() }
            }
        } else {
            clipView.scroll(to: targetOrigin)
            manifestScrollView?.endNavigation()
        }
        scrollView.reflectScrolledClipView(clipView)
    }

    // Refill the padding before an unstyled line becomes visible. On a
    // continuous scroll only the entering edge needs new attributes.
    fileprivate func scheduleViewportHighlighting() {
        guard styledViewport != nil, !viewportUpdateScheduled else { return }
        viewportUpdateScheduled = true
        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            self.viewportUpdateScheduled = false
            guard let previous = self.styledViewport, let visible = self.visibleCharacterRange,
                  visible.length > 0, let storage = self.textStorage else { return }
            let margin = Self.largeDocumentRenderPadding * 3 / 4
            guard (previous.location > 0 && visible.location < previous.location + margin)
                || (NSMaxRange(previous) < storage.length && NSMaxRange(visible) + margin > NSMaxRange(previous))
            else { return }
            let text = storage.mutableString
            let next = self.yamlViewportAnalysisRange(in: text, visible: visible)
            let range = ManifestViewport.enteringRange(previous: previous, next: next)
            guard range.length > 0 else { return }
            self.styledViewport = next
            let baseFont = self.currentBaseFont
            storage.beginEditing()
            storage.setAttributes([
                .font: baseFont,
                .foregroundColor: self.manifestPalette.foreground,
                .paragraphStyle: self.defaultParagraphStyle ?? Self.yamlParagraphStyle(font: baseFont)
            ], range: range)
            if self.contentStyle == .yaml {
                // Include preceding lines for multiline YAML, but do not
                // invalidate text layout for the already styled overlap.
                let context = NSRange(location: next.location, length: NSMaxRange(range) - next.location)
                let spans = YAMLLanguageService.highlights(
                    in: text.substring(with: context), offset: context.location
                )
                self.applyYAMLHighlighting(in: storage, fullRange: range, highlights: spans)
                self.applyYAMLDiagnostics(in: storage, issues: self.activeValidationIssues.filter {
                    guard let issue = $0.range?.nsRange else { return false }
                    return NSIntersectionRange(issue, range).length > 0
                })
            } else {
                self.applyDescribeHighlighting(in: storage, range: range)
            }
            storage.endEditing()
        }
    }

    private func yamlViewportAnalysisRange(in nsSource: NSString, visible requested: NSRange?) -> NSRange {
        guard nsSource.length > 0 else {
            return NSRange(location: 0, length: 0)
        }

        let visible = requested ?? NSRange(location: 0, length: min(nsSource.length, Self.largeDocumentRenderPadding))
        let paddedLocation = max(0, visible.location - Self.largeDocumentRenderPadding)
        let paddedEnd = min(nsSource.length, NSMaxRange(visible) + Self.largeDocumentRenderPadding)
        let padded = NSRange(location: paddedLocation, length: max(0, paddedEnd - paddedLocation))
        return nsSource.lineRange(for: padded)
    }

    /// Large YAML is styled around the viewport and sized from its line
    /// count. Decided from this revision's line metrics, which the size and
    /// the gutter use too, so a keystroke scans the text once.
    private func usesYAMLViewportAnalysis(_ source: String) -> Bool {
        guard contentStyle == .yaml || contentStyle == .describe, let storage = textStorage else { return false }
        return YAMLLanguageService.prefersViewportAnalysis(
            utf16Length: storage.length,
            lineCount: documentLineMetrics(for: source).lineCount
        )
    }

    fileprivate var currentBaseFont: NSFont {
        NSFont.monospacedSystemFont(ofSize: configuredFontSize, weight: .regular)
    }

    func refreshViewportGeometry() {
        let previousSize = frame.size
        updateDocumentSize()
        if frame.size != previousSize {
            invalidateIntrinsicContentSize()
            needsDisplay = true
        }
        refreshLineNumberGutterOverlay()
    }

    fileprivate var currentLineNumberGutterMetrics: YAMLLineNumberGutterMetrics {
        YAMLLineNumberGutterMetrics(
            font: currentBaseFont,
            lineCount: max(1, documentLineMetrics(for: string).lineCount)
        )
    }

    fileprivate func lineNumber(atUTF16Offset target: Int) -> Int {
        let metrics = documentLineMetrics(for: string)
        guard !metrics.lineStartUTF16Offsets.isEmpty else { return 1 }

        let boundedTarget = max(0, target)
        var lower = 0
        var upper = metrics.lineStartUTF16Offsets.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if metrics.lineStartUTF16Offsets[middle] <= boundedTarget {
                lower = middle + 1
            } else {
                upper = middle
            }
        }
        return max(1, lower)
    }

    func navigateIfNeeded(_ request: YAMLTextNavigationRequest?) {
        guard let request, request != lastNavigationRequest else { return }
        lastNavigationRequest = request
        guard let targetRange = YAMLTextNavigation.targetRange(in: string, request: request) else { return }

        setSelectedRange(targetRange)
        scrollRangeToVisible(targetRange)

        if isEditable {
            window?.makeFirstResponder(self)
        }
    }

    override func didChangeText() {
        // A native copy: SwiftUI compares the bound text on every update,
        // and comparing the text view's bridged string is a slow scan.
        var text = string
        text.makeContiguousUTF8()
        representedText = text
        super.didChangeText()
        invalidateDocumentMetrics()
        applyTextContainerInsets()
        refreshLayout()
    }

    override func keyDown(with event: NSEvent) {
        if let onUndoCommand, shouldHandleUndoCommand(event) {
            onUndoCommand()
            return
        }
        if handleYAMLTabKey(event) {
            return
        }
        // Read-only documents scroll with Space, arrows, Page Up/Down and
        // Home/End; editable text keeps every key for typing and the caret.
        if !isEditable, let command = RuneSpacePaging.command(for: event), let enclosingScrollView {
            RuneSpacePaging.scroll(enclosingScrollView, command: command, lineHeight: RuneSpacePaging.lineHeight(for: enclosingScrollView))
            return
        }
        super.keyDown(with: event)
    }

    private func shouldHandleUndoCommand(_ event: NSEvent) -> Bool {
        guard isEditable,
              event.type == .keyDown,
              event.charactersIgnoringModifiers?.lowercased() == "z"
        else {
            return false
        }

        let modifiers = event.modifierFlags.intersection(.deviceIndependentFlagsMask)
        let disallowedModifiers: NSEvent.ModifierFlags = [.shift, .option, .control, .function]
        return modifiers.contains(.command) && modifiers.isDisjoint(with: disallowedModifiers)
    }

    override func insertTab(_ sender: Any?) {
        guard isEditable, contentStyle == .yaml else {
            super.insertTab(sender)
            return
        }

        insertSoftTabOrIndentSelection()
    }

    override func insertBacktab(_ sender: Any?) {
        guard isEditable, contentStyle == .yaml else {
            super.insertBacktab(sender)
            return
        }

        outdentSelectedLines()
    }

    private func handleYAMLTabKey(_ event: NSEvent) -> Bool {
        guard shouldHandleYAMLTabKey(event) else { return false }

        if event.modifierFlags.contains(.shift) {
            outdentSelectedLines()
        } else {
            insertSoftTabOrIndentSelection()
        }
        return true
    }

    private func insertSoftTabOrIndentSelection() {
        let selection = selectedRange()
        guard selection.length == 0 else {
            indentSelectedLines()
            return
        }

        let column = currentLineColumn(at: selection.location)
        insertText(YAMLLanguageService.softTabWhitespace(forColumn: column), replacementRange: selection)
    }

    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        if window == nil {
            removeTabKeyMonitor()
        } else {
            installTabKeyMonitorIfNeeded()
        }
    }

    private func installTabKeyMonitorIfNeeded() {
        guard tabKeyMonitor == nil else { return }
        tabKeyMonitor = NSEvent.addLocalMonitorForEvents(matching: .keyDown) { [weak self] event in
            guard let self else { return event }
            guard self.window === event.window else { return event }
            guard self.window?.firstResponder === self else { return event }
            guard self.handleYAMLTabKey(event) else { return event }
            return nil
        }
    }

    fileprivate func prepareForDismantling() {
        removeTabKeyMonitor()
    }

    private func removeTabKeyMonitor() {
        if let tabKeyMonitor {
            NSEvent.removeMonitor(tabKeyMonitor)
            self.tabKeyMonitor = nil
        }
    }

    isolated deinit {
        removeTabKeyMonitor()
    }

    private func shouldHandleYAMLTabKey(_ event: NSEvent) -> Bool {
        guard isEditable, contentStyle == .yaml, event.keyCode == 48 else { return false }
        let disallowedModifiers: NSEvent.ModifierFlags = [.command, .option, .control, .function]
        return event.modifierFlags.isDisjoint(with: disallowedModifiers)
    }

    override func insertNewline(_ sender: Any?) {
        guard isEditable, contentStyle == .yaml else {
            super.insertNewline(sender)
            return
        }

        let nsString = string as NSString
        let selection = selectedRange()
        guard selection.length == 0 else {
            super.insertNewline(sender)
            return
        }

        let lineRange = nsString.lineRange(for: selection)
        let currentLine = nsString.substring(with: trimmedLineRange(lineRange, in: nsString))
        let indentation = YAMLLanguageService.suggestedIndentation(after: currentLine)
        insertText("\n" + indentation, replacementRange: selection)
    }

    override func viewDidEndLiveResize() {
        super.viewDidEndLiveResize()
        documentSizeCache = nil
        updateDocumentSize()
    }

    override func layout() {
        super.layout()
        updateDocumentSize()
    }

    /// Swaps every font in the text for the same font at the configured
    /// size, keeping colours and backgrounds, then sizes the document.
    private func resizeFontsInPlace() {
        guard let storage = textStorage, storage.length > 0 else {
            refreshLayout()
            return
        }
        let size = configuredFontSize
        let previousSize = (storage.attribute(.font, at: 0, effectiveRange: nil) as? NSFont)?.pointSize
        let previousFrame = frame.size
        storage.beginEditing()
        storage.enumerateAttribute(.font, in: NSRange(location: 0, length: storage.length)) { value, range, _ in
            guard let font = value as? NSFont, abs(font.pointSize - size) > 0.01 else { return }
            storage.addAttribute(.font, value: NSFontManager.shared.convert(font, toSize: size), range: range)
        }
        storage.endEditing()
        if let previousSize, !scaleDocumentSize(from: previousFrame, previousFontSize: previousSize) {
            updateDocumentSize()
        }
        invalidateIntrinsicContentSize()
        needsDisplay = true
    }

    /// Every line of an unwrapped monospaced log grows by the same ratio, so
    /// the document's laid-out size scales with the font instead of being
    /// laid out again (a second on long logs).
    private func scaleDocumentSize(from previous: NSSize, previousFontSize: CGFloat) -> Bool {
        guard let layoutManager, previousFontSize > 0, abs(previousFontSize - configuredFontSize) > 0.01 else { return false }
        let oldFont = NSFont.monospacedSystemFont(ofSize: previousFontSize, weight: .regular)
        let newFont = currentBaseFont
        let oldLineHeight = layoutManager.defaultLineHeight(for: oldFont)
        let oldAdvance = oldFont.maximumAdvancement.width
        guard oldLineHeight > 0, oldAdvance > 0 else { return false }
        let heightRatio = layoutManager.defaultLineHeight(for: newFont) / oldLineHeight
        let widthRatio = newFont.maximumAdvancement.width / oldAdvance
        let visible = enclosingScrollView?.contentSize ?? bounds.size
        let fixedWidth = textContainerInset.width * 2 + Self.documentEdgeAllowance.width
        let fixedHeight = textContainerInset.height * 2 + Self.documentEdgeAllowance.height
        let width = previous.width > visible.width + 1
            ? Self.documentLength(
                content: (previous.width - fixedWidth) * widthRatio + textContainerInset.width * 2,
                visible: visible.width,
                allowance: Self.documentEdgeAllowance.width
            )
            : visible.width
        let height = previous.height > visible.height + 1
            ? Self.documentLength(
                content: (previous.height - fixedHeight) * heightRatio + textContainerInset.height * 2,
                visible: visible.height,
                allowance: Self.documentEdgeAllowance.height
            )
            : visible.height
        let size = NSSize(width: width, height: height)
        // Remember it as this font's size, so the next geometry refresh does
        // not lay the whole log out to measure it again.
        documentSizeCache = (
            DocumentSizeCacheKey(
                revision: documentRevision,
                fontSizeTenths: Int((configuredFontSize * 10).rounded()),
                visibleWidth: Int(visible.width.rounded(.up)),
                visibleHeight: Int(visible.height.rounded(.up)),
                usesEstimatedLargeYAMLSize: false
            ),
            size
        )
        applyDocumentSizeIfNeeded(size)
        return true
    }

    private func updateDocumentSize() {
        guard let layoutManager, let textContainer, let storage = textStorage else { return }
        let visibleSize = enclosingScrollView?.contentSize ?? bounds.size
        let source = storage.string
        let usesEstimatedLargeYAMLSize = usesYAMLViewportAnalysis(source)
        let cacheKey = DocumentSizeCacheKey(
            revision: documentRevision,
            fontSizeTenths: Int((configuredFontSize * 10).rounded()),
            visibleWidth: Int(visibleSize.width.rounded(.up)),
            visibleHeight: Int(visibleSize.height.rounded(.up)),
            usesEstimatedLargeYAMLSize: usesEstimatedLargeYAMLSize
        )

        if let cached = documentSizeCache, cached.key == cacheKey {
            applyDocumentSizeIfNeeded(cached.size)
            return
        }

        let targetSize: NSSize
        if usesEstimatedLargeYAMLSize {
            let metrics = documentLineMetrics(for: source)
            let lineHeight = max(1, layoutManager.defaultLineHeight(for: currentBaseFont))
            let columnWidth = widthOfSingleSpace()
            targetSize = NSSize(
                width: Self.documentLength(
                    content: CGFloat(metrics.maxLineUTF16Length) * columnWidth + textContainerInset.width * 2,
                    visible: visibleSize.width,
                    allowance: Self.documentEdgeAllowance.width
                ),
                height: Self.documentLength(
                    content: CGFloat(max(1, metrics.lineCount)) * lineHeight + textContainerInset.height * 2,
                    visible: visibleSize.height,
                    allowance: Self.documentEdgeAllowance.height
                )
            )
        } else {
            layoutManager.ensureLayout(for: textContainer)
            let usedRect = layoutManager.usedRect(for: textContainer)
            targetSize = NSSize(
                width: Self.documentLength(
                    content: usedRect.width + textContainerInset.width * 2,
                    visible: visibleSize.width,
                    allowance: Self.documentEdgeAllowance.width
                ),
                height: Self.documentLength(
                    content: usedRect.height + textContainerInset.height * 2,
                    visible: visibleSize.height,
                    allowance: Self.documentEdgeAllowance.height
                )
            )
        }

        documentSizeCache = (cacheKey, targetSize)
        applyDocumentSizeIfNeeded(targetSize)
    }

    private func applyDocumentSizeIfNeeded(_ size: NSSize) {
        if abs(frame.width - size.width) > 1 || abs(frame.height - size.height) > 1 {
            frame.size = size
            (enclosingScrollView as? ManifestTextScrollView)?.keepAtEnd()
        }
    }

    /// The document is as large as the visible area, or its content plus a
    /// margin once the content no longer fits. A margin added to content that
    /// fits made a scroller appear, which shrank the visible area, after
    /// which the text view sized itself back down and the scroller went away
    /// again: every turn started another window layout pass until AppKit
    /// gave up.
    private static func documentLength(content: CGFloat, visible: CGFloat, allowance: CGFloat) -> CGFloat {
        content > visible ? ceil(content + allowance) : visible
    }

    private func invalidateDocumentMetrics() {
        documentRevision += 1
        documentLineMetricsCache = nil
        documentSizeCache = nil
    }

    private func documentLineMetrics(for source: String) -> DocumentLineMetrics {
        if let cached = documentLineMetricsCache, cached.revision == documentRevision {
            return cached.metrics
        }

        var lineStartUTF16Offsets = source.isEmpty ? [] : [0]
        var currentLineLength = 0
        var maxLineLength = 0
        var utf16Offset = 0
        var previousWasCarriageReturn = false

        // One pass over the UTF-8 bytes of a native string: reading the text
        // view's bridged string a character at a time costs several times
        // more. Outside logs (whose storage drops the escape codes) the
        // represented text is that native string already.
        var native = contentStyle == .ansiLogs || representedText.utf16.count != (textStorage?.length ?? -1) ? source : representedText
        native.makeContiguousUTF8()
        native.withUTF8 { bytes in
            for byte in bytes {
                switch byte {
                case 10:
                    if previousWasCarriageReturn {
                        lineStartUTF16Offsets[lineStartUTF16Offsets.count - 1] = utf16Offset + 1
                    } else {
                        maxLineLength = max(maxLineLength, currentLineLength)
                        currentLineLength = 0
                        lineStartUTF16Offsets.append(utf16Offset + 1)
                    }
                    previousWasCarriageReturn = false
                    utf16Offset += 1
                case 13:
                    maxLineLength = max(maxLineLength, currentLineLength)
                    currentLineLength = 0
                    lineStartUTF16Offsets.append(utf16Offset + 1)
                    previousWasCarriageReturn = true
                    utf16Offset += 1
                case 0x80...0xBF:
                    // A continuation byte adds no UTF-16 unit of its own.
                    break
                default:
                    // A lead byte of four bytes is a surrogate pair in UTF-16.
                    let units = byte >= 0xF0 ? 2 : 1
                    currentLineLength += units
                    utf16Offset += units
                    previousWasCarriageReturn = false
                }
            }
        }

        maxLineLength = max(maxLineLength, currentLineLength)
        let metrics = DocumentLineMetrics(
            lineCount: lineStartUTF16Offsets.count,
            maxLineUTF16Length: maxLineLength,
            lineStartUTF16Offsets: lineStartUTF16Offsets
        )
        documentLineMetricsCache = (documentRevision, metrics)
        return metrics
    }

    /// Styles `range`, touching only the characters whose attributes differ.
    /// Setting them anew for every key made AppKit lay out all lines around
    /// the viewport again to show one changed character.
    private func applyYAMLStyle(
        in storage: NSTextStorage,
        range: NSRange,
        base: [NSAttributedString.Key: Any],
        highlights: [YAMLHighlightSpan],
        issues: [YAMLValidationIssue]
    ) {
        let styled = NSMutableAttributedString(string: storage.mutableString.substring(with: range), attributes: base)
        func local(_ other: NSRange) -> NSRange? {
            guard other.location >= range.location, NSMaxRange(other) <= NSMaxRange(range) else { return nil }
            return NSRange(location: other.location - range.location, length: other.length)
        }
        for span in highlights {
            guard let place = local(span.range) else { continue }
            styled.addAttribute(.foregroundColor, value: manifestPalette.color(for: span.kind), range: place)
        }
        var issuesElsewhere: [YAMLValidationIssue] = []
        for issue in issues {
            guard let place = issue.range.flatMap({ local($0.nsRange) }) else {
                issuesElsewhere.append(issue)
                continue
            }
            styled.addAttributes(issue.attributes(palette: manifestPalette), range: place)
            styled.addAttribute(.toolTip, value: issue.message, range: place)
        }

        var index = 0
        while index < styled.length {
            var wantedRun = CFRange(), currentRun = CFRange()
            let wanted = CFAttributedStringGetAttributes(styled, index, &wantedRun)
            let current = CFAttributedStringGetAttributes(storage, range.location + index, &currentRun)
            let end = min(
                wantedRun.location + wantedRun.length,
                currentRun.location + currentRun.length - range.location
            )
            if !CFEqual(wanted, current) {
                storage.setAttributes(
                    styled.attributes(at: index, effectiveRange: nil),
                    range: NSRange(location: range.location + index, length: end - index)
                )
            }
            index = end
        }
        applyYAMLDiagnostics(in: storage, issues: issuesElsewhere)
    }

    private func applyYAMLHighlighting(in storage: NSTextStorage, fullRange: NSRange, highlights: [YAMLHighlightSpan]) {
        for span in highlights where span.range.location >= fullRange.location && NSMaxRange(span.range) <= NSMaxRange(fullRange) {
            storage.addAttributes(
                [.foregroundColor: manifestPalette.color(for: span.kind)],
                range: span.range
            )
        }
    }

    private func applyYAMLDiagnostics(in storage: NSTextStorage, issues: [YAMLValidationIssue]) {
        for issue in issues {
            guard let range = issue.range?.nsRange, NSMaxRange(range) <= storage.length else { continue }
            storage.addAttributes(issue.attributes(palette: manifestPalette), range: range)
            // Hovering the underlined text shows the message.
            storage.addAttribute(.toolTip, value: issue.message, range: range)
        }
    }

    /// Gives every issue a range inside the current text: issues with only a
    /// line get that line's content; ranges past the end (from text that has
    /// since changed) are dropped until the next validation lands.
    private func locatedIssues(_ issues: [YAMLValidationIssue], in text: NSString) -> [YAMLValidationIssue] {
        issues.compactMap { issue in
            if let range = issue.range?.nsRange {
                return NSMaxRange(range) <= text.length ? issue : nil
            }
            guard let line = issue.line, line >= 1 else { return nil }
            let starts = documentLineMetrics(for: string).lineStartUTF16Offsets
            guard starts.indices.contains(line - 1) else { return nil }
            let location = starts[line - 1]
            let lineRange = text.lineRange(for: NSRange(location: location, length: 0))
            let trimmed = trimmedLineRange(lineRange, in: text)
            let range = trimmed.length > 0 ? trimmed : NSRange(location: lineRange.location, length: min(1, text.length - lineRange.location))
            guard range.length > 0 else { return nil }
            return YAMLValidationIssue(
                source: issue.source,
                severity: issue.severity,
                message: issue.message,
                line: issue.line,
                column: issue.column,
                range: YAMLValidationRange(location: range.location, length: range.length)
            )
        }
    }

    private func applyDescribeHighlighting(in storage: NSTextStorage, range: NSRange) {
        let nsString = storage.string as NSString
        let lineSearchRange = nsString.lineRange(for: range)
        nsString.enumerateSubstrings(in: lineSearchRange, options: [.byLines, .substringNotRequired]) { _, lineRange, _, _ in
            let trimmedRange = self.trimmedLineRange(lineRange, in: nsString)
            guard trimmedRange.length > 0 else { return }

            let line = nsString.substring(with: trimmedRange)
            guard let colonIndex = line.firstIndex(of: ":") else { return }
            let keyLength = colonIndex.utf16Offset(in: line)
            guard keyLength > 0 else { return }

            let leadingWhitespace = line.prefix { $0 == " " || $0 == "\t" }.count
            let keyRange = NSRange(location: trimmedRange.location + leadingWhitespace, length: max(0, keyLength - leadingWhitespace))
            guard keyRange.length > 0 else { return }

            let isSectionHeader = line[line.index(after: colonIndex)...].trimmingCharacters(in: .whitespaces).isEmpty
            storage.addAttributes([
                .foregroundColor: isSectionHeader ? self.manifestPalette.describeSection : self.manifestPalette.describeKey,
                .font: NSFont.monospacedSystemFont(ofSize: self.configuredFontSize, weight: isSectionHeader ? .semibold : .medium)
            ], range: keyRange)

            let colonLocation = trimmedRange.location + keyLength
            storage.addAttribute(
                .foregroundColor,
                value: self.manifestPalette.describeColon,
                range: NSRange(location: colonLocation, length: 1)
            )
        }
    }

    static func separatorLineRanges(in text: String) -> [NSRange] {
        guard text.contains("────") else { return [] }
        let nsText = text as NSString
        var ranges: [NSRange] = []
        nsText.enumerateSubstrings(in: NSRange(location: 0, length: nsText.length), options: [.byLines, .substringNotRequired]) { _, lineRange, _, _ in
            guard lineRange.length >= 8, nsText.character(at: lineRange.location) == 0x2500 else { return }
            let line = nsText.substring(with: lineRange)
            if line.unicodeScalars.allSatisfy({ $0.value == 0x2500 }) {
                ranges.append(lineRange)
            }
        }
        return ranges
    }

    func setTintsLogLevels(_ tints: Bool) {
        guard tintsLogLevels != tints else { return }
        tintsLogLevels = tints
        levelLineRanges = tints && contentStyle == .ansiLogs
            ? ResourceLogLevelTintRanges.lines(in: textStorage?.mutableString ?? NSMutableString(), from: 0)
            : []
        needsDisplay = true
    }

    /// A band across the full width behind each tinted line in `rect`.
    private func drawLevelTints(in rect: NSRect) {
        guard let layoutManager, let textContainer else { return }
        let origin = textContainerOrigin
        let visibleGlyphs = layoutManager.glyphRange(forBoundingRect: rect.offsetBy(dx: -origin.x, dy: -origin.y), in: textContainer)
        let visible = layoutManager.characterRange(forGlyphRange: visibleGlyphs, actualGlyphRange: nil)
        var lower = 0
        var upper = levelLineRanges.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if NSMaxRange(levelLineRanges[middle].range) < visible.location { lower = middle + 1 } else { upper = middle }
        }
        let width = max(bounds.maxX, visibleRect.maxX)
        for (range, level) in levelLineRanges[lower...] {
            guard range.location <= NSMaxRange(visible) else { break }
            let glyphIndex = layoutManager.glyphIndexForCharacter(at: range.location)
            let line = layoutManager.lineFragmentRect(forGlyphAt: glyphIndex, effectiveRange: nil)
            let ink = level == .error ? manifestPalette.errorUnderline : manifestPalette.warningUnderline
            let opacity = level == .error ? RuneLogLevelTint.errorOpacity : RuneLogLevelTint.warningOpacity
            ink.withAlphaComponent(opacity).setFill()
            NSRect(x: bounds.minX, y: origin.y + line.minY, width: width - bounds.minX, height: line.height).fill()
            ink.setFill()
            NSRect(x: visibleRect.minX, y: origin.y + line.minY, width: level == .error ? 4 : 2, height: line.height).fill()
        }
    }

    private func drawSeparatorRules(in rect: NSRect) {
        guard let layoutManager, let textContainer else { return }
        let origin = textContainerOrigin
        let visibleGlyphs = layoutManager.glyphRange(forBoundingRect: rect.offsetBy(dx: -origin.x, dy: -origin.y), in: textContainer)
        let visibleCharacters = layoutManager.characterRange(forGlyphRange: visibleGlyphs, actualGlyphRange: nil)
        let leading = origin.x + textContainer.lineFragmentPadding
        let trailing = max(bounds.maxX, visibleRect.maxX) - textContainerInset.width
        guard trailing > leading else { return }
        manifestPalette.comment.withAlphaComponent(0.55).setFill()
        for range in separatorLineRanges where NSIntersectionRange(range, visibleCharacters).length > 0 {
            let glyphIndex = layoutManager.glyphIndexForCharacter(at: range.location)
            let line = layoutManager.lineFragmentRect(forGlyphAt: glyphIndex, effectiveRange: nil)
            let y = (origin.y + line.midY).rounded(.down)
            NSRect(x: leading, y: y, width: trailing - leading, height: 1).fill()
        }
    }

    private func drawIndentGuides(in rect: NSRect) {
        guard let layoutManager else { return }
        guard let visibleRange = visibleCharacterRange else { return }

        let guideColor = manifestPalette.indentGuide
        let path = NSBezierPath()
        let columnWidth = widthOfSingleSpace()
        let textOrigin = textContainerOrigin
        let nsString = string as NSString
        let guideMetrics = YAMLIndentGuideMetrics(indentWidth: Self.yamlIndentWidth)
        let lineSearchRange = nsString.lineRange(for: visibleRange)

        nsString.enumerateSubstrings(in: lineSearchRange, options: [.byLines, .substringNotRequired]) { _, substringRange, _, _ in
            let glyphRange = layoutManager.glyphRange(forCharacterRange: substringRange, actualCharacterRange: nil)
            guard glyphRange.length > 0 else { return }
            let lineRect = layoutManager.lineFragmentRect(forGlyphAt: glyphRange.location, effectiveRange: nil)
            let line = nsString.substring(with: substringRange)
            let leadingColumns = indentationColumns(in: line)

            for level in guideMetrics.guideLevels(forIndentColumns: leadingColumns) {
                let x = textOrigin.x + guideMetrics.guideXPosition(forLevel: level, columnWidth: columnWidth, insetX: 0)
                path.move(to: NSPoint(x: x, y: textOrigin.y + lineRect.minY + 1))
                path.line(to: NSPoint(x: x, y: textOrigin.y + lineRect.maxY - 1))
            }
        }

        guideColor.setStroke()
        path.lineWidth = 0.75
        path.stroke()
    }

    private func drawWhitespaceMarkers(in rect: NSRect) {
        guard let layoutManager, let textContainer else { return }
        guard let visibleRange = visibleCharacterRange else { return }

        let nsString = string as NSString
        let attributes: [NSAttributedString.Key: Any] = [
            .font: NSFont.monospacedSystemFont(ofSize: 10, weight: .semibold),
            .foregroundColor: manifestPalette.tabMarkerText
        ]
        let marker = NSAttributedString(string: "\u{2192}", attributes: attributes)
        let markerMetrics = YAMLTabMarkerMetrics()

        let dot = NSAttributedString(string: "·", attributes: [.font: currentBaseFont, .foregroundColor: manifestPalette.comment])
        let end = NSAttributedString(string: "¬", attributes: [.font: currentBaseFont, .foregroundColor: manifestPalette.comment])
        for index in visibleRange.location..<min(nsString.length, NSMaxRange(visibleRange)) {
            let code = nsString.character(at: index)
            guard code == 9 || code == 32 || code == 10 || code == 13 else { continue }
            if code == 13, index + 1 < nsString.length, nsString.character(at: index + 1) == 10 { continue }
            let glyphRange = layoutManager.glyphRange(forCharacterRange: NSRange(location: index, length: 1), actualCharacterRange: nil)
            guard glyphRange.length > 0 else { continue }
            let glyphRect = layoutManager.boundingRect(forGlyphRange: glyphRange, in: textContainer)
            let lineRect = layoutManager.lineFragmentRect(forGlyphAt: glyphRange.location, effectiveRange: nil)
            let textOrigin = textContainerOrigin
            if code != 9 {
                let origin = NSPoint(x: textOrigin.x + glyphRect.minX, y: textOrigin.y + lineRect.minY)
                if rect.intersects(NSRect(origin: origin, size: NSSize(width: widthOfSingleSpace(), height: lineRect.height))) {
                    (code == 32 ? dot : end).draw(at: origin)
                }
                continue
            }
            let pillRect = markerMetrics.markerRect(
                glyphRect: glyphRect.offsetBy(dx: textOrigin.x, dy: textOrigin.y),
                lineRect: lineRect.offsetBy(dx: textOrigin.x, dy: textOrigin.y)
            )
            manifestPalette.tabMarkerBackground.setFill()
            NSBezierPath(roundedRect: pillRect, xRadius: RuneRadius.inline, yRadius: RuneRadius.inline).fill()

            let markerSize = marker.size()
            marker.draw(
                at: NSPoint(
                    x: pillRect.midX - markerSize.width / 2,
                    y: pillRect.midY - markerSize.height / 2 - 0.5
                )
            )
        }
    }

    private func drawIssueMarkers(in rect: NSRect) {
        guard let layoutManager else { return }
        guard let visibleRange = visibleCharacterRange else { return }

        var drawnLines: Set<Int> = []
        let nsString = string as NSString
        let textOrigin = textContainerOrigin
        for issue in activeValidationIssues {
            guard let issueRange = issue.range?.nsRange else { continue }
            guard NSIntersectionRange(issueRange, visibleRange).length > 0 || visibleRange.contains(issueRange.location) else { continue }

            let lineRange = nsString.lineRange(for: NSRange(location: min(issueRange.location, nsString.length), length: 0))
            guard drawnLines.insert(lineRange.location).inserted else { continue }

            let glyphRange = layoutManager.glyphRange(forCharacterRange: lineRange, actualCharacterRange: nil)
            guard glyphRange.length > 0 else { continue }
            let lineRect = layoutManager.lineFragmentRect(forGlyphAt: glyphRange.location, effectiveRange: nil)
            let color = issue.severity == .error ? manifestPalette.errorUnderline : manifestPalette.warningUnderline
            color.setFill()

            let markerRect = NSRect(
                x: max(3, textOrigin.x - 7),
                y: textOrigin.y + lineRect.midY - 2.5,
                width: 5,
                height: 5
            )
            NSBezierPath(ovalIn: markerRect).fill()
        }
    }

    private var visibleCharacterRange: NSRange? {
        guard let layoutManager, let textContainer, let scrollView = enclosingScrollView else { return nil }
        let textOrigin = textContainerOrigin
        let visibleRect = scrollView.contentView.bounds.offsetBy(dx: -textOrigin.x, dy: -textOrigin.y)
        let glyphRange = layoutManager.glyphRange(forBoundingRect: visibleRect, in: textContainer)
        return layoutManager.characterRange(forGlyphRange: glyphRange, actualGlyphRange: nil)
    }

    private func widthOfSingleSpace() -> CGFloat {
        let sample = " " as NSString
        let size = sample.size(withAttributes: [.font: currentBaseFont])
        return max(1, size.width)
    }

    private static func yamlParagraphStyle(font: NSFont) -> NSParagraphStyle {
        let spaceWidth = max(1, (" " as NSString).size(withAttributes: [.font: font]).width)
        let interval = YAMLTabStopMetrics(indentWidth: yamlIndentWidth).defaultInterval(spaceWidth: spaceWidth)
        let style = NSMutableParagraphStyle()
        style.tabStops = (1...80).map { index in
            NSTextTab(textAlignment: .natural, location: CGFloat(index) * interval)
        }
        style.defaultTabInterval = interval
        return style
    }

    private func trimmedLineRange(_ lineRange: NSRange, in nsString: NSString) -> NSRange {
        var length = lineRange.length
        while length > 0 {
            let character = nsString.character(at: lineRange.location + length - 1)
            if character == 10 || character == 13 {
                length -= 1
            } else {
                break
            }
        }
        return NSRange(location: lineRange.location, length: length)
    }

    private func currentLineColumn(at location: Int) -> Int {
        let nsString = string as NSString
        let safeLocation = min(max(0, location), nsString.length)
        let lineRange = nsString.lineRange(for: NSRange(location: safeLocation, length: 0))
        guard safeLocation >= lineRange.location else { return 0 }
        return safeLocation - lineRange.location
    }

    private func indentSelectedLines() {
        replaceSelectedLines { "  " + $0 }
    }

    private func outdentSelectedLines() {
        replaceSelectedLines { line in
            if line.hasPrefix("  ") {
                return String(line.dropFirst(2))
            }
            if line.hasPrefix(" ") || line.hasPrefix("\t") {
                return String(line.dropFirst())
            }
            return line
        }
    }

    private func replaceSelectedLines(transform: (String) -> String) {
        let nsString = string as NSString
        let selection = selectedRange()
        let selectedLineRange = nsString.lineRange(for: selection)
        let selectedText = nsString.substring(with: selectedLineRange)
        let hasTrailingNewline = selectedText.hasSuffix("\n") || selectedText.hasSuffix("\r")
        var lines = selectedText.split(omittingEmptySubsequences: false, whereSeparator: \.isNewline).map(String.init)

        if hasTrailingNewline, lines.last == "" {
            lines.removeLast()
        }

        let replacement = lines.map(transform).joined(separator: "\n") + (hasTrailingNewline ? "\n" : "")
        insertText(replacement, replacementRange: selectedLineRange)
        setSelectedRange(NSRange(location: selectedLineRange.location, length: (replacement as NSString).length))
    }

    private func deduplicatedIssues(_ issues: [YAMLValidationIssue]) -> [YAMLValidationIssue] {
        var seen: Set<String> = []
        return issues.filter { issue in
            seen.insert(issue.id).inserted
        }
    }
}

struct ManifestPalette: Equatable {
    let background: NSColor
    var textBackgrounds: [NSColor] {
        let base = RuneThemeContrast.RGB(background)
        return [base.nsColor, RuneThemeContrast.RGB(selection).over(base).nsColor,
                RuneThemeContrast.RGB(searchMatchBackground).over(base).nsColor]
    }
    let foreground: NSColor
    let accent: NSColor
    let selection: NSColor
    let searchMatchBackground: NSColor
    let searchMatchUnderline: NSColor
    let activeSearchMatchBackground: NSColor
    let activeSearchMatchUnderline: NSColor
    let key: NSColor
    let string: NSColor
    let number: NSColor
    let boolean: NSColor
    let comment: NSColor
    let directive: NSColor
    let anchor: NSColor
    let indentGuide: NSColor
    let tabMarkerText: NSColor
    let tabMarkerBackground: NSColor
    let errorUnderline: NSColor
    let errorBackground: NSColor
    let warningUnderline: NSColor
    let warningBackground: NSColor
    let describeKey: NSColor
    let describeSection: NSColor
    let describeColon: NSColor

    static func resolved(_ theme: RuneResolvedTheme) -> ManifestPalette {
        guard !theme.isNative,
              let appKit = theme.appKitPalette,
              let syntax = theme.syntaxPalette else {
            return native
        }
        return themed(
            background: theme.palette.map { NSColor($0.documentSurface) } ?? .textBackgroundColor,
            foreground: appKit.foreground,
            accent: appKit.accent,
            key: syntax.key,
            string: syntax.string,
            number: syntax.number,
            boolean: syntax.boolean,
            comment: syntax.comment,
            directive: syntax.directive,
            anchor: syntax.anchor,
            danger: appKit.danger,
            warning: appKit.warning,
            selectionAlpha: selectionAlpha(for: theme, fallback: appKit.selectedAlpha),
            usesLightBackground: theme.preferredColorScheme == .light
        )
    }

    private static func selectionAlpha(for theme: RuneResolvedTheme, fallback: CGFloat) -> CGFloat {
        switch theme.builtin {
        case .contrastDark: return 0.24
        case .contrastLight: return 0.20
        case .paper, .daylight: return 0.18
        case .aurora, .graphiteBlue, .emberGlass, .mossTerminal, .fjord: return 0.24
        case .native: return fallback
        case nil: return fallback
        }
    }

    private static var native: ManifestPalette {
        let base = RuneThemeContrast.RGB(NSColor.textBackgroundColor)
        let surfaces = [base.nsColor, RuneThemeContrast.RGB(NSColor.controlAccentColor).over(base, opacity: 0.24).nsColor,
                        RuneThemeContrast.RGB(NSColor.systemOrange).over(base, opacity: 0.18).nsColor]
        func ink(_ color: NSColor) -> NSColor { RuneThemeContrast.readable(color, over: surfaces) }
        return ManifestPalette(
        background: .textBackgroundColor,
        foreground: ink(.labelColor),
        accent: .controlAccentColor,
        selection: NSColor.controlAccentColor.withAlphaComponent(0.22),
        searchMatchBackground: NSColor.systemOrange.withAlphaComponent(0.18),
        searchMatchUnderline: NSColor.systemOrange,
        activeSearchMatchBackground: NSColor.controlAccentColor.withAlphaComponent(0.24),
        activeSearchMatchUnderline: NSColor.controlAccentColor,
        key: ink(.systemBlue),
        string: ink(.systemGreen),
        number: ink(.systemOrange),
        boolean: ink(.systemPurple),
        comment: ink(.secondaryLabelColor),
        directive: ink(.systemPink),
        anchor: ink(.systemTeal),
        indentGuide: NSColor.separatorColor.withAlphaComponent(0.28),
        tabMarkerText: ink(.systemRed),
        tabMarkerBackground: NSColor.systemRed.withAlphaComponent(0.14),
        errorUnderline: .systemRed,
        errorBackground: NSColor.systemRed.withAlphaComponent(0.12),
        warningUnderline: .systemOrange,
        warningBackground: NSColor.systemOrange.withAlphaComponent(0.1),
        describeKey: ink(.systemCyan),
        describeSection: ink(.controlAccentColor),
        describeColon: ink(.secondaryLabelColor)
    )
    }

    private static func themed(
        background: NSColor,
        foreground: String,
        accent: String,
        key: String,
        string: String,
        number: String,
        boolean: String,
        comment: String,
        directive: String,
        anchor: String,
        danger: String,
        warning: String,
        selectionAlpha: CGFloat = 0.24,
        usesLightBackground: Bool = false
    ) -> ManifestPalette {
        let accentColor = NSColor.runeHex(accent)
        let dangerColor = NSColor.runeHex(danger)
        let warningColor = NSColor.runeHex(warning)
        return ManifestPalette(
            background: background,
            foreground: NSColor.runeHex(foreground),
            accent: accentColor,
            selection: accentColor.withAlphaComponent(selectionAlpha),
            searchMatchBackground: warningColor.withAlphaComponent(0.18),
            searchMatchUnderline: warningColor.withAlphaComponent(0.98),
            activeSearchMatchBackground: accentColor.withAlphaComponent(0.24),
            activeSearchMatchUnderline: accentColor,
            key: NSColor.runeHex(key),
            string: NSColor.runeHex(string),
            number: NSColor.runeHex(number),
            boolean: NSColor.runeHex(boolean),
            comment: NSColor.runeHex(comment),
            directive: NSColor.runeHex(directive),
            anchor: NSColor.runeHex(anchor),
            indentGuide: NSColor.runeHex(comment).withAlphaComponent(0.32),
            tabMarkerText: dangerColor,
            tabMarkerBackground: dangerColor.withAlphaComponent(0.15),
            errorUnderline: dangerColor,
            errorBackground: dangerColor.withAlphaComponent(0.12),
            warningUnderline: warningColor,
            warningBackground: warningColor.withAlphaComponent(0.12),
            describeKey: NSColor.runeHex(key),
            describeSection: accentColor,
            describeColon: NSColor.runeHex(comment)
        )
    }

    func color(for kind: YAMLHighlightKind) -> NSColor {
        switch kind {
        case .key:
            return key
        case .string:
            return string
        case .number:
            return number
        case .boolean:
            return boolean
        case .comment:
            return comment
        case .directive:
            return directive
        case .anchor, .alias:
            return anchor
        }
    }
}

extension YAMLValidationIssue {
    fileprivate func attributes(palette: ManifestPalette) -> [NSAttributedString.Key: Any] {
        switch severity {
        case .error:
            return [
                .underlineStyle: NSUnderlineStyle.single.rawValue,
                .underlineColor: palette.errorUnderline,
                .backgroundColor: palette.errorBackground
            ]
        case .warning:
            return [
                .underlineStyle: NSUnderlineStyle.single.rawValue,
                .underlineColor: palette.warningUnderline,
                .backgroundColor: palette.warningBackground
            ]
        }
    }
}

private func indentationColumns(in line: String) -> Int {
    var columns = 0
    for character in line {
        switch character {
        case " ":
            columns += 1
        case "\t":
            columns += 2
        default:
            return columns
        }
    }
    return columns
}

/// The lines of a log the text view tints: errors and warnings.
enum ResourceLogLevelTintRanges {
    /// The error and warning lines of `text` that start at or after `location`.
    static func lines(in text: NSString, from location: Int) -> [(range: NSRange, level: RuneLogLineLevel)] {
        var ranges: [(range: NSRange, level: RuneLogLineLevel)] = []
        var start = location
        while start < text.length {
            var lineEnd = 0
            var contentEnd = 0
            text.getLineStart(nil, end: &lineEnd, contentsEnd: &contentEnd, for: NSRange(location: start, length: 0))
            let content = NSRange(location: start, length: contentEnd - start)
            if let level = RuneLogLevelClassifier.level(in: text, range: content), level <= .warning {
                ranges.append((content, level))
            }
            guard lineEnd > start else { break }
            start = lineEnd
        }
        return ranges
    }
}
