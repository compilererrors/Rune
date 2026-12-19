import AppKit
import SwiftUI
import struct RuneSharedCore.RuneLargeTextIndex
import enum RuneSharedCore.RuneTextGrowth
import struct RuneSharedUI.RuneLargeTextSurface
import RuneCore

/// The framed surface behind a document (YAML, Describe, Logs) or the
/// terminal transcript. Its role sets the tone, so code and terminals read
/// differently from the quiet control cards around them.
struct InspectorTextSurface<Content: View>: View {
    let minHeight: CGFloat
    var role: RuneSurfaceRole = .document
    @ViewBuilder var content: () -> Content
    @Environment(\.runeThemePalette) private var palette
    @Environment(\.colorScheme) private var colorScheme
    @Environment(\.runeDocumentFrameEmbedded) private var isEmbedded

    var body: some View {
        // Inside a document frame the frame draws the edge and the corners.
        let shape = RoundedRectangle(cornerRadius: isEmbedded ? 0 : RuneRadius.card, style: .continuous)
        GeometryReader { proxy in
            content()
                .frame(
                    width: max(1, proxy.size.width),
                    height: max(1, proxy.size.height),
                    alignment: .topLeading
                )
                .background(shape.fill(role.fill(palette: palette, colorScheme: colorScheme)))
                .overlay {
                    shape
                        .strokeBorder(role.frame(palette: palette), lineWidth: isEmbedded ? 0 : 1)
                        .allowsHitTesting(false)
                }
                .clipShape(shape)
        }
        .frame(minHeight: minHeight, maxHeight: .infinity, alignment: .topLeading)
    }
}

/// A long text handed down through views, compared by its bytes. SwiftUI
/// compares a view's values with `==` to decide what to redraw, and
/// `String.==` walks text that is not plain ASCII byte by byte to its first
/// difference: the whole of a followed log, in every view that holds it,
/// with every batch of lines. Here texts of different lengths differ at
/// once, and the same text is the same at once.
@propertyWrapper
struct RuneLongText: Equatable {
    var wrappedValue: String

    init(wrappedValue: String) {
        self.wrappedValue = wrappedValue
    }

    static func == (lhs: Self, rhs: Self) -> Bool {
        RuneTextGrowth.isSame(lhs.wrappedValue, rhs.wrappedValue)
    }
}

struct InspectorReadOnlyTextView: View {
    @RuneLongText var text: String
    let resetID: String
    var resetScrollOnExternalChange = true
    var contentStyle: AppKitManifestTextView.ContentStyle = .plainText
    var externalValidationIssues: [YAMLValidationIssue] = []
    var navigationRequest: YAMLTextNavigationRequest?
    var usesLargeTextSurface = false
    var allowsAutomaticLargeTextSurface = true
    var largeTextIndex: RuneLargeTextIndex?
    var largeTextScrollTargetLine: Int?
    var largeTextScrollTargetRevision: Int?
    var largeTextScrollsOnTargetLineChange = true
    var largeTextShowsLineNumbers = false
    var showsLineNumbers = false
    var searchQuery = ""
    var searchMatchCase = false
    var selectedSearchMatchIndex = 0
    var searchIndex: InspectorFindIndex?
    var searchMatchRanges: [NSRange]?
    var searchNavigationRevision = 0
    /// Logs: tint error and warning lines.
    var tintsLogLevels = false
    /// A followed log, kept at its end unless someone scrolls away from it.
    var followsEnd = false
    @RuneSetting(RuneSettingsKeys.terminalFontSize) private var appFontSize = RuneSettingsKeys.terminalFontSizeDefault
    @Environment(\.runeLanguage) private var language

    @RuneSetting(RuneSettingsKeys.yamlShowsHiddenCharacters) private var yamlMarkers = false
    @RuneSetting(RuneSettingsKeys.describeShowsHiddenCharacters) private var describeMarkers = false
    @Environment(\.runeResolvedTheme) private var theme
    @State private var visibleStyles = ManifestLineStyles()

    private var lineStyle: ((String) -> AttributedString)? {
        guard contentStyle == .yaml || contentStyle == .describe else { return nil }
        let markers = contentStyle == .yaml ? yamlMarkers : describeMarkers
        let palette = ManifestPalette.resolved(theme)
        return { [visibleStyles, contentStyle] in
            visibleStyles.render($0, style: contentStyle, palette: palette, markers: markers)
        }
    }

    private var shouldUseLargeTextSurface: Bool {
        usesLargeTextSurface || (allowsAutomaticLargeTextSurface && text.utf8.count > 250_000)
    }

    var body: some View {
        let resolvedSearchRanges = searchMatchRanges ?? searchIndex?.ranges
        let searchTargetLine = searchIndex?.matchLineNumber(selectedIndex: selectedSearchMatchIndex)
        let resolvedLargeTextIndex = largeTextIndex ?? searchIndex?.textIndex

        Group {
            if shouldUseLargeTextSurface {
                if let resolvedLargeTextIndex {
                    RuneLargeTextSurface(
                        index: resolvedLargeTextIndex,
                        placeholder: language.text(.textNoOutput),
                        scrollTargetLine: largeTextScrollTargetLine ?? searchTargetLine ?? navigationRequest?.line,
                        scrollTargetRevision: largeTextScrollTargetRevision
                            ?? (searchTargetLine == nil ? navigationRequest?.sequence : searchNavigationRevision),
                        scrollsOnTargetLineChange: largeTextScrollsOnTargetLineChange,
                        searchMatchRanges: resolvedSearchRanges ?? [],
                        selectedSearchMatchIndex: selectedSearchMatchIndex,
                        horizontalContentInset: RuneUILayoutMetrics.inspectorDocumentHorizontalInset,
                        verticalContentInset: RuneUILayoutMetrics.inspectorDocumentVerticalInset,
                        showsLineNumbers: largeTextShowsLineNumbers,
                        fontSize: CGFloat(RuneSettingsKeys.clampedTerminalFontSize(appFontSize)),
                        tintsLineLevels: tintsLogLevels,
                        followsEnd: followsEnd,
                        lineStyle: lineStyle
                    )
                } else if searchMatchRanges != nil {
                    ProgressView(language.text(.textPreparing))
                        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .center)
                } else {
                    RuneLargeTextSurface(
                        text: text,
                        placeholder: language.text(.textNoOutput),
                        scrollTargetLine: largeTextScrollTargetLine ?? navigationRequest?.line,
                        scrollTargetRevision: largeTextScrollTargetRevision ?? navigationRequest?.sequence,
                        scrollsOnTargetLineChange: largeTextScrollsOnTargetLineChange,
                        searchMatchRanges: resolvedSearchRanges ?? [],
                        selectedSearchMatchIndex: selectedSearchMatchIndex,
                        horizontalContentInset: RuneUILayoutMetrics.inspectorDocumentHorizontalInset,
                        verticalContentInset: RuneUILayoutMetrics.inspectorDocumentVerticalInset,
                        showsLineNumbers: largeTextShowsLineNumbers,
                        fontSize: CGFloat(RuneSettingsKeys.clampedTerminalFontSize(appFontSize)),
                        tintsLineLevels: tintsLogLevels,
                        followsEnd: followsEnd,
                        lineStyle: lineStyle
                    )
                }
            } else {
                AppKitManifestTextView(
                    text: .constant(text),
                    isEditable: false,
                    resetScrollOnExternalChange: resetScrollOnExternalChange,
                    contentStyle: contentStyle,
                    externalValidationIssues: externalValidationIssues,
                    navigationRequest: navigationRequest,
                    showsLineNumbers: showsLineNumbers,
                    searchQuery: searchQuery,
                    searchMatchCase: searchMatchCase,
                    selectedSearchMatchIndex: selectedSearchMatchIndex,
                    searchMatchRanges: resolvedSearchRanges,
                    searchNavigationRevision: searchNavigationRevision,
                    tintsLogLevels: tintsLogLevels,
                    followsEnd: followsEnd
                )
            }
        }
        .id(resetID)
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
    }
}

struct InspectorReadOnlyTextSurface: View {
    let text: String
    let minHeight: CGFloat
    let resetID: String
    var contentStyle: AppKitManifestTextView.ContentStyle = .plainText

    var body: some View {
        InspectorTextSurface(minHeight: minHeight) {
            InspectorReadOnlyTextView(
                text: text,
                resetID: resetID,
                contentStyle: contentStyle
            )
        }
    }
}

/// Only decorate rows the virtualized viewer requests. Attributes leave the
/// original characters and all UTF-16 offsets intact for selection and find.
final class ManifestLineStyles {
    private var recent: [String: (source: String, styled: AttributedString)] = [:]
    private var lastPalette: ManifestPalette?
    private var lastStyle: AppKitManifestTextView.ContentStyle?
    private var lastMarkers = false

    func render(
        _ text: String, style: AppKitManifestTextView.ContentStyle, palette: ManifestPalette, markers: Bool
    ) -> AttributedString {
        if palette != lastPalette || style != lastStyle || markers != lastMarkers {
            recent.removeAll(keepingCapacity: true)
            lastPalette = palette
            lastStyle = style
            lastMarkers = markers
        }
        if let entry = recent[text], RuneTextGrowth.isSame(entry.source, text) { return entry.styled }
        var result = AttributedString(text)
        func paint(_ range: NSRange, _ color: NSColor) {
            guard let span = Range(range, in: text),
                  let start = AttributedString.Index(span.lowerBound, within: result),
                  let end = AttributedString.Index(span.upperBound, within: result) else { return }
            result[start..<end].foregroundColor = Color(nsColor: color)
        }
        if style == .yaml, text.utf8.count <= 32_768 {
            for span in YAMLLanguageService.highlights(in: text) {
                paint(span.range, palette.color(for: span.kind))
            }
        } else if style == .describe, let colon = text.firstIndex(of: ":") {
            let offset = colon.utf16Offset(in: text)
            let section = text[text.index(after: colon)...].allSatisfy(\.isWhitespace)
            paint(NSRange(location: 0, length: offset), section ? palette.describeSection : palette.describeKey)
            paint(NSRange(location: offset, length: 1), palette.describeColon)
        }
        if markers {
            var start: AttributedString.Index?
            for index in result.characters.indices {
                if result.characters[index].isWhitespace {
                    if start == nil { start = index }
                } else if let lower = start {
                    result[lower..<index].underlineStyle = Text.LineStyle(pattern: .dot, color: Color(nsColor: palette.comment))
                    start = nil
                }
            }
            if let start { result[start..<result.endIndex].underlineStyle = Text.LineStyle(pattern: .dot, color: Color(nsColor: palette.comment)) }
        }
        if recent.count >= 512 { recent.removeAll(keepingCapacity: true) }
        if text.utf8.count <= 4096 { recent[text] = (text, result) }
        return result
    }
}

/// Retain just the current document for the lifetime of its inspector.
/// Identical contents share a result across search, selection and toolbar updates.
final class ManifestDisplayMemo<Value> {
    private var last: (source: String, result: Value)?

    func value(for source: String, transform: (String) -> Value) -> Value {
        if let last, RuneTextGrowth.isSame(last.source, source) { return last.result }
        let result = transform(source)
        last = (source, result)
        return result
    }
}
