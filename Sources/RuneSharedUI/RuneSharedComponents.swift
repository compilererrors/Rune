import AppKit
import RuneSharedCore
import SwiftUI

public struct RuneLargeTextColors: Sendable {
    public var foreground: Color
    public var secondary: Color
    public var accent: Color
    public var warning: Color
    public var danger: Color

    public init(foreground: Color = .primary, secondary: Color = .secondary,
                accent: Color = .accentColor, warning: Color = Color(nsColor: .systemOrange),
                danger: Color = Color(nsColor: .systemRed)) {
        self.foreground = foreground
        self.secondary = secondary
        self.accent = accent
        self.warning = warning
        self.danger = danger
    }
}

private struct RuneLargeTextColorsKey: EnvironmentKey {
    static let defaultValue = RuneLargeTextColors()
}

public extension EnvironmentValues {
    var runeLargeTextColors: RuneLargeTextColors {
        get { self[RuneLargeTextColorsKey.self] }
        set { self[RuneLargeTextColorsKey.self] = newValue }
    }
}

public struct RuneLargeTextSurface: View {
    @Environment(\.runeLargeTextColors) private var colors
    private static let renderWindowStrideInLines = 8

    private let index: RuneLargeTextIndex
    private let placeholder: String
    private let scrollTargetLine: Int?
    private let scrollTargetRevision: Int?
    private let scrollsOnTargetLineChange: Bool
    private let searchMatchRanges: [NSRange]
    private let selectedSearchMatchIndex: Int
    private let horizontalContentInset: CGFloat
    private let verticalContentInset: CGFloat
    private let showsLineNumbers: Bool
    private let fontSize: CGFloat
    private let tintsLineLevels: Bool
    private let followsEnd: Bool
    private let lineStyle: ((String) -> AttributedString)?
    private let onNearBottomChange: (Bool) -> Void
    @State private var verticalOffset: CGFloat = 0
    @State private var pendingProgrammaticScrollLine: Int?
    @State private var pendingSearchScrollTask: Task<Void, Never>?
    /// A followed text keeps its end in view until someone scrolls away;
    /// `RuneLargeTextScrollKeeper` moves the scroll view.
    @State private var staysAtEnd = true
    @Environment(\.accessibilityReduceMotion) private var accessibilityReduceMotion

    public init(
        text: String,
        placeholder: String = "No output",
        scrollTargetLine: Int? = nil,
        scrollTargetRevision: Int? = nil,
        scrollsOnTargetLineChange: Bool = true,
        searchMatchRanges: [NSRange] = [],
        selectedSearchMatchIndex: Int = 0,
        horizontalContentInset: CGFloat = 10,
        verticalContentInset: CGFloat = 8,
        showsLineNumbers: Bool = true,
        fontSize: CGFloat = 12,
        tintsLineLevels: Bool = false,
        followsEnd: Bool = false,
        lineStyle: ((String) -> AttributedString)? = nil,
        onNearBottomChange: @escaping (Bool) -> Void = { _ in }
    ) {
        self.index = RuneLargeTextIndex(text: text)
        self.placeholder = placeholder
        self.scrollTargetLine = scrollTargetLine
        self.scrollTargetRevision = scrollTargetRevision
        self.scrollsOnTargetLineChange = scrollsOnTargetLineChange
        self.searchMatchRanges = searchMatchRanges
        self.selectedSearchMatchIndex = selectedSearchMatchIndex
        self.horizontalContentInset = horizontalContentInset
        self.verticalContentInset = verticalContentInset
        self.showsLineNumbers = showsLineNumbers
        self.fontSize = fontSize
        self.tintsLineLevels = tintsLineLevels
        self.followsEnd = followsEnd
        self.lineStyle = lineStyle
        self.onNearBottomChange = onNearBottomChange
    }

    public init(
        index: RuneLargeTextIndex,
        placeholder: String = "No output",
        scrollTargetLine: Int? = nil,
        scrollTargetRevision: Int? = nil,
        scrollsOnTargetLineChange: Bool = true,
        searchMatchRanges: [NSRange] = [],
        selectedSearchMatchIndex: Int = 0,
        horizontalContentInset: CGFloat = 10,
        verticalContentInset: CGFloat = 8,
        showsLineNumbers: Bool = true,
        fontSize: CGFloat = 12,
        tintsLineLevels: Bool = false,
        followsEnd: Bool = false,
        lineStyle: ((String) -> AttributedString)? = nil,
        onNearBottomChange: @escaping (Bool) -> Void = { _ in }
    ) {
        self.index = index
        self.placeholder = placeholder
        self.scrollTargetLine = scrollTargetLine
        self.scrollTargetRevision = scrollTargetRevision
        self.scrollsOnTargetLineChange = scrollsOnTargetLineChange
        self.searchMatchRanges = searchMatchRanges
        self.selectedSearchMatchIndex = selectedSearchMatchIndex
        self.horizontalContentInset = horizontalContentInset
        self.verticalContentInset = verticalContentInset
        self.showsLineNumbers = showsLineNumbers
        self.fontSize = fontSize
        self.tintsLineLevels = tintsLineLevels
        self.followsEnd = followsEnd
        self.lineStyle = lineStyle
        self.onNearBottomChange = onNearBottomChange
    }

    public var body: some View {
        ScrollViewReader { proxy in
            GeometryReader { outerProxy in
                let viewportHeight = Self.clampedFiniteViewportHeight(outerProxy.size.height)
                ScrollView([.vertical, .horizontal]) {
                    if index.lineCount == 0 {
                        Text(placeholder)
                            .font(.system(size: fontSize, weight: .regular, design: .monospaced))
                            .foregroundStyle(colors.secondary)
                            .frame(maxWidth: .infinity, alignment: .topLeading)
                            .padding(.horizontal, horizontalContentInset)
                            .padding(.vertical, verticalContentInset)
                    } else {
                        sparseContent(viewportHeight: viewportHeight)
                    }
                }
                .coordinateSpace(name: coordinateSpaceName)
                .onPreferenceChange(RuneLargeTextVerticalOffsetPreferenceKey.self) { measuredOffset in
                    guard let measuredOffset, measuredOffset.isFinite else { return }
                    let normalizedOffset = max(0, measuredOffset)
                    let renderOffset = CGFloat(
                        layout(viewportHeight: viewportHeight).renderWindowOffset(
                            verticalOffset: Double(normalizedOffset),
                            strideInLines: Self.renderWindowStrideInLines
                        )
                    )
                    let didReachPendingTarget = pendingProgrammaticScrollLine.map {
                        measuredViewport(
                            verticalOffset: normalizedOffset,
                            viewportHeight: viewportHeight,
                            contains: $0
                        )
                    } ?? false
                    if pendingProgrammaticScrollLine == nil || didReachPendingTarget {
                        pendingProgrammaticScrollLine = nil
                    }
                    // At the end the lines to draw follow from the text.
                    if pendingProgrammaticScrollLine == nil, !keepsEnd, verticalOffset != renderOffset {
                        verticalOffset = renderOffset
                    }
                    onNearBottomChange(isNearBottom(verticalOffset: normalizedOffset, viewportHeight: viewportHeight))
                }
                .onChange(of: index.lineCount) { _, _ in
                    clampScrollIfNeeded(proxy: proxy, viewportHeight: viewportHeight)
                }
                .onChange(of: followsEnd) { _, follows in
                    if !follows, staysAtEnd { verticalOffset = endOffset(viewportHeight: viewportHeight) }
                    staysAtEnd = true
                }
                .onChange(of: index.utf16Length) { _, _ in
                    clampScrollIfNeeded(proxy: proxy, viewportHeight: viewportHeight)
                }
                .onChange(of: outerProxy.size.height) { _, height in
                    clampScrollIfNeeded(proxy: proxy, viewportHeight: Self.clampedFiniteViewportHeight(height))
                }
            }
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
            .background(.secondary.opacity(0.08), in: RoundedRectangle(cornerRadius: 8))
            .onAppear {
                scheduleScrollToActiveSearchTarget(proxy: proxy)
            }
            .onChange(of: scrollTargetLine) { _, _ in
                if scrollsOnTargetLineChange {
                    scheduleScrollToActiveSearchTarget(proxy: proxy)
                }
            }
            .onChange(of: scrollTargetRevision) { _, _ in
                scheduleScrollToActiveSearchTarget(proxy: proxy)
            }
            .onDisappear {
                pendingSearchScrollTask?.cancel()
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
    }

    /// `GeometryReader` inside a `ScrollViewReader` can receive a collapsed or non-finite proposal from SwiftUI;
    /// virtualization math then uses a bogus viewport height and the surface can look “cut off” after roughly
    /// `visibleLimit + overscan*2` rows (~80 on typical laptop metrics).
    private static func clampedFiniteViewportHeight(_ raw: CGFloat) -> CGFloat {
        guard raw.isFinite, raw > 2 else { return 480 }
        return min(max(raw, 120), 16_384)
    }

    private var coordinateSpaceName: String {
        "RuneLargeTextSurfaceScroll"
    }

    private var rowHeight: CGFloat {
        ceil(fontSize * 1.45)
    }

    private var verticalPadding: CGFloat {
        max(0, verticalContentInset)
    }

    private var lineNumberColumnWidth: CGFloat {
        guard showsLineNumbers else { return 0 }
        return CGFloat(max(3, String(max(1, index.lineCount)).count)) * max(7, fontSize * 0.66)
    }

    private func sparseContent(viewportHeight: CGFloat) -> some View {
        let visible = visibleViewport(viewportHeight: viewportHeight)
        let contentHeight = layout(viewportHeight: viewportHeight).contentHeight
        let targetLine = scrollTargetLine.flatMap { line in
            line > 0 && line <= index.lineCount ? line : nil
        }

        return ZStack(alignment: .topLeading) {
            GeometryReader { proxy in
                Color.clear.preference(
                    key: RuneLargeTextVerticalOffsetPreferenceKey.self,
                    value: -proxy.frame(in: .named(coordinateSpaceName)).minY
                )
            }
            // The scroll view knows its actual viewport, including the space
            // taken by a visible scroller. A guessed gutter can centre short
            // lines until the first scroll, shifting the whole document.
            .containerRelativeFrame(.horizontal)
            .frame(height: 1)

            RuneLargeTextScrollKeeper(
                keepsEnd: keepsEnd,
                onScroll: { isAtEnd in
                    guard followsEnd, pendingProgrammaticScrollLine == nil, staysAtEnd != isAtEnd else { return }
                    if !isAtEnd { verticalOffset = endOffset(viewportHeight: viewportHeight) }
                    staysAtEnd = isAtEnd
                },
                mountedLines: visible.startLine...max(visible.startLine, visible.startLine + visible.lines.count - 1),
                rowHeight: rowHeight,
                verticalPadding: verticalPadding
            )
            .frame(width: 1, height: 1)
            .accessibilityHidden(true)

            if let targetLine {
                scrollAnchor(
                    y: yOffset(for: targetLine),
                    contentHeight: CGFloat(contentHeight),
                    id: matchScrollTargetID(for: targetLine)
                )
            }

            if index.lineCount > 0, targetLine != index.lineCount {
                scrollAnchor(
                    y: yOffset(for: index.lineCount),
                    contentHeight: CGFloat(contentHeight),
                    id: bottomScrollTargetID(for: index.lineCount)
                )
            }

            VStack(alignment: .leading, spacing: 0) {
                // Keep the render window at its real layout position. A visual `offset` leaves the stack's
                // layout frame at the top, so SwiftUI can cull every row when the scroll view moves deep.
                Color.clear
                    .frame(width: 1, height: yOffset(for: visible.startLine))

                ForEach(visible.lines.map { Row(id: rowID(for: $0.number, viewportHeight: viewportHeight), line: $0) }) { row in
                    let line = row.line
                    RuneLargeTextLineRow(
                        line: line,
                        lineStyle: lineStyle,
                        searchMatches: searchMatches(in: line),
                        showsLineNumbers: showsLineNumbers,
                        fontSize: fontSize,
                        lineNumberWidth: lineNumberColumnWidth,
                        horizontalContentInset: horizontalContentInset,
                        isActiveSearchLine: line.number == targetLine && activeSearchRange != nil,
                        level: tintsLineLevels ? RuneLogLevelClassifier.level(of: line.text) : nil
                    )
                    .frame(height: rowHeight, alignment: .topLeading)
                }
            }
            .padding(.trailing, 12)
        }
        .frame(
            minWidth: contentWidth,
            minHeight: CGFloat(contentHeight),
            alignment: .topLeading
        )
    }

    /// As wide as the pane or the longest line of the whole text. Left to the
    /// lines in view, a narrow text was centred, and it moved sideways when
    /// other lines came into view.
    private var contentWidth: CGFloat {
        let character = NSFont.monospacedSystemFont(ofSize: fontSize, weight: .regular).maximumAdvancement.width
        let longest = CGFloat(min(index.longestLineUTF16Length, Self.longestMeasuredLine)) * character
        let number = showsLineNumbers ? lineNumberColumnWidth + 10 : 0
        return max(1, ceil(longest + number + max(0, horizontalContentInset) * 2 + 12))
    }

    private static let longestMeasuredLine = 20_000

    private struct Row: Identifiable {
        let id: Int
        let line: RuneLargeTextLine
    }

    /// A selectable row is costly to make, so the rows that leave are given
    /// the lines that come: a batch of a followed text and a step of the
    /// scroll bar's knob can replace all of them.
    private func rowID(for lineNumber: Int, viewportHeight: CGFloat) -> Int {
        lineNumber % (visibleLineLimit(viewportHeight: viewportHeight) + Self.overscan * 2)
    }

    private var keepsEnd: Bool {
        followsEnd && staysAtEnd
    }

    /// Where the end of the text is in view, in steps of the render window.
    private func endOffset(viewportHeight: CGFloat) -> CGFloat {
        let textLayout = layout(viewportHeight: viewportHeight)
        return CGFloat(textLayout.renderWindowOffset(
            verticalOffset: max(0, textLayout.contentHeight - Double(viewportHeight)),
            strideInLines: Self.renderWindowStrideInLines
        ))
    }

    private static let overscan = 24

    /// Lines mounted outside the view on either side. At the end of a followed
    /// text every one of them is drawn anew with each batch, so only as many
    /// as the render window moves at a time are kept there.
    private var mountedOverscan: Int {
        keepsEnd ? Self.renderWindowStrideInLines : Self.overscan
    }

    private func visibleLineLimit(viewportHeight: CGFloat) -> Int {
        max(1, Int(ceil(max(1, viewportHeight) / rowHeight)))
    }

    private func scrollAnchor(y: CGFloat, contentHeight: CGFloat, id: String) -> some View {
        VStack(alignment: .leading, spacing: 0) {
            Color.clear
                .frame(width: 1, height: max(0, y))
            Color.clear
                .frame(width: 1, height: 1)
                .id(id)
            Spacer(minLength: 0)
        }
        .frame(width: 1, height: contentHeight, alignment: .topLeading)
    }

    private func visibleViewport(viewportHeight: CGFloat) -> RuneLargeTextViewport {
        let startLine = layout(viewportHeight: viewportHeight).viewportStartLine(
            verticalOffset: Double(keepsEnd ? endOffset(viewportHeight: viewportHeight) : verticalOffset),
            overscan: mountedOverscan
        )
        return index.viewport(
            startLine: startLine,
            lineLimit: visibleLineLimit(viewportHeight: viewportHeight) + mountedOverscan * 2
        )
    }

    private func layout(viewportHeight: CGFloat) -> RuneLargeTextViewportLayout {
        RuneLargeTextViewportLayout(
            lineCount: index.lineCount,
            rowHeight: Double(rowHeight),
            verticalPadding: Double(verticalPadding),
            viewportHeight: Double(viewportHeight)
        )
    }

    private func yOffset(for line: Int) -> CGFloat {
        verticalPadding + CGFloat(max(0, line - 1)) * rowHeight
    }

    private func isNearBottom(verticalOffset: CGFloat, viewportHeight: CGFloat) -> Bool {
        let contentHeight = max(rowHeight, CGFloat(index.lineCount) * rowHeight + verticalPadding * 2)
        let maxOffset = max(0, contentHeight - max(1, viewportHeight))
        return maxOffset - verticalOffset < rowHeight * 2
    }

    private func measuredViewport(
        verticalOffset: CGFloat,
        viewportHeight: CGFloat,
        contains line: Int
    ) -> Bool {
        let lineTop = yOffset(for: line)
        let lineBottom = lineTop + rowHeight
        let viewportTop = max(0, verticalOffset)
        let viewportBottom = viewportTop + max(1, viewportHeight)
        return lineBottom >= viewportTop - rowHeight
            && lineTop <= viewportBottom + rowHeight
    }

    private var activeSearchRange: NSRange? {
        guard !searchMatchRanges.isEmpty else { return nil }
        let activeIndex = min(max(selectedSearchMatchIndex, 0), searchMatchRanges.count - 1)
        return searchMatchRanges[activeIndex]
    }

    private func searchMatches(in line: RuneLargeTextLine) -> [RuneLargeTextLineSearchMatch] {
        guard !searchMatchRanges.isEmpty, line.contentRange.length > 0 else { return [] }

        let lineStart = line.contentRange.location
        let lineEnd = NSMaxRange(line.contentRange)
        var lower = 0
        var upper = searchMatchRanges.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if NSMaxRange(searchMatchRanges[middle]) <= lineStart {
                lower = middle + 1
            } else {
                upper = middle
            }
        }

        let activeIndex = min(max(selectedSearchMatchIndex, 0), searchMatchRanges.count - 1)
        var index = lower
        var matches: [RuneLargeTextLineSearchMatch] = []
        while index < searchMatchRanges.count {
            let match = searchMatchRanges[index]
            guard match.location < lineEnd else { break }
            let intersection = NSIntersectionRange(match, line.contentRange)
            if intersection.length > 0 {
                matches.append(RuneLargeTextLineSearchMatch(
                    range: NSRange(
                        location: intersection.location - lineStart,
                        length: intersection.length
                    ),
                    isActive: index == activeIndex
                ))
            }
            index += 1
        }
        return matches
    }

    private func scheduleScrollToActiveSearchTarget(proxy: ScrollViewProxy) {
        pendingSearchScrollTask?.cancel()
        pendingProgrammaticScrollLine = nil
        guard let line = scrollTargetLine, line > 0, line <= index.lineCount else { return }
        // A match to look at comes before the end of a followed text.
        staysAtEnd = false
        // The old measured offset can arrive before `scrollTo` runs. Keep the target window mounted until
        // geometry confirms that the scroll view has actually reached it.
        pendingProgrammaticScrollLine = line
        let targetRenderOffset = yOffset(for: line)
        if verticalOffset != targetRenderOffset {
            verticalOffset = targetRenderOffset
        }
        let targetID = matchScrollTargetID(for: line)
        let shouldAnimate = activeSearchRange != nil && !accessibilityReduceMotion
        pendingSearchScrollTask = Task { @MainActor in
            await Task.yield()
            guard !Task.isCancelled else { return }
            if shouldAnimate {
                withAnimation(.easeOut(duration: 0.12)) {
                    proxy.scrollTo(targetID, anchor: .center)
                }
            } else {
                proxy.scrollTo(targetID, anchor: .center)
            }
        }
    }

    private func clampScrollIfNeeded(proxy: ScrollViewProxy, viewportHeight: CGFloat) {
        guard let line = layout(viewportHeight: viewportHeight).scrollTargetLineForClampedOffset(Double(verticalOffset)) else {
            return
        }
        proxy.scrollTo(bottomScrollTargetID(for: line), anchor: .bottom)
    }

    /// ScrollViewReader ignores repeated `scrollTo` calls when the identity is unchanged; include the navigation
    /// revision so stepping search matches on the same line still recenters the viewport.
    private func matchScrollTargetID(for line: Int) -> String {
        if let scrollTargetRevision {
            return "line-anchor-\(line)-r\(scrollTargetRevision)"
        }
        return "line-anchor-\(line)"
    }

    private func bottomScrollTargetID(for line: Int) -> String {
        "line-anchor-\(line)"
    }
}

private struct RuneLargeTextLineSearchMatch {
    let range: NSRange
    let isActive: Bool
}

private struct RuneLargeTextLineRow: View {
    @Environment(\.runeLargeTextColors) private var colors
    let line: RuneLargeTextLine
    let lineStyle: ((String) -> AttributedString)?
    let searchMatches: [RuneLargeTextLineSearchMatch]
    let showsLineNumbers: Bool
    let fontSize: CGFloat
    let lineNumberWidth: CGFloat
    let horizontalContentInset: CGFloat
    let isActiveSearchLine: Bool
    /// Errors and warnings get a faint band across the row.
    var level: RuneLogLineLevel?
    @Environment(\.colorScheme) private var colorScheme

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 10) {
            if showsLineNumbers {
                Text("\(line.number)")
                    .font(.system(size: max(10, fontSize - 1), weight: .regular, design: .monospaced))
                    .foregroundStyle(colors.secondary)
                    .frame(width: lineNumberWidth, alignment: .trailing)
                    .textSelection(.disabled)
            }

            Group {
                if searchMatches.isEmpty && lineStyle == nil {
                    Text(verbatim: line.text.isEmpty ? " " : line.text)
                } else {
                    Text(highlightedText)
                }
            }
            .font(.system(size: fontSize, weight: .regular, design: .monospaced))
            .foregroundStyle(colors.foreground)
            .textSelection(.enabled)
            .fixedSize(horizontal: true, vertical: false)
        }
        .padding(.horizontal, max(0, horizontalContentInset))
        .frame(maxWidth: .infinity, alignment: .topLeading)
        .background {
            if isActiveSearchLine {
                RoundedRectangle(cornerRadius: 3, style: .continuous)
                    .fill(colors.accent.opacity(0.08))
            } else if let ink = levelInk {
                ink.opacity(level == .error ? RuneLogLevelTint.errorOpacity : RuneLogLevelTint.warningOpacity)
            }
        }
        .overlay {
            if isActiveSearchLine {
                RoundedRectangle(cornerRadius: 3, style: .continuous)
                    .stroke(colors.accent.opacity(0.86), lineWidth: 1)
            }
        }
        .overlay(alignment: .leading) {
            if let ink = levelInk {
                Rectangle().fill(ink).frame(width: level == .error ? 4 : 2)
            }
        }
    }

    private var levelInk: Color? {
        switch level {
        case .error: colors.danger
        case .warning: colors.warning
        case .info, .debug, nil: nil
        }
    }

    private var highlightedText: AttributedString {
        let source = line.text.isEmpty ? " " : line.text
        var attributed = lineStyle?(source) ?? AttributedString(source)
        guard !line.text.isEmpty else { return attributed }

        for match in searchMatches {
            guard let stringRange = Range(match.range, in: line.text),
                  let lower = AttributedString.Index(stringRange.lowerBound, within: attributed),
                  let upper = AttributedString.Index(stringRange.upperBound, within: attributed)
            else {
                continue
            }

            let range = lower..<upper
            if match.isActive {
                attributed[range].backgroundColor = colors.accent.opacity(0.14)
                attributed[range].underlineStyle = Text.LineStyle(
                    pattern: .solid,
                    color: colors.accent
                )
            } else {
                attributed[range].backgroundColor = colors.warning.opacity(0.10)
                attributed[range].underlineStyle = Text.LineStyle(
                    pattern: .solid,
                    color: colors.warning
                )
            }
        }
        return attributed
    }
}

private struct RuneLargeTextVerticalOffsetPreferenceKey: PreferenceKey {
    static let defaultValue: CGFloat? = nil

    static func reduce(value: inout CGFloat?, nextValue: () -> CGFloat?) {
        guard let nextValue = nextValue(), nextValue.isFinite else { return }
        value = nextValue
    }
}
