import AppKit
import SwiftUI

/// The part of `RuneLargeTextSurface` that has to happen in the scroll view
/// itself. Placed in the scrolled content.
///
/// It keeps the end of a followed text in view. The scroll view moves in the
/// same frame as the text grows: asking SwiftUI to scroll afterwards showed
/// an empty pane in between.
///
/// It also lets go of marked text when its line leaves. The surface gives rows
/// that leave to the lines that come, and a marking belongs to the row: it
/// would turn up on another line, and be what is copied.
struct RuneLargeTextScrollKeeper: NSViewRepresentable {
    let keepsEnd: Bool
    /// Someone scrolled: whether the end is in view now.
    let onScroll: (Bool) -> Void
    let mountedLines: ClosedRange<Int>
    let rowHeight: CGFloat
    let verticalPadding: CGFloat

    func makeNSView(context: Context) -> KeeperView {
        KeeperView()
    }

    func updateNSView(_ view: KeeperView, context: Context) {
        view.rowHeight = rowHeight
        view.verticalPadding = verticalPadding
        view.mountedLines = mountedLines
        view.onScroll = onScroll
        view.keepsEnd = keepsEnd
    }

    @MainActor
    final class KeeperView: NSView {
        var rowHeight: CGFloat = 1
        var verticalPadding: CGFloat = 0
        var keepsEnd = false {
            didSet { if keepsEnd, !oldValue { scrollToEnd() } }
        }
        var mountedLines = 0...0 {
            didSet { if mountedLines != oldValue { releaseMarkingIfItsLineLeft() } }
        }
        var onScroll: (Bool) -> Void = { _ in }
        private var isKeepingEnd = false
        /// Where the end was before the text grew, for the rest of that update.
        private var formerEnd: CGFloat?
        private weak var markedField: NSTextField?
        private var markedLine: Int?

        override init(frame frameRect: NSRect) {
            super.init(frame: frameRect)
            NotificationCenter.default.addObserver(
                self, selector: #selector(selectionChanged(_:)), name: NSTextView.didChangeSelectionNotification, object: nil
            )
        }

        @available(*, unavailable)
        required init?(coder: NSCoder) {
            fatalError("init(coder:) is not used")
        }

        override func hitTest(_ point: NSPoint) -> NSView? {
            nil
        }

        override func viewDidMoveToWindow() {
            super.viewDidMoveToWindow()
            let center = NotificationCenter.default
            center.removeObserver(self, name: NSView.frameDidChangeNotification, object: nil)
            center.removeObserver(self, name: NSView.boundsDidChangeNotification, object: nil)
            guard let scrollView = enclosingScrollView, let document = scrollView.documentView else { return }
            // The text grew, or the pane got another height.
            for view in [document, scrollView.contentView] {
                view.postsFrameChangedNotifications = true
                center.addObserver(self, selector: #selector(sizeChanged), name: NSView.frameDidChangeNotification, object: view)
            }
            scrollView.contentView.postsBoundsChangedNotifications = true
            center.addObserver(
                self, selector: #selector(scrolled), name: NSView.boundsDidChangeNotification, object: scrollView.contentView
            )
            if keepsEnd { scrollToEnd() }
        }

        @objc private func sizeChanged() {
            guard keepsEnd else { return }
            if formerEnd == nil {
                DispatchQueue.main.async { [weak self] in self?.formerEnd = nil }
            }
            formerEnd = enclosingScrollView?.contentView.bounds.minY
            scrollToEnd()
        }

        /// Text that grows moves nothing: only a scroll gets here, and
        /// SwiftUI, which puts a scroll view whose content grew back where it
        /// was.
        @objc private func scrolled() {
            guard !isKeepingEnd, let scrollView = enclosingScrollView, let document = scrollView.documentView else { return }
            if keepsEnd, let formerEnd, abs(scrollView.contentView.bounds.minY - formerEnd) < 0.5 {
                return scrollToEnd()
            }
            onScroll(document.frame.height - scrollView.contentView.bounds.maxY < rowHeight * 2)
        }

        private func scrollToEnd() {
            guard let scrollView = enclosingScrollView, let document = scrollView.documentView else { return }
            let clip = scrollView.contentView
            let end = max(0, document.frame.height - clip.bounds.height)
            guard abs(clip.bounds.minY - end) > 0.5 else { return }
            isKeepingEnd = true
            defer { isKeepingEnd = false }
            clip.scroll(to: NSPoint(x: clip.bounds.minX, y: end))
            scrollView.reflectScrolledClipView(clip)
        }

        /// Notes the line when text in it is first marked. The row can be
        /// given another line later, which changes the selection too.
        @objc private func selectionChanged(_ notification: Notification) {
            guard let editor = notification.object as? NSTextView, editor.isFieldEditor, editor.window === window,
                  let field = editor.delegate as? NSTextField, field !== markedField || markedLine == nil,
                  let document = enclosingScrollView?.documentView, field.isDescendant(of: document) else { return }
            let middle = field.convert(field.bounds, to: document).midY
            markedField = field
            markedLine = Int((middle - verticalPadding) / rowHeight) + 1
        }

        private func releaseMarkingIfItsLineLeft() {
            guard let line = markedLine, !mountedLines.contains(line) else { return }
            let field = markedField
            markedLine = nil
            markedField = nil
            // Not in the middle of SwiftUI's update.
            DispatchQueue.main.async { [weak self] in
                guard let field, let window = self?.window,
                      let editor = window.firstResponder as? NSTextView, editor.delegate === field else { return }
                window.makeFirstResponder(nil)
            }
        }
    }
}
