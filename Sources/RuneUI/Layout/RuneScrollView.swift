import AppKit

/// A scroll view whose scrollers can always be reached with the pointer.
///
/// Overlay scrollers fade out a moment after scrolling. AppKit then hands the
/// pointer and clicks in the scroller's strip to the content underneath, so a
/// text view showed its text cursor there and a drag selected text instead of
/// moving the knob. Here the strip belongs to the scroller whenever there is
/// something to scroll: the pointer there is the arrow, hovering shows the
/// scroller, and a click or drag goes to it, faded or not.
class RuneScrollView: NSScrollView {
    private var scrollerStripTrackingAreas: [NSTrackingArea] = []
    private var trackedScrollerStrips: [NSRect] = []
    private(set) var scrollerStripRebuildCountForTesting = 0

    /// Scrollers the pointer can use right now: shown, enabled and with
    /// content to scroll.
    var reachableScrollers: [NSScroller] {
        [verticalScroller, horizontalScroller].compactMap { scroller in
            guard let scroller,
                  scroller.superview === self,
                  !scroller.isHidden,
                  scroller.isEnabled,
                  scroller.knobProportion < 1,
                  !scroller.frame.isEmpty
            else { return nil }
            return scroller
        }
    }

    /// The strips of the reachable scrollers, in `view`'s coordinates.
    func reachableScrollerStrips(in view: NSView) -> [NSRect] {
        reachableScrollers.map { view.convert($0.frame, from: self) }
    }

    func reachableScroller(atPointInSelf point: NSPoint) -> NSScroller? {
        reachableScrollers.first { $0.frame.contains(point) }
    }

    override func hitTest(_ point: NSPoint) -> NSView? {
        let local = convert(point, from: superview)
        if !isHidden, bounds.contains(local), let scroller = reachableScroller(atPointInSelf: local) {
            return scroller.hitTest(local) ?? scroller
        }
        return super.hitTest(point)
    }

    override func tile() {
        super.tile()
        // Cursor rects follow the strips; only when a scroller appears, goes
        // or moves, since tile runs on every layout pass.
        guard syncScrollerStripTrackingAreas(), let window else { return }
        window.invalidateCursorRects(for: self)
        if let documentView {
            window.invalidateCursorRects(for: documentView)
        }
    }

    override func resetCursorRects() {
        super.resetCursorRects()
        for scroller in reachableScrollers {
            addCursorRect(scroller.frame, cursor: .arrow)
        }
    }

    override func updateTrackingAreas() {
        super.updateTrackingAreas()
        syncScrollerStripTrackingAreas()
    }

    /// Tracks only the scroller strips, so the pointer moving over the
    /// content costs nothing extra. AppKit asks for tracking areas again on
    /// every scroll; they are rebuilt only when the strips changed. Returns
    /// whether they did.
    @discardableResult
    private func syncScrollerStripTrackingAreas() -> Bool {
        let strips = reachableScrollers.map(\.frame)
        guard strips != trackedScrollerStrips || scrollerStripTrackingAreas.count != strips.count else { return false }
        trackedScrollerStrips = strips
        scrollerStripRebuildCountForTesting += 1
        for trackingArea in scrollerStripTrackingAreas {
            removeTrackingArea(trackingArea)
        }
        scrollerStripTrackingAreas = strips.map { strip in
            let trackingArea = NSTrackingArea(
                rect: strip,
                options: [.mouseEnteredAndExited, .cursorUpdate, .activeInKeyWindow],
                owner: self,
                userInfo: nil
            )
            addTrackingArea(trackingArea)
            return trackingArea
        }
        return true
    }

    private func isScrollerStripEvent(_ event: NSEvent) -> Bool {
        guard let trackingArea = event.trackingArea else { return false }
        return scrollerStripTrackingAreas.contains { $0 === trackingArea }
    }

    override func mouseEntered(with event: NSEvent) {
        guard isScrollerStripEvent(event) else {
            super.mouseEntered(with: event)
            return
        }
        // A faded overlay scroller shows again under the pointer.
        if scrollerStyle == .overlay {
            flashScrollers()
        }
        NSCursor.arrow.set()
    }

    override func mouseExited(with event: NSEvent) {
        guard isScrollerStripEvent(event) else {
            super.mouseExited(with: event)
            return
        }
        // Back over selectable text the pointer is the text cursor again.
        if let textView = documentView as? NSTextView, textView.isSelectable,
           textView.visibleRect.contains(textView.convert(event.locationInWindow, from: nil)) {
            NSCursor.iBeam.set()
        }
    }

    override func cursorUpdate(with event: NSEvent) {
        guard isScrollerStripEvent(event) else {
            super.cursorUpdate(with: event)
            return
        }
        NSCursor.arrow.set()
    }
}

extension NSTextView {
    /// Whether the pointer is over one of the enclosing scroll view's
    /// scrollers. AppKit's text view sets the text cursor on every pointer
    /// move while it is focused, also over a faded overlay scroller.
    func isPointerOverReachableScroller(_ event: NSEvent) -> Bool {
        guard let scrollView = enclosingScrollView as? RuneScrollView else { return false }
        return scrollView.reachableScroller(atPointInSelf: scrollView.convert(event.locationInWindow, from: nil)) != nil
    }

    /// The text cursor everywhere in the visible text except over the
    /// enclosing scroll view's scrollers, which keep the arrow.
    func resetTextCursorRectsAroundScrollers() -> Bool {
        guard isSelectable,
              let scrollView = enclosingScrollView as? RuneScrollView
        else { return false }
        let strips = scrollView.reachableScrollerStrips(in: self)
        guard !strips.isEmpty else { return false }

        let visible = visibleRect
        var textRect = visible
        for strip in strips {
            if strip.height >= strip.width {
                // A vertical scroller along the trailing edge.
                textRect.size.width = max(0, min(textRect.maxX, strip.minX) - textRect.minX)
            } else if isFlipped {
                textRect.size.height = max(0, min(textRect.maxY, strip.minY) - textRect.minY)
            } else {
                let top = max(textRect.minY, strip.maxY)
                textRect.size.height = max(0, textRect.maxY - top)
                textRect.origin.y = top
            }
        }
        if !textRect.isEmpty {
            addCursorRect(textRect, cursor: .iBeam)
        }
        for strip in strips {
            // A scroller below the edge of a pane that shows only the top of
            // the text has no part in view: the intersection is then the
            // null rectangle, whose origin is infinite, and AppKit ends the
            // app when it is given one.
            let shownStrip = strip.intersection(visible)
            if !shownStrip.isEmpty {
                addCursorRect(shownStrip, cursor: .arrow)
            }
        }
        return true
    }
}
