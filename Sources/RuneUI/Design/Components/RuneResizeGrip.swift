import AppKit
import SwiftUI

/// A grabber under a resizable surface (the terminal): a short capsule that
/// says "drag me", the up-down resize cursor on hover, and double-click to
/// go back to the automatic size. Reports the vertical drag distance; the
/// owner clamps and stores the height.
struct RuneResizeGrip: View {
    var help: String = RuneLanguage.current.text(.resizeGripHelp)
    let onDragChanged: (_ translation: CGFloat) -> Void
    let onDragEnded: () -> Void
    let onReset: () -> Void
    @State private var isHovered = false
    @State private var isDragging = false
    @Environment(\.runeLanguage) private var language

    var body: some View {
        Capsule()
            .fill(isHovered || isDragging ? AnyShapeStyle(.runeAccent) : AnyShapeStyle(.runeTertiary))
            .frame(width: RuneResizeGripMetrics.capsuleWidth, height: RuneResizeGripMetrics.capsuleHeight)
            .frame(maxWidth: .infinity, minHeight: RuneResizeGripMetrics.hitHeight)
            .contentShape(Rectangle())
            .onHover { hovering in
                guard hovering != isHovered else { return }
                isHovered = hovering
                if hovering {
                    NSCursor.resizeUpDown.push()
                } else if !isDragging {
                    NSCursor.pop()
                }
            }
            .gesture(
                DragGesture(minimumDistance: 1, coordinateSpace: .global)
                    .onChanged { value in
                        isDragging = true
                        onDragChanged(value.translation.height)
                    }
                    .onEnded { _ in
                        isDragging = false
                        if !isHovered { NSCursor.pop() }
                        onDragEnded()
                    }
            )
            .simultaneousGesture(TapGesture(count: 2).onEnded(onReset))
            .help(help)
            .accessibilityElement()
            .accessibilityLabel(language.text(.resizeGripLabel))
            .accessibilityHint(help)
    }
}

enum RuneResizeGripMetrics {
    static let capsuleWidth: CGFloat = 36
    static let capsuleHeight: CGFloat = 4
    static let hitHeight: CGFloat = 12
}

/// Painted above the panes without adding arranged subviews or intercepting clicks.
@MainActor
final class RunePanelGrip: NSObject, NSViewToolTipOwner {
    private let strip = CALayer()
    private let handle = CALayer()
    private var tracking: NSTrackingArea?
    private var tooltip: NSView.ToolTipTag?
    func view(_ view: NSView, stringForToolTip tag: NSView.ToolTipTag, point: NSPoint, userData data: UnsafeMutableRawPointer?) -> String {
        RuneLanguage.current.text(.resizePanelHelp)
    }

    static func hitArea(for divider: NSRect) -> NSRect {
        let width = max(divider.width, RuneResizeGripMetrics.hitHeight)
        return NSRect(x: divider.midX - width / 2, y: divider.minY, width: width, height: divider.height)
    }

    func position(on view: NSSplitView, divider: NSRect?) {
        let rect = divider.map(Self.hitArea)
        guard rect != tracking?.rect else { return }
        if let tracking { view.removeTrackingArea(tracking) }
        if let tooltip { view.removeToolTip(tooltip) }
        tracking = nil
        tooltip = nil
        guard let rect, !rect.isEmpty else {
            strip.removeFromSuperlayer()
            return
        }
        if !view.wantsLayer { view.wantsLayer = true }
        let area = NSTrackingArea(rect: rect, options: [.mouseEnteredAndExited, .activeInKeyWindow], owner: self)
        tracking = area
        view.addTrackingArea(area)
        tooltip = view.addToolTip(rect, owner: self, userData: nil)
        CATransaction.begin()
        CATransaction.setDisableActions(true)
        strip.zPosition = 1
        strip.frame = rect
        let width = RuneResizeGripMetrics.capsuleHeight
        let height = min(rect.height, RuneResizeGripMetrics.capsuleWidth)
        handle.frame = CGRect(x: (rect.width - width) / 2, y: (rect.height - height) / 2, width: width, height: height)
        handle.cornerRadius = width / 2
        if handle.superlayer == nil { strip.addSublayer(handle) }
        if strip.superlayer !== view.layer { view.layer?.addSublayer(strip) }
        view.effectiveAppearance.performAsCurrentDrawingAppearance { setActive(false) }
        CATransaction.commit()
    }

    @objc(mouseEntered:) func mouseEntered(with event: NSEvent) { setActive(true) }
    @objc(mouseExited:) func mouseExited(with event: NSEvent) { setActive(false) }

    private func setActive(_ active: Bool) {
        strip.backgroundColor = active ? NSColor.controlAccentColor.withAlphaComponent(0.13).cgColor : nil
        handle.backgroundColor = (active ? NSColor.controlAccentColor : NSColor.secondaryLabelColor).cgColor
    }
}
