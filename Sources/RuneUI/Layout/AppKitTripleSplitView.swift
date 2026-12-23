import AppKit
import SwiftUI

struct AppKitTripleSplitWidthState {
    var desiredSidebarWidth: CGFloat = RuneUILayoutMetrics.splitSidebarMinWidth
    var desiredDetailWidth: CGFloat = RuneUILayoutMetrics.splitDetailColumnIdealWidth
    var hasAppliedInitialRestore = false
    var needsWidthRestore = true
    var lastAppliedContainerWidth: CGFloat = 0

    private var pendingUserDrivenSidebarWidth: CGFloat?
    private var pendingUserDrivenDetailWidth: CGFloat?

    mutating func shouldApplyOnLayout(
        containerWidth: CGFloat,
        actualSidebarWidth: CGFloat,
        actualDetailWidth: CGFloat
    ) -> Bool {
        needsWidthRestore
            || !hasAppliedInitialRestore
            || abs(containerWidth - lastAppliedContainerWidth) > 1
            || abs(actualSidebarWidth - desiredSidebarWidth) > 1
            || abs(actualDetailWidth - desiredDetailWidth) > 1
    }

    mutating func noteProgrammaticContentUpdate() {
        needsWidthRestore = true
    }

    mutating func registerRequestedWidths(
        sidebarWidth: CGFloat,
        detailWidth: CGFloat,
        actualSidebarWidth: CGFloat,
        actualDetailWidth: CGFloat
    ) -> Bool {
        let resolvedSidebarWidth = Self.resolveRequestedWidth(
            sidebarWidth,
            pendingUserDrivenWidth: &pendingUserDrivenSidebarWidth,
            actualWidth: actualSidebarWidth,
            minWidth: RuneUILayoutMetrics.splitSidebarMinWidth,
            maxWidth: RuneUILayoutMetrics.splitSidebarMaxWidth
        )
        let resolvedDetailWidth = Self.resolveRequestedWidth(
            detailWidth,
            pendingUserDrivenWidth: &pendingUserDrivenDetailWidth,
            actualWidth: actualDetailWidth,
            minWidth: RuneUILayoutMetrics.splitDetailColumnMinWidth,
            maxWidth: RuneUILayoutMetrics.splitDetailColumnMaxWidth
        )
        let widthsChanged = abs(desiredSidebarWidth - resolvedSidebarWidth) > 1
            || abs(desiredDetailWidth - resolvedDetailWidth) > 1

        desiredSidebarWidth = resolvedSidebarWidth
        desiredDetailWidth = resolvedDetailWidth

        if widthsChanged || !hasAppliedInitialRestore {
            needsWidthRestore = true
        }

        return needsWidthRestore || !hasAppliedInitialRestore
    }

    mutating func noteUserResize(
        actualSidebarWidth: CGFloat,
        actualDetailWidth: CGFloat,
        containerWidth: CGFloat
    ) -> Bool {
        guard hasAppliedInitialRestore else { return false }
        guard abs(containerWidth - lastAppliedContainerWidth) <= 1 else { return false }

        desiredSidebarWidth = actualSidebarWidth
        desiredDetailWidth = actualDetailWidth
        pendingUserDrivenSidebarWidth = actualSidebarWidth
        pendingUserDrivenDetailWidth = actualDetailWidth
        needsWidthRestore = false
        return true
    }

    mutating func noteRestoreAttempt(containerWidth: CGFloat) {
        lastAppliedContainerWidth = containerWidth
    }

    mutating func noteRestoreSettled() {
        hasAppliedInitialRestore = true
        needsWidthRestore = false
    }

    private static func resolveRequestedWidth(
        _ width: CGFloat,
        pendingUserDrivenWidth: inout CGFloat?,
        actualWidth: CGFloat,
        minWidth: CGFloat,
        maxWidth: CGFloat
    ) -> CGFloat {
        let clampedWidth = min(max(width, minWidth), maxWidth)
        guard let pendingWidth = pendingUserDrivenWidth else {
            return clampedWidth
        }

        if abs(clampedWidth - pendingWidth) <= 1 {
            pendingUserDrivenWidth = nil
            return clampedWidth
        }

        if abs(actualWidth - pendingWidth) <= 1 {
            return pendingWidth
        }

        pendingUserDrivenWidth = nil
        return clampedWidth
    }
}

struct AppKitTripleSplitView: NSViewControllerRepresentable {
    let sidebar: AnyView
    let content: AnyView
    let detail: AnyView
    var showsHandles = true
    let sidebarVisible: Bool
    let detailVisible: Bool
    let sidebarWidth: CGFloat
    let detailWidth: CGFloat
    let onSidebarWidthChange: (CGFloat) -> Void
    let onDetailWidthChange: (CGFloat) -> Void

    func makeNSViewController(context: Context) -> Controller {
        Controller()
    }

    func updateNSViewController(_ controller: Controller, context: Context) {
        controller.showsHandles = showsHandles
        controller.update(
            sidebar: sidebar,
            content: content,
            detail: detail,
            sidebarVisible: sidebarVisible,
            detailVisible: detailVisible,
            sidebarWidth: sidebarWidth,
            detailWidth: detailWidth,
            onSidebarWidthChange: onSidebarWidthChange,
            onDetailWidthChange: onDetailWidthChange
        )
    }
}

extension AppKitTripleSplitView {
    @MainActor
    final class Controller: NSSplitViewController {
        private let sidebarController = NSHostingController(rootView: AnyView(EmptyView()))
        private let contentController = NSHostingController(rootView: AnyView(EmptyView()))
        private let detailController = NSHostingController(rootView: AnyView(EmptyView()))

        private lazy var sidebarItem: NSSplitViewItem = {
            let item = NSSplitViewItem(viewController: sidebarController)
            item.minimumThickness = RuneUILayoutMetrics.splitSidebarMinWidth
            item.maximumThickness = RuneUILayoutMetrics.splitSidebarMaxWidth
            item.canCollapse = true
            return item
        }()

        private lazy var contentItem: NSSplitViewItem = {
            let item = NSSplitViewItem(viewController: contentController)
            item.minimumThickness = RuneUILayoutMetrics.splitContentColumnMinWidth
            item.canCollapse = false
            return item
        }()

        private lazy var detailItem: NSSplitViewItem = {
            let item = NSSplitViewItem(viewController: detailController)
            item.minimumThickness = RuneUILayoutMetrics.splitDetailColumnMinWidth
            item.maximumThickness = RuneUILayoutMetrics.splitDetailColumnMaxWidth
            item.canCollapse = true
            return item
        }()

        private let grips = [RunePanelGrip(), RunePanelGrip()]
        private var widthState = AppKitTripleSplitWidthState()
        private var onSidebarWidthChange: ((CGFloat) -> Void)?
        private var onDetailWidthChange: ((CGFloat) -> Void)?
        private var hasReceivedInitialConfiguration = false
        private var pendingRestore = false
        private var pendingWidthReport: DispatchWorkItem?
        private var lastReportedSidebarWidth: CGFloat?
        private var lastReportedDetailWidth: CGFloat?
        private var lastRequestedSidebarWidth: CGFloat?
        private var lastRequestedDetailWidth: CGFloat?
        private var sidebarVisible = true
        private var detailVisible = true
        private var isUpdatingHostedContent = false
        private var lastAcceptedUserResize: Date?
        private var previousPaneWidths: (sidebar: CGFloat, detail: CGFloat)?
        static var isPrimaryMouseButtonDown: () -> Bool = { NSEvent.pressedMouseButtons & 1 == 1 }
        private var hostedContentUpdateReset: DispatchWorkItem?

        override func viewDidLoad() {
            super.viewDidLoad()
            splitView.isVertical = true
            splitView.delegate = self
            sidebarController.sizingOptions = []
            contentController.sizingOptions = []
            detailController.sizingOptions = []
            configureVerticalSizing(view)
            configureVerticalSizing(splitView)
            configureVerticalSizing(sidebarController.view)
            configureVerticalSizing(contentController.view)
            configureVerticalSizing(detailController.view)
            // Let the centre absorb changes in window width, keeping both
            // side panes at the same native priority for divider dragging.
            contentItem.holdingPriority = NSLayoutConstraint.Priority(NSLayoutConstraint.Priority.defaultLow.rawValue - 1)
            sidebarItem.holdingPriority = .defaultLow
            detailItem.holdingPriority = .defaultLow
            addSplitViewItem(sidebarItem)
            addSplitViewItem(contentItem)
            addSplitViewItem(detailItem)
        }

        override func splitView(
            _ splitView: NSSplitView, effectiveRect proposedEffectiveRect: NSRect,
            forDrawnRect drawnRect: NSRect, ofDividerAt dividerIndex: Int
        ) -> NSRect {
            let native = super.splitView(splitView, effectiveRect: proposedEffectiveRect, forDrawnRect: drawnRect, ofDividerAt: dividerIndex)
            guard !native.isEmpty else { return native }
            return native.union(RunePanelGrip.hitArea(for: drawnRect))
        }

        var showsHandles = true {
            didSet { if oldValue != showsHandles, isViewLoaded { positionGrips() } }
        }

        private func positionGrips() {
            guard splitViewItems.count == 3, splitView.arrangedSubviews.count == 3 else { return }
            for index in grips.indices {
                let left = splitView.arrangedSubviews[index]
                let rect = NSRect(x: left.frame.maxX, y: splitView.bounds.minY,
                                  width: splitView.dividerThickness, height: splitView.bounds.height)
                let hidden = !showsHandles || splitViewItems[index == 0 ? 0 : 2].isCollapsed
                grips[index].position(on: splitView, divider: hidden ? nil : rect)
            }
        }

        override func viewDidLayout() {
            super.viewDidLayout()
            defer { positionGrips() }
            guard hasReceivedInitialConfiguration else { return }
            guard widthState.shouldApplyOnLayout(
                containerWidth: splitView.bounds.width,
                actualSidebarWidth: sidebarController.view.frame.width,
                actualDetailWidth: detailController.view.frame.width
            ) else { return }
            applyDesiredWidthsIfNeeded()
        }

        func update(
            sidebar: AnyView,
            content: AnyView,
            detail: AnyView,
            sidebarVisible: Bool,
            detailVisible: Bool,
            sidebarWidth: CGFloat,
            detailWidth: CGFloat,
            onSidebarWidthChange: @escaping (CGFloat) -> Void,
            onDetailWidthChange: @escaping (CGFloat) -> Void
        ) {
            self.onSidebarWidthChange = onSidebarWidthChange
            self.onDetailWidthChange = onDetailWidthChange
            let isInitialConfiguration = !hasReceivedInitialConfiguration
            let requestedWidthsChanged = abs(sidebarWidth - (lastRequestedSidebarWidth ?? sidebarWidth)) > 1
                || abs(detailWidth - (lastRequestedDetailWidth ?? detailWidth)) > 1
            let visibilityChanged = sidebarVisible != self.sidebarVisible || detailVisible != self.detailVisible
            hasReceivedInitialConfiguration = true
            lastRequestedSidebarWidth = sidebarWidth
            lastRequestedDetailWidth = detailWidth
            self.sidebarVisible = sidebarVisible
            self.detailVisible = detailVisible
            applyVisibility()

            if !isInitialConfiguration, !visibilityChanged, isUserDraggingDivider {
                sidebarController.rootView = sidebar
                contentController.rootView = content
                detailController.rootView = detail
            } else if isInitialConfiguration || !requestedWidthsChanged || visibilityChanged {
                beginHostedContentUpdate()
                sidebarController.rootView = sidebar
                contentController.rootView = content
                detailController.rootView = detail
                widthState.noteProgrammaticContentUpdate()
            }

            guard widthState.registerRequestedWidths(
                sidebarWidth: sidebarWidth,
                detailWidth: detailWidth,
                actualSidebarWidth: sidebarController.view.frame.width,
                actualDetailWidth: detailController.view.frame.width
            ) else { return }

            applyDesiredWidthsIfNeeded()
        }

        private func applyVisibility() {
            if sidebarItem.isCollapsed == sidebarVisible {
                sidebarItem.isCollapsed = !sidebarVisible
            }
            if detailItem.isCollapsed == detailVisible {
                detailItem.isCollapsed = !detailVisible
            }
        }

        override func splitViewDidResizeSubviews(_ notification: Notification) {
            let previous = previousPaneWidths
            let sidebar = sidebarController.view.frame.width
            let detail = detailController.view.frame.width
            previousPaneWidths = (sidebar, detail)
            defer { positionGrips() }
            guard !pendingRestore else { return }
            guard !isUpdatingHostedContent || isUserDraggingDivider else { return }
            // Only a divider drag is the user's choice of widths. A window
            // resize ends here too: the split view scales every pane with
            // the window, and taking those frames would rewrite what is saved.
            guard Self.isPrimaryMouseButtonDown(), view.window?.inLiveResize != true else { return }

            // An unchanged pane may be squeezed below its saved width. A
            // drag of the other divider must not make that squeeze permanent.
            let movedSidebar = sidebarVisible && previous?.sidebar != sidebar
            let movedDetail = detailVisible && previous?.detail != detail
            guard movedSidebar || movedDetail else { return }
            let acceptedUserResize = widthState.noteUserResize(
                actualSidebarWidth: movedSidebar ? sidebar : widthState.desiredSidebarWidth,
                actualDetailWidth: movedDetail ? detail : widthState.desiredDetailWidth,
                containerWidth: splitView.bounds.width
            )
            guard acceptedUserResize else { return }
            lastAcceptedUserResize = Date()
            scheduleWidthReport()
        }

        /// A content update that lands mid-drag must not restore the widths the
        /// drag started from, or the divider snaps back under the pointer.
        private var isUserDraggingDivider: Bool {
            guard Self.isPrimaryMouseButtonDown() else { return false }
            if NSApp.currentEvent?.type == .leftMouseDragged { return true }
            guard let lastAcceptedUserResize else { return false }
            return Date().timeIntervalSince(lastAcceptedUserResize) < 0.5
        }

        private func beginHostedContentUpdate() {
            isUpdatingHostedContent = true
            hostedContentUpdateReset?.cancel()

            let workItem = DispatchWorkItem { [weak self] in
                self?.hostedContentUpdateReset = nil
                self?.isUpdatingHostedContent = false
                self?.applyDesiredWidthsIfNeeded()
            }
            hostedContentUpdateReset = workItem
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.15, execute: workItem)
        }

        private func configureVerticalSizing(_ view: NSView) {
            view.setContentHuggingPriority(.defaultLow, for: .vertical)
            view.setContentCompressionResistancePriority(.defaultLow, for: .vertical)
        }

        private func applyDesiredWidthsIfNeeded() {
            guard splitViewItems.count == 3 else { return }
            applyVisibility()

            let totalWidth = splitView.bounds.width
            guard totalWidth > 0 else { return }
            widthState.noteRestoreAttempt(containerWidth: totalWidth)

            let dividerThickness = splitView.dividerThickness
            let availableWidth = totalWidth - (dividerThickness * 2)
            guard availableWidth > 0 else { return }

            let sidebar = targetSidebarWidth(for: availableWidth)
            // A hidden sidebar takes no room, so the inspector may use it.
            let detail = targetDetailWidth(for: availableWidth, sidebarWidth: sidebarVisible ? sidebar : 0)
            let actualSidebar = sidebarController.view.frame.width
            let actualDetail = detailController.view.frame.width

            let sidebarNeedsResize = sidebarVisible && abs(actualSidebar - sidebar) > 1
            let detailNeedsResize = detailVisible && abs(actualDetail - detail) > 1
            guard sidebarNeedsResize || detailNeedsResize else {
                widthState.noteRestoreSettled()
                return
            }

            guard !pendingRestore else { return }
            pendingRestore = true
            if sidebarNeedsResize {
                splitView.setPosition(sidebar, ofDividerAt: 0)
            }
            if detailNeedsResize {
                splitView.setPosition(totalWidth - dividerThickness - detail, ofDividerAt: 1)
            }

            DispatchQueue.main.async { [weak self] in
                self?.pendingRestore = false
                self?.applyDesiredWidthsIfNeeded()
            }
        }

        private func targetSidebarWidth(for availableWidth: CGFloat) -> CGFloat {
            let requested = min(
                max(widthState.desiredSidebarWidth, RuneUILayoutMetrics.splitSidebarMinWidth),
                RuneUILayoutMetrics.splitSidebarMaxWidth
            )
            let maxSidebar = min(
                RuneUILayoutMetrics.splitSidebarMaxWidth,
                max(
                    RuneUILayoutMetrics.splitSidebarMinWidth,
                    availableWidth - RuneUILayoutMetrics.splitContentColumnMinWidth
                        - (detailVisible ? RuneUILayoutMetrics.splitDetailColumnMinWidth : 0)
                )
            )
            return min(requested, maxSidebar)
        }

        private func targetDetailWidth(for availableWidth: CGFloat, sidebarWidth: CGFloat) -> CGFloat {
            let requested = min(
                max(widthState.desiredDetailWidth, RuneUILayoutMetrics.splitDetailColumnMinWidth),
                RuneUILayoutMetrics.splitDetailColumnMaxWidth
            )
            let maxDetail = min(
                RuneUILayoutMetrics.splitDetailColumnMaxWidth,
                max(
                    RuneUILayoutMetrics.splitDetailColumnMinWidth,
                    availableWidth - RuneUILayoutMetrics.splitContentColumnMinWidth - sidebarWidth
                )
            )
            return min(requested, maxDetail)
        }

        private func reportWidthsIfNeeded() {
            // The widths the user dragged to, not the frames as they are by
            // now: a hidden pane has none, and a window resize may have
            // scaled the panes since.
            let sidebarWidth = widthState.desiredSidebarWidth
            let detailWidth = widthState.desiredDetailWidth
            guard abs(sidebarWidth - (lastReportedSidebarWidth ?? -1)) > 1
                    || abs(detailWidth - (lastReportedDetailWidth ?? -1)) > 1
            else { return }

            lastReportedSidebarWidth = sidebarWidth
            lastReportedDetailWidth = detailWidth
            onSidebarWidthChange?(sidebarWidth)
            onDetailWidthChange?(detailWidth)
        }

        private func scheduleWidthReport() {
            pendingWidthReport?.cancel()
            let workItem = DispatchWorkItem { [weak self] in
                self?.pendingWidthReport = nil
                self?.reportWidthsIfNeeded()
            }
            pendingWidthReport = workItem
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.12, execute: workItem)
        }
    }
}
