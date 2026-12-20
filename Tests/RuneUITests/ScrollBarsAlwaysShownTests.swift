import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// macOS can fade scroll bars out. Then there is only a faint knob to aim
/// for, often none, and in a SwiftUI scroll view (a long log, Overview) the
/// click goes to the content behind it. Rune shows its scroll bars always.
/// Each test uses the pointer the way a person does.
@MainActor
final class ScrollBarsAlwaysShownTests: XCTestCase {
    func testALongLogIsScrolledWithItsScrollBar() async throws {
        try await useScrollBarsAsInTheApp()
        // Long enough for the surface that draws only the lines in view.
        let window = try await makeLogWindow(lines: 20_000)
        defer { RuneTestWindow.close(window) }
        let log = try XCTUnwrap(scrollViews(in: window).max { height($0) < height($1) })
        XCTAssertFalse(log is RuneScrollView, "a long log has a scroll view of SwiftUI's own")
        try await checkScrollBar(of: log, in: window, "long log")
    }

    func testAShortLogAndThePodListAreScrolledWithTheirScrollBars() async throws {
        try await useScrollBarsAsInTheApp()
        let window = try await makeLogWindow(lines: 2_000)
        defer { RuneTestWindow.close(window) }
        let log = try XCTUnwrap(scrollViews(in: window).first { ($0.documentView as? NSTextView)?.string.contains("request 1999") == true })
        try await checkScrollBar(of: log, in: window, "log")
        let list = try XCTUnwrap(scrollViews(in: window).first { $0 is RuneAppKitResourceListScrollView })
        try await checkScrollBar(of: list, in: window, "pod list")
    }

    /// Every section of the demo cluster, in a small and a large window: no
    /// scroll bar has content over it, and none makes the layout go back and
    /// forth between showing and hiding it.
    func testEveryScrollBarInTheAppTakesTheClickAndTheLayoutRests() async throws {
        try await useScrollBarsAsInTheApp()
        let (window, viewModel) = makeDemoWindow(size: NSSize(width: 1_440, height: 900))
        defer { RuneTestWindow.close(window) }

        var checked = 0
        for size in [NSSize(width: 1_440, height: 900), NSSize(width: RuneWindowLayoutDefaults.minimumWidth, height: RuneWindowLayoutDefaults.minimumHeight)] {
            window.setContentSize(size)
            for section in RuneSection.allCases {
                viewModel.setSection(section)
                try await settle(0.7)
                let name = "\(section) at \(Int(size.width))"
                for scrollView in scrollViews(in: window) where !scrollView.isHiddenOrHasHiddenAncestor {
                    guard scrollView.hasVerticalScroller, let scroller = scrollView.verticalScroller,
                          !scroller.isHidden, scroller.knobProportion < 1 else { continue }
                    let shown = scroller.visibleRect
                    XCTAssertGreaterThan(shown.width, 14, "\(name): a scroll bar of \(type(of: scrollView)) lies outside its pane")
                    guard shown.width > 4, shown.height > 40 else { continue }
                    let hit = window.contentView?.superview?.hitTest(scroller.convert(NSPoint(x: shown.midX, y: shown.midY), to: nil))
                    XCTAssertTrue(hit === scroller, "\(name): a click on a scroll bar of \(type(of: scrollView)) reached \(hit.map { String(describing: type(of: $0)) } ?? "nothing")")
                    checked += 1
                }
                var isBusy = true
                for _ in 0..<2 where isBusy {
                    let start = Self.processCPUSeconds()
                    try await settle(0.4)
                    isBusy = (Self.processCPUSeconds() - start) / 0.4 > 0.3
                }
                XCTAssertFalse(isBusy, "\(name): the layout keeps running")
            }
        }
        XCTAssertGreaterThanOrEqual(checked, 3, "Overview in both sizes and the Terminal in the small one")
    }

    private static func processCPUSeconds() -> Double {
        var usage = rusage()
        getrusage(RUSAGE_SELF, &usage)
        func seconds(_ time: timeval) -> Double { Double(time.tv_sec) + Double(time.tv_usec) / 1_000_000 }
        return seconds(usage.ru_utime) + seconds(usage.ru_stime)
    }

    /// A panel wider than the narrowest pane pushes Overview's scroll bar out
    /// of view; the words decide how wide, so in every language.
    func testOverviewsScrollBarIsInViewInEveryLanguage() async throws {
        try await useScrollBarsAsInTheApp()
        let defaults = VolatileTestDefaults(self)
        for language in RuneLanguage.allCases {
            defaults.set(language.rawValue, forKey: RuneSettingsKeys.interfaceLanguage)
            let window = makeDemoWindow(size: NSSize(
                width: RuneWindowLayoutDefaults.minimumWidth, height: RuneWindowLayoutDefaults.minimumHeight
            )).window
            try await settle(0.5)
            let overview = try XCTUnwrap(scrollViews(in: window).filter(\.hasVerticalScroller).max { height($0) < height($1) })
            XCTAssertGreaterThan(overview.verticalScroller?.visibleRect.width ?? 0, 14, language.rawValue)
            RuneTestWindow.close(window)
        }
    }

    /// Documents, the shell, lists, the sidebar and the dialogs: every scroll
    /// bar there is clicked and dragged.
    func testDocumentsListsAndDialogsAreScrolledWithTheirScrollBars() async throws {
        try await useScrollBarsAsInTheApp()
        let yaml = { (keys: Int) in
            (["apiVersion: v1", "kind: Pod", "metadata:", "  name: sample-api-0", "data:"] + (0..<keys).map { "  key\($0): value-\($0)" })
                .joined(separator: "\n")
        }
        let describe = { (lines: Int) in (0..<lines).map { "Field \($0):  a described value \($0)" }.joined(separator: "\n") }
        let lines = (0..<400).map { "$ echo \($0)\n\($0)\n" }.joined()

        // Short texts are in a text view, long ones in the surface that
        // draws only the lines in view.
        try await check("YAML", tab: .yaml) { $0.state.setResourceYAML(yaml(400)) }
        try await check("long YAML", tab: .yaml) { $0.state.setResourceYAML(yaml(20_000)) }
        try await check("Describe", tab: .describe) { $0.state.setResourceDescribe(describe(400)) }
        try await check("long Describe", tab: .describe) { $0.state.setResourceDescribe(describe(20_000)) }
        for (name, transcript) in [("shell", lines), ("long shell", String(repeating: lines, count: 60))] {
            try await check(name, section: .terminal) { viewModel in
                viewModel.state.setContexts([KubeContext(name: "sample-cluster")])
                viewModel.state.selectedContext = KubeContext(name: "sample-cluster")
                viewModel.state.setTerminalSession(PodTerminalSession(
                    id: "shell-0", contextName: "sample-cluster", namespace: "team-alpha", podName: "sample-api-0-7c9db",
                    containerName: nil, shell: "sh", transcript: transcript, status: .connected
                ))
                viewModel.state.selectTerminalSession(id: "shell-0")
            }
        }
        try await check("deployments") { viewModel in
            viewModel.state.selectedWorkloadKind = .deployment
            viewModel.state.setDeployments((0..<80).map {
                DeploymentSummary(name: "sample-service-\($0)", namespace: "team-alpha", readyReplicas: 3, desiredReplicas: 3)
            })
        }
        try await check("services", section: .networking) { viewModel in
            viewModel.state.selectedWorkloadKind = .service
            viewModel.state.setServices((0..<80).map {
                ServiceSummary(name: "sample-svc-\($0)", namespace: "team-alpha", type: "ClusterIP", clusterIP: "10.96.0.\($0 + 10)")
            })
        }
        try await check("config maps", section: .config) { viewModel in
            viewModel.state.selectedWorkloadKind = .configMap
            viewModel.state.setConfigMaps((0..<80).map {
                ClusterResourceSummary(kind: .configMap, name: "sample-config-\($0)", namespace: "team-alpha", primaryText: "2 keys", secondaryText: "3d")
            })
        }
        try await check("events", section: .events) { viewModel in
            viewModel.state.setEvents((0..<80).map {
                EventSummary(
                    eventIdentifier: "event-\($0)", eventNamespace: "team-alpha", type: "Normal", reason: "Scheduled",
                    objectName: "sample-api-\($0)-7c9db", message: "Synthetic event \($0)", lastTimestamp: "\($0 % 59 + 1)m",
                    involvedKind: "Pod", involvedNamespace: "team-alpha"
                )
            })
        }
        try await check("sidebar") { viewModel in
            viewModel.state.setContexts((0..<60).map { KubeContext(name: "sample-cluster-\($0)") })
        }
        try await check("Auth Doctor", inDialog: true) { viewModel in
            viewModel.state.setAuthDoctorChecks((0..<40).map {
                RuneHealthCheck(id: "check-\($0)", title: "Check \($0)", status: .passed, message: "Synthetic check \($0) passed.")
            })
            viewModel.isAuthDoctorSheetPresented = true
        }
        try await check("command palette", inDialog: true) { $0.state.isCommandPalettePresented = true }
        try await check("review of a change", inDialog: true) { viewModel in
            viewModel.pendingWriteAction = .apply(kind: .pod, name: "sample-api-0", yaml: yaml(400), baseline: yaml(1))
        }
    }

    /// The shell's height is worked out from its lines: new output makes it
    /// taller and a cleared shell has nothing left to scroll.
    func testTheShellsHeightFollowsItsText() async throws {
        try await useScrollBarsAsInTheApp()
        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .terminal
        let pod = PodSummary(name: "sample-api-0", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        state.setPods([pod])
        state.selectedPod = pod
        func show(_ transcript: String) async throws {
            state.setTerminalSession(PodTerminalSession(
                id: "shell-0", contextName: "sample-cluster", namespace: "team-alpha", podName: pod.name,
                containerName: nil, shell: "sh", transcript: transcript, status: .connected
            ))
            state.selectTerminalSession(id: "shell-0")
            try await settle(0.6)
        }
        let window = makeWindow(RuneAppViewModel(state: state, bookmarkManager: .inMemory()), size: NSSize(width: 1_500, height: 900))
        defer { RuneTestWindow.close(window) }
        func shell() throws -> NSScrollView {
            try XCTUnwrap(scrollViews(in: window).first { $0.documentView.map { String(describing: type(of: $0)).contains("TerminalTranscript") } == true })
        }
        let lines = { (count: Int) in (0..<count).map { "line \($0)\n" }.joined() }
        try await show(lines(500))
        let first = height(try shell())
        try await show(lines(1_000))
        XCTAssertEqual(height(try shell()) / first, 2, accuracy: 0.02, "twice the lines, twice the height")
        try await show("$ ")
        XCTAssertTrue(try shell().verticalScroller?.isHidden ?? true, "nothing to scroll after a clear")
    }

    /// A shell with so much output that only the lines in view are drawn
    /// stays at the newest, without an empty frame, until someone scrolls.
    func testALongShellStaysAtItsNewestLine() async throws {
        try await useScrollBarsAsInTheApp()
        var transcript = (0..<24_000).map { "line \($0) of the build output" }.joined(separator: "\n")
        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .terminal
        let pod = PodSummary(name: "sample-api-0", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        state.setPods([pod])
        state.selectedPod = pod
        func show() {
            state.setTerminalSession(PodTerminalSession(
                id: "shell-0", contextName: "sample-cluster", namespace: "team-alpha", podName: pod.name,
                containerName: nil, shell: "sh", transcript: transcript, status: .connected
            ))
            state.selectTerminalSession(id: "shell-0")
        }
        show()
        let window = makeWindow(RuneAppViewModel(state: state, bookmarkManager: .inMemory()), size: NSSize(width: 1_500, height: 900))
        defer { RuneTestWindow.close(window) }
        try await settle(1.5)
        let shell = try XCTUnwrap(scrollViews(in: window).max { height($0) < height($1) })
        XCTAssertGreaterThan(height(shell), 300_000, "the long shell")
        func distanceFromEnd() -> CGFloat { height(shell) - shell.contentView.bounds.maxY }
        XCTAssertLessThan(distanceFromEnd(), 2, "opens at the newest line")

        func emptyPlaces() -> Int {
            func fields(_ view: NSView) -> [NSRect] {
                ((view as? NSTextField).map { [$0.convert($0.bounds, to: shell.documentView)] } ?? []) + view.subviews.flatMap(fields)
            }
            let rows = shell.documentView.map(fields) ?? []
            let view = shell.contentView.bounds
            return stride(from: view.minY + 20, to: min(view.maxY, height(shell)) - 20, by: 20).filter { y in
                !rows.contains { $0.minY - 4 < y && $0.maxY + 4 > y }
            }.count
        }
        var worst = 0
        let observer = CFRunLoopObserverCreateWithHandler(nil, CFRunLoopActivity.beforeWaiting.rawValue, true, CFIndex.max) { _, _ in
            MainActor.assumeIsolated { worst = max(worst, emptyPlaces()) }
        }
        CFRunLoopAddObserver(CFRunLoopGetMain(), observer, .commonModes)
        defer { CFRunLoopRemoveObserver(CFRunLoopGetMain(), observer, .commonModes) }
        for batch in 0..<8 {
            transcript += (0..<60).map { "\nnew \(batch)-\($0) of the build output" }.joined()
            show()
            try await settle(0.2)
        }
        try await settle(0.5)
        XCTAssertLessThan(distanceFromEnd(), 2, "stays at the newest line")
        XCTAssertEqual(worst, 0, "no frame has empty rows")

        shell.contentView.scroll(to: NSPoint(x: 0, y: shell.contentView.bounds.minY - 4_000))
        shell.reflectScrolledClipView(shell.contentView)
        try await settle()
        let reading = shell.contentView.bounds.minY
        transcript += "\nand one more line"
        show()
        try await settle(0.5)
        XCTAssertEqual(shell.contentView.bounds.minY, reading, accuracy: 1, "the lines being read stay")
    }

    /// Pods that change status while someone reads the middle of the list: in
    /// every frame the list is where it was and each row is drawn.
    func testARefreshedListNeitherMovesNorFlickers() async throws {
        try await useScrollBarsAsInTheApp()
        let window = try await makeLogWindow(lines: 50)
        defer { RuneTestWindow.close(window) }
        let list = try XCTUnwrap(scrollViews(in: window).first { $0 is RuneAppKitResourceListScrollView })
        let table = try XCTUnwrap(list.documentView as? NSTableView)
        list.contentView.scroll(to: NSPoint(x: 0, y: 600))
        list.reflectScrolledClipView(list.contentView)
        try await settle(0.5)
        let place = list.contentView.bounds.origin
        var problems: [String] = []
        var frames = 0
        let observer = CFRunLoopObserverCreateWithHandler(nil, CFRunLoopActivity.beforeWaiting.rawValue, true, CFIndex.max) { _, _ in
            MainActor.assumeIsolated {
                frames += 1
                if list.contentView.bounds.origin != place { problems.append("moved to \(list.contentView.bounds.origin)") }
                let rows = table.rows(in: table.visibleRect)
                for row in rows.location..<NSMaxRange(rows) where table.rowView(atRow: row, makeIfNecessary: false) == nil {
                    problems.append("frame \(frames): row \(row) is empty")
                }
            }
        }
        CFRunLoopAddObserver(CFRunLoopGetMain(), observer, .commonModes)
        defer { CFRunLoopRemoveObserver(CFRunLoopGetMain(), observer, .commonModes) }
        for round in 0..<12 {
            logWindowState?.setPods((0..<80).map {
                PodSummary(
                    name: "sample-api-\($0)-7c9db", namespace: "team-alpha", status: ($0 + round) % 5 == 0 ? "Pending" : "Running",
                    totalRestarts: round, ageDescription: "\(round)m", containerNamesLine: "app"
                )
            })
            try await settle(0.1)
        }
        XCTAssertGreaterThan(frames, 12)
        XCTAssertEqual(Array(problems.prefix(5)), [])
    }

    /// Dragging the knob through a log of 120,000 lines: the lines follow
    /// without a pause to see.
    func testDraggingTheScrollBarOfALongLogKPI() async throws {
        try await useScrollBarsAsInTheApp()
        let window = try await makeLogWindow(lines: 120_000)
        defer { RuneTestWindow.close(window) }
        let log = try XCTUnwrap(scrollViews(in: window).max { height($0) < height($1) })
        let scroller = try XCTUnwrap(log.verticalScroller)
        func point(_ fraction: CGFloat) -> NSPoint {
            scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.height * fraction), to: nil)
        }
        press(at: point(0.1), in: window)
        try await settle()

        // The pointer moves 60 times a second while the knob is held.
        var moments: [ContinuousClock.Instant] = []
        let observer = NotificationCenter.default.addObserver(
            forName: NSView.boundsDidChangeNotification, object: log.contentView, queue: nil
        ) { _ in MainActor.assumeIsolated { moments.append(.now) } }
        log.contentView.postsBoundsChangedNotifications = true
        defer { NotificationCenter.default.removeObserver(observer) }
        let steps = 90
        var events = (1...steps).map { mouse(.leftMouseDragged, point(0.1 + 0.8 * CGFloat($0) / CGFloat(steps)), in: window) }
        events.append(mouse(.leftMouseUp, point(0.9), in: window))
        let feed = EventFeed(events)
        defer { feed.stop() }
        window.sendEvent(mouse(.leftMouseDown, point(0.1), in: window))
        try await settle()

        XCTAssertEqual(log.contentView.bounds.minY / (height(log) - log.contentView.bounds.height), 0.9, accuracy: 0.03)
        let gaps = zip(moments, moments.dropFirst()).map { RuneBenchmarkRecord.seconds($0.duration(to: $1)) }.sorted()
        XCTAssertGreaterThan(gaps.count, steps / 3, "the log moves while the knob is dragged, not only at the end")
        RuneBenchmarkRecord.emit("scroll_bar_drag_long_log_step", samplesSeconds: gaps)
        let p95 = gaps[Int(Double(gaps.count - 1) * 0.95)] * 1_000
        print("KPI scroll bar drag through 120k lines, p95 ms between moves:", Int(p95), "longest:", Int((gaps.last ?? 0) * 1_000), "moves:", gaps.count)
        #if DEBUG
        let budget = 200.0
        #else
        let budget = 50.0
        #endif
        XCTAssertLessThan(p95, budget, "KPI: the log follows the knob")
    }

    /// A click in the scroll bar to the lines of that place on screen.
    func testClickingInTheScrollBarOfALongLogKPI() async throws {
        try await useScrollBarsAsInTheApp()
        let lines = 120_000
        let window = try await makeLogWindow(lines: lines)
        defer { RuneTestWindow.close(window) }
        let log = try XCTUnwrap(scrollViews(in: window).max { height($0) < height($1) })
        let scroller = try XCTUnwrap(log.verticalScroller)
        func shownLines() -> [Int] {
            func fields(_ view: NSView) -> [NSTextField] { ((view as? NSTextField).map { [$0] } ?? []) + view.subviews.flatMap(fields) }
            return log.documentView.map(fields)?.compactMap { field in
                guard !field.visibleRect.isEmpty, let range = field.stringValue.range(of: "request ") else { return nil }
                return Int(field.stringValue[range.upperBound...].prefix { $0.isNumber })
            } ?? []
        }
        var samples: [Double] = []
        for fraction in [0.5, 0.9, 0.2, 0.7, 0.35, 0.95, 0.1] as [CGFloat] {
            let started = ContinuousClock.now
            press(at: scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.height * fraction), to: nil), in: window)
            let wanted = Int(fraction * CGFloat(lines))
            var arrived = false
            while !arrived, started.duration(to: .now) < .seconds(3) {
                try await settle(0.001)
                arrived = shownLines().contains { abs($0 - wanted) < lines / 25 }
            }
            XCTAssertTrue(arrived, "line \(wanted) or so is on screen after a click at \(fraction)")
            samples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
            try await settle(0.1)
        }
        RuneBenchmarkRecord.emit("scroll_bar_click_long_log", samplesSeconds: samples)
        let slowest = (samples.max() ?? 0) * 1_000
        print("KPI scroll bar click in 120k lines, slowest ms:", Int(slowest))
        #if DEBUG
        let budget = 600.0
        #else
        let budget = 150.0
        #endif
        XCTAssertLessThan(slowest, budget, "KPI: a click in the scroll bar shows that place")
    }

    /// Posts events 60 times a second. A common-mode timer fires also while a
    /// held knob keeps the main thread.
    @MainActor
    private final class EventFeed {
        private var events: [NSEvent]
        private let repeatsLast: Bool
        private var timer: Timer?

        init(_ events: [NSEvent], after delay: TimeInterval = 0, repeatsLast: Bool = false) {
            self.events = events
            self.repeatsLast = repeatsLast
            let timer = Timer(fire: Date(timeIntervalSinceNow: delay), interval: 1.0 / 60, repeats: true) { [weak self] _ in
                MainActor.assumeIsolated { self?.postNext() }
            }
            RunLoop.main.add(timer, forMode: .common)
            self.timer = timer
        }

        func stop() {
            timer?.invalidate()
        }

        private func postNext() {
            guard let event = events.first else { return }
            if !repeatsLast || events.count > 1 { events.removeFirst() }
            NSApp.postEvent(event, atStart: false)
        }
    }

    /// Opens one view and uses each vertical scroll bar in it.
    private func check(
        _ name: String, section: RuneSection = .workloads, tab: PodInspectorTab = .overview, inDialog: Bool = false,
        _ prepare: (RuneAppViewModel) -> Void
    ) async throws {
        let state = RuneAppState()
        // No kube context is selected, so no read replaces what is shown.
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = section
        let pods = (0..<3).map {
            PodSummary(name: "sample-api-\($0)-7c9db", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        }
        state.setPods(pods)
        state.selectedPod = pods[0]
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        prepare(viewModel)
        let window = makeWindow(viewModel, size: NSSize(width: 1_500, height: 900), tab: tab)
        defer { RuneTestWindow.close(window) }
        try await settle(0.8)
        prepare(viewModel)
        try await settle(0.8)
        let shown = inDialog ? try XCTUnwrap(window.attachedSheet ?? window.childWindows?.first, "\(name) is open") : window
        let used = scrollViews(in: shown).filter { scrollView in
            guard scrollView.hasVerticalScroller, !scrollView.isHiddenOrHasHiddenAncestor, let scroller = scrollView.verticalScroller else { return false }
            return !scroller.isHidden && scroller.knobProportion < 1 && scroller.visibleRect.height > 40
        }
        XCTAssertFalse(used.isEmpty, "\(name): has no scroll bar")
        for scrollView in used {
            try await checkScrollBar(of: scrollView, in: shown, name)
        }
        if inDialog { window.endSheet(shown) }
    }

    private func makeDemoWindow(size: NSSize) -> (window: NSWindow, viewModel: RuneAppViewModel) {
        let viewModel = RuneAppViewModel(state: RuneAppState(), bookmarkManager: .inMemory())
        viewModel.loadDemoCluster()
        return (makeWindow(viewModel, size: size), viewModel)
    }

    private func makeWindow(_ viewModel: RuneAppViewModel, size: NSSize, tab: PodInspectorTab = .overview) -> NSWindow {
        viewModel.isSidebarVisible = true
        viewModel.isDetailPaneVisible = true
        let host = NSHostingController(rootView: RuneRootView(
            viewModel: viewModel, onLayoutSnapshotChange: nil, debugDisableBootstrap: true,
            debugDisableLayoutPersistence: true, initialPodInspectorTab: tab
        ))
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(origin: .zero, size: size),
            styleMask: [.titled, .closable, .resizable, .fullSizeContentView], backing: .buffered, defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(size)
        window.makeKeyAndOrderFront(nil)
        return window
    }

    /// Visible without being touched, takes a click where the track is
    /// empty, and the knob can be dragged.
    private func checkScrollBar(of scrollView: NSScrollView, in window: NSWindow, _ name: String) async throws {
        let scroller = try XCTUnwrap(scrollView.verticalScroller, name)
        XCTAssertEqual(scrollView.scrollerStyle, .legacy, "\(name): the scroll bar doesn't fade")
        XCTAssertFalse(scroller.isHiddenOrHasHiddenAncestor, name)
        XCTAssertEqual(scroller.alphaValue, 1, name)
        XCTAssertGreaterThanOrEqual(scroller.frame.width, 14, "\(name): wide enough to hit")
        XCTAssertLessThanOrEqual(
            scrollView.contentView.frame.maxX - scrollView.contentView.contentInsets.right, scroller.frame.minX + 0.5, "\(name): the content doesn't lie under the scroll bar"
        )

        let end = height(scrollView) - scrollView.contentView.bounds.height
        func offset() -> CGFloat { scrollView.contentView.bounds.minY / end }
        func point(_ fraction: CGFloat) -> NSPoint {
            scroller.convert(NSPoint(x: scroller.bounds.midX, y: scroller.bounds.height * fraction), to: nil)
        }
        for fraction in [0.02, 0.5, 0.98] {
            let hit = window.contentView?.superview?.hitTest(point(fraction))
            XCTAssertTrue(hit === scroller, "\(name): a click at \(fraction) reached \(hit.map { String(describing: type(of: $0)) } ?? "nothing")")
        }

        scrollView.contentView.scroll(to: .zero)
        scrollView.reflectScrolledClipView(scrollView.contentView)
        try await settle()
        // The knob's middle goes to the pointer, as far as the track allows.
        func expected(_ fraction: CGFloat) -> CGFloat {
            min(1, max(0, (fraction - scroller.knobProportion / 2) / (1 - scroller.knobProportion)))
        }
        for fraction in [0.75, 0.25] as [CGFloat] {
            press(at: point(fraction), in: window)
            try await settle()
            XCTAssertEqual(offset(), expected(fraction), accuracy: 0.06, "\(name): a click in the track goes to that place")
        }

        let knob = scroller.rect(for: .knob)
        let grip = scroller.convert(NSPoint(x: knob.midX, y: knob.midY), to: nil)
        press(at: grip, draggingTo: point(0.6), in: window)
        try await settle()
        XCTAssertEqual(offset(), expected(0.6), accuracy: 0.06, "\(name): the knob follows the pointer")
        XCTAssertEqual(
            height(scrollView) - scrollView.contentView.bounds.height, end, accuracy: end * 0.01,
            "\(name): the knob keeps its size while the content scrolls"
        )
    }

    /// What the app does at launch, and clicks that jump to the spot, as
    /// chosen in System Settings.
    private func useScrollBarsAsInTheApp() async throws {
        let defaults = VolatileTestDefaults(self)
        defaults.set(true, forKey: "AppleScrollerPagingBehavior")
        defaults.set(true, forKey: RuneSettingsKeys.enableDemoCluster)
        defaults.set(false, forKey: RuneSettingsKeys.saveLastAppState)
        try await defaults.setScrollBars("WhenScrolling")
        RuneScrollBars.showAlways()
        try await defaults.applyScrollerStyle(.legacy)
    }

    private func mouse(_ type: NSEvent.EventType, _ point: NSPoint, in window: NSWindow) -> NSEvent {
        NSEvent.mouseEvent(
            with: type, location: point, modifierFlags: [], timestamp: ProcessInfo.processInfo.systemUptime,
            windowNumber: window.windowNumber, context: nil, eventNumber: 0, clickCount: 1, pressure: type == .leftMouseUp ? 0 : 1
        )!
    }

    private func press(at start: NSPoint, draggingTo end: NSPoint? = nil, in window: NSWindow) {
        if let end { NSApp.postEvent(mouse(.leftMouseDragged, end, in: window), atStart: false) }
        NSApp.postEvent(mouse(.leftMouseUp, end ?? start, in: window), atStart: false)
        // A release gets lost while the display sleeps, and the scroll bar
        // would wait for it for ever.
        let rescue = EventFeed([mouse(.leftMouseUp, end ?? start, in: window)], after: 2, repeatsLast: true)
        defer { rescue.stop() }
        window.sendEvent(mouse(.leftMouseDown, start, in: window))
        // Without a scroll bar there to take it, the release is left.
        while NSApp.nextEvent(matching: [.leftMouseUp, .leftMouseDragged], until: nil, inMode: .default, dequeue: true) != nil {}
    }

    private func height(_ scrollView: NSScrollView) -> CGFloat {
        scrollView.documentView?.frame.height ?? 0
    }

    private func scrollViews(in window: NSWindow) -> [NSScrollView] {
        func all(_ view: NSView) -> [NSScrollView] {
            ((view as? NSScrollView).map { [$0] } ?? []) + view.subviews.flatMap(all)
        }
        return window.contentView.map(all) ?? []
    }

    private func settle(_ seconds: Double = 0.25) async throws {
        try await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
    }

    private var logWindowState: RuneAppState?

    private func makeLogWindow(lines: Int) async throws -> NSWindow {
        let state = RuneAppState()
        logWindowState = state
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.setNamespaces(["team-alpha"])
        state.selectedNamespace = "team-alpha"
        state.selectedSection = .workloads
        let pods = (0..<80).map {
            PodSummary(name: "sample-api-\($0)-7c9db", namespace: "team-alpha", status: "Running", ageDescription: "2h", containerNamesLine: "app")
        }
        state.setPods(pods)
        state.selectedPod = pods[0]
        state.setPodLogs((0..<lines).map { "2026-01-01T10:00:00Z level=info message=\"request \($0)\"" }.joined(separator: "\n"))
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        viewModel.isSidebarVisible = true
        viewModel.isDetailPaneVisible = true
        let host = NSHostingController(rootView: RuneRootView(
            viewModel: viewModel, onLayoutSnapshotChange: nil, debugDisableBootstrap: true,
            debugDisableLayoutPersistence: true, initialPodInspectorTab: .logs
        ))
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1_500, height: 900),
            styleMask: [.titled, .closable, .resizable], backing: .buffered, defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: 1_500, height: 900))
        window.makeKeyAndOrderFront(nil)
        for _ in 0..<60 where (scrollViews(in: window).map(height).max() ?? 0) < CGFloat(lines) * 10 {
            try await settle(0.1)
        }
        try await settle(0.5)
        return window
    }
}
