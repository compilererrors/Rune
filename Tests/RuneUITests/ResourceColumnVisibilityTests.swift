import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// Columns are shown and hidden from the menu of a list's header, in every
/// list, and one command brings them back.
@MainActor
final class ResourceColumnVisibilityTests: XCTestCase {
    private static let keyPrefixes = ["rune.settings.layout.hiddenColumns.", "rune.settings.layout.resourceColumnWidths.",
                                      RuneSettingsKeys.podShowsLimitShare, RuneSettingsKeys.podShowsCPUShare,
                                      RuneSettingsKeys.podShowsMemoryShare]

    /// Starts from lists nobody has changed, and puts back what was there.
    override func setUp() async throws {
        let defaults = UserDefaults.standard
        let saved = defaults.dictionaryRepresentation().filter { key, _ in Self.keyPrefixes.contains { key.hasPrefix($0) } }
        saved.keys.forEach(defaults.removeObject(forKey:))
        discardResourceColumnWidthStateForTesting(storageKeys: Array(saved.keys))
        addTeardownBlock { @MainActor in
            let left = defaults.dictionaryRepresentation().keys.filter { key in Self.keyPrefixes.contains { key.hasPrefix($0) } }
            left.forEach(defaults.removeObject(forKey:))
            discardResourceColumnWidthStateForTesting(storageKeys: left)
            saved.forEach { defaults.set($0.value, forKey: $0.key) }
        }
    }

    func testAmountsAndPercentagesSortAndHideIndependentlyAndResetTogether() async throws {
        let list = try await List(Self.pods(5))
        defer { list.close() }
        func amount(_ id: String) throws -> String {
            let index = list.table.column(withIdentifier: NSUserInterfaceItemIdentifier(id))
            let cell = try XCTUnwrap(list.table.view(atColumn: index, row: 0, makeIfNecessary: true))
            return try XCTUnwrap(cell.subviews.compactMap { ($0 as? NSTextField)?.stringValue }.first)
        }
        XCTAssertEqual(try amount("cpu"), "10m")
        XCTAssertEqual(try amount("memory"), "96Mi")
        XCTAssertEqual(try amount("cpuPercent"), "10%")
        XCTAssertEqual(try amount("memoryPercent"), "75%")
        let metrics = ["cpu", "cpuPercent", "memory", "memoryPercent"]
        for id in metrics {
            let column = try XCTUnwrap(list.table.tableColumn(withIdentifier: .init(id)))
            XCTAssertEqual(column.sortDescriptorPrototype?.key, id)
            XCTAssertTrue(column.resizingMask.contains(.userResizingMask))
        }
        list.choose("cpu")
        list.choose("memoryPercent")
        XCTAssertEqual(list.visible.intersection(metrics), ["cpuPercent", "memory"])
        list.send(try XCTUnwrap(list.reset))
        XCTAssertTrue(list.visible.isSuperset(of: metrics))
        XCTAssertFalse(try XCTUnwrap(list.reset).isEnabled)
    }

    func testMissingSharesHideColumnsTemporarilyAndRespectPreferencesWhenTheyReturn() async throws {
        func sample(_ index: Int, cpuLimit: Int64?) -> PodSummary {
            PodSummary(
                name: "sample-\(index)", namespace: "team-alpha", status: "Running",
                cpuUsage: "10m", memoryUsage: "96Mi",
                containerResources: [.init(name: "app", cpu: .init(limit: cpuLimit, used: 10))]
            )
        }
        let first = sample(0, cpuLimit: nil)
        let last = sample(1, cpuLimit: 100)
        let list = try await List { state in
            state.selectedWorkloadKind = .pod
            state.setPods([first, last])
        }
        defer { list.close() }
        XCTAssertTrue(list.visible.contains("cpuPercent"))
        XCTAssertFalse(list.visible.contains("memoryPercent"))
        list.viewModel.state.setPods([first, sample(1, cpuLimit: nil)])
        try await Task.sleep(for: .milliseconds(120))
        XCTAssertFalse(list.visible.contains("cpuPercent"))
        XCTAssertTrue(list.visible.isSuperset(of: ["cpu", "memory"]))
        list.viewModel.state.setPods([first, last])
        try await Task.sleep(for: .milliseconds(120))
        XCTAssertTrue(list.visible.contains("cpuPercent"))
        list.choose("cpuPercent")
        list.viewModel.state.setPods([first])
        try await Task.sleep(for: .milliseconds(120))
        list.viewModel.state.setPods([first, last])
        try await Task.sleep(for: .milliseconds(120))
        XCTAssertFalse(list.visible.contains("cpuPercent"))
        list.send(try XCTUnwrap(list.reset))
        XCTAssertTrue(list.visible.contains("cpuPercent"))
        XCTAssertFalse(list.visible.contains("memoryPercent"))
    }

    func testHeaderDragsAndContentFitsSurviveLayoutInAllResourceFamilies() async throws {
        for (name, flexible, prepare) in Self.lists {
            let list = try await List(prepare)
            defer { list.close() }
            let columns = list.table.tableColumns.filter { !$0.isHidden && !$0.title.isEmpty }
            if name == "operators" { XCTAssertTrue(columns.contains { $0.identifier.rawValue == "family" }) }
            for column in columns {
                let index = list.table.column(withIdentifier: column.identifier)
                let rect = list.header.headerRect(ofColumn: index)
                guard list.header.visibleRect.contains(NSPoint(x: rect.maxX - 1, y: rect.midY)) else { continue }
                let location = list.header.convert(NSPoint(x: rect.maxX - 1, y: rect.midY), to: nil)
                let hit = list.window.contentView?.superview?.hitTest(location)
                XCTAssertTrue(hit === list.header, "\(name) \(column.identifier.rawValue) divider hit \(String(describing: hit.map { type(of: $0) }))")
            }
            let main = try XCTUnwrap(columns.first { $0.identifier.rawValue == flexible })
            let other = try XCTUnwrap(columns.first { $0 !== main })
            let chosen = max(main.minWidth + 4, main.width - 55).rounded()
            try list.drag(main, to: chosen)
            let wider = other.width.rounded() + 46
            try list.drag(other, to: wider)
            list.relayout()
            XCTAssertEqual(main.width, chosen, accuracy: 1, name)
            XCTAssertEqual(other.width, wider, accuracy: 1, name)
            for column in columns {
                XCTAssertTrue(column.resizingMask.contains(.userResizingMask), name)
                let before = column.width
                try list.doubleClick(column)
                let fit = column.width
                XCTAssertGreaterThanOrEqual(fit, column.minWidth, name)
                XCTAssertLessThanOrEqual(fit, column.maxWidth, name)
                if column === main { XCTAssertNotEqual(before, fit, name) }
                list.relayout()
                XCTAssertEqual(column.width, fit, accuracy: 1, name)
                try list.drag(column, to: fit + 20)
                XCTAssertEqual(column.width, fit + 20, accuracy: 1, name)
                try list.doubleClick(column, divider: true)
                XCTAssertEqual(column.width, fit, accuracy: 1, name)
            }
            list.send(try XCTUnwrap(list.reset))
            XCTAssertFalse(try XCTUnwrap(list.reset).isEnabled, name)
        }
    }

    func testTitleDoubleClickMeasuresOffscreenRowsWithoutSorting() async throws {
        let long = "zzz-" + String(repeating: "w", count: 62)
        let list = try await List { state in
            state.selectedWorkloadKind = .pod
            state.setPods((0..<250).map { Self.pod($0) } + [
                PodSummary(name: long, namespace: "team-alpha", status: "Running")
            ])
        }
        defer { list.close() }
        list.choose("status")
        let name = try XCTUnwrap(list.table.tableColumn(withIdentifier: .init("name")))
        let ascending = list.viewModel.podSortAscending
        try list.doubleClick(name)
        try await Task.sleep(for: .seconds(NSEvent.doubleClickInterval + 0.1))
        let required = (long as NSString).size(withAttributes: [
            .font: NSFont.systemFont(ofSize: NSFont.systemFontSize, weight: .medium)
        ]).width
        XCTAssertGreaterThanOrEqual(name.width, required)
        XCTAssertLessThan(name.width, required + 40)
        XCTAssertEqual(list.viewModel.podSortAscending, ascending)
        list.viewModel.state.setPods([Self.pod(1)])
        try await Task.sleep(for: .milliseconds(120))
        XCTAssertGreaterThanOrEqual(name.width, required)
        try list.doubleClick(name, divider: true)
        XCTAssertLessThan(name.width, required)
        try list.clickTitle(name, count: 1)
        try await Task.sleep(for: .seconds(NSEvent.doubleClickInterval + 0.1))
        XCTAssertNotEqual(list.viewModel.podSortAscending, ascending)
    }

    func testEveryColumnOfEveryListHidesAndComesBack() async throws {
        for (name, flexible, prepare) in Self.lists {
            let list = try await List(prepare)
            defer { list.close() }
            let items = list.columnItems
            XCTAssertGreaterThan(items.count, 0, "\(name): has columns to choose")
            XCTAssertFalse(items.contains { $0.representedObject as? String == flexible }, "\(name): the column that names the rows stays")
            XCTAssertTrue(items.allSatisfy { $0.state == .on && !$0.title.isEmpty }, name)
            XCTAssertFalse(try XCTUnwrap(list.reset).isEnabled, "\(name): nothing to reset")
            let before = list.widths

            for item in items {
                let id = try XCTUnwrap(item.representedObject as? String)
                list.choose(id)
                XCTAssertFalse(list.visible.contains(id), "\(name): \(id) is hidden")
                XCTAssertEqual(list.columnItems.first { $0.representedObject as? String == id }?.state, .off, "\(name): \(id)")
                XCTAssertGreaterThanOrEqual(list.contentWidth, min(before.values.reduce(0, +), list.room) - 2, "\(name): no gap without \(id)")
                list.choose(id)
                XCTAssertEqual(list.widths, before, "\(name): \(id) came back as it was")
            }

            items.forEach { list.choose($0.representedObject as? String ?? "") }
            XCTAssertTrue(list.visible.contains(flexible), name)
            XCTAssertTrue(list.visible.isDisjoint(with: items.compactMap { $0.representedObject as? String }), name)
            let reset = try XCTUnwrap(list.reset)
            XCTAssertTrue(reset.isEnabled, name)
            list.send(reset)
            XCTAssertEqual(list.widths, before, "\(name): reset brings every column back")
            XCTAssertFalse(try XCTUnwrap(list.reset).isEnabled, name)
        }
    }

    /// The choice is kept, per list, and a list that refreshes keeps it.
    func testAHiddenColumnStaysHidden() async throws {
        let first = try await List(Self.pods(20))
        first.choose("age")
        first.choose("cpuPercent")
        first.close()
        let second = try await List(Self.pods(20))
        defer { second.close() }
        XCTAssertFalse(second.visible.contains("age"), "in a new window")
        XCTAssertFalse(second.visible.contains("cpuPercent"))
        XCTAssertTrue(second.visible.isSuperset(of: ["cpu", "memory", "memoryPercent"]))
        let widths = second.widths
        for round in 0..<5 {
            second.viewModel.state.setPods((0..<20).map { Self.pod($0, restarts: round) })
            try await Task.sleep(nanoseconds: 60_000_000)
            XCTAssertEqual(second.widths, widths, "a refresh moves no column")
        }
        let deployments = try await List(Self.lists[1].prepare)
        defer { deployments.close() }
        XCTAssertFalse(try XCTUnwrap(deployments.reset).isEnabled, "other lists are as they were")
    }

    /// The button in the header and a right-click open the same menu, however
    /// far the list is scrolled sideways.
    func testTheButtonIsAlwaysInView() async throws {
        let list = try await List(Self.pods(20), width: 700)
        defer { list.close() }
        let scrollView = try XCTUnwrap(list.table.enclosingScrollView)
        XCTAssertGreaterThan(list.table.frame.width, scrollView.contentView.bounds.width, "the list scrolls sideways")
        for x in [0, 200, 10_000] as [CGFloat] {
            let end = list.table.frame.width - scrollView.contentView.bounds.width
            scrollView.contentView.scroll(to: NSPoint(x: min(x, end), y: scrollView.contentView.bounds.minY))
            scrollView.reflectScrolledClipView(scrollView.contentView)
            let button = try XCTUnwrap(scrollView.subviews.compactMap { $0 as? RuneResourceColumnsButton }.first)
            XCTAssertFalse(button.isHidden)
            let middle = button.convert(NSPoint(x: button.bounds.midX, y: button.bounds.midY), to: nil)
            XCTAssertTrue(list.window.contentView?.superview?.hitTest(middle) === button, "scrolled to \(x)")
            for (index, column) in list.table.tableColumns.enumerated() where column.resizingMask.contains(.userResizingMask) {
                let rect = list.header.headerRect(ofColumn: index)
                let point = NSPoint(x: rect.maxX - 1, y: rect.midY)
                guard list.header.visibleRect.contains(point) else { continue }
                let location = list.header.convert(point, to: nil)
                XCTAssertFalse(list.window.contentView?.superview?.hitTest(location) === button, "divider \(column.identifier.rawValue) behind menu at \(x): \(scrollView.convert(location, from: nil)) vs \(button.frame)")
            }
            let event = try XCTUnwrap(NSEvent.mouseEvent(
                with: .rightMouseDown, location: middle, modifierFlags: [], timestamp: 0, windowNumber: list.window.windowNumber,
                context: nil, eventNumber: 0, clickCount: 1, pressure: 1
            ))
            XCTAssertEqual(button.menu(for: event)?.items.count, list.header.menu(for: event)?.items.count)
            XCTAssertNotNil(button.toolTip)
        }
    }

    /// The widest name decides, whichever characters it is made of and
    /// wherever in the list it is.
    func testNameFitIncludesTheWidestOffscreenName() async throws {
        for name in ["wwwwwwww-mmmmmmmm-wwwwwwww.example", "system:controller:mmmmmmmm-wwwwwwww", "tjänst-ååååååååååååååååååååååååå"] {
            let list = try await List { state in
                state.selectedWorkloadKind = .pod
                state.setPods((0..<150).map { Self.pod($0) } + [
                    PodSummary(name: name, namespace: "team-alpha", status: "Running")
                ])
            }
            defer { list.close() }
            let column = try XCTUnwrap(list.table.tableColumn(withIdentifier: .init("name")))
            try list.doubleClick(column, divider: true)
            let required = (name as NSString).size(withAttributes: [
                .font: NSFont.systemFont(ofSize: NSFont.systemFontSize, weight: .medium)
            ]).width
            XCTAssertGreaterThanOrEqual(column.width, required, name)
            XCTAssertLessThan(column.width, required + 40, name)
        }
    }

    func testMetricFitIncludesTheWidestOffscreenAmount() async throws {
        let amount = "123456789012Mi"
        let list = try await List { state in
            state.selectedWorkloadKind = .pod
            state.setPods((0..<150).map { Self.pod($0) } + [
                PodSummary(name: "zzz", namespace: "team-alpha", status: "Running", memoryUsage: amount)
            ])
        }
        defer { list.close() }
        let column = try XCTUnwrap(list.table.tableColumn(withIdentifier: .init("memory")))
        try list.doubleClick(column, divider: true)
        let required = (amount as NSString).size(withAttributes: [
            .font: NSFont.monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .bold)
        ]).width
        XCTAssertGreaterThanOrEqual(column.width, required)
    }

    func testContentFitOfFiveThousandPodsKPI() async throws {
        let list = try await List { state in
            state.selectedWorkloadKind = .pod
            state.setPods((0..<5_000).map { index in
                let cpu = Int64(index % 800)
                let memory = Int64(10 + index % 2_000)
                return PodSummary(
                    name: "sample-api-\(index)-7c9db", namespace: "team-alpha",
                    status: index.isMultiple(of: 7) ? "Pending" : "Running",
                    cpuUsage: "\(cpu)m", memoryUsage: "\(memory)Mi",
                    containerResources: [ContainerResourceUse(
                        name: "app", cpu: .init(limit: 1_000, used: cpu),
                        memory: .init(limit: 2_048 << 20, used: memory << 20)
                    )]
                )
            })
        }
        defer { list.close() }
        var samples: [Double] = []
        var byColumn: [String: [Double]] = [:]
        for _ in 0..<4 {
            for id in ["name", "cpu", "cpuPercent", "memory", "memoryPercent", "status"] {
                let column = try XCTUnwrap(list.table.tableColumn(withIdentifier: .init(id)))
                let start = ContinuousClock.now
                try list.doubleClick(column, divider: true)
                list.window.layoutIfNeeded()
                list.window.displayIfNeeded()
                let seconds = RuneBenchmarkRecord.seconds(start.duration(to: .now))
                samples.append(seconds)
                byColumn[id, default: []].append(seconds)
                XCTAssertGreaterThanOrEqual(column.width, column.minWidth)
            }
        }
        RuneBenchmarkRecord.emit("fit_column_5000_pods", samplesSeconds: samples)
        let p95 = samples.sorted()[Int(Double(samples.count - 1) * 0.95)]
        #if DEBUG
        let budget = 0.120
        #else
        let budget = 0.025
        #endif
        XCTAssertLessThan(p95, budget, "Double-click should fit a long list without a visible pause.")
        for (id, times) in byColumn {
            RuneBenchmarkRecord.emit("fit_column_5000_pods_\(id)", samplesSeconds: times)
            XCTAssertLessThan(times.sorted()[Int(Double(times.count - 1) * 0.95)], budget, id)
        }
    }

    func testHidingAndShowingColumnsOfALongListKPI() async throws {
        let list = try await List(Self.pods(5_000))
        defer { list.close() }
        var samples: [Double] = []
        for _ in 0..<6 {
            for id in ["age", "cpu", "cpuPercent", "memory", "memoryPercent", "restarts", "status"] {
                let started = ContinuousClock.now
                list.choose(id)
                list.window.layoutIfNeeded()
                list.window.displayIfNeeded()
                samples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
            }
        }
        RuneBenchmarkRecord.emit("toggle_column_5000_pods", samplesSeconds: samples)
        let sorted = samples.sorted()
        let p95 = sorted[Int(Double(sorted.count - 1) * 0.95)] * 1_000
        print("KPI hide or show a column of 5,000 pods, median ms:", Int(sorted[sorted.count / 2] * 1_000), "p95:", Int(p95))
        #if DEBUG
        let budget = 120.0
        #else
        let budget = 50.0
        #endif
        XCTAssertLessThan(p95, budget, "KPI: a column comes and goes at once")
    }

    // MARK: Lists

    private typealias Prepare = @MainActor (RuneAppState) -> Void

    private static func pod(_ index: Int, restarts: Int = 0) -> PodSummary {
        PodSummary(
            name: "sample-api-\(index)-7c9db", namespace: "team-alpha", status: "Running", totalRestarts: restarts, ageDescription: "2h",
            cpuUsage: "10m", memoryUsage: "96Mi", containerNamesLine: "app",
            containerResources: [ContainerResourceUse(name: "app", cpu: .init(limit: 100, used: 10), memory: .init(limit: 128 << 20, used: 96 << 20))]
        )
    }

    private static func pods(_ count: Int) -> Prepare {
        { state in
            state.selectedWorkloadKind = .pod
            state.setPods((0..<count).map { pod($0) })
        }
    }

    private static let lists: [(name: String, flexible: String, prepare: Prepare)] = [
        ("pods", "name", pods(20)),
        ("deployments", "name", { state in
            state.selectedWorkloadKind = .deployment
            state.setDeployments((0..<20).map {
                DeploymentSummary(name: "sample-service-\($0)", namespace: "team-alpha", readyReplicas: 3, desiredReplicas: 3)
            })
        }),
        ("services", "name", { state in
            state.selectedSection = .networking
            state.selectedWorkloadKind = .service
            state.setServices((0..<20).map {
                ServiceSummary(name: "sample-svc-\($0)", namespace: "team-alpha", type: "ClusterIP", clusterIP: "10.96.0.\($0 + 10)")
            })
        }),
        ("config maps", "name", { state in
            state.selectedSection = .config
            state.selectedWorkloadKind = .configMap
            state.setConfigMaps((0..<20).map {
                ClusterResourceSummary(kind: .configMap, name: "sample-config-\($0)", namespace: "team-alpha", primaryText: "2 keys", secondaryText: "3d")
            })
        }),
        ("Helm releases", "name", { state in
            state.selectedSection = .helm
            state.setHelmReleases((0..<20).map {
                HelmReleaseSummary(
                    name: "sample-release-\($0)", namespace: "team-alpha", revision: 1, updated: "2h", status: "deployed",
                    chart: "sample-1.0.\($0)", appVersion: "1.0"
                )
            })
        }),
        ("operators", "name", { state in
            state.selectedSection = .helm
            state.setOperatorResources([OperatorResourceSummary(
                family: "Flux", kind: "HelmReleases", apiPath: "/synthetic",
                name: "sample-release", namespace: "team-alpha", status: "Ready True", message: ""
            )], selectFallback: true)
        }),
        ("events", "reason", { state in
            state.selectedSection = .events
            state.setEvents((0..<20).map {
                EventSummary(
                    eventIdentifier: "event-\($0)", eventNamespace: "team-alpha", type: "Normal", reason: "Scheduled",
                    objectName: "sample-api-\($0)-7c9db", message: "Synthetic event \($0)", lastTimestamp: "\($0 + 1)m",
                    involvedKind: "Pod", involvedNamespace: "team-alpha"
                )
            })
        })
    ]

    @MainActor
    private final class List {
        let window: NSWindow
        let viewModel: RuneAppViewModel
        let table: NSTableView

        init(_ prepare: Prepare, width: CGFloat = 1_600) async throws {
            let state = RuneAppState()
            state.setNamespaces(["team-alpha"])
            state.selectedNamespace = "team-alpha"
            state.selectedSection = .workloads
            prepare(state)
            let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
            self.viewModel = viewModel
            viewModel.isSidebarVisible = false
            viewModel.isDetailPaneVisible = false
            let host = NSHostingController(rootView: RuneRootView(
                viewModel: viewModel, onLayoutSnapshotChange: nil, debugDisableBootstrap: true, debugDisableLayoutPersistence: true
            ))
            host.sizingOptions = []
            let window = NSWindow(
                contentRect: NSRect(x: 0, y: 0, width: width, height: 700), styleMask: [.titled, .resizable], backing: .buffered, defer: false
            )
            window.isReleasedWhenClosed = false
            window.contentViewController = host
            window.setContentSize(NSSize(width: width, height: 700))
            window.makeKeyAndOrderFront(nil)
            self.window = window
            func tables(_ view: NSView) -> [NSTableView] { ((view as? NSTableView).map { [$0] } ?? []) + view.subviews.flatMap(tables) }
            var found: NSTableView?
            for _ in 0..<50 where found == nil {
                try await Task.sleep(nanoseconds: 60_000_000)
                found = window.contentView.map(tables)?.first { $0.numberOfRows > 0 && $0.headerView is RuneAppKitResourceTableHeaderView }
            }
            table = try XCTUnwrap(found)
            try await Task.sleep(nanoseconds: 300_000_000)
        }

        func close() { RuneTestWindow.close(window) }

        func relayout() {
            (table.enclosingScrollView as? RuneAppKitResourceListScrollView)?.onVisibleWidthChanged?()
            table.layoutSubtreeIfNeeded()
        }

        func event(_ type: NSEvent.EventType, column: NSTableColumn, divider: Bool, count: Int, delta: CGFloat = 0) throws -> NSEvent {
            let index = table.column(withIdentifier: column.identifier)
            let rect = header.headerRect(ofColumn: index)
            let point = header.convert(NSPoint(x: (divider ? rect.maxX : rect.midX) + delta, y: rect.midY), to: nil)
            return try XCTUnwrap(NSEvent.mouseEvent(
                with: type, location: point, modifierFlags: [], timestamp: ProcessInfo.processInfo.systemUptime,
                windowNumber: window.windowNumber, context: nil, eventNumber: 0, clickCount: count, pressure: 1
            ))
        }

        func drag(_ column: NSTableColumn, to width: CGFloat) throws {
            let delta = width - column.width
            let down = try event(.leftMouseDown, column: column, divider: true, count: 1)
            window.postEvent(try event(.leftMouseUp, column: column, divider: true, count: 1, delta: delta), atStart: true)
            window.postEvent(try event(.leftMouseDragged, column: column, divider: true, count: 1, delta: delta), atStart: true)
            header.mouseDown(with: down)
        }

        func clickTitle(_ column: NSTableColumn, count: Int) throws {
            header.mouseDown(with: try event(.leftMouseDown, column: column, divider: false, count: count))
            header.mouseUp(with: try event(.leftMouseUp, column: column, divider: false, count: count))
        }

        func doubleClick(_ column: NSTableColumn, divider: Bool = false) throws {
            if !divider { try clickTitle(column, count: 1) }
            header.mouseDown(with: try event(.leftMouseDown, column: column, divider: divider, count: 2))
        }

        var header: RuneAppKitResourceTableHeaderView { table.headerView as! RuneAppKitResourceTableHeaderView }
        var items: [NSMenuItem] { header.makeColumnsMenu()?.items ?? [] }
        var columnItems: [NSMenuItem] { items.filter { $0.representedObject != nil } }
        var reset: NSMenuItem? { items.last }
        var visible: Set<String> { Set(table.tableColumns.filter { !$0.isHidden }.map(\.identifier.rawValue)) }
        var widths: [String: CGFloat] {
            Dictionary(uniqueKeysWithValues: table.tableColumns.filter { !$0.isHidden }.map { ($0.identifier.rawValue, $0.width) })
        }
        var contentWidth: CGFloat { widths.values.reduce(0, +) }
        /// The room for columns, less the insets of a row.
        var room: CGFloat { (table.enclosingScrollView?.contentView.bounds.width ?? 0) - 60 }

        func choose(_ columnID: String) {
            columnItems.first { $0.representedObject as? String == columnID }.map(send)
        }

        func send(_ item: NSMenuItem) {
            _ = item.action.map { NSApp.sendAction($0, to: item.target, from: item) }
        }
    }
}
