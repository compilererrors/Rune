import AppKit
import SwiftUI
import XCTest
@testable import RuneCore
@testable import RuneUI

@MainActor
final class RuneSidebarChromeContractTests: XCTestCase {
    func testSidebarUsesGlassPaneSurfaceInsteadOfRoundedMaterialCard() throws {
        let source = try RuneRootViewSource.text()

        guard let sidebarStart = source.range(of: "var sidebar: some View {"),
              let sectionRowStart = source.range(of: "func sectionRow", range: sidebarStart.upperBound..<source.endIndex) else {
            XCTFail("Could not locate sidebar block in RuneRootView.swift")
            return
        }

        let sidebarBlock = String(source[sidebarStart.lowerBound..<sectionRowStart.lowerBound])
        XCTAssertFalse(sidebarBlock.contains("sidebarBrandHeader"))
        XCTAssertFalse(sidebarBlock.contains("rune_logo_main"))
        XCTAssertFalse(sidebarBlock.contains(".frame(width: 104, height: 104)"))
        XCTAssertTrue(sidebarBlock.contains("TextField(appString(.sidebarSearchContexts)"))
        XCTAssertTrue(sidebarBlock.contains("RuneGlassPaneSurface(role: .sidebar)"))
        XCTAssertTrue(sidebarBlock.contains("RuneGlassPaneBorder(role: .sidebar)"))
        XCTAssertFalse(sidebarBlock.contains("RoundedRectangle(cornerRadius:"))
        XCTAssertFalse(sidebarBlock.contains(".thinMaterial"))
        XCTAssertFalse(sidebarBlock.contains(".clipShape("))
    }

    func testWorkspacePanesShareNeutralGlassChrome() throws {
        let source = try String(contentsOfFile: runeGlassShellPath, encoding: .utf8)

        XCTAssertTrue(source.contains("case .sidebar, .content, .inspector:"))
        XCTAssertFalse(source.contains("Color.black.opacity(0.10)"))
        XCTAssertFalse(source.contains("Color.white.opacity(0.05)"))
        XCTAssertFalse(source.contains("Color.white.opacity(0.03)"))
    }

    func testTerminalWorkspaceUsesTransparentScrollSurface() throws {
        let source = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)

        guard let bodyStart = source.range(of: "var body: some View {"),
              let heightStart = source.range(of: "private func terminalHeight", range: bodyStart.upperBound..<source.endIndex) else {
            XCTFail("Could not locate terminal workspace body")
            return
        }

        let bodyBlock = String(source[bodyStart.lowerBound..<heightStart.lowerBound])
        XCTAssertTrue(bodyBlock.contains(".scrollContentBackground(.hidden)"))
        XCTAssertTrue(bodyBlock.contains(".background(Color.clear)"))
    }

    func testTerminalWorkspaceRendersAcrossCompactAndWideViewports() async throws {
        let pods = [
            PodSummary(name: "pod-0", namespace: "default", status: "Running"),
            PodSummary(name: "pod-1", namespace: "default", status: "Running")
        ]
        let session = PodTerminalSession(
            id: "shell-a",
            contextName: "benchmark",
            namespace: "default",
            podName: "pod-0",
            shell: "sh",
            transcript: "wide terminal line " + String(repeating: "x", count: 240),
            status: .connected
        )

        for size in [NSSize(width: 760, height: 520), NSSize(width: 1440, height: 900)] {
            let host = NSHostingController(
                rootView: ResourceTerminalWorkspaceView(
                    session: session,
                    sessions: [session],
                    activeSessionID: session.id,
                    transcripts: TerminalTranscripts(sessions: [session]),
                    contextName: "benchmark",
                    namespace: "default",
                    selectedPod: pods[0],
                    availablePods: pods,
                    portForwardSessions: [],
                    canApplyMutations: true,
                    selectedShellPodID: .constant(pods[0].id),
                    selectedPortForwardPodID: .constant(pods[0].id),
                    terminalInput: .constant(""),
                    portForwardLocalPort: .constant("8080"),
                    portForwardRemotePort: .constant("80"),
                    portForwardAddress: .constant("127.0.0.1"),
                    onStartSession: { _, _ in },
                    onReconnectSession: { _, _, _ in },
                    onStartPortForward: { _ in },
                    onStopPortForward: { _ in },
                    onOpenPortForwardInBrowser: { _ in },
                    onRetryPortForward: { _ in },
                    onClearPortForward: { _ in },
                    onClearInactivePortForwards: {},
                    onSend: {},
                    onSendControlSequence: { _ in },
                    onResizeSession: { _, _, _ in },
                    onDisconnect: {},
                    onSelectSession: { _ in },
                    onCloseSession: { _ in },
                    onClearTranscript: {},
                    onSaveActiveTerminalTranscript: {},
                    onSaveAllTerminalTranscripts: {},
                    onSaveActiveTerminalTranscriptToExportFolder: {},
                    onSaveActiveTerminalTranscriptAndOpen: {},
                    onSaveAllTerminalTranscriptsToExportFolder: {},
                    onSaveAllTerminalTranscriptsAndOpen: {},
                    isFavoritePod: { _ in false },
                    onToggleFavoritePod: { _ in }
                )
                .frame(width: size.width, height: size.height)
            )
            let window = NSWindow(
                contentRect: NSRect(origin: .zero, size: size),
                styleMask: [.titled, .closable, .resizable],
                backing: .buffered,
                defer: false
            )
            window.contentViewController = host
            window.makeKeyAndOrderFront(nil)
            try await settle(window: window)

            guard let terminalScrollView = findTerminalTranscriptScrollView(in: host.view) else {
                RuneTestWindow.close(window)
                return XCTFail("Expected terminal transcript scroll view at \(size.width)x\(size.height)")
            }

            let frame = host.view.convert(terminalScrollView.bounds, from: terminalScrollView)
            XCTAssertGreaterThan(frame.width, 240)
            XCTAssertGreaterThan(frame.height, 200)
            XCTAssertLessThanOrEqual(frame.maxX, host.view.bounds.maxX + 1)
            XCTAssertTrue(terminalScrollView.hasHorizontalScroller)

            RuneTestWindow.close(window)
        }
    }

    func testTerminalShellHeaderHandoffDispatchesOnceForTheVisiblePodAtCompactWidth() throws {
        let pod = PodSummary(name: "pod-0", namespace: "default", status: "Running")
        let session = PodTerminalSession(
            id: "shell-a",
            contextName: "demo",
            namespace: pod.namespace,
            podName: pod.name,
            shell: "sh",
            transcript: "[rune] connected\n",
            status: .connected
        )
        var openedPodIDs: [String] = []
        let panel = TerminalShellPanelView(
            session: session,
            sessions: [session],
            activeSessionID: session.id,
            transcripts: TerminalTranscripts(sessions: [session]),
            isComposingNewSession: false,
            selectedPod: pod,
            availablePods: [pod],
            canApplyMutations: true,
            viewport: TerminalWorkspaceViewport(),
            transcriptHeight: { _ in 220 },
            selectedShellPodID: .constant(pod.id),
            terminalInput: .constant(""),
            onStartSession: { _, _ in },
            onReconnectSession: { _, _, _ in },
            onSend: {},
            onSendControlSequence: { _ in },
            onResizeSession: { _, _, _ in },
            onDisconnect: {},
            onSelectSession: { _ in },
            onCloseSession: { _ in },
            onComposeNewSession: {},
            onClearTranscript: {},
            onSaveActiveTranscript: {},
            onSaveAllTranscripts: {},
            onSaveActiveTranscriptToExportFolder: {},
            onSaveActiveTranscriptAndOpen: {},
            onSaveAllTranscriptsToExportFolder: {},
            onSaveAllTranscriptsAndOpen: {},
            isFavoritePod: { _ in false },
            onToggleFavoritePod: { _ in },
            onOpenSelectedPodLogs: { openedPodIDs.append($0.id) }
        )
        let host = NSHostingView(rootView: panel.frame(width: 420))
        host.layoutSubtreeIfNeeded()

        panel.openSelectedPodLogs()

        XCTAssertEqual(openedPodIDs, [pod.id])
        XCTAssertLessThanOrEqual(host.fittingSize.width, 420.5)
        if let artifactDirectory = ProcessInfo.processInfo.environment["RUNE_UI_TEST_ARTIFACT_DIR"] {
            host.frame = NSRect(origin: .zero, size: host.fittingSize)
            host.layoutSubtreeIfNeeded()
            let bitmap = try XCTUnwrap(host.bitmapImageRepForCachingDisplay(in: host.bounds))
            host.cacheDisplay(in: host.bounds, to: bitmap)
            let png = try XCTUnwrap(bitmap.representation(using: .png, properties: [:]))
            let directory = URL(fileURLWithPath: artifactDirectory, isDirectory: true)
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            try png.write(to: directory.appendingPathComponent("terminal-shell-header.png"))
        }
    }

    func testTerminalPodHandoffsStayInExistingHeadersAndDoNotCoupleSelectionsAutomatically() throws {
        let workspaceSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)
        let rootSource = try RuneRootViewSource.text()
        let logsSource = try String(contentsOfFile: resourceLogsInspectorViewPath, encoding: .utf8)

        XCTAssertEqual(shellSource.components(separatedBy: "terminal-shell-open-pod-logs").count - 1, 1)
        XCTAssertEqual(rootSource.components(separatedBy: "terminal-logs-use-pod-in-shell").count - 1, 1)
        XCTAssertTrue(shellSource.contains("private var header: some View"))
        XCTAssertTrue(shellSource.contains("openSelectedPodLogs()"))
        // The logs hand-off is the first item of the shell's one overflow menu.
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalShowPodInLogs, [\"pod\": selectedPod.name]))"))
        // The hand-off is an item in the log viewer's More menu.
        XCTAssertTrue(rootSource.contains("title: appString(.terminalUseInPodShell)"))
        XCTAssertTrue(rootSource.contains(".environment(\\.runeLogExtraActions, ["))
        XCTAssertTrue(workspaceSource.contains("onOpenSelectedPodLogs: onOpenSelectedPodLogs"))
        XCTAssertTrue(rootSource.contains("onOpenSelectedPodLogs: openTerminalLogs"))
        XCTAssertTrue(rootSource.contains("terminalLogTabState.activateOrRetarget(for: pod)"))
        XCTAssertTrue(rootSource.contains("viewModel.isDetailPaneVisible = true"))
        XCTAssertTrue(rootSource.contains("TerminalShellPodSelectionPolicy.preferredSessionIDForHandoff("))
        XCTAssertFalse(logsSource.contains("terminal-logs-use-pod-in-shell"))
    }

    func testTerminalPromptInputTextStaysVisibleInDarkTerminalChrome() async throws {
        let pod = PodSummary(name: "pod-0", namespace: "default", status: "Running")
        let session = PodTerminalSession(
            id: "shell-a",
            contextName: "demo",
            namespace: "default",
            podName: pod.name,
            shell: "sh",
            transcript: "[rune] connected\n",
            status: .connected
        )
        var terminalInput = ""
        let host = NSHostingController(
            rootView: TerminalShellPanelView(
                session: session,
                sessions: [session],
                activeSessionID: session.id,
                transcripts: TerminalTranscripts(sessions: [session]),
                isComposingNewSession: false,
                selectedPod: pod,
                availablePods: [pod],
                canApplyMutations: true,
                viewport: TerminalWorkspaceViewport(),
                transcriptHeight: { _ in 260 },
                selectedShellPodID: .constant(pod.id),
                terminalInput: Binding(
                    get: { terminalInput },
                    set: { terminalInput = $0 }
                ),
                onStartSession: { _, _ in },
                onReconnectSession: { _, _, _ in },
                onSend: {},
                onSendControlSequence: { _ in },
                onResizeSession: { _, _, _ in },
                onDisconnect: {},
                onSelectSession: { _ in },
                onCloseSession: { _ in },
                onComposeNewSession: {},
                onClearTranscript: {},
                onSaveActiveTranscript: {},
                onSaveAllTranscripts: {},
                onSaveActiveTranscriptToExportFolder: {},
                onSaveActiveTranscriptAndOpen: {},
                onSaveAllTranscriptsToExportFolder: {},
                onSaveAllTranscriptsAndOpen: {},
                isFavoritePod: { _ in false },
                onToggleFavoritePod: { _ in }
            )
            .frame(width: 720, height: 420)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 720, height: 420),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.appearance = NSAppearance(named: .darkAqua)
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        try await settle(window: window)
        defer { RuneTestWindow.close(window) }

        guard let promptTextView = allTextViews(in: host.view).first(where: \.isEditable) else {
            XCTFail("Expected editable terminal prompt text view.")
            return
        }

        promptTextView.window?.makeFirstResponder(promptTextView)
        promptTextView.insertText("kubectl get pods", replacementRange: promptTextView.selectedRange())
        try await settle(window: window)

        XCTAssertEqual(terminalInput, "kubectl get pods")
        XCTAssertEqual(promptTextView.string, "kubectl get pods")
        XCTAssertGreaterThan(promptTextView.bounds.width, 200)

        guard let layoutManager = promptTextView.layoutManager,
              let textContainer = promptTextView.textContainer else {
            XCTFail("Expected terminal prompt text view to have a layout manager and text container.")
            return
        }
        layoutManager.ensureLayout(for: textContainer)
        let glyphRange = layoutManager.glyphRange(for: textContainer)
        let glyphRect = layoutManager
            .boundingRect(forGlyphRange: glyphRange, in: textContainer)
            .offsetBy(dx: promptTextView.textContainerOrigin.x, dy: promptTextView.textContainerOrigin.y)

        XCTAssertGreaterThan(glyphRange.length, 0)
        XCTAssertGreaterThan(glyphRect.width, 40)
        XCTAssertTrue(
            promptTextView.bounds.insetBy(dx: -1, dy: -1).intersects(glyphRect),
            "Expected typed terminal prompt glyphs to be inside the prompt bounds. bounds=\(promptTextView.bounds) glyph=\(glyphRect)"
        )
    }

    func testTerminalPromptHandlesRealAppKitKeyEventsForSendAndControlSequences() async throws {
        let pod = PodSummary(name: "pod-0", namespace: "default", status: "Running")
        let session = PodTerminalSession(
            id: "shell-a",
            contextName: "demo",
            namespace: "default",
            podName: pod.name,
            shell: "sh",
            transcript: "[rune] connected\n",
            status: .connected
        )
        var terminalInput = ""
        var sendCount = 0
        var controlSequences: [String] = []
        let host = NSHostingController(
            rootView: TerminalShellPanelView(
                session: session,
                sessions: [session],
                activeSessionID: session.id,
                transcripts: TerminalTranscripts(sessions: [session]),
                isComposingNewSession: false,
                selectedPod: pod,
                availablePods: [pod],
                canApplyMutations: true,
                viewport: TerminalWorkspaceViewport(),
                transcriptHeight: { _ in 260 },
                selectedShellPodID: .constant(pod.id),
                terminalInput: Binding(
                    get: { terminalInput },
                    set: { terminalInput = $0 }
                ),
                onStartSession: { _, _ in },
                onReconnectSession: { _, _, _ in },
                onSend: { sendCount += 1 },
                onSendControlSequence: { controlSequences.append($0) },
                onResizeSession: { _, _, _ in },
                onDisconnect: {},
                onSelectSession: { _ in },
                onCloseSession: { _ in },
                onComposeNewSession: {},
                onClearTranscript: {},
                onSaveActiveTranscript: {},
                onSaveAllTranscripts: {},
                onSaveActiveTranscriptToExportFolder: {},
                onSaveActiveTranscriptAndOpen: {},
                onSaveAllTranscriptsToExportFolder: {},
                onSaveAllTranscriptsAndOpen: {},
                isFavoritePod: { _ in false },
                onToggleFavoritePod: { _ in }
            )
            .frame(width: 720, height: 420)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 720, height: 420),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        try await settle(window: window)
        defer { RuneTestWindow.close(window) }

        guard let promptTextView = allTextViews(in: host.view).first(where: \.isEditable) else {
            XCTFail("Expected editable terminal prompt text view.")
            return
        }

        promptTextView.window?.makeFirstResponder(promptTextView)
        promptTextView.insertText("kubectl get pods", replacementRange: promptTextView.selectedRange())
        try await settle(window: window)

        promptTextView.keyDown(with: keyDownEvent(
            window: window,
            characters: "\r",
            charactersIgnoringModifiers: "\r",
            keyCode: 36
        ))
        promptTextView.insertText("running command", replacementRange: promptTextView.selectedRange())
        try await settle(window: window)
        promptTextView.keyDown(with: keyDownEvent(
            window: window,
            modifierFlags: .control,
            characters: "\u{3}",
            charactersIgnoringModifiers: "c",
            keyCode: 8
        ))

        XCTAssertEqual(sendCount, 1)
        XCTAssertEqual(controlSequences, ["\u{3}"])
        XCTAssertEqual(terminalInput, "")
        XCTAssertEqual(promptTextView.string, "")
    }

    func testTerminalTranscriptForwardsInteractiveKeysToRunningTUI() async throws {
        let pod = PodSummary(name: "pod-0", namespace: "default", status: "Running")
        let session = PodTerminalSession(
            id: "shell-a",
            contextName: "demo",
            namespace: "default",
            podName: pod.name,
            shell: "sh",
            transcript: "interactive screen",
            status: .connected
        )
        var sequences: [String] = []
        let host = NSHostingController(
            rootView: TerminalShellPanelView(
                session: session,
                sessions: [session],
                activeSessionID: session.id,
                transcripts: TerminalTranscripts(sessions: [session]),
                isComposingNewSession: false,
                selectedPod: pod,
                availablePods: [pod],
                canApplyMutations: true,
                viewport: TerminalWorkspaceViewport(),
                transcriptHeight: { _ in 260 },
                selectedShellPodID: .constant(pod.id),
                terminalInput: .constant(""),
                onStartSession: { _, _ in },
                onReconnectSession: { _, _, _ in },
                onSend: {},
                onSendControlSequence: { sequences.append($0) },
                onResizeSession: { _, _, _ in },
                onDisconnect: {},
                onSelectSession: { _ in },
                onCloseSession: { _ in },
                onComposeNewSession: {},
                onClearTranscript: {},
                onSaveActiveTranscript: {},
                onSaveAllTranscripts: {},
                onSaveActiveTranscriptToExportFolder: {},
                onSaveActiveTranscriptAndOpen: {},
                onSaveAllTranscriptsToExportFolder: {},
                onSaveAllTranscriptsAndOpen: {},
                isFavoritePod: { _ in false },
                onToggleFavoritePod: { _ in }
            )
            .frame(width: 720, height: 420)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 720, height: 420),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        try await settle(window: window)
        defer { RuneTestWindow.close(window) }

        guard let transcript = allTextViews(in: host.view).first(where: { !$0.isEditable && $0.isSelectable }) else {
            XCTFail("Expected interactive terminal transcript text view.")
            return
        }
        transcript.window?.makeFirstResponder(transcript)
        transcript.keyDown(with: keyDownEvent(
            window: window,
            characters: "",
            charactersIgnoringModifiers: "",
            keyCode: 126
        ))
        transcript.keyDown(with: keyDownEvent(
            window: window,
            characters: "x",
            charactersIgnoringModifiers: "x",
            keyCode: 7
        ))
        transcript.keyDown(with: keyDownEvent(
            window: window,
            modifierFlags: .control,
            characters: "\u{3}",
            charactersIgnoringModifiers: "c",
            keyCode: 8
        ))

        XCTAssertEqual(sequences, ["\u{001B}[A", "x", "\u{3}"])
    }

    func testTerminalWorkspaceComposesIndependentPanelsInStableOrder() throws {
        let workspaceSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)
        let portForwardSource = try String(contentsOfFile: terminalPortForwardPanelViewPath, encoding: .utf8)
        let tabBarSource = try String(contentsOfFile: terminalSessionTabBarPath, encoding: .utf8)
        let tabStripSource = try String(contentsOfFile: terminalTabStripPath, encoding: .utf8)
        let sessionControlSource = try String(contentsOfFile: terminalSessionControlRowPath, encoding: .utf8)
        let transcriptSource = try String(contentsOfFile: terminalTranscriptSurfacePath, encoding: .utf8)

        XCTAssertTrue(workspaceSource.contains("TerminalPortForwardPanelView("))
        XCTAssertTrue(workspaceSource.contains("TerminalShellPanelView("))
        XCTAssertLessThan(
            workspaceSource.range(of: "TerminalPortForwardPanelView(")!.lowerBound,
            workspaceSource.range(of: "TerminalShellPanelView(")!.lowerBound,
            "Port-forward must stay above the shell panel in the Terminal workspace."
        )
        XCTAssertTrue(workspaceSource.contains("private func terminalHeight"))
        XCTAssertTrue(shellSource.contains("TerminalSessionTabBar("))
        XCTAssertTrue(shellSource.contains("TerminalTranscriptSurface("))
        XCTAssertTrue(transcriptSource.contains("struct TerminalTranscriptSearchBar"))
        XCTAssertTrue(transcriptSource.contains("RuneFindBarChrome(language.text(.terminalFindControls))"))
        XCTAssertTrue(transcriptSource.contains("RuneIconButton(language.text(.findCloseFind), systemImage: \"xmark\", action: onClose)"))
        XCTAssertTrue(portForwardSource.contains("@Binding var isExpanded"))
        XCTAssertTrue(portForwardSource.contains("compactStatus"))
        XCTAssertTrue(portForwardSource.contains("expandedControls"))
        XCTAssertTrue(rootViewSource.contains("enum TerminalInspectorTab"))
        XCTAssertTrue(rootViewSource.contains("case commands"))
        XCTAssertTrue(rootViewSource.contains("case logs"))
        XCTAssertTrue(rootViewSource.contains("case yaml"))
        XCTAssertTrue(rootViewSource.contains("selection: $terminalInspectorTab"))
        XCTAssertTrue(rootViewSource.contains("PodLogsInspectorPane("))
        XCTAssertTrue(rootViewSource.contains("TerminalLogTabBar("))
        XCTAssertTrue(rootViewSource.contains("@State var terminalLogTabState = TerminalPodLogTabState()"))
        XCTAssertTrue(rootViewSource.contains("manifestInspectorPane(activeTab: .yaml)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.focusTerminalPodInspector"))
        XCTAssertTrue(tabBarSource.contains("TerminalTabStrip("))
        XCTAssertTrue(tabBarSource.contains("addAccessibilityLabel: language.text(.terminalNewShell)"))
        XCTAssertTrue(tabStripSource.contains("ScrollView(.horizontal"))
        XCTAssertTrue(sessionControlSource.contains("struct TerminalSessionControlRow"))
        XCTAssertTrue(transcriptSource.contains("struct TerminalTranscriptSurface"))
    }

    func testTerminalInspectorDefaultsToLogsBeforeCommandsForCommandNine() async throws {
        XCTAssertEqual(TerminalInspectorTab.defaultTab, .logs)
        XCTAssertEqual(TerminalInspectorTab.allCases, [.logs, .commands, .yaml])
        XCTAssertEqual(RuneSection.terminal.commandShortcut, "9")

        let rootViewSource = try RuneRootViewSource.text()
        XCTAssertTrue(
            rootViewSource.contains(
                "@State var terminalInspectorTab: TerminalInspectorTab = .defaultTab"
            )
        )

        let settings = UserDefaults.standard
        let keys = [
            RuneSettingsKeys.persistTerminalWorkspaceState,
            RuneSettingsKeys.interfaceLanguage,
            RuneSettingsKeys.layoutDetailPaneVisible
        ]
        var previousValues: [String: Any] = [:]
        for key in keys {
            previousValues[key] = settings.object(forKey: key)
        }
        settings.set(false, forKey: RuneSettingsKeys.persistTerminalWorkspaceState)
        settings.set("en", forKey: RuneSettingsKeys.interfaceLanguage)
        settings.set(true, forKey: RuneSettingsKeys.layoutDetailPaneVisible)
        defer {
            for key in keys {
                if let previousValue = previousValues[key] {
                    settings.set(previousValue, forKey: key)
                } else {
                    settings.removeObject(forKey: key)
                }
            }
        }

        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        viewModel.loadDemoCluster()
        viewModel.setSection(.overview)

        let host = NSHostingController(
            rootView: RuneRootView(
                viewModel: viewModel,
                onLayoutSnapshotChange: nil,
                debugDisableBootstrap: true
            )
            .frame(width: 1_280, height: 800)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1_280, height: 800),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        defer {
            window.contentViewController = nil
            RuneTestWindow.close(window)
        }

        try await settle(window: window)
        viewModel.setSection(.terminal)
        try await settle(window: window)

        XCTAssertEqual(TerminalInspectorTab.allCases.map(\.title), ["Logs", "Commands", "YAML"])
        XCTAssertEqual(TerminalInspectorTab.defaultTab, .logs)
        let terminalSource = try RuneRootViewSource.text()
        XCTAssertTrue(terminalSource.contains("RuneTabBar(\"\", selection: $terminalInspectorTab, tabs: TerminalInspectorTab.allCases)"))
        XCTAssertEqual(state.selectedSection, .terminal)
    }

    func testTerminalShellAndLogTabBarsShareNativeChrome() throws {
        let shellTabSource = try String(contentsOfFile: terminalSessionTabBarPath, encoding: .utf8)
        let logTabSource = try String(contentsOfFile: terminalLogTabBarPath, encoding: .utf8)
        let sharedSource = try String(contentsOfFile: terminalTabStripPath, encoding: .utf8)

        for source in [shellTabSource, logTabSource] {
            XCTAssertTrue(source.contains("TerminalTabStrip("))
            XCTAssertTrue(source.contains(".terminalTabChrome(isActive:"))
            XCTAssertFalse(source.contains("RuneSurfaceBackground(kind: .editor)"))
            XCTAssertFalse(source.contains("private func tabBackground"))
            XCTAssertFalse(source.contains("private func tabBorder"))
        }
        // Both strips share the document-tab chrome: the selected tab merges
        // into its surface; close and favourite show on hover.
        // Native tabs: square, borderless, the selected one in the surface fill.
        XCTAssertFalse(sharedSource.contains("RuneOpenBottomTabOutline("))
        XCTAssertTrue(sharedSource.contains("struct TerminalTabDivider: View"))
        XCTAssertTrue(sharedSource.contains("struct TerminalTabHoverReveal: ViewModifier"))
        XCTAssertTrue(shellTabSource.contains(".terminalTabRevealOnHover()"))
        XCTAssertTrue(logTabSource.contains(".terminalTabRevealOnHover()"))
    }

    func testTerminalTranscriptShowsPersistentTrimmedScrollbackIndicator() throws {
        let source = try String(contentsOfFile: terminalTranscriptSurfacePath, encoding: .utf8)

        XCTAssertTrue(TerminalTranscriptSurface.hasTrimmedScrollback(
            TerminalScrollbackRetention.truncationMarker + "\nrecent output"
        ))
        XCTAssertFalse(TerminalTranscriptSurface.hasTrimmedScrollback("recent output"))
        XCTAssertTrue(source.contains("RuneBadge(language.text(.terminalScrollbackTrimmed), systemImage: \"scissors\", tone: .warning)"))
        XCTAssertTrue(source.contains(".help(language.text(.terminalScrollbackTrimmedHelp))"))
        XCTAssertTrue(source.contains("Self.hasTrimmedScrollback(text)"))
    }

    func testTerminalLogsPanelIsExplicitlyPodScoped() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let terminalLogsBlock = try functionBlock(
            named: "var terminalPodLogsDetails: some View",
            endingBefore: "var terminalPodYAMLDetails",
            in: rootViewSource
        )

        XCTAssertFalse(terminalLogsBlock.contains("Label(\"Pod logs: \\(pod.namespace)/\\(pod.name)\", systemImage: \"shippingbox\")"))
        XCTAssertFalse(terminalLogsBlock.contains("Terminal logs are scoped to the selected pod, not the deployment."))
        XCTAssertTrue(terminalLogsBlock.contains("PodLogsInspectorPane("))
        XCTAssertTrue(terminalLogsBlock.contains("TerminalLogTabBar("))
        XCTAssertTrue(terminalLogsBlock.contains("activeTabID: terminalLogTabState.activeTabID"))
        XCTAssertTrue(terminalLogsBlock.contains("let podOptions = terminalLogPodOptions()"))
        XCTAssertTrue(terminalLogsBlock.contains("podOptions: podOptions"))
        XCTAssertTrue(terminalLogsBlock.contains("selectedPodID: terminalLogPodSelectionBinding(currentPod: pod, podOptions: podOptions)"))
        XCTAssertTrue(terminalLogsBlock.contains("isFavoritePod: isFavoritePod"))
        XCTAssertTrue(terminalLogsBlock.contains("onToggleFavoritePod: toggleFavoritePod"))
        XCTAssertTrue(terminalLogsBlock.contains("presentationStyle: .terminalCompact"))
        XCTAssertTrue(terminalLogsBlock.contains("showsContainerPicker: false"))
        XCTAssertTrue(terminalLogsBlock.contains("onReload: { reloadActiveTerminalLogPod() }"))
        XCTAssertFalse(terminalLogsBlock.contains("UnifiedResourceLogsInspectorPane"))

        XCTAssertTrue(rootViewSource.contains("func terminalLogPodOptions() -> [PodSummary]"))
        XCTAssertFalse(rootViewSource.contains(".filter { $0.namespace == namespace }"))
        // The view model keeps the options (all namespaces, ordered by
        // namespace and name); TerminalPodLookupTests covers the order.
        XCTAssertTrue(rootViewSource.contains("viewModel.terminalLogPodOptions"))
        XCTAssertTrue(rootViewSource.contains("var terminalInitialLogPod: PodSummary?"))
        XCTAssertTrue(rootViewSource.contains("terminalLogTabState.activePod(in: viewModel.state.pods, fallback: terminalInitialLogPod)"))
        XCTAssertTrue(rootViewSource.contains("terminalLogTabState.reconcile(availablePods: viewModel.state.pods, fallbackPod: terminalInitialLogPod)"))
        XCTAssertTrue(rootViewSource.contains("terminalLogTabState.close(id: id, availablePods: viewModel.state.pods, fallbackPod: terminalInitialLogPod)"))
        XCTAssertTrue(rootViewSource.contains("fallbackPod: terminalInitialLogPod"))
        XCTAssertFalse(rootViewSource.contains("fallbackPod: terminalInspectorPod"))
        XCTAssertTrue(rootViewSource.contains("func terminalLogPodSelectionBinding(currentPod: PodSummary, podOptions: [PodSummary]) -> Binding<String>"))
        XCTAssertTrue(rootViewSource.contains("if podOptions.contains(where: { $0.hasID(selectedID) })"))
        XCTAssertTrue(rootViewSource.contains("terminalLogTabState.selectedPodID = pod.id"))
        XCTAssertTrue(rootViewSource.contains(".onChange(of: terminalShellPodID) { _, _ in\n            refreshTerminalInspectorForShellPodChangeIfNeeded()"))
        XCTAssertTrue(rootViewSource.contains("func refreshTerminalInspectorForShellPodChangeIfNeeded()"))
        XCTAssertTrue(rootViewSource.contains("guard terminalInspectorTab == .yaml else { return }"))
        XCTAssertTrue(rootViewSource.contains("func reloadActiveTerminalLogPod()"))
        XCTAssertTrue(rootViewSource.contains("func addTerminalLogTab()"))
        XCTAssertTrue(rootViewSource.contains("func selectTerminalLogTab(_ id: String)"))
        XCTAssertTrue(rootViewSource.contains("func closeTerminalLogTab(_ id: String)"))
        XCTAssertTrue(rootViewSource.contains("func isFavoritePod(_ pod: PodSummary) -> Bool"))
        XCTAssertTrue(rootViewSource.contains("viewModel.toggleFavoriteResource(kind: .pod"))
        XCTAssertTrue(rootViewSource.contains("viewModel.focusTerminalPodInspector(pod, reloadLogs: true)"))

        let viewModelSource = try RuneAppViewModelSource.text()
        let terminalFocusBlock = try functionBlock(
            named: "public func focusTerminalPodInspector",
            endingBefore: "func selectPod",
            in: viewModelSource
        )
        XCTAssertTrue(terminalFocusBlock.contains("selectedLogContainer = reloadLogs ? defaultLogContainerName(for: pod) : \"\""))
        XCTAssertTrue(viewModelSource.contains("private func defaultLogContainerName(for pod: PodSummary) -> String"))
        XCTAssertTrue(viewModelSource.contains("pod.defaultLogContainerName ?? \"\""), "the pod's default container, else its first")
    }

    func testPodLogsInspectorPodPickerShowsAllNamespacePods() async throws {
        let pods = [
            PodSummary(name: "api-0", namespace: "default", status: "Running", containerNamesLine: "app"),
            PodSummary(name: "worker-0", namespace: "default", status: "Running", containerNamesLine: "worker"),
            PodSummary(name: "job-0", namespace: "default", status: "Succeeded", containerNamesLine: "job")
        ]
        var selectedPodID = pods[0].id
        let host = NSHostingController(
            rootView: PodLogsInspectorPane(
                selectedLogPreset: .constant(.recentLines),
                includePreviousLogs: .constant(false),
                selectedContainer: .constant(""),
                isTailModeEnabled: .constant(false),
                isStreamPaused: .constant(false),
                isLoadingLogs: false,
                isLoadingResources: false,
                errorMessage: nil,
                statusText: "Tail off - last updated 12:00:00",
                podOptions: pods,
                selectedPodID: Binding(
                    get: { selectedPodID },
                    set: { selectedPodID = $0 }
                ),
                showsContainerPicker: false,
                containerOptions: ["app"],
                logText: "line one\nline two",
                readOnlyResetID: "test:podlogs",
                onReload: {},
                onSave: {},
                onSaveVisibleZip: { _ in },
                onSaveFullZip: {},
                onSaveAllPodsZip: {},
                onCopySelection: {},
                onCopyAll: {},
                onToggleStreamPause: {}
            )
            .frame(width: 760, height: 420)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 760, height: 420),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        try await settle(window: window)
        defer { RuneTestWindow.close(window) }

        XCTAssertFalse(
            allPopUpButtons(in: host.view).contains { popup in
                let titles = Set(popup.itemArray.map(\.title))
                return titles.contains("All containers") || titles.contains("app")
            },
            "Terminal logs should show pod selection only, not a second container dropdown."
        )

        let logsInspectorSource = try String(contentsOfFile: resourceLogsInspectorViewPath, encoding: .utf8)
        let favoritePodPickerSource = try String(contentsOfFile: favoritePodPickerPath, encoding: .utf8)
        XCTAssertTrue(logsInspectorSource.contains("LogToolbarPickerField(title: t(.pod), role: .pod)"))
        XCTAssertTrue(logsInspectorSource.contains("FavoritePodPicker("))
        XCTAssertTrue(favoritePodPickerSource.contains("ForEach(sortedPods) { pod in"))
        XCTAssertTrue(favoritePodPickerSource.contains("podRow(pod)"))
        XCTAssertTrue(favoritePodPickerSource.contains("selection = pod.id"))
        XCTAssertTrue(favoritePodPickerSource.contains("onToggleFavoritePod(pod)"))
    }

    func testTerminalTabsUseFullTabHitAreaForSelection() throws {
        let tabBarSource = try String(contentsOfFile: terminalSessionTabBarPath, encoding: .utf8)

        // The whole tab is the hit area: the title view fills the tab
        // (full width, full height, rectangular content shape).
        let stripSource = try String(contentsOfFile: terminalTabStripPath, encoding: .utf8)
        let title = try XCTUnwrap(stripSource.components(separatedBy: "struct TerminalTabTitle: View").last)
        XCTAssertTrue(title.contains(".frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .center)"))
        XCTAssertTrue(title.contains(".contentShape(Rectangle())"))
        XCTAssertTrue(tabBarSource.contains("return Button {\n            activateSession(session)"))
        XCTAssertTrue(tabBarSource.contains("onSelectSession(session.id)"))
        XCTAssertFalse(tabBarSource.contains(".onTapGesture"))
        XCTAssertTrue(tabBarSource.contains("TerminalTabAccessoryButton(accessibilityLabel: language.text(.terminalCloseTerminalTab)"))
    }

    func testStartupUsesStableLaunchExperienceOverHydratingRootView() throws {
        let rootSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(rootSource.contains("var shouldShowLaunchExperience"))
        XCTAssertTrue(rootSource.contains("viewModel.isLaunchExperienceVisible"))
        XCTAssertTrue(rootSource.contains("var launchExperienceOverlay"))
        XCTAssertTrue(rootSource.contains("var launchLogo: some View"))
        XCTAssertFalse(rootSource.contains("Bundle.module"))
        XCTAssertTrue(rootSource.contains("var launchLogoCandidateBundles: [Bundle]"))
        XCTAssertTrue(rootSource.contains("\"Rune_RuneUI.bundle\""))
        XCTAssertTrue(rootSource.contains("bundle.url(forResource: \"rune_logo_main\", withExtension: \"png\")"))
        XCTAssertTrue(rootSource.contains("NSApp.applicationIconImage"))
        XCTAssertTrue(rootSource.contains("Image(nsImage: image)"))
        XCTAssertTrue(rootSource.contains(".frame(width: 112, height: 112)"))
        XCTAssertTrue(rootSource.contains("workspaceChromeMountDelayNanoseconds: UInt64 = 80_000_000"))
        XCTAssertTrue(rootSource.contains(".allowsHitTesting(false)"))
        XCTAssertTrue(rootSource.contains("viewModel.bootstrapIfNeeded()"))
        let launchBlock = try functionBlock(
            named: "var launchExperienceOverlay",
            endingBefore: "var configuredMainSplitContainer",
            in: rootSource
        )
        XCTAssertFalse(launchBlock.contains("Text(\"Rune\")"))

        XCTAssertTrue(viewModelSource.contains("@Published public internal(set) var isLaunchExperienceVisible = true"))
        XCTAssertTrue(viewModelSource.contains("launchExperienceMinimumNanoseconds: UInt64 = 240_000_000"))
        XCTAssertTrue(viewModelSource.contains("finishLaunchExperience()"))
        XCTAssertLessThan(
            viewModelSource.range(of: "await Task.yield()")!.lowerBound,
            viewModelSource.range(of: "discoverCandidateFiles()")!.lowerBound
        )
        XCTAssertFalse(viewModelSource.contains("isInitialBootstrapRunning"))
    }

    func testAppMenuExposesExplicitDemoResetAction() throws {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let appPath = repoRoot.appendingPathComponent("Sources/RuneApp/RuneApp.swift").path
        let appSource = try String(contentsOfFile: appPath, encoding: .utf8)
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(appSource.contains("Button(language.text(.menuResetDemoCluster))"))
        XCTAssertTrue(appSource.contains("viewModel.resetDemoCluster()"))
        XCTAssertTrue(viewModelSource.contains("public func resetDemoCluster()"))
    }

    func testTerminalControlsAreScopedToActiveTabAndReserveStableSpace() throws {
        let workspaceSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)
        let tabBarSource = try String(contentsOfFile: terminalSessionTabBarPath, encoding: .utf8)
        let tabStripSource = try String(contentsOfFile: terminalTabStripPath, encoding: .utf8)
        let portForwardSource = try String(contentsOfFile: terminalPortForwardPanelViewPath, encoding: .utf8)
        let portForwardControlsSource = try String(
            contentsOf: URL(fileURLWithPath: terminalPortForwardPanelViewPath)
                .deletingLastPathComponent()
                .appendingPathComponent("PortForwardControlComponents.swift"),
            encoding: .utf8
        )
        let sessionControlSource = try String(contentsOfFile: terminalSessionControlRowPath, encoding: .utf8)
        let podSelectorSource = try String(contentsOfFile: terminalPodSelectorRowPath, encoding: .utf8)
        let favoritePodPickerSource = try String(contentsOfFile: favoritePodPickerPath, encoding: .utf8)
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(shellSource.contains("private var primaryActionTitle"))
        XCTAssertTrue(shellSource.contains("return language.text(.terminalDisconnect)"))
        XCTAssertTrue(shellSource.contains("return language.text(.terminalReconnect)"))
        XCTAssertTrue(shellSource.contains("private var primaryActionDisabled"))
        XCTAssertTrue(shellSource.contains("private var primaryActionSystemImage"))
        XCTAssertTrue(shellSource.contains("onReconnectSession(session, selectedPod, containerName)"))
        XCTAssertTrue(shellSource.contains("private var selectedTerminalContainerName"))
        XCTAssertTrue(shellSource.contains("private var containerOptions"))
        XCTAssertTrue(shellSource.contains("containerPicker"))
        XCTAssertTrue(shellSource.contains("let containerName = selectedTerminalContainerName.isEmpty ? nil : selectedTerminalContainerName"))
        XCTAssertTrue(shellSource.contains("onStartSession(selectedPod, containerName)"))
        XCTAssertTrue(shellSource.contains("session.containerName"))
        XCTAssertTrue(viewModelSource.contains("PodTerminalSessionDiagnostic.classify"))
        XCTAssertTrue(viewModelSource.contains("diagnostic.transcriptMessage"))
        XCTAssertTrue(shellSource.contains("let isComposingNewSession: Bool"))
        XCTAssertTrue(shellSource.contains("onComposeNewSession()"))
        XCTAssertTrue(shellSource.contains("handleShellPodSelectionChange"))
        XCTAssertTrue(shellSource.contains("TerminalSessionControlRow("))
        XCTAssertFalse(shellSource.contains("private var actions: some View"))
        // The connect action is on the terminal (the prompt), not a bar button.
        XCTAssertTrue(shellSource.contains("actionTitle: connectPromptActionTitle"))
        XCTAssertTrue(shellSource.contains("showsPrimaryAction: false"))
        XCTAssertTrue(shellSource.contains("if let matchingSession = sessions.first"))

        XCTAssertTrue(tabBarSource.contains("draftTab(number: sessions.count + 1)"))
        XCTAssertTrue(tabBarSource.contains("primaryTitle: language.text(.terminalNewShell)"))
        XCTAssertTrue(tabStripSource.contains("Text(primaryTitle)"))
        XCTAssertTrue(tabBarSource.contains("addAccessibilityLabel: language.text(.terminalNewShell)"))
        XCTAssertTrue(tabBarSource.contains(".terminalTabChrome(isActive: true, emphasis: .draft)"))
        // Native tab bar on the transcript's top edge: one 28 pt row, tabs
        // sharing the width, "+" in its own trailing slot.
        XCTAssertTrue(tabStripSource.contains(".frame(width: TerminalTabLayoutMetrics.addSlotWidth, height: TerminalTabLayoutMetrics.tabHeight)"))
        XCTAssertTrue(tabStripSource.contains(".frame(height: TerminalTabLayoutMetrics.tabHeight)"))
        XCTAssertTrue(tabStripSource.contains("surfaceRole.fill(palette: runeThemePalette, colorScheme: colorScheme)"))

        XCTAssertTrue(sessionControlSource.contains("static let buttonWidth: CGFloat = 112"))
        XCTAssertTrue(sessionControlSource.contains("static let spacing: CGFloat = RuneUILayoutMetrics.inspectorToolbarControlSpacing"))
        XCTAssertTrue(sessionControlSource.contains("HStack(spacing: TerminalActionLayoutMetrics.spacing)"))
        XCTAssertTrue(sessionControlSource.contains("TerminalActionButtonLabel(\n                    primaryActionTitle"))
        XCTAssertTrue(sessionControlSource.contains("TerminalActionButtonLabel(\n                    language.text(.terminalClearOutputShort),\n                    systemImage: \"xmark.circle\""))
        // Pod Shell hides the inline Clear; it is in the overflow menu with ⌘K.
        XCTAssertTrue(shellSource.contains("showsClear: false"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalClearOutput))"))
        XCTAssertEqual(sessionControlSource.components(separatedBy: ".terminalActionControl(.compact)").count - 1, 2)
        XCTAssertFalse(sessionControlSource.contains(".frame(width: 72)"))
        XCTAssertTrue(sessionControlSource.contains("TerminalPodControlLayout("))
        XCTAssertTrue(sessionControlSource.contains("TerminalPodSelectorControl("))
        XCTAssertFalse(sessionControlSource.contains("private var favoriteButton"))
        XCTAssertFalse(sessionControlSource.contains("\"★ \""))
        XCTAssertFalse(sessionControlSource.contains("ScrollView(.horizontal, showsIndicators: false)"))
        XCTAssertTrue(shellSource.contains("onSaveActiveTranscript"))
        XCTAssertTrue(shellSource.contains("onSaveAllTranscripts"))
        XCTAssertTrue(shellSource.contains("Label(language.text(.more), systemImage: \"ellipsis.circle\")"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalSaveActiveTranscript)"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalSaveActiveToExportFolder)"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalSaveActiveAndOpen)"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalSaveAllTranscriptsZip)"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalSaveAllZipToExportFolder)"))
        XCTAssertTrue(shellSource.contains("Button(language.text(.terminalSaveAllZipAndOpen)"))
        XCTAssertTrue(workspaceSource.contains("onSaveActiveTerminalTranscript"))
        XCTAssertTrue(workspaceSource.contains("onSaveAllTerminalTranscripts"))
        XCTAssertTrue(workspaceSource.contains("onSaveActiveTerminalTranscriptToExportFolder"))
        XCTAssertTrue(workspaceSource.contains("onSaveAllTerminalTranscriptsToExportFolder"))
        XCTAssertTrue(podSelectorSource.contains("struct TerminalPodControlLayout"))
        XCTAssertTrue(podSelectorSource.contains("TerminalPodActionRailLayout("))
        XCTAssertTrue(podSelectorSource.contains("static let wideSelectorWidth"))
        XCTAssertTrue(podSelectorSource.contains("bounds.maxX - actionSize.width"))
        XCTAssertTrue(podSelectorSource.contains("ViewThatFits(in: .horizontal)"))
        XCTAssertTrue(podSelectorSource.contains("FavoritePodPicker("))
        XCTAssertTrue(podSelectorSource.contains("static let widePickerWidth: CGFloat = 360"))
        XCTAssertTrue(podSelectorSource.contains("static let compactPickerWidth: CGFloat = 300"))
        XCTAssertTrue(podSelectorSource.contains(".frame(width: 104)"))
        XCTAssertFalse(podSelectorSource.contains("private var favoriteButton"))
        XCTAssertFalse(podSelectorSource.contains("\"★ \""))
        XCTAssertTrue(favoritePodPickerSource.contains("struct FavoritePodPickerPresentation"))
        XCTAssertTrue(favoritePodPickerSource.contains("struct FavoritePodPicker"))
        XCTAssertTrue(favoritePodPickerSource.contains("RuneSurfaceBackground(kind: .listRow(isSelected: false))"))
        XCTAssertTrue(favoritePodPickerSource.contains("@State private var isPopoverPresented = false"))
        XCTAssertTrue(favoritePodPickerSource.contains(".popover(isPresented: $isPopoverPresented, arrowEdge: .bottom)"))
        XCTAssertTrue(favoritePodPickerSource.contains("private func podRow(_ pod: PodSummary) -> some View"))
        XCTAssertTrue(favoritePodPickerSource.contains("selection = pod.id"))
        XCTAssertTrue(favoritePodPickerSource.contains("isPopoverPresented = false"))
        XCTAssertTrue(favoritePodPickerSource.contains("onToggleFavoritePod(pod)"))
        XCTAssertFalse(favoritePodPickerSource.contains("Picker(title, selection: $selection)"))
        XCTAssertTrue(favoritePodPickerSource.contains("FavoritePodPickerPresentation.selectedPod(in: pods, selection: selection)"))
        XCTAssertTrue(favoritePodPickerSource.contains("pods.first { $0.hasID(selection) }"))
        XCTAssertTrue(favoritePodPickerSource.contains("FavoritePodPickerPresentation.selectedFavoriteIcon("))
        XCTAssertTrue(favoritePodPickerSource.contains("static func selectedFavoriteIcon("))
        XCTAssertTrue(favoritePodPickerSource.contains("let lhsFavorite = isFavoritePod(lhs)"))
        XCTAssertTrue(favoritePodPickerSource.contains("return lhsFavorite && !rhsFavorite"))
        XCTAssertTrue(favoritePodPickerSource.contains("localizedCaseInsensitiveCompare(rhs.name)"))

        XCTAssertTrue(workspaceSource.contains("private var isComposingNewShellTab: Bool"))
        XCTAssertTrue(workspaceSource.contains("var composingNewShellTab: Binding<Bool>? = nil"), "the root owns the draft so Cmd-W can close it")
        XCTAssertTrue(workspaceSource.contains("private var isShowingNewShellDraft"))
        XCTAssertTrue(workspaceSource.contains("private func composeNewShellTab()"))

        XCTAssertTrue(workspaceSource.contains("private func terminalHeight(availableHeight: CGFloat, portForwardExpanded: Bool)"))
        XCTAssertFalse(workspaceSource.contains("tabPressure"))
        XCTAssertFalse(workspaceSource.contains("sessionCount"))

        XCTAssertTrue(portForwardSource.contains("compactStatusHeight"))
        XCTAssertTrue(portForwardSource.contains("activeSessionListHeight"))
        XCTAssertTrue(portForwardSource.contains(".frame(minHeight: compactStatusHeight, alignment: .topLeading)"))
        XCTAssertTrue(portForwardSource.contains(".frame(height: activeSessionListHeight)"))
        XCTAssertTrue(portForwardSource.contains("PortForwardEndpointFields("))
        XCTAssertTrue(portForwardSource.contains("PortForwardPrimaryActionButton("))
        XCTAssertTrue(portForwardSource.contains("usesUniformWidth: true"))
        XCTAssertTrue(portForwardSource.contains("HStack(spacing: TerminalActionLayoutMetrics.spacing)"))
        XCTAssertTrue(portForwardSource.contains("VStack(alignment: .leading, spacing: TerminalActionLayoutMetrics.spacing)"))
        // Copy kubectl and Expand are icon buttons with tooltips; Start keeps its label.
        XCTAssertEqual(portForwardSource.components(separatedBy: ".terminalActionControl(.regular)").count - 1, 0)
        XCTAssertTrue(portForwardSource.contains("RuneIconButton(\n            language.text(.portForwardCopyCommand)"))
        XCTAssertFalse(portForwardSource.contains("stopButton(session)"))
        XCTAssertTrue(portForwardSource.contains("isFavoritePod: isFavoritePod"))
        XCTAssertTrue(portForwardSource.contains("onToggleFavoritePod: onToggleFavoritePod"))
        XCTAssertTrue(portForwardControlsSource.contains("ViewThatFits(in: .horizontal)"))
        XCTAssertFalse(portForwardControlsSource.contains("ScrollView(.horizontal"))

        XCTAssertTrue(viewModelSource.contains("replacingSessionID: String? = nil"))
        XCTAssertTrue(viewModelSource.contains("guard session.status == .connected else { return }"))
    }

    func testSidePanelViewsAvoidBreakpointWrappingThatCausesVerticalJumps() throws {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let viewsRoot = repoRoot.appendingPathComponent("Sources/RuneUI/Views")
        let enumerator = FileManager.default.enumerator(
            at: viewsRoot,
            includingPropertiesForKeys: nil
        )

        var offenders: [String] = []
        while let url = enumerator?.nextObject() as? URL {
            guard url.pathExtension == "swift" else { continue }
            // These bounded dialogs and explicitly supported compact forms have
            // focused render tests for their fallback geometry.
            let adaptiveStandaloneViews = [
                "AddClusterProviderCredentialField.swift",
                "DeploymentRolloutHistoryView.swift",
                "KubernetesConnectionOnboardingView.swift",
                "RBACCanISimulatorPanel.swift",
                "ResourceLogsInspectorView.swift",
                "RunePreferencesView.swift",
                "RuneTabBar.swift",
                "TerminalPodSelectorRow.swift",
                "TerminalPortForwardPanelView.swift",
                "PortForwardControlComponents.swift"
            ]
            guard !adaptiveStandaloneViews.contains(url.lastPathComponent) else { continue }
            var source = try String(contentsOf: url, encoding: .utf8)
            if url.lastPathComponent == "RuneRootView+ContentHeader.swift" {
                let allowedAdaptiveBlocks = [
                    try functionBlock(
                        named: "var operatorResourceToolbarActions: some View {",
                        endingBefore: "func operatorResourceFocusMenu(compact: Bool) -> some View {",
                        in: source
                    )
                ]
                XCTAssertTrue(allowedAdaptiveBlocks.allSatisfy {
                    $0.components(separatedBy: "ViewThatFits(in: .horizontal)").count - 1 == 1
                })
                for block in allowedAdaptiveBlocks {
                    source = source.replacingOccurrences(of: block, with: "")
                }
            }
            if source.contains("ViewThatFits(in: .horizontal)") {
                offenders.append(url.lastPathComponent)
            }
        }

        XCTAssertTrue(
            offenders.isEmpty,
            "Horizontal ViewThatFits creates breakpoint-driven row wrapping in side panels. Use stable fixed rows with horizontal scrolling instead. Offenders: \(offenders.joined(separator: ", "))"
        )
    }

    func testInspectorActionRowsAvoidBreakpointWrappingThatCausesVerticalJumps() throws {
        let source = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let actionRow = try functionBlock(
            named: "struct RuneInspectorActionRow<Content: View>: View {",
            endingBefore: "struct RuneAdaptiveFormRow<Content: View>: View {",
            in: source
        )

        XCTAssertTrue(actionRow.contains("ScrollView(.horizontal, showsIndicators: false)"))
        XCTAssertTrue(actionRow.contains("HStack(alignment: .center"))
        XCTAssertFalse(actionRow.contains("ViewThatFits(in: .horizontal)"))
        XCTAssertFalse(actionRow.contains("VStack(alignment: .leading"))
    }

    func testCustomDialogsUseSharedRegularSizedActions() throws {
        let designSource = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let commandPaletteSource = try String(contentsOfFile: commandPaletteViewPath, encoding: .utf8)
        let yamlSource = try String(contentsOfFile: resourceYAMLInspectorViewPath, encoding: .utf8)

        XCTAssertTrue(designSource.contains("struct RuneDialogActionBar<Actions: View>: View"))
        XCTAssertTrue(designSource.contains(".controlSize(.regular)"))
        XCTAssertTrue(designSource.contains("minHeight: RuneUILayoutMetrics.dialogButtonLabelMinHeight"))
        XCTAssertTrue(designSource.contains("width: RuneUILayoutMetrics.iconButtonSize"))
        XCTAssertTrue(designSource.contains("height: RuneUILayoutMetrics.iconButtonSize"))
        XCTAssertTrue(designSource.contains(".contentShape(Rectangle())"))
        XCTAssertTrue(designSource.contains(".keyboardShortcut(.cancelAction)"))
        XCTAssertTrue(designSource.contains(".help(helpText)"))
        XCTAssertTrue(designSource.contains(".accessibilityLabel(accessibilityLabel)"))
        XCTAssertTrue(designSource.contains("RuneIconButton(accessibilityLabel, systemImage: \"xmark\", action: action)"))

        XCTAssertTrue(commandPaletteSource.contains("RuneDialogCloseButton(language.text(.paletteClose))"))
        XCTAssertTrue(commandPaletteSource.contains("minWidth: RuneUILayoutMetrics.commandPaletteMinWidth"))
        XCTAssertTrue(commandPaletteSource.contains("idealWidth: RuneUILayoutMetrics.commandPaletteIdealWidth"))
        XCTAssertTrue(commandPaletteSource.contains("maxWidth: RuneUILayoutMetrics.commandPaletteMaxWidth"))
        XCTAssertTrue(commandPaletteSource.contains("minHeight: RuneUILayoutMetrics.commandPaletteMinHeight"))
        XCTAssertTrue(commandPaletteSource.contains("idealHeight: RuneUILayoutMetrics.commandPaletteIdealHeight"))
        XCTAssertTrue(commandPaletteSource.contains("maxHeight: RuneUILayoutMetrics.commandPaletteMaxHeight"))

        XCTAssertTrue(yamlSource.contains("RuneDialogButtonLabel(t(.close))"))
        XCTAssertTrue(yamlSource.contains(".controlSize(.regular)"))
        // The expanded YAML editor starts at the dialog size and resizes freely.
        XCTAssertTrue(yamlSource.contains("minWidth: RuneUILayoutMetrics.wideDialogWidth"))
        XCTAssertTrue(yamlSource.contains("minHeight: RuneUILayoutMetrics.wideDialogHeight"))
        XCTAssertTrue(yamlSource.contains("idealWidth: RuneUILayoutMetrics.yamlEditorIdealWidth"))
    }

    func testBulkSelectionBarKeepsOneStableControlGroup() throws {
        let source = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let selectionBar = try functionBlock(
            named: "struct RuneBulkSelectionBar<Actions: View>: View {",
            endingBefore: "private var selectedCountText",
            in: source
        )
        XCTAssertTrue(selectionBar.contains("RuneToolbarButtonGroup(isSelected: selectedCount > 0)"))
        XCTAssertTrue(selectionBar.contains("RuneStableLabel(selectedCountText, reserving:"))
        XCTAssertTrue(selectionBar.contains("Button(action: onClearSelection)"))
        XCTAssertTrue(selectionBar.contains(".disabled(selectedCount == 0)"))
        XCTAssertFalse(selectionBar.contains("ViewThatFits(in: .horizontal)"))
        XCTAssertFalse(selectionBar.contains("VStack(alignment: .leading"))
    }

    func testDeploymentOverviewKeepsPrimaryActionsInOneStableActionRow() throws {
        let source = try RuneRootViewSource.text()
        let deploymentActions = try functionBlock(
            named: "var deploymentInspectorActions: some View",
            endingBefore: "func isHistoricalDeploymentReplicaSet",
            in: source
        )

        XCTAssertTrue(source.contains("actions: {\n                        deploymentInspectorActions"))
        XCTAssertTrue(deploymentActions.contains("Button(appString(.delete), role: .destructive)"))
        XCTAssertTrue(deploymentActions.contains("Button(appString(.restartRollout))"))
        XCTAssertTrue(deploymentActions.contains("Button(appString(.exportPodYAMLZip))"))
    }

    func testServiceOverviewKeepsPrimaryActionsInOneStableActionRow() throws {
        let source = try RuneRootViewSource.text()
        let serviceActions = try functionBlock(
            named: "var serviceInspectorActions: some View",
            endingBefore: "var eventDetails: some View",
            in: source
        )

        XCTAssertTrue(source.contains("actions: {\n                        serviceInspectorActions"))
        XCTAssertTrue(serviceActions.contains("Button(appString(.delete), role: .destructive)"))
        XCTAssertFalse(serviceActions.contains("Button(appString(.applyYAML))"), "Apply YAML lives in the YAML tab's bar")
        XCTAssertTrue(serviceActions.contains("Button(appString(.exportEllipsis))"))
    }

    func testResourceRelationshipNavigationExposesClickableRows() throws {
        let source = try RuneRootViewSource.text()
        let deploymentOverview = try functionBlock(
            named: "func deploymentOverviewSection",
            endingBefore: "func inspectorEmptyState",
            in: source
        )
        let genericResourceDetails = try functionBlock(
            named: "func genericResourceDetails",
            endingBefore: "var yamlManifestDocumentState",
            in: source
        )
        let podOverview = try functionBlock(
            named: "func podOverviewSection",
            endingBefore: "func podOverviewRow",
            in: source
        )
        let serviceOverview = try functionBlock(
            named: "var serviceDetails: some View {",
            endingBefore: "var eventDetails: some View {",
            in: source
        )
        let replicaSetDetails = try functionBlock(
            named: "var replicaSetDetails: some View {",
            endingBefore: "var cronJobInspectorContent: some View {",
            in: source
        )
        let statefulSetDetails = try functionBlock(
            named: "var statefulSetDetails: some View {",
            endingBefore: "var daemonSetDetails: some View {",
            in: source
        )
        let daemonSetDetails = try functionBlock(
            named: "var daemonSetDetails: some View {",
            endingBefore: "var cronJobInspectorContent: some View {",
            in: source
        )
        let cronJobDetails = try functionBlock(
            named: "var cronJobInspectorContent: some View {",
            endingBefore: "var jobDetails: some View {",
            in: source
        )
        let jobDetails = try functionBlock(
            named: "var jobDetails: some View {",
            endingBefore: "var horizontalPodAutoscalerDetails: some View {",
            in: source
        )
        let horizontalPodAutoscalerDetails = try functionBlock(
            named: "var horizontalPodAutoscalerDetails: some View {",
            endingBefore: "var networkingDetails: some View {",
            in: source
        )
        let ingressDetails = try functionBlock(
            named: "var ingressDetails: some View {",
            endingBefore: "var configDetails: some View {",
            in: source
        )
        let pvcDetails = try functionBlock(
            named: "var persistentVolumeClaimDetails: some View {",
            endingBefore: "var persistentVolumeDetails: some View {",
            in: source
        )
        let pvDetails = try functionBlock(
            named: "var persistentVolumeDetails: some View {",
            endingBefore: "var nodeDetails: some View {",
            in: source
        )
        let nodeDetails = try functionBlock(
            named: "var nodeDetails: some View {",
            endingBefore: "var rbacDetails: some View {",
            in: source
        )
        let viewModelSource = try RuneAppViewModelSource.text()
        let relationshipSource = try String(contentsOfFile: resourceRelationshipViewsPath, encoding: .utf8)
        let rolloutHistorySource = try String(contentsOfFile: deploymentRolloutHistoryViewPath, encoding: .utf8)

        XCTAssertTrue(deploymentOverview.contains("title: appString(.relatedReplicaSets),"))
        XCTAssertTrue(deploymentOverview.contains("rowCount: (shouldOfferReplicaSetHistoryLoad ? 1 : visibleReplicaSets.count)"))
        XCTAssertTrue(deploymentOverview.contains("viewModel.openDeploymentRelatedReplicaSet(replicaSet)"))
        XCTAssertTrue(deploymentOverview.contains("showsHistoricalDeploymentReplicaSets"))
        XCTAssertTrue(deploymentOverview.contains("isHistoricalDeploymentReplicaSet"))
        XCTAssertTrue(deploymentOverview.contains("appString(.showHistory)"))
        XCTAssertTrue(deploymentOverview.contains("appString(.hideHistory)"))
        XCTAssertTrue(deploymentOverview.contains("ResourceRelationshipSection(title: appString(.relatedPods), rowCount: max(relatedPods.count, 1))"))
        XCTAssertTrue(deploymentOverview.contains("ResourceRelationshipEmptyRow("))
        XCTAssertTrue(deploymentOverview.contains("viewModel.openDeploymentRelatedPod(pod)"))
        XCTAssertTrue(deploymentOverview.contains("RelatedEventsRelationshipSection(events: relatedEvents"))
        XCTAssertTrue(genericResourceDetails.contains("RelatedEventsRelationshipSection(events: relatedEvents"))
        // The scheduled node is the Node fact itself, as a link, not a second section.
        XCTAssertTrue(podOverview.contains("RuneFactLink(node.name"))
        XCTAssertTrue(podOverview.contains("viewModel.openPodRelatedNode(node)"))
        XCTAssertTrue(podOverview.contains("RelatedEventsRelationshipSection(events: relatedEvents"))
        XCTAssertTrue(serviceOverview.contains("RelatedPodsRelationshipSection(pods: relatedPods"))
        XCTAssertTrue(serviceOverview.contains("viewModel.openServiceRelatedPod"))
        XCTAssertTrue(serviceOverview.contains("RelatedEventsRelationshipSection(events: relatedEvents"))
        XCTAssertTrue(replicaSetDetails.contains("RelatedPodsRelationshipSection(pods: relatedPods"))
        XCTAssertTrue(replicaSetDetails.contains("viewModel.openReplicaSetRelatedPod"))
        XCTAssertTrue(statefulSetDetails.contains("RelatedPodsRelationshipSection(pods: relatedPods"))
        XCTAssertTrue(statefulSetDetails.contains("viewModel.openStatefulSetRelatedPod"))
        XCTAssertTrue(daemonSetDetails.contains("RelatedPodsRelationshipSection(pods: relatedPods"))
        XCTAssertTrue(daemonSetDetails.contains("viewModel.openDaemonSetRelatedPod"))
        XCTAssertTrue(cronJobDetails.contains("ResourceRelationshipSection(title: appString(.relatedJobs), rowCount: relatedJobs.count)"))
        XCTAssertTrue(cronJobDetails.contains("viewModel.openCronJobRelatedJob(job)"))
        XCTAssertTrue(jobDetails.contains("RelatedPodsRelationshipSection(pods: relatedPods"))
        XCTAssertTrue(jobDetails.contains("viewModel.openJobRelatedPod"))
        XCTAssertTrue(horizontalPodAutoscalerDetails.contains("ResourceRelationshipSection(title: appString(.scaleTarget))"))
        XCTAssertTrue(horizontalPodAutoscalerDetails.contains("viewModel.openHorizontalPodAutoscalerScaleTarget(target)"))
        XCTAssertTrue(ingressDetails.contains("ResourceRelationshipSection(title: appString(.relatedServices), rowCount: relatedServices.count)"))
        XCTAssertTrue(ingressDetails.contains("viewModel.openIngressRelatedService(service)"))
        XCTAssertTrue(serviceOverview.contains("ResourceRelationshipSection(title: appString(.relatedIngresses), rowCount: relatedIngresses.count)"))
        XCTAssertTrue(serviceOverview.contains("viewModel.openServiceRelatedIngress(ingress)"))
        XCTAssertTrue(pvcDetails.contains("ResourceRelationshipSection(title: appString(.relatedPersistentVolume))"))
        XCTAssertTrue(pvcDetails.contains("viewModel.openPersistentVolumeClaimRelatedPersistentVolume(persistentVolume)"))
        XCTAssertTrue(pvDetails.contains("ResourceRelationshipSection(title: appString(.relatedPVCs), rowCount: relatedClaims.count)"))
        XCTAssertTrue(pvDetails.contains("viewModel.openPersistentVolumeRelatedPersistentVolumeClaim(pvc)"))
        XCTAssertTrue(nodeDetails.contains("RelatedPodsRelationshipSection(pods: relatedPods"))
        XCTAssertTrue(nodeDetails.contains("viewModel.openNodeRelatedPod"))
        XCTAssertTrue(relationshipSource.contains("struct ResourceRelationshipSection"))
        XCTAssertTrue(relationshipSource.contains("struct RelatedPodsRelationshipSection"))
        XCTAssertTrue(relationshipSource.contains("struct RelatedEventsRelationshipSection"))
        XCTAssertTrue(relationshipSource.contains("private func subtitle(for event: EventSummary) -> String"))
        XCTAssertTrue(relationshipSource.contains("struct ResourceRelationshipLinkButton"))
        XCTAssertTrue(relationshipSource.contains("struct ResourceRelationshipEmptyRow"))
        XCTAssertTrue(source.contains("DeploymentRolloutHistoryView(history: viewModel.state.deploymentRolloutHistory)"))
        XCTAssertTrue(rolloutHistorySource.contains("struct DeploymentRolloutHistoryView"))
        XCTAssertTrue(rolloutHistorySource.contains("DeploymentRolloutHistoryPresentation.rows(from: history)"))
        XCTAssertTrue(rolloutHistorySource.contains("private var header: some View"))
        XCTAssertTrue(rolloutHistorySource.contains("ScrollView(.vertical)"))
        XCTAssertFalse(rolloutHistorySource.contains("ScrollView([.vertical, .horizontal])"))
        XCTAssertTrue(rolloutHistorySource.contains(".frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)"))
        XCTAssertTrue(viewModelSource.contains("public func openDeploymentRelatedReplicaSet"))
        XCTAssertTrue(viewModelSource.contains("public func openPodRelatedNode"))
        XCTAssertTrue(viewModelSource.contains("public var selectedDeploymentRelatedEvents"))
        XCTAssertTrue(viewModelSource.contains("public var selectedServiceRelatedEvents"))
        XCTAssertTrue(viewModelSource.contains("public func relatedEvents(for resource: ClusterResourceSummary)"))
        XCTAssertTrue(viewModelSource.contains("public func openRelatedEvent"))
        XCTAssertTrue(viewModelSource.contains("public func openServiceRelatedPod"))
        XCTAssertTrue(viewModelSource.contains("public func openServiceRelatedIngress"))
        XCTAssertTrue(viewModelSource.contains("public func openReplicaSetRelatedPod"))
        XCTAssertTrue(viewModelSource.contains("public func openStatefulSetRelatedPod"))
        XCTAssertTrue(viewModelSource.contains("public func openDaemonSetRelatedPod"))
        XCTAssertTrue(viewModelSource.contains("public func openJobRelatedPod"))
        XCTAssertTrue(viewModelSource.contains("public func openCronJobRelatedJob"))
        XCTAssertTrue(viewModelSource.contains("public func openHorizontalPodAutoscalerScaleTarget"))
        XCTAssertTrue(viewModelSource.contains("public func openNodeRelatedPod"))
        XCTAssertTrue(viewModelSource.contains("public func openIngressRelatedService"))
        XCTAssertTrue(viewModelSource.contains("public func openPersistentVolumeClaimRelatedPersistentVolume"))
        XCTAssertTrue(viewModelSource.contains("public func openPersistentVolumeRelatedPersistentVolumeClaim"))
    }

    func testResourceListFamiliesShareTopAnchoredLoadingFailureAndEmptyPresentationGate() throws {
        let source = try RuneRootViewSource.text()
        let gate = try functionBlock(
            named: "func resourceListGate<Content: View>(",
            endingBefore: "var resourceListScopeDescription",
            in: source
        )

        XCTAssertEqual(source.components(separatedBy: "resourceListGate(").count - 1, 7)
        XCTAssertTrue(gate.contains("ResourceListPresentation.project("))
        XCTAssertTrue(gate.contains("isLoading: viewModel.state.isLoading"))
        XCTAssertTrue(gate.contains("freshness: currentResourceListFreshness"))
        XCTAssertTrue(gate.contains("RunePaneContentStateView("))
        XCTAssertTrue(gate.contains("style: .card"))
        XCTAssertTrue(gate.contains("RuneContentStateAction(appString(.clearFilter)"))
        XCTAssertTrue(gate.contains("case .retry:"))
        XCTAssertTrue(gate.contains("RuneContentStateAction(appString(.retry)"))
        XCTAssertTrue(gate.contains("viewModel.refreshCurrentView(debounced: false)"))
        XCTAssertFalse(gate.contains("alignment: .center"))
    }

    func testMiddlePanelSectionsDoNotOwnAdHocOuterInsets() throws {
        let source = try RuneRootViewSource.text()
        let contentPane = try functionBlock(
            named: "var contentPane: some View {",
            endingBefore: "var contentHeader",
            in: source
        )
        let overviewPane = try functionBlock(
            named: "var overviewPane: some View {",
            endingBefore: "var workloadsPane",
            in: source
        )
        let helmPane = try functionBlock(
            named: "var helmPane: some View {",
            endingBefore: "var helmReleaseBrowser",
            in: source
        )
        let eventsPane = try functionBlock(
            named: "var eventsPane: some View {",
            endingBefore: "var detailPane",
            in: source
        )
        let genericResourceList = try functionBlock(
            named: "func genericResourceList(",
            endingBefore: "@ViewBuilder\n    func resourceListGate",
            in: source
        )

        XCTAssertTrue(contentPane.contains("spacing: RuneUILayoutMetrics.contentModuleSpacing"))
        XCTAssertTrue(contentPane.contains(".padding(RuneUILayoutMetrics.paneOuterPadding)"))
        XCTAssertTrue(overviewPane.contains("spacing: RuneUILayoutMetrics.contentSectionSpacing"))
        XCTAssertTrue(overviewPane.contains(".frame(maxWidth: .infinity, alignment: .topLeading)"))

        for section in [helmPane, eventsPane, genericResourceList] {
            XCTAssertFalse(section.contains(".padding(.horizontal, 2)"))
            XCTAssertFalse(section.contains(".padding(.vertical, 2)"))
        }
        XCTAssertTrue(eventsPane.contains(".frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)"))
        XCTAssertTrue(genericResourceList.contains(".frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)"))
    }

    func testInspectorTransientAndEmptyStatesUseTopAnchoredPlainPaneSurface() throws {
        let source = try RuneRootViewSource.text()
        let helper = try functionBlock(
            named: "func inspectorEmptyState(_ state: RuneContentState, symbol: String)",
            endingBefore: "var namespaceSuggestions",
            in: source
        )

        XCTAssertTrue(helper.contains("RunePaneContentStateView("))
        XCTAssertTrue(helper.contains("style: .plain"))
        XCTAssertTrue(helper.contains("graphicSystemImage: symbol"))
        XCTAssertFalse(helper.contains("alignment: .center"))
    }

    func testResourceFilterClearButtonIsReservedInsideTextField() throws {
        let source = try RuneRootViewSource.text()
        let controls = try functionBlock(
            named: "var resourceFilterControls: some View {",
            endingBefore: "@ViewBuilder\n    var sectionSpecificControls",
            in: source
        )

        XCTAssertTrue(controls.contains("RuneIconButton("))
        XCTAssertTrue(controls.contains("systemImage: \"xmark.circle.fill\""))
        XCTAssertTrue(controls.contains("viewModel.setResourceSearchQuery(\"\")"))
        XCTAssertTrue(controls.contains("textInputFocus = .resourceFilter"))
        XCTAssertTrue(controls.contains("RuneControlTextFieldStyle(trailingAccessoryWidth: RuneUILayoutMetrics.iconButtonSize)"))
        XCTAssertTrue(controls.contains(".overlay(alignment: .trailing)"))
        XCTAssertTrue(controls.contains("TextField(resourceFilterPrompt"))
        XCTAssertFalse(controls.contains("/ filter resources"))
        XCTAssertTrue(controls.contains(".opacity(viewModel.state.resourceSearchQuery.isEmpty ? 0 : 1)"))
        XCTAssertTrue(controls.contains("isDisabled: viewModel.state.resourceSearchQuery.isEmpty"))
    }

    func testContentHeaderUsesAdaptiveSemanticMetadataWithoutToolbarDuplication() throws {
        let source = try RuneRootViewSource.text()
        let header = try functionBlock(
            named: "var contentHeader: some View {",
            endingBefore: "var showsResourceFilterControls",
            in: source
        )

        XCTAssertTrue(header.contains("RuneAdaptiveToolbar(appString(.contentHeaderAccessibility))"))
        XCTAssertTrue(header.contains("contentHeaderStatusStrip"))
        XCTAssertTrue(header.contains("RuneHeaderCapsule("))
        XCTAssertTrue(header.contains("if let freshness = currentResourceListFreshness"))
        XCTAssertTrue(header.contains("ResourceListFreshnessBadge(freshness: freshness)"))
        XCTAssertTrue(header.contains("accessibilityLabel: interfaceLanguage.text(.modeAccessibility, [\"mode\": appString(.readOnlyBadge)])"))
        XCTAssertFalse(header.contains("viewModel.state.selectedContext"))
        XCTAssertFalse(header.contains("viewModel.state.selectedNamespace"))
        XCTAssertFalse(header.contains("refreshCurrentView"))
        XCTAssertFalse(header.contains("Refresh section"))

        let testFile = URL(fileURLWithPath: #filePath)
        let repoRootURL = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let freshnessBadgePath = repoRootURL.appendingPathComponent("Sources/RuneUI/Views/ResourceListFreshnessBadge.swift").path
        let freshnessBadgeSource = try String(contentsOfFile: freshnessBadgePath, encoding: .utf8)
        XCTAssertTrue(freshnessBadgeSource.contains("struct ResourceListFreshnessBadge: View"))
        XCTAssertTrue(freshnessBadgeSource.contains("ResourceListFreshnessPresentation.text(for: freshness.status, language: language)"))
        XCTAssertTrue(freshnessBadgeSource.contains("case .reconnecting: return language.text(.freshnessReconnecting)"))
    }

    func testResourceListsShareFamilyThenToolbarChromeWithoutPaneLocalBulkRows() throws {
        let source = try RuneRootViewSource.text()
        let designSource = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let tabBarPath = URL(fileURLWithPath: runeDesignComponentsPath)
            .deletingLastPathComponent()
            .appendingPathComponent("RuneTabBar.swift")
            .path
        let tabBarSource = try String(contentsOfFile: tabBarPath, encoding: .utf8)
        let header = try functionBlock(
            named: "var contentHeader: some View {",
            endingBefore: "var contentHeaderStatusStrip",
            in: source
        )
        let kindPicker = try functionBlock(
            named: "func resourceKindPicker(kinds: [KubeResourceKind]) -> some View {",
            endingBefore: "var helmBrowserPicker",
            in: source
        )
        let helmPicker = try functionBlock(
            named: "var helmBrowserPicker: some View {",
            endingBefore: "var resourceListControlSize",
            in: source
        )
        let workloads = try functionBlock(
            named: "var workloadsContent: some View {",
            endingBefore: "var networkingPane",
            in: source
        )
        let genericList = try functionBlock(
            named: "func genericResourceList(",
            endingBefore: "@ViewBuilder\n    func resourceListGate",
            in: source
        )

        let familyRange = try XCTUnwrap(header.range(of: "resourceFamilyControlRow"))
        let toolbarRange = try XCTUnwrap(header.range(of: "resourceListToolbar"))
        XCTAssertLessThan(familyRange.lowerBound, toolbarRange.lowerBound)
        XCTAssertTrue(source.contains("var resourceFamilyControlRow: some View"))
        XCTAssertTrue(source.contains("sectionSpecificControls\n            }\n        }\n        .frame("))
        XCTAssertTrue(kindPicker.contains("RuneTabBar("))
        XCTAssertFalse(kindPicker.contains("RuneAdaptiveSegmentedPicker"))
        XCTAssertFalse(kindPicker.contains("compactMaximumWidth"))
        XCTAssertTrue(helmPicker.contains("RuneTabBar("))
        XCTAssertFalse(helmPicker.contains("RuneAdaptiveSegmentedPicker"))
        XCTAssertTrue(tabBarSource.contains("ScrollView(.horizontal, showsIndicators: false)"))
        XCTAssertFalse(tabBarSource.contains(".pickerStyle(.menu)"))
        XCTAssertFalse(tabBarSource.contains("Menu {"))
        XCTAssertTrue(designSource.contains("struct RuneResourceListToolbar<Primary: View, Actions: View>: View"))
        XCTAssertTrue(designSource.contains("resourceListToolbarMinimumHeight"))
        XCTAssertFalse(workloads.contains("podBulkSelectionControls"))
        XCTAssertFalse(genericList.contains("genericResourceBulkSelectionControls"))
    }

    func testLocalK8sIntegrationReportScriptUsesSandboxSafeSwiftHarness() throws {
        let source = try String(contentsOfFile: localK8sIntegrationReportScriptPath, encoding: .utf8)

        XCTAssertTrue(source.contains("MODULE_CACHE_DIR="))
        XCTAssertTrue(source.contains("CLANG_MODULE_CACHE_PATH"))
        XCTAssertTrue(source.contains("SWIFTPM_MODULECACHE_OVERRIDE"))
        XCTAssertTrue(source.contains("swift build --disable-sandbox --product RuneFakeK8s"))
        XCTAssertTrue(source.contains("swift test --disable-sandbox --filter LocalKubernetesIntegrationTests/testRuneFakeK8sEventsPointAtExistingPods"))
        XCTAssertTrue(source.contains("swift test --disable-sandbox --filter RuneFakeK8sRESTServerTests"))
        XCTAssertTrue(source.contains("docker_compose_terminal_smoke_test"))
        XCTAssertTrue(source.contains("docker_compose_single_context_namespace_test"))
        XCTAssertTrue(source.contains("docker_compose_multi_context_namespace_test"))
        XCTAssertTrue(source.contains("RUNE_LIVE_KUBECONFIG=\"$MERGED_KUBECONFIG\""))
        XCTAssertTrue(source.contains("RUNE_LIVE_K8S_CONTEXT=fake-orbit-mesh"))
        XCTAssertTrue(source.contains("RUNE_LIVE_K8S_CONTEXTS=fake-orbit-mesh,fake-lattice-spark"))
        XCTAssertTrue(source.contains("LocalKubernetesIntegrationTests/testLiveKubeconfigContextListsNamespacesWhenExplicitlyEnabled"))
        XCTAssertTrue(source.contains("LocalKubernetesIntegrationTests/testLiveKubeconfigContextsListNamespacesWhenExplicitlyEnabled"))
        XCTAssertTrue(source.contains("swift test --disable-sandbox --filter RuneDockerComposeViewModelIntegrationTests/testDockerComposeTerminalRightPanelLogWorkflowDoesNotFollowShellPodFallback"))
        XCTAssertTrue(source.contains("swift test --disable-sandbox --filter RuneDockerComposeKubeConfigImportIntegrationTests/testAddClusterImportPublishesAndActivatesBothDockerComposeContexts"))
        XCTAssertTrue(source.contains("swift test --disable-sandbox --filter RuneDockerComposeViewModelIntegrationTests"))
        XCTAssertTrue(source.contains("can_bind_loopback_socket"))
        XCTAssertTrue(source.contains("K3S_IMAGE=\"${RUNE_K3S_IMAGE:-rancher/k3s:v1.36.2-k3s1}\""))
        XCTAssertTrue(source.contains("docker_compose_server_version"))
        XCTAssertTrue(source.contains("assert_docker_server_versions"))
        XCTAssertTrue(source.contains("read_server_git_version fake-orbit-mesh"))
        XCTAssertTrue(source.contains("read_server_git_version fake-lattice-spark"))
        XCTAssertTrue(source.contains("docker_compose_wait_fixture_ready"))
        XCTAssertTrue(source.contains("wait_for_docker_fixture_readiness"))
        XCTAssertTrue(source.contains("rollout status deployment/local-path-provisioner --timeout=180s"))
        XCTAssertTrue(source.contains("wait --for=condition=Ready pod/alpha-log-matrix --timeout=180s"))
        XCTAssertTrue(source.contains("rollout status statefulset/orbit-vault --timeout=180s"))
        XCTAssertTrue(source.contains("rollout status statefulset/delta-vault-core --timeout=180s"))
        XCTAssertTrue(source.contains("logs pod/alpha-previous-log-probe -c crasher --previous"))
        XCTAssertTrue(source.contains("Previous-log probe is readable."))
        XCTAssertTrue(source.contains("\"observedServerVersions\""))
        XCTAssertTrue(source.contains("Test Case .* skipped"))
        XCTAssertTrue(source.contains("Skipped because this environment cannot bind local loopback sockets."))
        XCTAssertTrue(source.contains("return \"$exit_code\""))
        XCTAssertTrue(source.contains("DOCKER_READY=1"))
        XCTAssertTrue(source.contains("Skipped because Docker Compose stack did not start."))
        XCTAssertTrue(source.contains("Skipped because Docker Compose stack or kubeconfig safety gate did not pass."))
    }

    func testLocalK8sIntegrationReportScriptForcesFakeClusterOnlyMode() throws {
        let source = try String(contentsOfFile: localK8sIntegrationReportScriptPath, encoding: .utf8)

        XCTAssertTrue(source.contains("unset RUNE_LIVE_K8S_CONTEXT"))
        XCTAssertTrue(source.contains("unset RUNE_LIVE_K8S_CONTEXTS"))
        XCTAssertTrue(source.contains("unset RUNE_LIVE_KUBECONFIG"))
        XCTAssertTrue(source.contains("unset RUNE_LIVE_CLOUD_PROVIDER"))
        XCTAssertTrue(source.contains("export RUNE_ALLOW_LIVE_K8S_TESTS=0"))
        XCTAssertTrue(source.contains("export RUNE_ALLOW_LIVE_CLOUD_TESTS=0"))
    }

    func testLocalK8sIntegrationReportScriptKeepsDockerComposeOptInAndLocalOnly() throws {
        let source = try String(contentsOfFile: localK8sIntegrationReportScriptPath, encoding: .utf8)
        let readme = try String(contentsOfFile: dockerComposeReadmePath, encoding: .utf8)

        XCTAssertTrue(source.contains("SKIP_DOCKER=\"${RUNE_SKIP_DOCKER_FAKE_K8S:-1}\""))
        XCTAssertTrue(source.contains("if [[ \"$SKIP_DOCKER\" == \"1\" ]]"))
        XCTAssertTrue(source.contains("Skipped because RUNE_SKIP_DOCKER_FAKE_K8S defaults to 1."))
        XCTAssertTrue(source.contains("RERUN_COMMAND=\"RUNE_SKIP_DOCKER_FAKE_K8S=1 scripts/run-local-k8s-integration-report.sh\""))
        XCTAssertTrue(source.contains("RERUN_COMMAND=\"RUNE_K3S_IMAGE=$K3S_IMAGE_SHELL RUNE_SKIP_DOCKER_FAKE_K8S=0 RUNE_RESET_DOCKER_FAKE_K8S=$RERUN_RESET_DOCKER scripts/run-local-k8s-integration-report.sh\""))
        XCTAssertTrue(source.contains("$RERUN_COMMAND"))
        XCTAssertTrue(source.contains("safe_docker_kubeconfig_check"))
        XCTAssertTrue(source.contains("grep -q 'name: fake-orbit-mesh'"))
        XCTAssertTrue(source.contains("grep -q 'name: fake-lattice-spark'"))
        XCTAssertTrue(source.contains("grep -q 'server: https://127.0.0.1:16443'"))
        XCTAssertTrue(source.contains("grep -q 'server: https://127.0.0.1:17443'"))
        XCTAssertTrue(readme.contains("The default report run exercises the script and REST fake-cluster suites without starting Docker Compose."))
        XCTAssertTrue(readme.contains("RUNE_SKIP_DOCKER_FAKE_K8S=0 RUNE_RESET_DOCKER_FAKE_K8S=1 scripts/run-local-k8s-integration-report.sh"))
        XCTAssertFalse(readme.contains("resets only the local `rune-fake-k8s` Docker Compose project by default"))
    }

    func testLocalK8sVersionMatrixRunsSameSuiteAtMaintainedBoundaries() throws {
        let matrix = try String(contentsOfFile: localK8sVersionMatrixScriptPath, encoding: .utf8)
        let reportRunner = try String(contentsOfFile: localK8sIntegrationReportScriptPath, encoding: .utf8)
        let compose = try String(contentsOfFile: dockerComposeFilePath, encoding: .utf8)
        let readme = try String(contentsOfFile: dockerComposeReadmePath, encoding: .utf8)
        let imageInterpolation = "${RUNE_K3S_IMAGE:-rancher/k3s:v1.36.2-k3s1}"

        XCTAssertEqual(compose.components(separatedBy: imageInterpolation).count - 1, 4)
        XCTAssertFalse(compose.contains("rancher/k3s:v1.28.5-k3s1"))

        XCTAssertTrue(matrix.contains("MINIMUM_K3S_IMAGE=\"${RUNE_MINIMUM_K3S_IMAGE:-rancher/k3s:v1.34.9-k3s1}\""))
        XCTAssertTrue(matrix.contains("MINIMUM_KUBERNETES_VERSION=\"${RUNE_MINIMUM_KUBERNETES_VERSION:-v1.34.9}\""))
        XCTAssertTrue(matrix.contains("CURRENT_K3S_IMAGE=\"${RUNE_CURRENT_K3S_IMAGE:-rancher/k3s:v1.36.2-k3s1}\""))
        XCTAssertTrue(matrix.contains("CURRENT_KUBERNETES_VERSION=\"${RUNE_CURRENT_KUBERNETES_VERSION:-v1.36.2}\""))
        XCTAssertTrue(matrix.contains("run_lane minimum \"$MINIMUM_K3S_IMAGE\" \"$MINIMUM_KUBERNETES_VERSION\""))
        XCTAssertTrue(matrix.contains("run_lane current \"$CURRENT_K3S_IMAGE\" \"$CURRENT_KUBERNETES_VERSION\""))
        XCTAssertTrue(matrix.contains("RUNE_RESET_DOCKER_FAKE_K8S=1"))
        XCTAssertTrue(matrix.contains("\"$REPORT_RUNNER\""))
        XCTAssertTrue(matrix.contains("cleanup_stack"))
        XCTAssertTrue(matrix.contains("must use an exact pinned K3s image, not latest/stable."))

        XCTAssertTrue(reportRunner.contains("RUNE_EXPECTED_KUBERNETES_VERSION"))
        XCTAssertTrue(reportRunner.contains("\"${ORBIT_SERVER_VERSION%%+*}\" == \"$EXPECTED_KUBERNETES_VERSION\""))
        XCTAssertTrue(reportRunner.contains("\"${LATTICE_SERVER_VERSION%%+*}\" == \"$EXPECTED_KUBERNETES_VERSION\""))
        XCTAssertTrue(readme.contains("Minimum maintained baseline: K3s `v1.34.9-k3s1`, Kubernetes `v1.34.9`"))
        XCTAssertTrue(readme.contains("Current baseline: K3s `v1.36.2-k3s1`, Kubernetes `v1.36.2`"))
        XCTAssertTrue(readme.contains("scripts/run-local-k8s-version-matrix.sh"))
    }

    func testDockerComposeLogMatrixPodEmitsFastDeterministicLogs() throws {
        let source = try String(contentsOfFile: dockerComposeOrbitBootstrapManifestPath, encoding: .utf8)

        XCTAssertTrue(source.contains("name: alpha-log-matrix"))
        XCTAssertTrue(source.contains("kubectl.kubernetes.io/default-container: main"))
        XCTAssertTrue(source.contains("echo \"alpha-log-matrix main tick index=${index}\""))
        XCTAssertTrue(source.contains("echo \"alpha-log-matrix sidecar tick index=${index}\""))
        XCTAssertTrue(source.contains("sleep 2"))
        XCTAssertFalse(source.contains("echo \"alpha-log-matrix main tick\"\n            sleep 20"))
        XCTAssertFalse(source.contains("echo \"alpha-log-matrix sidecar tick\"\n            sleep 20"))
    }

    func testLocalK8sIntegrationReportWritesSectionedMarkdownWithoutTables() throws {
        let source = try String(contentsOfFile: localK8sIntegrationReportScriptPath, encoding: .utf8)

        XCTAssertFalse(source.contains("| Step |"))
        XCTAssertFalse(source.contains("| --- |"))
        XCTAssertFalse(source.contains("printf '| `%s`"))
        XCTAssertTrue(source.contains("### `%s`"))
    }

    func testTerminalTranscriptSupportsHorizontalScrollAndFindOverlay() throws {
        let source = try String(contentsOfFile: terminalTranscriptSurfacePath, encoding: .utf8)

        XCTAssertTrue(source.contains("scrollView.hasHorizontalScroller = true"))
        XCTAssertTrue(source.contains("textView.isHorizontallyResizable = true"))
        XCTAssertTrue(source.contains("container.widthTracksTextView = false"))
        XCTAssertTrue(source.contains("CGFloat.greatestFiniteMagnitude"))

        XCTAssertTrue(source.contains("@State private var isSearchVisible"))
        XCTAssertTrue(source.contains("TextField(language.text(.terminalFindInTerminal)"))
        XCTAssertTrue(source.contains("TerminalTranscriptSearchIndex"))
        XCTAssertTrue(source.contains("selectedSearchMatchIndex"))
        XCTAssertTrue(source.contains("let fontSize: CGFloat"))
        XCTAssertTrue(source.contains("NSFont.monospacedSystemFont(ofSize: fontSize"))
        XCTAssertTrue(source.contains("updateFontIfNeeded"))
        XCTAssertTrue(source.contains("RuneIconButton(language.text(.terminalFindInTerminal), systemImage: \"magnifyingglass\")"))
        XCTAssertTrue(source.contains("NSColor.systemYellow.withAlphaComponent"))
        XCTAssertTrue(source.contains("textView.scrollRangeToVisible(activeRange)"))
        XCTAssertTrue(source.contains(".runeTextInputCursor()"))
        XCTAssertFalse(source.contains("TerminalSearchCursorModifier"))
        XCTAssertFalse(source.contains(".terminalSearchCursor("))
    }

    func testTerminalTranscriptSupportsNativeClipboardAndContextMenu() throws {
        let source = try String(contentsOfFile: terminalTranscriptSurfacePath, encoding: .utf8)

        XCTAssertTrue(source.contains("final class TerminalTranscriptInteractionTextView: NSTextView"))
        XCTAssertTrue(source.contains("override func performKeyEquivalent(with event: NSEvent) -> Bool"))
        XCTAssertTrue(source.contains("case \"a\":"))
        XCTAssertTrue(source.contains("case \"c\":"))
        XCTAssertTrue(source.contains("case \"v\":"))
        XCTAssertTrue(source.contains("NSPasteboard.general.string(forType: .string)"))
        XCTAssertTrue(source.contains("onPasteText?(paste)"))
        XCTAssertTrue(source.contains("override func paste(_ sender: Any?)"))
        XCTAssertTrue(source.contains("override func menu(for event: NSEvent) -> NSMenu?"))
        XCTAssertTrue(source.contains("NSMenuItem(title: language.text(.copy)"))
        XCTAssertTrue(source.contains("NSMenuItem(title: language.text(.terminalPasteToPrompt)"))
        XCTAssertTrue(source.contains("NSMenuItem(title: language.text(.selectAll)"))
        XCTAssertTrue(source.contains("NSMenuItem(title: language.text(.clearSelection)"))
        XCTAssertTrue(source.contains(".keyboardShortcut(\"f\", modifiers: [.command])"))
    }

    func testTerminalPromptUsesNativeFocusPasteAndSendHistory() throws {
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)
        let sessionControlSource = try String(contentsOfFile: terminalSessionControlRowPath, encoding: .utf8)

        XCTAssertTrue(shellSource.contains("@State private var isInputFocused = false"))
        XCTAssertTrue(shellSource.contains("@State private var commandHistory: [String] = []"))
        XCTAssertTrue(shellSource.contains("onPasteText: pasteIntoPrompt"))
        XCTAssertTrue(shellSource.contains("TerminalPromptTextEditor("))
        XCTAssertTrue(shellSource.contains("enum TerminalPromptPalette"))
        XCTAssertTrue(shellSource.contains("TerminalPromptPalette.inputTextColor"))
        XCTAssertTrue(shellSource.contains("TerminalPromptPalette.disabledInputTextColor"))
        XCTAssertTrue(shellSource.contains("NSColor { .labelColor }"))
        XCTAssertTrue(shellSource.contains("NSColor { .disabledControlTextColor }"))
        XCTAssertTrue(shellSource.contains("NSColor { .selectedTextColor }"))
        XCTAssertTrue(shellSource.contains("NSColor { .selectedTextBackgroundColor }"))
        XCTAssertTrue(shellSource.contains("TerminalPromptLayoutMetrics(fontSize: fontSize)"))
        XCTAssertTrue(shellSource.contains("height: terminalPromptLayout.controlHeight"))
        XCTAssertTrue(shellSource.contains("height: layout.textContainerHeight"))
        XCTAssertTrue(shellSource.contains("textView.typingAttributes"))
        XCTAssertTrue(shellSource.contains("textView.selectedTextAttributes"))
        XCTAssertTrue(shellSource.contains("onSubmit: sendPrompt"))
        XCTAssertTrue(shellSource.contains("onHistoryUp: recallPreviousCommand"))
        XCTAssertTrue(shellSource.contains("onHistoryDown: recallNextCommand"))
        XCTAssertTrue(shellSource.contains("private func pasteIntoPrompt(_ text: String)"))
        XCTAssertTrue(shellSource.contains("TerminalShellPanelView.normalizedTerminalPasteForPrompt(text)"))
        XCTAssertTrue(shellSource.contains("pendingMultilinePasteConfirmation = paste.requiresConfirmation"))
        XCTAssertTrue(shellSource.contains("pendingMultilinePasteConfirmation = false"))
        XCTAssertTrue(shellSource.contains("multilinePasteConfirmationNote"))
        XCTAssertTrue(shellSource.contains("private func rememberCommand(_ command: String)"))
        XCTAssertTrue(shellSource.contains("private func recallPreviousCommand()"))
        XCTAssertTrue(shellSource.contains("private func recallNextCommand()"))
        XCTAssertTrue(sessionControlSource.contains(".keyboardShortcut(\"k\", modifiers: [.command])"))
    }

    func testTerminalMultilinePasteRequiresExplicitSecondSend() {
        let singleLine = TerminalShellPanelView.normalizedTerminalPasteForPrompt("kubectl version\r\n")
        XCTAssertEqual(singleLine.text, "kubectl version")
        XCTAssertFalse(singleLine.requiresConfirmation)

        let multiLine = TerminalShellPanelView.normalizedTerminalPasteForPrompt("echo one\r\necho two\n")
        XCTAssertEqual(multiLine.text, "echo one\necho two")
        XCTAssertTrue(multiLine.requiresConfirmation)
    }

    func testTerminalPromptSendPreparationStagesMultilinePasteAndTrimsInput() {
        let pendingMultiline = TerminalShellPanelView.preparedTerminalPromptSend(
            input: " echo one\necho two\n",
            pendingMultilinePasteConfirmation: true
        )
        XCTAssertEqual(pendingMultiline.command, "echo one\necho two")
        XCTAssertFalse(pendingMultiline.shouldSend)
        XCTAssertTrue(pendingMultiline.shouldClearConfirmation)
        XCTAssertTrue(pendingMultiline.shouldRefocusPrompt)

        let command = TerminalShellPanelView.preparedTerminalPromptSend(
            input: " kubectl get pods \n",
            pendingMultilinePasteConfirmation: false
        )
        XCTAssertEqual(command.command, "kubectl get pods")
        XCTAssertTrue(command.shouldSend)
        XCTAssertTrue(command.shouldClearConfirmation)
        XCTAssertFalse(command.shouldRefocusPrompt)

        let empty = TerminalShellPanelView.preparedTerminalPromptSend(
            input: " \n",
            pendingMultilinePasteConfirmation: false
        )
        XCTAssertEqual(empty.command, "")
        XCTAssertFalse(empty.shouldSend)
    }

    func testTerminalPromptHandlesStandardControlSequences() throws {
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)
        let workspaceSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(shellSource.contains("private final class TerminalPromptTextView: NSTextView"))
        XCTAssertTrue(shellSource.contains("override func keyDown(with event: NSEvent)"))
        XCTAssertTrue(shellSource.contains("override func performKeyEquivalent(with event: NSEvent) -> Bool"))
        XCTAssertTrue(shellSource.contains("case \"c\":"))
        XCTAssertTrue(shellSource.contains("onSendControlSequence?(\"\\u{3}\")"))
        XCTAssertTrue(shellSource.contains("case \"d\":"))
        XCTAssertTrue(shellSource.contains("onSendControlSequence?(\"\\u{4}\")"))
        XCTAssertTrue(shellSource.contains("case \"l\":"))
        XCTAssertTrue(shellSource.contains("onSendControlSequence?(\"\\u{c}\")"))
        XCTAssertTrue(shellSource.contains("case \"u\":"))
        XCTAssertTrue(shellSource.contains("case \"w\":"))
        XCTAssertTrue(shellSource.contains("case \"a\":"))
        XCTAssertTrue(shellSource.contains("case \"e\":"))
        XCTAssertTrue(shellSource.contains("case 126:"))
        XCTAssertTrue(shellSource.contains("case 125:"))
        XCTAssertTrue(workspaceSource.contains("let onSendControlSequence: (String) -> Void"))
        XCTAssertTrue(rootViewSource.contains("viewModel.sendTerminalControlSequence(text)"))
        XCTAssertTrue(viewModelSource.contains("public func sendTerminalControlSequence(_ text: String)"))
        XCTAssertTrue(viewModelSource.contains("try await terminalBackend(forSessionID: session.id).writeToPodTerminalSession(id: session.id, text: text)"))
    }

    func testTerminalSurfaceReportsStableGridSizeForResizePropagation() throws {
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)
        let workspaceSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()
        let kubeClientSource = try String(contentsOfFile: kubernetesClientPath, encoding: .utf8)

        let grid = TerminalTranscriptSurface.terminalGridSize(
            surfaceSize: CGSize(width: 824, height: 342),
            fontSize: 13
        )

        XCTAssertEqual(grid.columns, 99)
        XCTAssertEqual(grid.rows, 18)
        XCTAssertTrue(shellSource.contains("onResizeSession(session.id, columns, rows)"))
        XCTAssertTrue(workspaceSource.contains("let onResizeSession: (String, Int, Int) -> Void"))
        XCTAssertTrue(rootViewSource.contains("viewModel.resizeTerminalSession(id: id, columns: columns, rows: rows)"))
        XCTAssertTrue(viewModelSource.contains("public func resizeTerminalSession(id: String, columns: Int, rows: Int)"))
        XCTAssertTrue(kubeClientSource.contains("public func resizePodTerminalSession(id: String, columns: Int, rows: Int) async throws"))
    }

    func testTerminalAndPortForwardExposeCopyKubectlCommands() throws {
        let terminalViewSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let portForwardSource = try String(contentsOfFile: terminalPortForwardPanelViewPath, encoding: .utf8)
        let builderSource = try String(contentsOfFile: terminalKubectlCommandBuilderPath, encoding: .utf8)

        XCTAssertTrue(terminalViewSource.contains("copySuggestedCommand(command)"))
        XCTAssertTrue(terminalViewSource.contains("TerminalKubectlCommandBuilder.exec("))
        XCTAssertTrue(portForwardSource.contains("copyDraftKubectlButton"))
        XCTAssertTrue(portForwardSource.contains("copyPortForwardCommandButton(session)"))
        XCTAssertTrue(portForwardSource.contains("TerminalKubectlCommandBuilder.portForward("))
        XCTAssertTrue(builderSource.contains("enum TerminalKubectlCommandBuilder"))
        XCTAssertTrue(builderSource.contains("static func copyToPasteboard"))
        XCTAssertTrue(builderSource.contains("kubectl"))
        XCTAssertTrue(builderSource.contains("port-forward"))
        XCTAssertTrue(builderSource.contains("exec"))
        XCTAssertTrue(builderSource.contains("ShellCommandFormatting.shellCommand(parts)"))

        XCTAssertEqual(
            TerminalKubectlCommandBuilder.exec(
                contextName: "dev",
                namespace: "default",
                podName: "api",
                command: "printenv | sort"
            ),
            "kubectl --context dev --namespace default exec -it api -- sh -lc 'printenv | sort'"
        )
        XCTAssertEqual(
            TerminalKubectlCommandBuilder.exec(
                contextName: "dev",
                namespace: "default",
                podName: "api",
                containerName: "sidecar",
                command: "printenv | sort"
            ),
            "kubectl --context dev --namespace default exec -it api --container sidecar -- sh -lc 'printenv | sort'"
        )
        XCTAssertEqual(
            TerminalKubectlCommandBuilder.portForward(
                contextName: "dev",
                namespace: "default",
                targetKind: .pod,
                targetName: "api",
                localPort: 8080,
                remotePort: 80,
                address: "127.0.0.1"
            ),
            "kubectl --context dev --namespace default port-forward --address 127.0.0.1 pod/api 8080:80"
        )
        XCTAssertEqual(
            TerminalKubectlCommandBuilder.portForward(
                contextName: "dev",
                namespace: "default",
                targetKind: .pod,
                targetName: "api;debug",
                localPort: 8080,
                remotePort: 80,
                address: "127.0.0.1"
            ),
            "kubectl --context dev --namespace default port-forward --address 127.0.0.1 'pod/api;debug' 8080:80"
        )
        XCTAssertEqual(
            TerminalKubectlCommandBuilder.exec(
                contextName: " prod west ",
                namespace: " team alpha ",
                podName: "api;debug",
                containerName: "side car",
                command: "printf 'hello'; env | sort"
            ),
            "kubectl --context 'prod west' --namespace 'team alpha' exec -it 'api;debug' --container 'side car' -- sh -lc 'printf '\\''hello'\\''; env | sort'"
        )
        XCTAssertEqual(
            TerminalKubectlCommandBuilder.portForward(
                contextName: nil,
                namespace: " ",
                targetKind: .service,
                targetName: "api service",
                localPort: "127.0.0.1:18080",
                remotePort: "http",
                address: "::1"
            ),
            "kubectl port-forward --address ::1 'service/api service' 127.0.0.1:18080:http"
        )
    }

    func testTerminalAndPortForwardLifetimeStopsBackingSessions() throws {
        let viewModelSource = try RuneAppViewModelSource.text()
        let kubeClientSource = try String(contentsOfFile: kubernetesClientPath, encoding: .utf8)

        XCTAssertTrue(viewModelSource.contains("public func closeTerminalSession(id: String)"))
        XCTAssertTrue(viewModelSource.contains("guard let closed = state.removeTerminalSession(id: id) else { return }"), "closing removes the session, and remembers it for Cmd-Shift-T")
        let closeSessionBlock = try functionBlock(
            named: "public func closeTerminalSession(id: String)",
            endingBefore: "public func clearTerminalSessionTranscript()",
            in: viewModelSource
        )
        XCTAssertTrue(closeSessionBlock.contains("let wasActive = state.activeTerminalSessionID == id"))
        XCTAssertFalse(closeSessionBlock.contains("state.selectTerminalSession(id: id)"))
        XCTAssertTrue(closeSessionBlock.contains("let backend = terminalBackend(forSessionID: id)"), "the demo and real shells are stopped by their own backend")
        XCTAssertTrue(closeSessionBlock.contains("await backend.stopPodTerminalSession(id: id)"))
        XCTAssertTrue(viewModelSource.contains("public func stopTerminalSession(resetState: Bool = false)"))
        XCTAssertTrue(viewModelSource.contains("await backend.stopPodTerminalSession(id: sessionID)"))
        XCTAssertTrue(viewModelSource.contains("public func stopPortForward(_ session: PortForwardSession)"))
        XCTAssertTrue(viewModelSource.contains("await kubeClient.stopPortForward(sessionID: session.id)"))
        XCTAssertTrue(viewModelSource.contains("public func clearPortForwardSession(_ session: PortForwardSession)"))
        XCTAssertTrue(viewModelSource.contains("public func clearInactivePortForwardSessions()"))
        XCTAssertTrue(viewModelSource.contains("public func clearInactivePortForwardSessions(targetKind: PortForwardTargetKind, targetName: String, namespace: String)"))
        XCTAssertTrue(viewModelSource.contains("let existing = state.terminalSessions.first(where:"))
        XCTAssertTrue(viewModelSource.contains("state.selectTerminalSession(id: existing.id)"))

        XCTAssertTrue(kubeClientSource.contains("public func stopPodTerminalSession(id: String) async"))
        XCTAssertTrue(kubeClientSource.contains("terminalSessionRegistry.remove("))
        XCTAssertTrue(kubeClientSource.contains("rememberIfNotStarted: true"))
        XCTAssertTrue(kubeClientSource.contains("handle?.terminate()"))
        XCTAssertTrue(kubeClientSource.contains("public func stopPortForward(sessionID: String) async"))
        XCTAssertTrue(kubeClientSource.contains("portForwardRegistry.remove(id: sessionID)"))
    }

    func testTerminalNewShellDefaultsAvoidDuplicatePodSessions() throws {
        let workspaceSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)

        XCTAssertTrue(workspaceSource.contains("preferredPodIDForNewShell"))
        XCTAssertTrue(workspaceSource.contains("TerminalShellPodSelectionPolicy.preferredPodIDForNewShell("))
        XCTAssertTrue(workspaceSource.contains("!hasShellSession(for: current, in: sessions)"))
        XCTAssertTrue(workspaceSource.contains("static func hasShellSession(for pod: PodSummary, in sessions: [PodTerminalSession]) -> Bool"))

        XCTAssertTrue(shellSource.contains("private var selectedPodExistingSession"))
        XCTAssertTrue(shellSource.contains("return language.text(selectedPodExistingSession == nil ? .terminalConnect : .terminalOpenTab)"))
        XCTAssertTrue(shellSource.contains("onSelectSession(existing.id)"))
    }

    func testPreferencesExposeTerminalFontZoomSetting() throws {
        let testFile = URL(fileURLWithPath: #filePath)
        let root = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let preferencesPath = root.appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift").path
        let settingsPath = root.appendingPathComponent("Sources/RuneCore/RuneSettingsKeys.swift").path
        let preferencesSource = try String(contentsOfFile: preferencesPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: settingsPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("terminalFontSize"))
        XCTAssertTrue(settingsSource.contains("terminalFontSizeDefault = 12.0"))
        XCTAssertTrue(settingsSource.contains("terminalFontSizeMinimum = 10.0"))
        XCTAssertTrue(settingsSource.contains("terminalFontSizeMaximum = 20.0"))
        XCTAssertTrue(settingsSource.contains("clampedTerminalFontSize"))

        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.terminalFontSize)"))
        XCTAssertTrue(preferencesSource.contains("settingsSection(settingsString(.settingsAppearance))"))
        XCTAssertTrue(preferencesSource.contains("title: settingsString(.settingsFontSize)"))
        XCTAssertTrue(preferencesSource.contains("detail: settingsString(.settingsFontSizeDetail)"))
        XCTAssertTrue(preferencesSource.contains("Slider("))
        XCTAssertTrue(preferencesSource.contains(".accessibilityLabel(settingsString(.settingsFontSize))"))
        XCTAssertTrue(preferencesSource.contains("Button(settingsString(.settingsReset))"))
        XCTAssertTrue(preferencesSource.contains("terminalFontSize = RuneSettingsKeys.terminalFontSizeDefault"))
    }

    func testPreferencesExposeMemoryCacheLimits() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let stateSource = try String(contentsOfFile: runeAppStatePath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("sessionLogCacheEntryLimit"))
        XCTAssertTrue(settingsSource.contains("sessionLogCacheEntryLimitDefault = 128"))
        XCTAssertTrue(settingsSource.contains("resourceYAMLUndoSnapshotLimit"))
        XCTAssertTrue(settingsSource.contains("resourceYAMLUndoSnapshotLimitDefault = 64"))
        XCTAssertTrue(settingsSource.contains("clampedSessionLogCacheEntryLimit"))
        XCTAssertTrue(settingsSource.contains("clampedResourceYAMLUndoSnapshotLimit"))
        XCTAssertFalse(settingsSource.contains("sessionLogCacheEntryLimitMaximum"))
        XCTAssertFalse(settingsSource.contains("resourceYAMLUndoSnapshotLimitMaximum"))

        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.sessionLogCacheEntryLimit)"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.resourceYAMLUndoSnapshotLimit)"))
        XCTAssertTrue(preferencesSource.contains("settingsSection(settingsString(.settingsMemory))"))
        XCTAssertTrue(preferencesSource.contains("struct RuneSettingsIntegerLimitEditor"))
        XCTAssertTrue(preferencesSource.contains("title: settingsString(.settingsLogCache)"))
        XCTAssertTrue(preferencesSource.contains("title: settingsString(.settingsYAMLUndo)"))
        XCTAssertTrue(preferencesSource.contains("title: settingsString(.settingsScrollback)"))
        XCTAssertTrue(preferencesSource.contains("RuneSettingsAdaptiveRow {"))
        XCTAssertTrue(preferencesSource.contains("TextField(title, value: normalizedBinding, format: .number, prompt: Text(placeholder))"))
        XCTAssertTrue(preferencesSource.contains("Text(valueSuffix)"))
        XCTAssertTrue(preferencesSource.contains(".accessibilityLabel(language.text(.settingsLimitValueAccessibility, [\"title\": title]))"))
        XCTAssertTrue(preferencesSource.contains("Stepper(language.text(.settingsLimitAdjust, [\"title\": title]), value: normalizedBinding, step: step)"))
        XCTAssertTrue(preferencesSource.contains("Button(language.text(.settingsReset))"))
        XCTAssertTrue(preferencesSource.contains("detail: settingsString(.settingsYAMLUndoDetail)"))
        XCTAssertTrue(preferencesSource.contains("defaultValue: RuneSettingsKeys.terminalScrollbackLineLimitDefault"))
        XCTAssertTrue(preferencesSource.contains("defaultValue: RuneSettingsKeys.sessionLogCacheEntryLimitDefault"))
        XCTAssertTrue(preferencesSource.contains("defaultValue: RuneSettingsKeys.resourceYAMLUndoSnapshotLimitDefault"))
        XCTAssertTrue(preferencesSource.contains("normalize: RuneSettingsKeys.clampedTerminalScrollbackLineLimit"))
        XCTAssertTrue(preferencesSource.contains("normalize: RuneSettingsKeys.clampedSessionLogCacheEntryLimit"))
        XCTAssertTrue(preferencesSource.contains("normalize: RuneSettingsKeys.clampedResourceYAMLUndoSnapshotLimit"))
        XCTAssertTrue(preferencesSource.contains("value.wrappedValue = defaultValue"))
        XCTAssertFalse(preferencesSource.contains("sessionLogCacheEntryLimitMinimum...RuneSettingsKeys.sessionLogCacheEntryLimitMaximum"))
        XCTAssertFalse(preferencesSource.contains("resourceYAMLUndoSnapshotLimitMinimum...RuneSettingsKeys.resourceYAMLUndoSnapshotLimitMaximum"))

        XCTAssertTrue(stateSource.contains("UserDefaults.standard.runeSessionLogCacheEntryLimit"))
        XCTAssertTrue(stateSource.contains("UserDefaults.standard.runeResourceYAMLUndoSnapshotLimit"))
    }

    func testPreferencesExposeAppearanceThemes() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let rootSource = try RuneRootViewSource.text()
        let designSource = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let glassSource = try String(contentsOfFile: runeGlassShellPath, encoding: .utf8)
        let themeSource = try String(contentsOfFile: runeThemePalettePath, encoding: .utf8)
        let themePresentationSource = try String(contentsOfFile: runeThemePresentationPath, encoding: .utf8)
        let manifestTextSource = try String(contentsOfFile: appKitManifestTextViewPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("appearanceTheme"))
        XCTAssertTrue(settingsSource.contains("appearanceThemeDefault = \"native\""))
        XCTAssertTrue(settingsSource.contains("appearanceRecentThemes"))
        XCTAssertTrue(settingsSource.contains("appearanceRecentThemeLimit = 12"))
        XCTAssertTrue(settingsSource.contains("recordRuneAppearanceTheme"))
        XCTAssertTrue(settingsSource.contains("normalizedAppearanceRecentThemes"))

        XCTAssertTrue(themeSource.contains("enum RuneAppearanceTheme"))
        XCTAssertTrue(themeSource.contains("case aurora"))
        XCTAssertTrue(themeSource.contains("case graphiteBlue"))
        XCTAssertTrue(themeSource.contains("case emberGlass"))
        XCTAssertTrue(themeSource.contains("case mossTerminal"))
        XCTAssertTrue(themeSource.contains("case fjord"))
        XCTAssertTrue(themeSource.contains("case paper"))
        XCTAssertTrue(themeSource.contains("case daylight"))
        XCTAssertTrue(themeSource.contains("case contrastDark"))
        XCTAssertTrue(themeSource.contains("case contrastLight"))
        XCTAssertTrue(themeSource.contains("Contrast Dark"))
        XCTAssertTrue(themeSource.contains("Contrast Light"))
        XCTAssertTrue(themeSource.contains("Rune theme"))
        XCTAssertTrue(themeSource.contains("RuneZedThemeDecoder"))
        XCTAssertTrue(themeSource.contains("Custom theme"))
        XCTAssertFalse(themeSource.contains("Zed-format JSON"))
        XCTAssertFalse(themeSource.contains("VS Code"))
        XCTAssertTrue(preferencesSource.contains("case themes"))
        // Settings panes are the native toolbar tabs of a settings window.
        XCTAssertTrue(preferencesSource.contains("TabView(selection: $selectedPane)"))
        XCTAssertTrue(preferencesSource.contains("case .themes: themesSettingsForm"))
        XCTAssertTrue(preferencesSource.contains("private var themesSettingsForm: some View"))
        XCTAssertTrue(preferencesSource.contains("struct RuneThemeSelectorCard"))
        XCTAssertTrue(preferencesSource.contains("settingsSection(settingsString(.settingsChooseTheme))"))
        XCTAssertTrue(preferencesSource.contains("Text(settingsString(.settingsRecentThemes))"))
        XCTAssertTrue(preferencesSource.contains("Text(settingsString(.settingsCurrentValue, [\"value\": selectedAppearanceTheme.localizedTitle(interfaceLanguage)]))"))
        XCTAssertTrue(preferencesSource.contains("private var recentAppearanceThemes: [RuneResolvedTheme]"))
        XCTAssertTrue(preferencesSource.contains("private var olderAppearanceThemes: [RuneResolvedTheme]"))
        XCTAssertTrue(preferencesSource.contains("private var themeGridColumns: [GridItem]"))
        XCTAssertTrue(preferencesSource.contains("return [GridItem(.flexible(minimum: 220), spacing: RuneSpacing.sm)]"))
        XCTAssertTrue(preferencesSource.contains("LazyVGrid("))
        XCTAssertTrue(preferencesSource.contains("columns: themeGridColumns"))
        XCTAssertTrue(preferencesSource.contains("RuneThemeSelectorCard("))
        XCTAssertTrue(preferencesSource.contains("private var themeOverflowMenu: some View"))
        XCTAssertTrue(preferencesSource.contains("RuneSettingsMenuLabel("))
        XCTAssertTrue(preferencesSource.contains("title: settingsString(.settingsMoreThemes)"))
        XCTAssertTrue(preferencesSource.contains("width: RuneSettingsMetrics.compactMenuControlWidth"))
        XCTAssertTrue(preferencesSource.contains("private var customThemeActions: some View"))
        XCTAssertTrue(preferencesSource.contains("Label(settingsString(.settingsNewTheme), systemImage: \"doc.badge.plus\")"))
        XCTAssertTrue(preferencesSource.contains(".accessibilityLabel(settingsString(.settingsCreateThemeTemplate))"))
        XCTAssertFalse(preferencesSource.contains("Label(\"Create Template\", systemImage: \"doc.badge.plus\")"))
        XCTAssertTrue(preferencesSource.contains("Label(settingsString(.settingsOpenFolder), systemImage: \"folder\")"))
        XCTAssertTrue(preferencesSource.contains("Label(settingsString(.reload), systemImage: \"arrow.clockwise\")"))
        XCTAssertTrue(preferencesSource.contains("private var customThemeMoreMenu: some View"))
        XCTAssertTrue(preferencesSource.contains("Label(settingsString(.settingsOpenThemeFolder), systemImage: \"folder\")"))
        XCTAssertTrue(preferencesSource.contains("Label(settingsString(.settingsReloadThemes), systemImage: \"arrow.clockwise\")"))
        XCTAssertTrue(preferencesSource.contains("private var displayThemesDirectoryPath: String"))
        XCTAssertTrue(preferencesSource.contains("return \"~\" + String(path.dropFirst(homePath.count))"))
        XCTAssertFalse(preferencesSource.contains("RuneThemePickerLabel"))
        XCTAssertFalse(preferencesSource.contains("themePickerMenu"))
        XCTAssertFalse(preferencesSource.contains("customThemeManagementMenu"))
        XCTAssertTrue(preferencesSource.contains("private var swatches: some View"))
        XCTAssertTrue(preferencesSource.contains("swatch(palette.accentFill)"))
        XCTAssertTrue(preferencesSource.contains("selectAppearanceTheme(theme.id)"))
        XCTAssertTrue(preferencesSource.contains("private func reloadAppearanceThemes()"))
        XCTAssertTrue(preferencesSource.contains("if !availableIDs.contains(appearanceThemeRaw)"))
        XCTAssertTrue(preferencesSource.contains("selectAppearanceTheme(RuneSettingsKeys.appearanceThemeDefault)"))
        XCTAssertTrue(preferencesSource.contains("RuneThemePresentation(theme: theme)"))
        XCTAssertTrue(preferencesSource.contains("RuneThemePresentation(theme: theme).menuSymbol"))
        XCTAssertTrue(themePresentationSource.contains("struct RuneThemePresentation"))
        XCTAssertTrue(themePresentationSource.contains("appearanceSymbol = \"circle.lefthalf.filled\""))
        XCTAssertTrue(themePresentationSource.contains("menuSymbol = \"circle.lefthalf.filled\""))
        XCTAssertTrue(preferencesSource.contains("UserDefaults.standard.recordRuneAppearanceTheme"))
        XCTAssertTrue(preferencesSource.contains("refreshRecentAppearanceThemes(recordSelectedTheme: true)"))
        XCTAssertFalse(preferencesSource.contains("RuneThemePreview"))
        XCTAssertTrue(preferencesSource.contains("SettingsHelpButton("))
        XCTAssertTrue(preferencesSource.contains("private func revealThemeTemplate()"))
        XCTAssertTrue(preferencesSource.contains("RuneThemeCatalog.writeUserThemeTemplate()"))
        XCTAssertTrue(themeSource.contains("static func writeUserThemeTemplate() -> URL"))
        XCTAssertTrue(themeSource.contains("rune-theme-template.json"))
        XCTAssertTrue(preferencesSource.contains("RuneThemeCatalog.availableThemes()"))
        XCTAssertTrue(preferencesSource.contains("RuneSettingsMetrics.rowMinHeight"))
        XCTAssertFalse(preferencesSource.contains("Drop compatible theme files"))
        XCTAssertFalse(preferencesSource.contains("Zed JSON themes"))
        XCTAssertFalse(preferencesSource.contains("Zed-format custom themes"))
        XCTAssertFalse(preferencesSource.contains("VS Code"))

        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.appearanceTheme)"))
        XCTAssertTrue(preferencesSource.contains("Menu {"))
        XCTAssertTrue(preferencesSource.contains("appearanceThemeRaw = themeID"))
        XCTAssertTrue(preferencesSource.contains("RuneToolbarMenu(fillsWidth: true)"))
        XCTAssertTrue(themeSource.contains("RuneAppearanceTheme.allCases.map(\\.resolvedTheme) + userThemes()"))
        XCTAssertTrue(preferencesSource.contains(".runeAppearanceTheme(selectedAppearanceTheme)"))

        XCTAssertTrue(rootSource.contains("appearanceThemeRaw = string(RuneSettingsKeys.appearanceTheme"))
        XCTAssertTrue(rootSource.contains(".runeAppearanceTheme(activeAppearanceTheme)"))

        XCTAssertTrue(themeSource.contains("RuneThemePaletteEnvironmentKey"))
        XCTAssertTrue(themeSource.contains("RuneResolvedThemeEnvironmentKey"))
        XCTAssertTrue(themeSource.contains("runeThemePalette"))
        XCTAssertTrue(themeSource.contains("runeResolvedTheme"))
        XCTAssertTrue(themeSource.contains("RuneAppearanceWindowConfigurator"))
        XCTAssertTrue(themeSource.contains("RuneAppearanceWindowConfigurator(theme: theme).id(theme.id)"))
        XCTAssertTrue(themeSource.contains("invalidateWindowChrome(window)"))
        XCTAssertTrue(themeSource.contains("window.viewsNeedDisplay = true"))
        XCTAssertTrue(themeSource.contains("markNeedsDisplay(contentView)"))
        XCTAssertTrue(themeSource.contains("DispatchQueue.main.async"))
        XCTAssertTrue(themeSource.contains("window.appearance = nil"))
        XCTAssertTrue(themeSource.contains("window.contentView?.appearance = nil"))
        XCTAssertTrue(themeSource.contains("window.backgroundColor = .windowBackgroundColor"))
        XCTAssertTrue(themeSource.contains(".preferredColorScheme(theme.preferredColorScheme)"))
        XCTAssertTrue(themeSource.contains(".foregroundStyle(palette?.foreground"))
        XCTAssertTrue(themeSource.contains("selectionFill"))
        XCTAssertTrue(themeSource.contains("secondaryText"))
        XCTAssertTrue(designSource.contains("kind.fill(theme: resolvedTheme)"))
        XCTAssertTrue(designSource.contains("@Environment(\\.runeThemePalette)"))
        XCTAssertTrue(designSource.contains("@Environment(\\.runeResolvedTheme)"))
        XCTAssertTrue(glassSource.contains("@Environment(\\.runeResolvedTheme)"))
        XCTAssertTrue(manifestTextSource.contains("@Environment(\\.runeResolvedTheme)"))
        XCTAssertTrue(manifestTextSource.contains("ManifestPalette.resolved(manifestTheme)"))
        XCTAssertTrue(manifestTextSource.contains("storage.addAttributes(issue.attributes(palette: manifestPalette), range: range)"))
    }

    func testZedThemeJSONCanBeLoadedAsRuneTheme() throws {
        let tempDirectory = FileManager.default.temporaryDirectory
            .appendingPathComponent("RuneThemeCatalogTests-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: tempDirectory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: tempDirectory) }

        let themeJSON = """
        {
          "$schema": "https://zed.dev/schema/themes/v0.2.0.json",
          "name": "Example Family",
          "author": "Example",
          "themes": [
            {
              "name": "Example Dark",
              "appearance": "dark",
              "style": {
                "background": "#101820ff",
                "panel.background": "#182431ff",
                "surface.background": "#182431ff",
                "element.background": "#1e2c3aff",
                "element.selected": "#294866ff",
                "border": "#40576eff",
                "border.variant": "#34485cff",
                "text": "#f4f8fbff",
                "text.muted": "#b6c4d1ff",
                "text.placeholder": "#8ea0adff",
                "text.accent": "#6bb7f7ff",
                "editor.background": "#0d141cff",
                "editor.foreground": "#e7edf3ff",
                "success": "#7ee6a8ff",
                "warning": "#ffd166ff",
                "error": "#ff7a9aff",
                "info": "#8bd3ffff",
                "syntax": {
                  "property": { "color": "#8bd3ffff" },
                  "string": { "color": "#7ee6a8ff" },
                  "number": { "color": "#ffd166ff" },
                  "boolean": { "color": "#c59cffff" },
                  "comment": { "color": "#8ea0adff" },
                  "keyword": { "color": "#ff9ac8ff" },
                  "type": { "color": "#80e6d6ff" }
                }
              }
            }
          ]
        }
        """
        try themeJSON.write(to: tempDirectory.appendingPathComponent("example.json"), atomically: true, encoding: .utf8)

        let themes = RuneThemeCatalog.loadZedThemes(from: tempDirectory)
        XCTAssertEqual(themes.count, 1)
        let theme = try XCTUnwrap(themes.first)
        XCTAssertEqual(theme.id, "zed:example:example-dark")
        XCTAssertEqual(theme.title, "Example Dark")
        XCTAssertEqual(theme.sourceSummary, "Custom theme")
        XCTAssertEqual(theme.preferredColorScheme, .dark)
        XCTAssertNotNil(theme.palette)
        XCTAssertGreaterThanOrEqual(RuneThemeContrast.ratio(.runeHex(try XCTUnwrap(theme.appKitPalette?.accent)), over: NSColor(try XCTUnwrap(theme.palette).panel)), 4.5)
        XCTAssertGreaterThanOrEqual(RuneThemeContrast.ratio(.runeHex(try XCTUnwrap(theme.appKitPalette?.danger)), over: NSColor(try XCTUnwrap(theme.palette).panel)), 4.5)
        XCTAssertEqual(theme.syntaxPalette?.key, "#8bd3ffff")
        XCTAssertNil(theme.builtin)
    }

    func testPreferencesExposeWriteAndRollbackSafetySettings() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()
        let kubeClientSource = try String(contentsOfFile: kubernetesClientPath, encoding: .utf8)
        let restClientSource = try String(contentsOfFile: kubernetesRESTClientPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("writeSafetyRequireApplyDryRun"))
        XCTAssertTrue(settingsSource.contains("writeSafetyRequireRolloutDryRun"))
        XCTAssertTrue(settingsSource.contains("writeSafetyRequireHelmDryRun"))
        XCTAssertTrue(settingsSource.contains("writeSafetyShowRollbackPlan"))
        XCTAssertTrue(settingsSource.contains("writeSafetyRequireCopyableCommand"))
        XCTAssertTrue(settingsSource.contains("writeSafetyRequirePostActionVerification"))
        XCTAssertTrue(settingsSource.contains("writeSafetyRequireProductionSecondConfirmation"))
        XCTAssertTrue(settingsSource.contains("writeSafetyShowDestructiveCommandsInCommandPalette"))
        XCTAssertTrue(settingsSource.contains("writeSafetyShowDestructiveCommandsInCommandPalette: false"))
        XCTAssertTrue(preferencesSource.contains("case safety"))
        XCTAssertTrue(preferencesSource.contains("settingsSection(settingsString(.settingsWriteSafety))"))
        XCTAssertTrue(preferencesSource.contains("settingsSection(settingsString(.settingsRollbackSafety))"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.writeSafetyRequireApplyDryRun)"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.writeSafetyShowDestructiveCommandsInCommandPalette)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsPaletteDestructiveCommands)"))
        XCTAssertTrue(preferencesSource.contains("help: settingsString(.settingsPaletteDestructiveCommandsHelp)"))
        XCTAssertTrue(RuneLanguage.english.text(.settingsPaletteDestructiveCommandsHelp).contains("opens Rune's write confirmation; it never writes directly"))
        XCTAssertTrue(rootViewSource.contains("showsCopyCommandAction: !viewModel.pendingWriteActionKubectlCommand.isEmpty"))
        XCTAssertTrue(viewModelSource.contains("runeWriteSafetyRequireRolloutDryRun"))
        XCTAssertTrue(viewModelSource.contains("case deleteSelectedResource"))
        XCTAssertTrue(viewModelSource.contains("guard UserDefaults.standard.runeWriteSafetyShowDestructiveCommandsInCommandPalette else { return }"))
        XCTAssertTrue(viewModelSource.contains("requestDeleteSelectedResource()"))
        XCTAssertTrue(viewModelSource.contains("pendingRollbackPlan"))
        XCTAssertTrue(viewModelSource.contains("requestHelmRollback(revision:"))
        XCTAssertTrue(viewModelSource.contains("helmCommandRunner.rollback"))
        XCTAssertTrue(viewModelSource.contains("text(.writeHelmRollbackDryRunAccepted)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestHelmRollback(revision: entry.revision)"))
        XCTAssertTrue(kubeClientSource.contains("dryRunRollbackDeploymentRollout"))
        XCTAssertTrue(restClientSource.contains("func prepareDeploymentRollback("))
        XCTAssertTrue(restClientSource.contains("func executeDeploymentRollback("))
        XCTAssertTrue(restClientSource.contains("body: plan.patch"))
        XCTAssertTrue(viewModelSource.contains("executeDeploymentRollback(plan, from: scope.kubeConfigSources, dryRun: true)"))
        XCTAssertTrue(viewModelSource.contains("executeDeploymentRollback(plan, from: scope.kubeConfigSources, dryRun: false)"))
        XCTAssertTrue(restClientSource.contains("dryRun=All"))
    }

    func testPreferencesExposeGlobalManagedFieldsDisplaySetting() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let describeSource = try String(contentsOfFile: resourceDescribeInspectorViewPath, encoding: .utf8)
        let yamlSource = try String(contentsOfFile: resourceYAMLInspectorViewPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("hideManagedFieldsByDefault"))
        XCTAssertTrue(settingsSource.contains("runeHideManagedFieldsByDefault"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.hideManagedFieldsByDefault)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsHideManagedFieldsByDefault)"))
        XCTAssertTrue(describeSource.contains("@RuneSetting(RuneSettingsKeys.hideManagedFieldsByDefault)"))
        XCTAssertTrue(yamlSource.contains("@RuneSetting(RuneSettingsKeys.hideManagedFieldsByDefault)"))
    }

    func testPreferencesExposeSimpleModeForLightweightInterface() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let describeSource = try String(contentsOfFile: resourceDescribeInspectorViewPath, encoding: .utf8)
        let yamlSource = try String(contentsOfFile: resourceYAMLInspectorViewPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()
        let compactRootSource = rootViewSource.filter { !$0.isWhitespace }

        XCTAssertTrue(settingsSource.contains("simpleMode"))
        XCTAssertTrue(settingsSource.contains("runeSimpleMode"))
        XCTAssertTrue(settingsSource.contains("simpleMode: false"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.simpleMode) private var simpleMode = false"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsSimpleMode)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsSimpleModeManagedFieldsNote)"))
        XCTAssertTrue(preferencesSource.contains("if simpleMode"))
        XCTAssertTrue(describeSource.contains("@RuneSetting(RuneSettingsKeys.simpleMode) private var simpleMode = false"))
        XCTAssertTrue(describeSource.contains("let effectiveHidesManagedFields = simpleMode || hidesManagedFields"))
        XCTAssertTrue(describeSource.contains("if !simpleMode"))
        XCTAssertTrue(yamlSource.contains("@RuneSetting(RuneSettingsKeys.simpleMode) private var simpleMode = false"))
        XCTAssertTrue(yamlSource.contains("let effectiveHidesManagedFields = simpleMode || hidesManagedFields"))
        XCTAssertTrue(yamlSource.contains("!simpleMode && filteredYAML.removedBlockCount > 0"))
        XCTAssertTrue(rootViewSource.contains("simpleMode = bool(RuneSettingsKeys.simpleMode, fallback.simpleMode)"))
        XCTAssertTrue(rootViewSource.contains("var simpleMode = false"))
        XCTAssertTrue(compactRootSource.contains("if!simpleMode{OverviewClusterSignalsPanelView("))
        XCTAssertTrue(compactRootSource.contains("if!simpleMode{OverviewRecentEventsPanelView("))
        XCTAssertTrue(compactRootSource.contains("case.events:returnOverviewCardPresentation("))
        XCTAssertTrue(rootViewSource.contains("if !simpleMode {\n            modules.append(.events)"))
        XCTAssertTrue(compactRootSource.contains("if!simpleMode{authDoctorPanel"))
        XCTAssertTrue(rootViewSource.contains("guard !simpleMode else { return false }"))
        XCTAssertTrue(rootViewSource.contains("guard !simpleMode else { return }"))
        XCTAssertTrue(rootViewSource.contains("if !simpleMode {\n                    RuneToolbarMenu {\n                        Button(appString(.saveBundle))"))
        XCTAssertTrue(rootViewSource.contains("if !simpleMode {") && rootViewSource.contains("viewModel.runAuthDoctor()"))
        XCTAssertTrue(rootViewSource.contains("if !simpleMode {\n                RBACCanISimulatorPanel(viewModel: viewModel)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.setHelmBrowserResourceFamily(tab.resourceListFamily)"))
        XCTAssertTrue(rootViewSource.contains("let shouldOfferReplicaSetHistoryLoad = simpleMode && relatedReplicaSets.isEmpty"))
        XCTAssertTrue(rootViewSource.contains("viewModel.refreshReplicaSetsForCurrentNamespace()"))
        XCTAssertTrue(rootViewSource.contains("viewModel.state.selectedSection != .terminal"))
        XCTAssertTrue(viewModelSource.contains("if !UserDefaults.standard.runeSimpleMode {\n                    self.runAuthDoctor()"))
        XCTAssertTrue(viewModelSource.contains("static func forSelection(section: RuneSection, kind: KubeResourceKind, simpleMode: Bool = false)"))
        XCTAssertTrue(viewModelSource.contains("if !simpleMode {\n                plan.events = true"))
        XCTAssertTrue(viewModelSource.contains("if !simpleMode {\n                    plan.replicaSets = true"))
        XCTAssertTrue(viewModelSource.contains("if simpleMode {\n                switch kind"))
        XCTAssertTrue(viewModelSource.contains("} else {\n                plan.serviceAccounts = true\n                plan.rbacRoles = true"))
        XCTAssertTrue(viewModelSource.contains("if simpleMode {\n                cancellationFamilies.insert(helmBrowserResourceFamily)"))
        XCTAssertTrue(viewModelSource.contains("if simpleMode {\n                    let requestedFamily = helmBrowserResourceFamily"))
        XCTAssertTrue(viewModelSource.contains("if try await loadSelectedHelmBrowserResource(\n                        family: requestedFamily"))
        XCTAssertTrue(viewModelSource.contains("} else {\n                    do {\n                        try await loadHelmReleases("))
        XCTAssertTrue(viewModelSource.contains("if await loadOperatorResources("))
        XCTAssertTrue(viewModelSource.contains("public func refreshReplicaSetsForCurrentNamespace()"))
    }

    func testPreferencesExposeHoverTooltipSetting() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let clusterSignalsSource = try String(contentsOfFile: overviewClusterSignalsPanelViewPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("showHoverTooltips"))
        XCTAssertTrue(settingsSource.contains("runeShowHoverTooltips"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.showHoverTooltips)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsShowHoverTooltips)"))
        XCTAssertTrue(rootViewSource.contains("showHoverTooltips = bool(RuneSettingsKeys.showHoverTooltips"))
        XCTAssertTrue(clusterSignalsSource.contains("@RuneSetting(RuneSettingsKeys.showHoverTooltips)"))
        XCTAssertTrue(rootViewSource.contains(".runeHelp("))
        XCTAssertTrue(clusterSignalsSource.contains(".runeHelp("))
    }

    func testPreferencesExposeSharedResourceTableScrollEdgeGlowSetting() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let tableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("showResourceTableScrollEdgeGlow"))
        XCTAssertTrue(settingsSource.contains("runeShowResourceTableScrollEdgeGlow"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.showResourceTableScrollEdgeGlow)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsShowResourceTableScrollEdgeGlow)"))
        XCTAssertEqual(
            tableSource.components(
                separatedBy: "@RuneSetting(RuneSettingsKeys.showResourceTableScrollEdgeGlow)"
            ).count - 1,
            7
        )
        XCTAssertEqual(
            tableSource.components(
                separatedBy: "RuneAppKitResourceTableHost.configureHorizontalOverflowEdgeGlow("
            ).count - 1,
            14
        )
    }

    func testPreferencesExposeConfiguredExportDestinationSettings() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let logsSource = try String(contentsOfFile: resourceLogsInspectorViewPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.exportFolderDisplayName) private var exportFolderDisplayName"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.exportTextOpenerBundleIdentifier) private var exportTextOpenerBundleIdentifier"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.exportArchiveOpenerBundleIdentifier) private var exportArchiveOpenerBundleIdentifier"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.exportUsesPrivacySafeFilenames) private var exportUsesPrivacySafeFilenames"))
        XCTAssertTrue(preferencesSource.contains("settingsSection(settingsString(.settingsExportDestination))"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsPrivacySafeExportFilenames)"))
        XCTAssertTrue(preferencesSource.contains("private func chooseExportFolder()"))
        XCTAssertTrue(preferencesSource.contains("url.bookmarkData("))
        XCTAssertTrue(preferencesSource.contains("options: [.withSecurityScope]"))
        XCTAssertTrue(preferencesSource.contains("private func chooseExportOpener(for kind: ConfiguredExportFileKind)"))
        XCTAssertTrue(preferencesSource.contains("Bundle(url: url)?.bundleIdentifier"))
        XCTAssertTrue(preferencesSource.contains("ExportOpenerRecommendation(appName: \"Inkline\", kind: .plainText)"))
        XCTAssertTrue(preferencesSource.contains("appName: \"QuikZip\""))
        XCTAssertTrue(preferencesSource.contains("private var exportFolderMenu: some View"))
        XCTAssertTrue(preferencesSource.contains("exportOpenerMenu(inklineRecommendation)"))
        XCTAssertTrue(preferencesSource.contains("exportOpenerMenu(quikZipRecommendation)"))
        XCTAssertTrue(preferencesSource.contains("private func exportOpenerMenu(_ recommendation: ExportOpenerRecommendation)"))
        XCTAssertTrue(preferencesSource.contains("Label(settingsString(.settingsChooseApplication), systemImage: \"plus.app\")"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsSystemDefault)"))
        XCTAssertTrue(preferencesSource.contains("recommendation.kind == .plainText ? .settingsTextExportOpener : .settingsArchiveExportOpener"))
        XCTAssertTrue(preferencesSource.contains("private func refreshDetectedExportOpeners()"))
        XCTAssertTrue(preferencesSource.contains("private func discoverRecommendedExportOpener("))
        XCTAssertTrue(preferencesSource.contains("private func applicationURL(named appName: String) -> URL?"))
        XCTAssertTrue(preferencesSource.contains("private func workspaceApplicationURLs(named appName: String, filename: String) -> [URL]"))
        XCTAssertTrue(preferencesSource.contains("FileManager.default.urls("))
        XCTAssertFalse(preferencesSource.contains("Text opener bundle ID"))
        XCTAssertFalse(preferencesSource.contains("Archive opener bundle ID"))
        XCTAssertFalse(preferencesSource.contains("recommendedBundleIdentifier"))
        XCTAssertFalse(preferencesSource.contains("Button(\"Use "))
        XCTAssertTrue(logsSource.contains("Label(t(.logsCurrentLogs), systemImage: \"doc.text\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveToExportFolder), systemImage: \"folder\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveAndOpen), systemImage: \"arrow.up.right.square\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveAsDots), systemImage: \"doc.zipper\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveAsDots), systemImage: \"archivebox\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveAsDots), systemImage: \"shippingbox\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveToExportFolder), systemImage: \"folder.badge.plus\")"))
        XCTAssertTrue(logsSource.contains("Label(t(.logsSaveAndOpen), systemImage: \"archivebox\")"))
        XCTAssertTrue(logsSource.contains("t(.exportVisibleResultsZip)"))
        XCTAssertTrue(logsSource.contains("t(.exportFullUnfilteredZip)"))
        XCTAssertTrue(logsSource.contains("t(.exportAllPodsFullZip)"))
        XCTAssertTrue(rootViewSource.contains("Button(appString(.exportJSON))"))
        XCTAssertTrue(rootViewSource.contains("Button(appString(.saveJSONToExportFolder))"))
        XCTAssertTrue(rootViewSource.contains("Button(appString(.saveJSONAndOpen))"))
        XCTAssertTrue(rootViewSource.contains("Label(appString(.exportFullLogsZipToExportFolder), systemImage: \"folder.badge.plus\")"))
        XCTAssertTrue(rootViewSource.contains("Label(appString(.exportFullLogsZipAndOpen), systemImage: \"archivebox\")"))
        XCTAssertTrue(rootViewSource.contains("Button(appString(.savePodLogsZipToExportFolder))"))
        XCTAssertTrue(rootViewSource.contains("Button(appString(.savePodLogsZipAndOpen))"))
        XCTAssertTrue(viewModelSource.contains("public func saveCurrentLogsToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveVisibleLogsZipToExportFolder(visibleText: String, openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveCurrentLogsZipToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveAllPodsLogsZipToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveSelectedPodLogsZipToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveDeploymentPodLogsZipToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveActiveTerminalTranscriptToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveAllTerminalTranscriptsZipToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveCurrentResourceYAMLToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveCurrentResourceDescribeToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveVisibleWriteAuditLogToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("public func saveSupportBundleToExportFolder(openAfterSave: Bool)"))
        XCTAssertTrue(viewModelSource.contains("configuredExporter.save("))
    }

    func testPreferencesExposeGeneralLastAppStatePersistenceSetting() throws {
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(settingsSource.contains("saveLastAppState"))
        XCTAssertTrue(settingsSource.contains("runeSaveLastAppState"))
        XCTAssertTrue(settingsSource.contains("persistTerminalWorkspaceState"))
        XCTAssertTrue(settingsSource.contains("runePersistTerminalWorkspaceState"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.saveLastAppState)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsSaveLastAppState)"))
        XCTAssertTrue(preferencesSource.contains("help: settingsString(.settingsSaveLastAppStateHelp)"))
        XCTAssertEqual(RuneLanguage.english.text(.settingsSaveLastAppState), "Save last app state")
        XCTAssertTrue(RuneLanguage.english.text(.settingsSaveLastAppStateHelp).contains("Search text, log output, YAML drafts, transcripts, and commands are not saved."))
        XCTAssertTrue(rootViewSource.contains("saveLastAppState = bool(RuneSettingsKeys.saveLastAppState"))
        XCTAssertTrue(rootViewSource.contains("restoreTerminalWorkspaceStateIfNeeded()"))
        XCTAssertTrue(rootViewSource.contains("persistTerminalWorkspaceStateIfNeeded()"))
        XCTAssertFalse(rootViewSource.contains("JSONTerminalWorkspaceStateStore()"))
        XCTAssertTrue(viewModelSource.contains("loadPersistedTerminalWorkspaceState()"))
        XCTAssertTrue(viewModelSource.contains("persistTerminalWorkspaceState("))
    }

    func testTerminalLogTabsExposeFavoriteToggle() throws {
        let logsSource = try String(contentsOfFile: terminalLogTabBarPath, encoding: .utf8)
        let logsInspectorSource = try String(contentsOfFile: resourceLogsInspectorViewPath, encoding: .utf8)
        let rootViewSource = try RuneRootViewSource.text()

        XCTAssertTrue(logsSource.contains("let onToggleFavoriteTab: (String) -> Void"))
        XCTAssertTrue(logsSource.contains("onToggleFavoriteTab(tab.id)"))
        XCTAssertTrue(logsSource.contains("tab.isFavorite ? .terminalUnpinTab : .terminalPinTab"))
        XCTAssertFalse(logsInspectorSource.contains("struct TerminalLogTabBar: View"))
        XCTAssertTrue(rootViewSource.contains("onToggleFavoriteTab: toggleFavoriteTerminalLogTab"))
        XCTAssertTrue(rootViewSource.contains("func toggleFavoriteTerminalLogTab"))
        XCTAssertTrue(rootViewSource.contains("viewModel.toggleFavoriteResource(kind: .pod, namespace: tab.namespace, name: tab.podName)"))
    }

    func testTerminalFontSizePreferenceScalesInterfaceWithoutLosingExactEditorPointSize() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let textViewSource = try String(contentsOfFile: appKitManifestTextViewPath, encoding: .utf8)
        let shellSource = try String(contentsOfFile: terminalShellPanelViewPath, encoding: .utf8)

        XCTAssertTrue(rootViewSource.contains("var configuredAppFontSize: Double { preferences.values.terminalFontSize }"))
        XCTAssertTrue(rootViewSource.contains("terminalFontSize = double(RuneSettingsKeys.terminalFontSize"))
        XCTAssertTrue(rootViewSource.contains(".runeInterfaceTypography("))
        XCTAssertTrue(rootViewSource.contains("configuredFontSize: configuredAppFontSize"))
        XCTAssertTrue(rootViewSource.contains(".runeInterfaceFont(weight: .medium)"))
        XCTAssertFalse(rootViewSource.contains(".dynamicTypeSize(interfaceDynamicTypeSize)"))
        XCTAssertTrue(preferencesSource.contains(".runeInterfaceTypography("))
        XCTAssertTrue(preferencesSource.contains("configuredFontSize: terminalFontSize"))
        XCTAssertTrue(preferencesSource.contains("struct RuneSettingsMenuLabel: View"))
        XCTAssertTrue(preferencesSource.contains(".runeInterfaceFont(weight: .medium)"))
        XCTAssertFalse(preferencesSource.contains(".dynamicTypeSize(preferencesDynamicTypeSize)"))
        XCTAssertTrue(textViewSource.contains("@RuneSetting(RuneSettingsKeys.terminalFontSize)"))
        XCTAssertTrue(textViewSource.contains("fontSize: clampedFontSize"))
        XCTAssertTrue(textViewSource.contains("NSFont.monospacedSystemFont(ofSize: configuredFontSize"))
        XCTAssertTrue(shellSource.contains("@RuneSetting(RuneSettingsKeys.terminalFontSize)"))
        XCTAssertTrue(shellSource.contains("fontSize: terminalFontSize"))
    }

    func testResourceInspectorsUseOverviewStyleInformationRows() throws {
        let source = try RuneRootViewSource.text()

        let overviewDetails = try functionBlock(
            named: "var overviewDetails: some View {",
            endingBefore: "var workloadDetails",
            in: source
        )
        // The context is the title and the mode is the pill, so no fact row repeats them.
        XCTAssertFalse(overviewDetails.contains("inspectorInfoRow(\"Context\""))
        XCTAssertTrue(overviewDetails.contains("RuneBadge("))
        XCTAssertTrue(overviewDetails.contains("inspectorActionButtonRow"))

        let podOverview = try functionBlock(
            named: "func podOverviewSection",
            endingBefore: "func podOverviewRow",
            in: source
        )
        let podCoreInfo = try functionBlock(
            named: "func podInspectorCoreInfo",
            endingBefore: "func podOverviewRow",
            in: source
        )
        // Facts are one grid on Overview; status is the header pill and the
        // namespace is in the subtitle, so neither repeats as a row.
        XCTAssertTrue(podCoreInfo.contains("RuneFactGrid(appString(.status))"))
        XCTAssertFalse(podCoreInfo.contains("inspectorInfoRow(\"Namespace\""))
        XCTAssertFalse(podCoreInfo.contains("inspectorInfoRow(appString(.status)"))
        XCTAssertTrue(podOverview.contains("podInspectorCoreInfo(pod)"))
        XCTAssertTrue(podOverview.contains("RuneInspectorInfoRow(appString(.containers)"))
        XCTAssertFalse(podOverview.contains("inspectorInsetCard"))
        XCTAssertFalse(podOverview.contains(".runeInsetCard()"))

        let deploymentOverview = try functionBlock(
            named: "func deploymentOverviewSection",
            endingBefore: "func inspectorEmptyState",
            in: source
        )
        let deploymentStatus = try functionBlock(
            named: "func deploymentInspectorStatus",
            endingBefore: "var deploymentInspectorActions",
            in: source
        )
        let deploymentActions = try functionBlock(
            named: "var deploymentInspectorActions",
            endingBefore: "func isHistoricalDeploymentReplicaSet",
            in: source
        )
        // The replica state is the header pill.
        XCTAssertTrue(deploymentStatus.contains("RuneInspectorStatus(deploymentReplicaStatusText(deployment), tone: tone)"))
        XCTAssertTrue(deploymentActions.contains("Button(appString(.exportPodLogsZip))"))
        XCTAssertTrue(deploymentActions.contains("viewModel.saveDeploymentPodLogsZip()"))
        XCTAssertFalse(deploymentOverview.contains("inspectorInsetCard"))
        XCTAssertFalse(deploymentOverview.contains(".runeInsetCard()"))

        let viewModelSource = try RuneAppViewModelSource.text()
        XCTAssertTrue(viewModelSource.contains("public func saveDeploymentPodLogsZip()"))
        XCTAssertTrue(viewModelSource.contains("let pods = try await self.kubeClient.podsForDeployment"))
        XCTAssertTrue(viewModelSource.contains("baseName = \"deployment-\\(deployment.name)-pod-logs\""))
        XCTAssertTrue(viewModelSource.contains("fullPodLogsZipData("))

        let serviceDetails = try functionBlock(
            named: "var serviceDetails: some View {",
            endingBefore: "var eventDetails",
            in: source
        )
        let serviceCoreInfo = try functionBlock(
            named: "func serviceInspectorCoreInfo",
            endingBefore: "var serviceInspectorActions",
            in: source
        )
        XCTAssertTrue(serviceCoreInfo.contains("RuneFactGrid(appString(.details))"))
        XCTAssertFalse(serviceCoreInfo.contains("inspectorInfoRow(\"Namespace\""))
        XCTAssertTrue(serviceCoreInfo.contains("inspectorInfoRow(appString(.resourceType)"))
        XCTAssertTrue(serviceCoreInfo.contains("inspectorInfoRow(appString(.clusterIP)"))
        XCTAssertTrue(serviceDetails.contains("serviceInspectorActions"))
        XCTAssertFalse(serviceDetails.contains("inspectorInsetCard"))
        XCTAssertFalse(serviceDetails.contains(".runeInsetCard()"))
    }

    func testDetailPaneClipsSectionContentToRoundedShell() throws {
        let source = try RuneRootViewSource.text()
        let detailPane = try functionBlock(
            named: "var detailPane: some View {",
            endingBefore: "var overviewDetails",
            in: source
        )

        XCTAssertTrue(detailPane.contains("RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous)"))
        XCTAssertTrue(detailPane.contains(".fill(panelFill)"))
        XCTAssertTrue(detailPane.contains(".clipShape(RoundedRectangle(cornerRadius: RuneUILayoutMetrics.paneShellCornerRadius, style: .continuous))"))
        XCTAssertTrue(detailPane.contains(".strokeBorder(Color(nsColor: .separatorColor).opacity(0.28), lineWidth: 1)"))
    }

    func testSplitResizeHandleUsesFixedAffordanceCenteredByColumnOverlay() throws {
        let source = try RuneRootViewSource.text()
        let handle = try functionBlock(
            named: "var splitColumnResizeHandle: some View {",
            endingBefore: "var productionBanner",
            in: source
        )

        XCTAssertTrue(handle.contains("if showSplitResizeHandles {"))
        XCTAssertFalse(handle.contains("Color.clear"))
        XCTAssertFalse(handle.contains(".frame(maxHeight: .infinity)"))
        XCTAssertTrue(handle.contains(".frame(width: 4, height: 44)"))
        XCTAssertTrue(handle.contains(".frame(width: 14, height: 44)"))
        XCTAssertFalse(handle.contains("Spacer(minLength: 0)"))
    }

    func testPodResourceListNameColumnIsResizableAndPersisted() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("layoutPodNameColumnWidth"))
        XCTAssertTrue(rootViewSource.contains("podNameColumnWidth = double(RuneSettingsKeys.layoutPodNameColumnWidth"))
        XCTAssertTrue(rootViewSource.contains("defaults.set(width, forKey: RuneSettingsKeys.layoutPodNameColumnWidth)"))
        XCTAssertTrue(rootViewSource.contains("podNameColumnWidth"))
        XCTAssertFalse(rootViewSource.contains("setLivePodNameColumnWidth"))
        XCTAssertFalse(rootViewSource.contains("podNameColumnResizeTranslation"))
        XCTAssertFalse(rootViewSource.contains("private var podNameColumnResizeHandle"))
        XCTAssertFalse(rootViewSource.contains("isHoveringPodNameColumnResizeHandle"))
        XCTAssertTrue(rootViewSource.contains("commitPodNameColumnWidth"))
        XCTAssertTrue(rootViewSource.contains("AppKitPodTableView("))
        XCTAssertTrue(rootViewSource.contains("onNameColumnWidthChanged: commitPodNameColumnWidth"))
        XCTAssertTrue(rootViewSource.contains("canApplyClusterMutations: viewModel.canApplyClusterMutations"))
        XCTAssertTrue(appKitPodTableSource.contains("NSTableView"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableStyle.apply(to: tableView, allowsColumnResizing: true)"))
        XCTAssertTrue(appKitPodTableSource.contains("columnAutoresizingStyle = .noColumnAutoresizing"))
        XCTAssertTrue(appKitPodTableSource.contains("selectionHighlightStyle = .none"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableRowView"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableHeaderCell"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceStatusPillView"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableStyle.apply(to:"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.rowSizeStyle = .medium"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.focusRingType = .none"))
        XCTAssertTrue(appKitPodTableSource.contains("headerCell.configure("))
        XCTAssertTrue(appKitPodTableSource.contains("reservesSortIndicator: column.sortColumn != nil"))
        XCTAssertTrue(appKitPodTableSource.contains("let trailingInset = RuneAppKitResourceTableStyle.contentTrailingInset"))
        XCTAssertTrue(appKitPodTableSource.contains("+ (reservesSortIndicator ? RuneAppKitResourceListLayout.sortIndicatorSize.width + RuneAppKitResourceTableStyle.sortIndicatorGap : 0)"))
        XCTAssertTrue(appKitPodTableSource.contains("NSImage.Name(parent.sortAscending ? \"NSAscendingSortIndicator\" : \"NSDescendingSortIndicator\")"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableTheme.resolved(for: controlView).headerText"))
        XCTAssertTrue(appKitPodTableSource.contains("label.centerYAnchor.constraint(equalTo: centerYAnchor)"))
        XCTAssertTrue(appKitPodTableSource.contains("drawSortIndicator(\n                            ascending:"))
        XCTAssertTrue(appKitPodTableSource.contains("active: headerCell.isSorted"))
        XCTAssertTrue(appKitPodTableSource.contains("resetColumnWidth(_ columnID: String)"))
        XCTAssertTrue(appKitPodTableSource.contains("event.clickCount == 2"))
        XCTAssertTrue(appKitPodTableSource.contains("drawColumnDivider"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneUILayoutMetrics.compactGlyphCornerRadius"))
        XCTAssertTrue(appKitPodTableSource.contains("tableTheme.rowFill"))
        XCTAssertTrue(appKitPodTableSource.contains("selectedRowFill: nativeSelectedRowFill"))
        XCTAssertTrue(appKitPodTableSource.contains("func commitUserColumnResize(_ notification: Notification)"))
        XCTAssertFalse(
            appKitPodTableSource.contains("func tableViewColumnDidResize"),
            "AppKit also sends that delegate callback for its own resizes; only the header's drag commit may store a width."
        )
        XCTAssertTrue(appKitPodTableSource.contains("DispatchQueue.main.asyncAfter(deadline: .now() + 0.18"))
        XCTAssertTrue(appKitPodTableSource.contains("column.resizingMask = isUserResizable ? .userResizingMask : []"))
        XCTAssertTrue(appKitPodTableSource.contains("column.sortDescriptorPrototype = NSSortDescriptor(key: sortColumn.rawValue, ascending: true)"))
        XCTAssertTrue(appKitPodTableSource.contains("lineBreakMode: .byTruncatingMiddle"))
        XCTAssertTrue(appKitPodTableSource.contains("isEnabled: parent.canApplyClusterMutations"))
        XCTAssertFalse(appKitPodTableSource.contains("tableView.setIndicatorImage(parent.sortAscending"))
        XCTAssertFalse(appKitPodTableSource.contains("super.draw(dirtyRect)"))
        XCTAssertFalse(appKitPodTableSource.contains("DragGesture"))
    }

    func testResourceListColumnsUseNativeResizablePolicyAndPersistWidths() throws {
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(appKitPodTableSource.contains("private final class RuneAppKitColumnWidthStore"))
        XCTAssertTrue(appKitPodTableSource.contains("static let shared = RuneAppKitColumnWidthStore()"))
        XCTAssertTrue(appKitPodTableSource.contains("private let keyPrefix = \"rune.settings.layout.resourceColumnWidths.\""))
        XCTAssertTrue(appKitPodTableSource.contains("func width(tableID: String, columnID: String) -> CGFloat?"))
        XCTAssertTrue(appKitPodTableSource.contains("func setWidth(_ width: CGFloat, tableID: String, columnID: String)"))
        XCTAssertTrue(appKitPodTableSource.contains("func removeWidth(tableID: String, columnID: String)"))
        XCTAssertTrue(appKitPodTableSource.contains("var resizableColumnIdentifiers: Set<String> = []"))
        XCTAssertTrue(appKitPodTableSource.contains("headerView.resizableColumnIdentifiers = resizableColumnIdentifiers"))
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "resizableColumnIdentifiers: Set(").count - 1, 7)
        XCTAssertTrue(appKitPodTableSource.contains("column.resizingMask = isUserResizable ? .userResizingMask : []"))
        XCTAssertTrue(appKitPodTableSource.contains("func commitUserColumnResize(_ notification: Notification)"))
        XCTAssertFalse(
            appKitPodTableSource.contains("func tableViewColumnDidResize"),
            "AppKit also sends that delegate callback for its own resizes; only the header's drag commit may store a width."
        )
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitColumnWidthStore.shared.setWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitColumnWidthStore.shared.removeWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("isUserResizable"))
        XCTAssertTrue(appKitPodTableSource.contains("case .selection, .favorite: return false"))
        XCTAssertTrue(appKitPodTableSource.contains("case .favorite: return false"))
        XCTAssertTrue(appKitPodTableSource.contains("case .replicas: return RuneAppKitResourceListLayout.deploymentReplicaColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .type: return RuneAppKitResourceListLayout.serviceTypeColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("genericPrimaryMinimumColumnWidth: CGFloat = 128"))
        XCTAssertTrue(appKitPodTableSource.contains("genericSecondaryMinimumColumnWidth: CGFloat = 128"))
        XCTAssertTrue(appKitPodTableSource.contains("genericNamespaceMinimumColumnWidth: CGFloat = 120"))
        XCTAssertTrue(appKitPodTableSource.contains("case .primary:\n            return RuneAppKitResourceListLayout.genericPrimaryMinimumColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .secondary:\n            return RuneAppKitResourceListLayout.genericSecondaryMinimumColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .namespace:\n            return RuneAppKitResourceListLayout.genericNamespaceMinimumColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("private var applyGeneration = 0"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneLiveScrollActivity.shared.performWhenIdle(owner: self) { [weak self, weak tableView] in"))
        XCTAssertTrue(appKitPodTableSource.contains("generation == self.applyGeneration"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceColumnResizeNotificationGate.withSuppressedNotifications(for: tableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("private func synchronizeResourceTableSortDescriptors("))
        XCTAssertFalse(appKitPodTableSource.contains("column.resizingMask = self == .name ? .userResizingMask : []"))
        XCTAssertFalse(appKitPodTableSource.contains("column.resizingMask = self == .name ? .autoresizingMask : []"))
        XCTAssertFalse(appKitPodTableSource.contains("resizableColumnIdentifier: String?"))
    }

    func testResourceColumnResizeUsesSingleSynchronizedDragPipeline() throws {
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(appKitPodTableSource.contains("private func trackColumnResize(_ column: NSTableColumn, from event: NSEvent)"))
        XCTAssertTrue(appKitPodTableSource.contains("applySynchronizedResourceColumnResize(proposedWidth, for: column, in: tableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView, updatesVisibleCellsImmediately: false)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceColumnResizeNotificationGate.withSuppressedNotifications(for: tableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("if isSuppressedSynchronizedResourceColumnResize(notification) { return }"))
        XCTAssertTrue(appKitPodTableSource.contains("static func synchronizeVisibleResizeFrames(on tableView: NSTableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("func latestResizeEvent(startingWith event: NSEvent) -> NSEvent"))
        XCTAssertTrue(appKitPodTableSource.contains("onColumnResizeCommitted?(column)"))
        XCTAssertFalse(appKitPodTableSource.contains("isPreviewingColumnResize"))
        XCTAssertFalse(appKitPodTableSource.contains("resizePreviewRenderedWidth"))
        XCTAssertFalse(appKitPodTableSource.contains("updateRenderedTableWidthPreview"))
        XCTAssertFalse(appKitPodTableSource.contains("synchronizeVisibleResizePreviewGeometry"))
        XCTAssertFalse(appKitPodTableSource.contains("applyImmediateResourceColumnResizePreviewIfNeeded"))
    }

    func testSplitPaneVisibilityIsRestoredFromDefaults() throws {
        let viewModelSource = try RuneAppViewModelSource.text()
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)

        XCTAssertTrue(settingsSource.contains("layoutSidebarVisible"))
        XCTAssertTrue(settingsSource.contains("layoutDetailPaneVisible"))
        XCTAssertTrue(settingsSource.contains("runeLayoutSidebarVisible"))
        XCTAssertTrue(settingsSource.contains("runeLayoutDetailPaneVisible"))
        XCTAssertTrue(viewModelSource.contains("@Published public var isSidebarVisible: Bool"))
        XCTAssertTrue(viewModelSource.contains("@Published public var isDetailPaneVisible: Bool"))
        XCTAssertTrue(viewModelSource.contains("UserDefaults.standard.runeLayoutSidebarVisible"))
        XCTAssertTrue(viewModelSource.contains("UserDefaults.standard.runeLayoutDetailPaneVisible"))
        XCTAssertTrue(viewModelSource.contains("UserDefaults.standard.runeLayoutSidebarVisible = isSidebarVisible"))
        XCTAssertTrue(viewModelSource.contains("UserDefaults.standard.runeLayoutDetailPaneVisible = isDetailPaneVisible"))
    }

    func testAppKitResourceTablesUseSharedNativeTableStyle() throws {
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(appKitPodTableSource.contains("enum RuneAppKitResourceTableStyle"))
        XCTAssertTrue(appKitPodTableSource.contains("static let headerHeight: CGFloat = 24"))
        XCTAssertTrue(appKitPodTableSource.contains("static let rowHeight: CGFloat = 34"))
        XCTAssertTrue(appKitPodTableSource.contains("static let rowGap: CGFloat = 0"))
        XCTAssertTrue(appKitPodTableSource.contains("static let rowHorizontalInset: CGFloat = 0"))
        XCTAssertTrue(appKitPodTableSource.contains("static let contentLeadingInset: CGFloat = 10"))
        XCTAssertTrue(appKitPodTableSource.contains("static let contentTrailingInset: CGFloat = 10"))
        XCTAssertTrue(appKitPodTableSource.contains("static let sortIndicatorGap: CGFloat = 4"))
        XCTAssertTrue(appKitPodTableSource.contains("static let actionColumnTrailingPadding = RuneAppKitResourceListLayout.viewportTrailingPadding"))
        XCTAssertTrue(appKitPodTableSource.contains("headerView.horizontalInset = rowHorizontalInset"))
        XCTAssertTrue(appKitPodTableSource.contains("headerView.frame = NSRect(x: 0, y: 0, width: 0, height: headerHeight)"))
        XCTAssertTrue(appKitPodTableSource.contains("let headerSize = NSSize(width: tableWidth, height: headerHeight)"))
        XCTAssertTrue(appKitPodTableSource.contains("return max(minimumContentWidth, viewportWidth.rounded(.toNearestOrAwayFromZero))"))
        XCTAssertTrue(appKitPodTableSource.contains("final class RuneAppKitResourceListScrollView: RuneScrollView"))
        XCTAssertTrue(appKitPodTableSource.contains("override func setFrameSize(_ newSize: NSSize)"))
        XCTAssertTrue(appKitPodTableSource.contains("override func setBoundsSize(_ newSize: NSSize)"))
        XCTAssertTrue(appKitPodTableSource.contains("override func viewWillStartLiveResize()"))
        XCTAssertTrue(appKitPodTableSource.contains("override func viewDidEndLiveResize()"))
        XCTAssertTrue(appKitPodTableSource.contains("fileprivate private(set) var isSendingVisibleWidthChange = false"))
        XCTAssertTrue(appKitPodTableSource.contains("guard !isSendingVisibleWidthChange else { return }"))
        XCTAssertTrue(appKitPodTableSource.contains("private enum RuneAppKitResourceTableHost"))
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "RuneAppKitResourceTableHost.make(").count - 1, 7)
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "let scrollView = RuneAppKitResourceListScrollView()").count - 1, 1)
        XCTAssertEqual(
            appKitPodTableSource.components(
                separatedBy: "final class RuneAppKitResourceTableView: NSTableView"
            ).count - 1,
            1
        )
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "override func menu(for event: NSEvent)").count - 1, 3, "the rows, the header and its columns button")
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "override func keyDown(with event: NSEvent)").count - 1, 1)
        XCTAssertTrue(appKitPodTableSource.contains("private struct RuneAppKitResourceTableTheme"))
        XCTAssertTrue(appKitPodTableSource.contains("let headerFill: NSColor"))
        XCTAssertTrue(appKitPodTableSource.contains("headerFill: .controlBackgroundColor"))
        XCTAssertTrue(appKitPodTableSource.contains("headerFill: NSColor.runeHex(row)"))
        XCTAssertTrue(appKitPodTableSource.contains("private func drawHeaderBackground(in dirtyRect: NSRect)"))
        XCTAssertTrue(appKitPodTableSource.contains("roundedRect: rect"))
        XCTAssertTrue(appKitPodTableSource.contains("xRadius: RuneUILayoutMetrics.compactGlyphCornerRadius"))
        XCTAssertFalse(appKitPodTableSource.contains("RuneAppearanceTheme.resolved(UserDefaults.standard.string(forKey: RuneSettingsKeys.appearanceTheme)"))
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "@Environment(\\.runeResolvedTheme)").count - 1, 7)
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "RuneAppKitResourceTableHost.invalidateTheme(in: scrollView, resolvedTheme: resolvedTheme)").count - 1, 14)
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableRowView(horizontalInset: RuneAppKitResourceTableStyle.rowHorizontalInset)"))
        XCTAssertEqual(appKitPodTableSource.components(separatedBy: "RuneAppKitResourceTableStyle.apply(to: tableView").count - 1, 1)
        XCTAssertFalse(appKitPodTableSource.contains("usesAlternatingRowBackgroundColors = false\n        tableView.backgroundColor = .clear\n        tableView.gridStyleMask = []\n        tableView.headerView"))
        XCTAssertTrue(appKitPodTableSource.contains("lineBreakMode: NSLineBreakMode = .byTruncatingTail"))
    }

    func testPodNameColumnWidthIsClampedToUsableRange() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let layout = try functionBlock(
            named: "enum PodTableLayout {",
            endingBefore: "enum RuneRootKeyboardPane",
            in: rootViewSource
        )

        XCTAssertTrue(layout.contains("nameColumnMinimumWidth"))
        XCTAssertTrue(layout.contains("nameColumnMaximumWidth"))
        XCTAssertTrue(layout.contains("clampedNameColumnWidth"))
        XCTAssertTrue(layout.contains("width.rounded(.toNearestOrAwayFromZero)"))
        XCTAssertTrue(layout.contains("min(nameColumnMaximumWidth, max(nameColumnMinimumWidth, pixelAlignedWidth))"))
        XCTAssertTrue(layout.contains("nameColumnDefaultWidth: CGFloat = 260"))
        XCTAssertTrue(layout.contains("nameColumnMinimumWidth: CGFloat = 104"))
        XCTAssertTrue(layout.contains("cpuWidth: CGFloat = 70"))
        XCTAssertTrue(layout.contains("memoryWidth: CGFloat = 80"))
        XCTAssertTrue(layout.contains("shareWidth: CGFloat = 76"))
        XCTAssertTrue(layout.contains("restartsWidth: CGFloat = 100"))
        XCTAssertTrue(layout.contains("ageWidth: CGFloat = 74"))
        XCTAssertTrue(layout.contains("statusTextWidth: CGFloat = 94"))
        XCTAssertTrue(layout.contains("favoriteColumnWidth: CGFloat = 34"))
        XCTAssertTrue(layout.contains("defaultAppKitTableWidth"))
        XCTAssertTrue(layout.contains("+ nameColumnDefaultWidth"))
    }

    func testPodNameColumnHeaderAndRowsShareSelectionGutterForResizeAlignment() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)
        let layout = try functionBlock(
            named: "enum PodTableLayout {",
            endingBefore: "enum RuneRootKeyboardPane",
            in: rootViewSource
        )
        let workloadsPane = try functionBlock(
            named: "var workloadsPane: some View",
            endingBefore: "var networkingPane",
            in: rootViewSource
        )

        XCTAssertTrue(layout.contains("selectionColumnWidth"))
        XCTAssertTrue(layout.contains("+ selectionColumnWidth"))
        XCTAssertTrue(layout.contains("headerHorizontalInset: CGFloat = rowHorizontalPadding"))
        XCTAssertTrue(layout.contains("nameColumnFrameWidth"))
        XCTAssertTrue(layout.contains("metricsColumnGroupWidth"))
        XCTAssertTrue(workloadsPane.contains("AppKitPodTableView("))
        XCTAssertTrue(workloadsPane.contains("nameColumnWidth: podNameColumnWidth"))
        XCTAssertFalse(workloadsPane.contains("pinnedViews: [.sectionHeaders]"))
        XCTAssertTrue(appKitPodTableSource.contains("case selection"))
        XCTAssertTrue(appKitPodTableSource.contains("case name"))
        XCTAssertTrue(appKitPodTableSource.contains("case cpu"))
        XCTAssertTrue(appKitPodTableSource.contains("case memory"))
        XCTAssertTrue(appKitPodTableSource.contains("case restarts"))
        XCTAssertTrue(appKitPodTableSource.contains("case age"))
        XCTAssertTrue(appKitPodTableSource.contains("case status"))
        XCTAssertTrue(appKitPodTableSource.contains("case favorite"))
        XCTAssertTrue(appKitPodTableSource.contains("case .selection: return PodTableLayout.selectionColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .name: return PodTableLayout.clampedNameColumnWidth(nameColumnWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("case .cpu: return PodTableLayout.cpuWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .memory: return PodTableLayout.memoryWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .restarts: return PodTableLayout.restartsWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .age: return PodTableLayout.ageWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .status: return PodTableLayout.statusTotalWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("case .favorite: return PodTableLayout.favoriteColumnWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("return resourceTablePillCell("))
        XCTAssertTrue(appKitPodTableSource.contains("layer?.masksToBounds = true"))
        XCTAssertTrue(appKitPodTableSource.contains("widthAnchor.constraint(greaterThanOrEqualToConstant: minimumWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("static func podColumnWidths("))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.minimumHeaderColumnWidth(title: title, reservesSortIndicator: true)"))
        XCTAssertTrue(appKitPodTableSource.contains("case .cpu: return 160"))
        XCTAssertTrue(appKitPodTableSource.contains("case .memory: return 180"))
        XCTAssertTrue(appKitPodTableSource.contains("case .restarts: return 180"))
        XCTAssertTrue(appKitPodTableSource.contains("case .age: return 140"))
        XCTAssertTrue(appKitPodTableSource.contains("case .status: return 240"))
        XCTAssertTrue(appKitPodTableSource.contains("return resourceTableFavoriteCell("))
        XCTAssertTrue(appKitPodTableSource.contains("@objc private func toggleFavoriteButton"))
        XCTAssertTrue(appKitPodTableSource.contains("static let rowGap: CGFloat = 0"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.intercellSpacing = NSSize(width: 0, height: rowGap)"))
        XCTAssertTrue(appKitPodTableSource.contains("x: bounds.minX + horizontalInset"))
        XCTAssertFalse(appKitPodTableSource.contains("drawInterior(withFrame: cellFrame.insetBy(dx: 4, dy: 0)"))
    }

    func testResourceContextMenusExposeOperationalCopyActions() throws {
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyPodName)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyNamespace)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyContainerNames)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyImages)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyLabels)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyOwnerReference)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyNodeName)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyPodIP)"))

        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyDeploymentName)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopySelector)"))

        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyServiceName)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyClusterIP)"))
        XCTAssertTrue(appKitPodTableSource.contains("copyLabelSelector"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyPrimaryDetail)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopySecondaryDetail)"))
        XCTAssertTrue(appKitPodTableSource.contains("resource.ownerReferencesLine"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyObjectKind)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyFamily)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyKind)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuCopyStatus)"))
    }

    func testConfigMapInspectorExposesFocusedEditAction() throws {
        let rootViewSource = try RuneRootViewSource.text()

        XCTAssertTrue(rootViewSource.contains("Button(appString(.editConfigMapYAML))"))
        XCTAssertTrue(rootViewSource.contains("resource.kind == .configMap"))
        XCTAssertTrue(rootViewSource.contains("genericResourceManifestTab = .yaml"))
        XCTAssertTrue(rootViewSource.contains("yamlManifestIsEditing = resolvedManifestInlineEditorImplementation.supportsInlineEditing"))
    }

    func testSidebarContextListIsAConstrainedScrollableRegion() async throws {
        let state = RuneAppState()
        state.setContexts((1...80).map { KubeContext(name: String(format: "cluster-%03d", $0)) })
        state.setNamespaces(["default"])
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())

        let host = NSHostingController(
            rootView: RuneRootView(
                viewModel: viewModel,
                onLayoutSnapshotChange: nil,
                debugDisableBootstrap: true
            )
            .frame(width: 980, height: 520)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 980, height: 520),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        defer { RuneTestWindow.close(window) }

        try await settle(window: window)

        guard let scrollView = findConstrainedOverflowingScrollView(in: host.view) else {
            return XCTFail("Expected sidebar context list to render as a constrained overflowing scroll view")
        }

        let documentHeight = scrollView.documentView?.frame.height ?? 0
        let viewportHeight = scrollView.contentView.bounds.height
        XCTAssertGreaterThan(documentHeight, viewportHeight + 400, "Long context lists should overflow inside the sidebar scroll view")
        XCTAssertLessThan(viewportHeight, 360, "Context scroll view should be constrained by sidebar chrome instead of expanding to full content height")

        scrollView.contentView.scroll(to: NSPoint(x: 0, y: min(240, documentHeight - viewportHeight)))
        scrollView.reflectScrolledClipView(scrollView.contentView)
        try await settle(window: window)

        XCTAssertGreaterThan(scrollView.contentView.bounds.origin.y, 0, "Sidebar context list should scroll downward")
    }

    func testPrimaryScrollViewsDeclareFlexibleHeightFrames() throws {
        let source = try RuneRootViewSource.text()

        XCTAssertTrue(source.contains(".accessibilityIdentifier(\"rune.sidebar.contexts.scroll\")"))
        XCTAssertTrue(source.contains(".frame(minHeight: 80, maxHeight: .infinity, alignment: .topLeading)"))
        XCTAssertTrue(source.contains("LazyVStack(alignment: .leading, spacing: RuneSpacing.hairline)"))
        XCTAssertTrue(source.contains("VStack(alignment: .leading, spacing: RuneSpacing.hairline)"))
        XCTAssertTrue(source.contains("Text(section.localizedTitle(appString))"))
        XCTAssertTrue(source.contains("Text(\"⌘\" + String(section.commandShortcut))"))
        XCTAssertFalse(source.contains("localizedTitle(appString) + \"    ⌘\""))
    }

    func testPortForwardRowsExposeBrowserActionOnlyWhenActive() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let terminalViewSource = try String(contentsOfFile: resourceTerminalInspectorViewPath, encoding: .utf8)
        let portForwardPanelSource = try String(contentsOfFile: terminalPortForwardPanelViewPath, encoding: .utf8)

        XCTAssertTrue(rootViewSource.contains("if session.status == .active, session.browserURL != nil"))
        XCTAssertTrue(rootViewSource.contains("Label(appString(.portForwardOpenInBrowser), systemImage: \"safari\")"))
        XCTAssertTrue(rootViewSource.contains("viewModel.openPortForwardInBrowser(session)"))
        XCTAssertTrue(rootViewSource.contains("onOpenPortForwardInBrowser: { session in"))
        XCTAssertTrue(rootViewSource.contains("onStopPortForward: { session in"))
        XCTAssertTrue(rootViewSource.contains("viewModel.stopPortForward(session)"))

        XCTAssertTrue(terminalViewSource.contains("let onOpenPortForwardInBrowser: (PortForwardSession) -> Void"))
        XCTAssertTrue(terminalViewSource.contains("let onStopPortForward: (PortForwardSession) -> Void"))
        XCTAssertTrue(terminalViewSource.contains("let onRetryPortForward: (PortForwardSession) -> Void"))
        XCTAssertTrue(terminalViewSource.contains("let onClearPortForward: (PortForwardSession) -> Void"))
        XCTAssertTrue(portForwardPanelSource.contains("language.text(.portForwardClearInactive)"))
        XCTAssertTrue(portForwardPanelSource.contains("Label(language.text(.retry), systemImage: \"arrow.clockwise\")"))
        XCTAssertTrue(portForwardPanelSource.contains("onClearPortForward(session)"))
        XCTAssertTrue(portForwardPanelSource.contains("if session.status == .active, session.browserURL != nil"))
        XCTAssertTrue(portForwardPanelSource.contains("PortForwardPrimaryActionButton("))
        XCTAssertTrue(portForwardPanelSource.contains("Label(language.text(.portForwardOpenInBrowser), systemImage: \"safari\")"))
        XCTAssertTrue(portForwardPanelSource.contains("onOpenPortForwardInBrowser(session)"))
        XCTAssertTrue(portForwardPanelSource.contains("onStop: onStopPortForward"))
        XCTAssertFalse(portForwardPanelSource.contains("stopButton(session)"))
    }

    func testPodBulkSelectionUsesSharedNativeSelectionComponents() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let designSource = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(rootViewSource.contains("RuneBulkSelectionBar("))
        XCTAssertTrue(appKitPodTableSource.contains("resourceTableCheckboxCell("))
        XCTAssertTrue(appKitPodTableSource.contains("private final class RuneAppKitCheckboxCell: NSView"))
        XCTAssertTrue(appKitPodTableSource.contains("checkbox.setButtonType(.switch)"))
        XCTAssertTrue(rootViewSource.contains("genericResourceBulkSelectionControls"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestDeleteSelectedGenericResources()"))
        XCTAssertTrue(rootViewSource.contains("Label(appString(.exportMenu), systemImage: \"square.and.arrow.up\")"))
        XCTAssertTrue(rootViewSource.contains("Menu {"))
        XCTAssertTrue(designSource.contains("struct RuneBulkSelectionBar"))
        XCTAssertFalse(designSource.contains("struct RuneSelectionCheckboxButton"))
        XCTAssertFalse(designSource.contains("struct RuneInspectorSection"))
        XCTAssertFalse(designSource.contains("func runeEditorCard"))
        XCTAssertFalse(designSource.contains("func runeListRowCard"))
        XCTAssertTrue(designSource.contains("allVisibleSelected ? .bulkDeselectVisible : .bulkSelectVisible"))
        XCTAssertTrue(designSource.contains("allVisibleSelected ? .bulkDeselectAllVisibleHelp : .bulkSelectAllVisibleHelp"))
        XCTAssertFalse(designSource.contains("visible pods"))
    }

    func testEmptyKubernetesWorkspaceUsesOneFocusedOnboardingBranch() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let onboardingSource = try String(contentsOfFile: kubernetesConnectionOnboardingViewPath, encoding: .utf8)
        let sidebarBlock = try functionBlock(
            named: "var sidebar: some View",
            endingBefore: "func sectionRow",
            in: rootViewSource
        )
        let contentHeaderBlock = try functionBlock(
            named: "var contentHeader: some View",
            endingBefore: "var showsResourceFilterControls",
            in: rootViewSource
        )
        let overviewBlock = try functionBlock(
            named: "var overviewPane: some View",
            endingBefore: "var workloadsPane",
            in: rootViewSource
        )

        XCTAssertEqual(
            rootViewSource.components(separatedBy: "KubernetesConnectionOnboardingView(").count - 1,
            1,
            "The empty workspace should have one connection entry point instead of repeating import controls."
        )
        XCTAssertFalse(sidebarBlock.contains("No kubeconfigs loaded"))
        XCTAssertFalse(sidebarBlock.contains("Rune discovers kubeconfig files automatically"))
        XCTAssertEqual(
            sidebarBlock.components(separatedBy: "addClusterButton").count - 1,
            1,
            "The sidebar should keep one compact Add Cluster affordance."
        )
        XCTAssertFalse(contentHeaderBlock.contains("Button(\"Import Kubeconfig…\")"))
        XCTAssertFalse(contentHeaderBlock.contains("Button(\"Command Palette\")"))

        guard let emptyBranchStart = overviewBlock.range(of: "if !hasAvailableKubernetesContexts"),
              let onboardingStart = overviewBlock.range(
                of: "KubernetesConnectionOnboardingView(",
                range: emptyBranchStart.upperBound..<overviewBlock.endIndex
              ),
              let connectedBranchStart = overviewBlock.range(
                of: "} else {",
                range: onboardingStart.upperBound..<overviewBlock.endIndex
              ) else {
            XCTFail("Overview should explicitly separate empty onboarding from connected-cluster content.")
            return
        }

        let emptyBranch = String(overviewBlock[emptyBranchStart.lowerBound..<connectedBranchStart.lowerBound])
        let connectedBranch = String(overviewBlock[connectedBranchStart.upperBound...])
        XCTAssertTrue(emptyBranch.contains("KubernetesConnectionOnboardingView("))
        XCTAssertFalse(emptyBranch.contains("overviewStatusBanner"))
        XCTAssertFalse(emptyBranch.contains("authDoctorPanel"))
        XCTAssertFalse(emptyBranch.contains("OverviewStatCard("))
        XCTAssertTrue(connectedBranch.contains("overviewStatusBanner"))
        XCTAssertTrue(connectedBranch.contains("authDoctorPanel"))
        XCTAssertTrue(connectedBranch.contains("overviewStatCard(module: module, index: index)"))

        XCTAssertTrue(
            onboardingSource.contains("@Binding var favoriteImportedContexts: Bool")
                || onboardingSource.contains("let favoriteImportedContexts: Binding<Bool>")
        )
        XCTAssertTrue(onboardingSource.contains("let onImportFile: () -> Void"))
        XCTAssertTrue(onboardingSource.contains("let onPaste: () -> Void"))
        XCTAssertTrue(onboardingSource.contains("let onImportFolder: () -> Void"))
        XCTAssertTrue(onboardingSource.contains("let onUseDefault: () -> Void"))
        XCTAssertTrue(onboardingSource.contains("let onShowMoreOptions: () -> Void"))
        XCTAssertEqual(
            onboardingSource.components(separatedBy: ".buttonStyle(RuneToolbarButtonStyle(isProminent: true))").count - 1,
            1,
            "Import should be the single visually primary onboarding action."
        )
        XCTAssertTrue(onboardingSource.contains(".keyboardShortcut(.defaultAction)"))
        XCTAssertTrue(
            onboardingSource.contains("GridItem(.adaptive") || onboardingSource.contains("ViewThatFits(in: .horizontal)"),
            "Secondary connection paths should adapt instead of compressing at compact widths."
        )
    }

    @MainActor
    func testKubernetesConnectionOnboardingAdaptsBetweenCompactAndDefaultWidths() {
        func fittingHeight(width: CGFloat) -> CGFloat {
            let host = NSHostingView(
                rootView: KubernetesConnectionOnboardingView(
                    favoriteImportedContexts: .constant(false),
                    onImportFile: {},
                    onPaste: {},
                    onImportFolder: {},
                    onUseDefault: {},
                    onShowMoreOptions: {}
                )
                .frame(width: width)
            )
            host.layoutSubtreeIfNeeded()
            let size = host.fittingSize
            XCTAssertEqual(size.width, width, accuracy: 1)
            XCTAssertGreaterThan(size.height, 130)
            XCTAssertLessThan(size.height, 520, "Onboarding should remain focused without excessive empty space.")
            return size.height
        }

        let compactHeight = fittingHeight(width: 360)
        let defaultHeight = fittingHeight(width: 700)
        XCTAssertGreaterThan(
            compactHeight,
            defaultHeight + 20,
            "Secondary paths should wrap vertically at compact width instead of shrinking labels."
        )
    }

    func testGlobalErrorsRenderAsContentNoticesWithIndependentDismissAction() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let designSource = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)

        guard let contentPaneStart = rootViewSource.range(of: "var contentPane: some View {"),
              let contentHeaderStart = rootViewSource.range(of: "var contentHeader: some View {", range: contentPaneStart.upperBound..<rootViewSource.endIndex),
              let detailPaneStart = rootViewSource.range(of: "var detailPane: some View {"),
              let overviewDetailsStart = rootViewSource.range(of: "var overviewDetails: some View {", range: detailPaneStart.upperBound..<rootViewSource.endIndex)
        else {
            XCTFail("Could not locate content and detail pane blocks")
            return
        }

        let contentPaneBlock = String(rootViewSource[contentPaneStart.lowerBound..<contentHeaderStart.lowerBound])
        let detailPaneBlock = String(rootViewSource[detailPaneStart.lowerBound..<overviewDetailsStart.lowerBound])
        XCTAssertTrue(contentPaneBlock.contains("RuneNoticeBanner("))
        XCTAssertTrue(contentPaneBlock.contains("notice: notice"))
        XCTAssertTrue(contentPaneBlock.contains("viewModel.state.activeNotice"))
        XCTAssertFalse(contentPaneBlock.contains("Text(error)"))
        XCTAssertFalse(contentPaneBlock.contains(".foregroundStyle(.red)"))
        XCTAssertFalse(detailPaneBlock.contains("RuneNoticeBanner"))
        XCTAssertFalse(detailPaneBlock.contains("viewModel.state.activeNotice"))
        XCTAssertTrue(designSource.contains("struct RuneNoticeBanner"))

        let noticeBlock = try functionBlock(
            named: "struct RuneNoticeBanner: View",
            endingBefore: "private var symbolName: String",
            in: designSource
        )
        XCTAssertTrue(noticeBlock.contains("RuneIconButton("))
        XCTAssertTrue(noticeBlock.contains("language.text(.noticeDismissLabel)"))
        XCTAssertTrue(noticeBlock.contains("action: onDismiss"))
        XCTAssertTrue(
            noticeBlock.contains(".accessibilityElement(children: .contain)"),
            "Combining the banner accessibility tree hides its independent Dismiss control."
        )
    }

    func testTerminalSectionRefreshLoadsPodsForShellAndPortForwardSelectors() throws {
        let viewModelSource = try RuneAppViewModelSource.text()

        guard let terminalCase = viewModelSource.range(of: "case .terminal:"),
              let helmCase = viewModelSource.range(of: "case .helm:", range: terminalCase.upperBound..<viewModelSource.endIndex)
        else {
            XCTFail("Could not locate terminal snapshot load plan in RuneAppViewModel.swift")
            return
        }

        let terminalPlanBlock = String(viewModelSource[terminalCase.lowerBound..<helmCase.lowerBound])
        XCTAssertTrue(
            terminalPlanBlock.contains("plan.pods = true"),
            "Terminal refreshes must load pods directly; otherwise context/namespace switches can leave shell and port-forward selectors empty until the user visits Workloads."
        )
    }

    func testReadOnlyTextModulesResetScrollWhenExternalContentChanges() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let textViewSource = try String(contentsOfFile: appKitManifestTextViewPath, encoding: .utf8)

        XCTAssertTrue(rootViewSource.contains(".id(\"overview\")"))
        XCTAssertTrue(rootViewSource.contains(".id(\"networking:service\")"))
        XCTAssertTrue(rootViewSource.contains(".id(\"terminal\")"))
        XCTAssertTrue(rootViewSource.contains(".id(\"workloads:pods\")"))
        XCTAssertTrue(rootViewSource.contains(".id(\"\\(viewModel.state.selectedSection.rawValue):\\(viewModel.state.selectedWorkloadKind.kubernetesResourceName)\")"))
        XCTAssertFalse(rootViewSource.contains("podListIdentity"))
        XCTAssertFalse(rootViewSource.contains("genericResourceListIdentity"))
        XCTAssertTrue(textViewSource.contains("var resetScrollOnExternalChange = false"))
        XCTAssertTrue(textViewSource.contains("if resetScrollOnExternalChange"))
        XCTAssertTrue(textViewSource.contains("textView.scrollRangeToVisible(NSRange(location: 0, length: 0))"))
    }

    func testYAMLEditorHandlesTabKeyBeforeFocusTraversal() throws {
        let textViewSource = try String(contentsOfFile: appKitManifestTextViewPath, encoding: .utf8)

        XCTAssertTrue(textViewSource.contains("override func keyDown(with event: NSEvent)"))
        XCTAssertTrue(textViewSource.contains("handleYAMLTabKey(event)"))
        XCTAssertTrue(textViewSource.contains("event.keyCode == 48"))
        XCTAssertTrue(textViewSource.contains("NSEvent.addLocalMonitorForEvents(matching: .keyDown)"))
        XCTAssertTrue(textViewSource.contains("self.window?.firstResponder === self"))
        XCTAssertTrue(textViewSource.contains("insertSoftTabOrIndentSelection()"))
        XCTAssertTrue(textViewSource.contains("outdentSelectedLines()"))
    }

    func testSidebarExposesAddClusterProviderFlow() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()
        let importReviewPanelSource = try String(contentsOfFile: kubeConfigImportReviewPanelPath, encoding: .utf8)
        let importReviewSheetSource = try String(contentsOfFile: kubeConfigImportReviewSheetPath, encoding: .utf8)
        let contextSidebarRowSource = try String(contentsOfFile: contextSidebarRowPath, encoding: .utf8)
        let pickerSource = try String(contentsOfFile: kubeConfigPickerPath, encoding: .utf8)
        let kubernetesClientSource = try String(contentsOfFile: kubernetesClientPath, encoding: .utf8)
        let providerPresentationSource = try String(contentsOfFile: addClusterProviderPresentationPath, encoding: .utf8)
        let providerCredentialFieldSource = try String(contentsOfFile: addClusterProviderCredentialFieldPath, encoding: .utf8)
        let providerSheetLayoutSource = try String(contentsOfFile: (addClusterProviderCredentialFieldPath as NSString).deletingLastPathComponent + "/AddClusterProviderSheetLayout.swift", encoding: .utf8)
        let nativeContextSectionSource = try String(contentsOfFile: addClusterNativeContextSectionPath, encoding: .utf8)
        let addClusterPopoverSource = try String(contentsOfFile: addClusterPopoverViewPath, encoding: .utf8)
        guard let genericPickerStart = pickerSource.range(
            of: "public final class OpenPanelKubeConfigPicker"
        ) else {
            XCTFail("Could not locate the generic kubeconfig picker.")
            return
        }
        let genericPickerSource = String(pickerSource[genericPickerStart.lowerBound...])

        XCTAssertTrue(rootViewSource.contains("AddClusterPopoverView("))
        XCTAssertFalse(addClusterPopoverSource.contains("RuneAppViewModel"))
        XCTAssertFalse(addClusterPopoverSource.contains("viewModel"))
        XCTAssertFalse(addClusterPopoverSource.contains(".popover("))
        XCTAssertTrue(addClusterPopoverSource.contains("RuneGlassPaneSurface(role: .content)"))
        XCTAssertTrue(addClusterPopoverSource.contains("RuneSurfaceBackground(kind: .inset)"))
        XCTAssertTrue(addClusterPopoverSource.contains("RuneUILayoutMetrics.paneShellCornerRadius"))
        XCTAssertTrue(addClusterPopoverSource.contains(".frame(maxHeight: RuneUILayoutMetrics.addClusterPopoverMaxHeight)"))
        XCTAssertFalse(rootViewSource.contains(".id(addClusterPopoverLayoutID)"))
        XCTAssertTrue(rootViewSource.contains("isManualAddClusterExpanded = false"))
        XCTAssertTrue(rootViewSource.contains("viewModel.clearManualKubeConfigSecret()"))
        let popoverDismissBlock = try XCTUnwrap(
            rootViewSource.range(of: ".onChange(of: addClusterPopoverPresented)")
        )
        let providerSheetBlock = try XCTUnwrap(
            rootViewSource.range(of: "func openAddClusterProviderSheet")
        )
        XCTAssertTrue(
            rootViewSource[popoverDismissBlock.lowerBound..<providerSheetBlock.lowerBound]
                .contains("viewModel.clearManualKubeConfigSecret()")
        )
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterKubeconfigFiles)"))
        XCTAssertTrue(addClusterPopoverSource.contains("discoveryStatus"))
        XCTAssertFalse(addClusterPopoverSource.contains("Auto-detect Clusters"))
        XCTAssertFalse(addClusterPopoverSource.contains("Import Options"))
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterImportFileTile)"))
        XCTAssertEqual(addClusterPopoverSource.components(separatedBy: "title: language.text(.menuPasteKubeconfig)").count - 1, 1)
        XCTAssertTrue(rootViewSource.contains("viewModel.importKubeConfigFromPasteboard()"))
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterImportFolder)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.importKubeConfigFolder()"))
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterUseDefault)"))
        XCTAssertTrue(addClusterPopoverSource.contains("~/.kube/config"))
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterFavoriteImportedContexts)"))
        XCTAssertTrue(rootViewSource.contains("$viewModel.favoriteImportedKubeConfigContexts"))
        XCTAssertTrue(addClusterPopoverSource.contains("sectionLabel(language.text(.addClusterCloudAndLocalSection))"))
        XCTAssertTrue(addClusterPopoverSource.contains("ForEach(AddClusterProviderIdentifier.allCases)"))
        XCTAssertFalse(addClusterPopoverSource.contains("sectionLabel(\"Provider Login\")"))
        XCTAssertFalse(addClusterPopoverSource.contains("sectionLabel(\"Local Tools\")"))
        XCTAssertTrue(addClusterPopoverSource.contains("if dynamicTypeSize.isAccessibilitySize"))
        XCTAssertTrue(addClusterPopoverSource.contains("GridItem(.adaptive(minimum: 170)"))
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterManualTokenServer)"))
        XCTAssertTrue(addClusterPopoverSource.contains("AddClusterProviderCredentialField("))
        XCTAssertTrue(addClusterPopoverSource.contains("title: language.text(.addClusterFieldContextName),\n                    isRequired: true"))
        XCTAssertTrue(addClusterPopoverSource.contains("title: language.text(.addClusterFieldNamespace),\n                    isRequired: false"))
        XCTAssertTrue(addClusterPopoverSource.contains("title: language.text(.addClusterFieldBearerToken),\n                    isRequired: true"))
        XCTAssertTrue(addClusterPopoverSource.contains("rune.add-cluster.manual-field.context-name"))
        XCTAssertTrue(addClusterPopoverSource.contains("rune.add-cluster.manual-field.server-url"))
        XCTAssertTrue(addClusterPopoverSource.contains("rune.add-cluster.manual-field.namespace"))
        XCTAssertTrue(addClusterPopoverSource.contains("rune.add-cluster.manual-field.bearer-token"))
        XCTAssertTrue(addClusterPopoverSource.contains("SecureField(language.text(.addClusterRequiredTokenPlaceholder)"))
        XCTAssertTrue(addClusterPopoverSource.contains(".accessibilityLabel(language.text(.addClusterFieldBearerToken))"))
        XCTAssertTrue(addClusterPopoverSource.contains(".accessibilityHint(language.text(.addClusterRequiredFieldHint))"))
        XCTAssertFalse(addClusterPopoverSource.contains("private func manualField"))
        XCTAssertTrue(addClusterPopoverSource.contains("language.text(.addClusterAddManualTokenCluster)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.importManualTokenKubeConfig()"))
        XCTAssertTrue(addClusterPopoverSource.contains(".disabled(!canImportManualToken)"))
        XCTAssertFalse(addClusterPopoverSource.contains("KubeConfigImportReviewPanel("))
        XCTAssertTrue(addClusterPopoverSource.contains(".padding(RuneUILayoutMetrics.addClusterPopoverPadding)"))
        XCTAssertTrue(addClusterPopoverSource.contains(".frame(width: RuneUILayoutMetrics.addClusterPopoverWidth)"))
        XCTAssertFalse(rootViewSource.contains("private func addClusterQuickAction"))
        XCTAssertFalse(rootViewSource.contains("private func providerTileButton"))
        XCTAssertTrue(rootViewSource.contains(".sheet(isPresented: kubeConfigImportReviewPresentedBinding)"))
        XCTAssertTrue(rootViewSource.contains("KubeConfigImportReviewSheet("))
        XCTAssertTrue(rootViewSource.contains("KubeConfigImportReviewAggregator.aggregate(viewModel.kubeConfigImportReviews)"))
        XCTAssertTrue(rootViewSource.contains("get: { viewModel.isKubeConfigImportConfirmationPending }"))
        XCTAssertTrue(rootViewSource.contains("viewModel.cancelKubeConfigImport()"))
        XCTAssertTrue(viewModelSource.contains("public func clearKubeConfigImportReviews()"))
        XCTAssertTrue(importReviewPanelSource.contains("showsAuthDoctorAction: Bool = true"))
        XCTAssertTrue(importReviewPanelSource.contains("self.showsAuthDoctorAction = showsAuthDoctorAction"))
        XCTAssertTrue(importReviewPanelSource.contains("if showsAuthDoctorAction, reviewMode == .report {\n                runAuthDoctorButton"))
        XCTAssertTrue(importReviewSheetSource.contains("reviewMode: .preflight"))
        XCTAssertTrue(importReviewSheetSource.contains("showsAuthDoctorAction: false"))
        XCTAssertTrue(importReviewSheetSource.contains(".interactiveDismissDisabled(isCommitInProgress)"))
        XCTAssertTrue(rootViewSource.contains("metadataDrafts: viewModel.kubeConfigImportContextMetadataDrafts"))
        XCTAssertTrue(rootViewSource.contains("viewModel.setKubeConfigImportContextMetadata"))
        XCTAssertTrue(rootViewSource.contains("viewModel.contextDisplayName(for: context)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.contextSecondaryDisplayText(for: context)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.contextDisplayIconName(for: context)"))
        XCTAssertTrue(rootViewSource.contains("ContextSidebarRow("))
        XCTAssertTrue(contextSidebarRowSource.contains("struct ContextSidebarRow: View"))
        XCTAssertTrue(contextSidebarRowSource.contains("displayName == rawName ? secondaryText : \"\\(rawName) • \\(secondaryText)\""))
        XCTAssertTrue(contextSidebarRowSource.contains("isManuallyMarkedProduction ? .contextUnmarkProduction : .contextMarkAsProduction"))
        XCTAssertTrue(contextSidebarRowSource.contains("isFavorite ? \"star.fill\" : \"star\""))
        XCTAssertTrue(contextSidebarRowSource.contains("Label(language.text(.contextRemoveFromRune)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestKubeConfigContextRemoval(context)"))
        XCTAssertTrue(rootViewSource.contains("KubeConfigContextRemovalSheet("))
        XCTAssertTrue(importReviewPanelSource.contains("Text(language.text(.kubeConfigImportReviewTitle))"))
        XCTAssertTrue(importReviewPanelSource.contains("RuneDialogCloseButton(language.text(isConfirmationPending ? .kubeConfigImportCancelAccessibility : .kubeConfigImportClearReportAccessibility))"))
        XCTAssertTrue(importReviewPanelSource.contains("RuneDialogActionBar {"))
        XCTAssertTrue(importReviewPanelSource.contains("Button(language.text(.cancel), action: onCancel)"))
        XCTAssertTrue(importReviewPanelSource.contains("RuneDialogButtonLabel(language.text(isCommitInProgress ? .kubeConfigImporting : .importAction))"))
        XCTAssertTrue(importReviewPanelSource.contains(".disabled(!canConfirm || isCommitInProgress)"))
        XCTAssertTrue(importReviewPanelSource.contains(".accessibilityLabel(language.text(.kubeConfigImportSavingAccessibility))"))
        XCTAssertTrue(importReviewPanelSource.contains("doc.text.magnifyingglass"))
        XCTAssertTrue(importReviewPanelSource.contains("Text(language.text(.kubeConfigImportMetadata))"))
        XCTAssertEqual(
            importReviewPanelSource.components(separatedBy: "KubeConfigImportMetadataDraftField(").count - 1,
            5
        )
        for title in ["Alias", "Group", "ColorKey", "Icon", "Tags"] {
            XCTAssertTrue(importReviewPanelSource.contains("language.text(.kubeConfigImport\(title)),"))
        }
        XCTAssertTrue(importReviewPanelSource.contains("Text(language.text(.kubeConfigImportFullReview))"))
        XCTAssertTrue(importReviewPanelSource.contains("Text(language.text(.kubeConfigImportContextsHeading, count: review.contexts.count))"))
        XCTAssertTrue(importReviewPanelSource.contains("Text(language.text(.kubeConfigImportIssuesHeading, count: review.issues.count))"))
        XCTAssertTrue(importReviewPanelSource.contains("Text(language.text(.kubeConfigImportRedactedKubeconfig))"))
        XCTAssertTrue(importReviewPanelSource.contains("language.text(.menuRunAuthDoctor)"))
        XCTAssertTrue(importReviewPanelSource.contains("duplicateHandlingChoices"))
        XCTAssertTrue(importReviewPanelSource.contains("@Binding var duplicateHandlingChoice"))
        XCTAssertTrue(importReviewPanelSource.contains("language.text(.kubeConfigImportDuplicateHandling),\n                    selection: $duplicateHandlingChoice,"))
        XCTAssertTrue(importReviewPanelSource.contains("RuneTabBar("))
        XCTAssertTrue(rootViewSource.contains("duplicateHandlingChoice: $viewModel.kubeConfigDuplicateHandlingChoice"))
        XCTAssertTrue(importReviewPanelSource.contains("language.text(.kubeConfigImportDuplicateChoiceRequired)"))
        XCTAssertTrue(importReviewPanelSource.contains("choice.localizedTitle(language)"))
        XCTAssertTrue(importReviewPanelSource.contains("duplicateHandlingChoiceIcon"))
        XCTAssertTrue(providerPresentationSource.contains("Microsoft AKS"))
        XCTAssertTrue(providerPresentationSource.contains("Amazon EKS"))
        XCTAssertTrue(providerPresentationSource.contains("Google GKE"))
        XCTAssertTrue(providerPresentationSource.contains("RuneLanguage.current.text(.addClusterLocalCluster)"))
        XCTAssertTrue(rootViewSource.contains("az aks get-credentials"))
        XCTAssertTrue(rootViewSource.contains("aws eks update-kubeconfig"))
        XCTAssertTrue(rootViewSource.contains("gcloud container clusters get-credentials"))
        XCTAssertTrue(rootViewSource.contains("--location <location>"))
        XCTAssertTrue(providerPresentationSource.contains(".refreshContexts, title: language.text(.refresh)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.refreshKubeConfigSourcesFromDiscovery()"))
        XCTAssertTrue(rootViewSource.contains("Text(viewModel.isRunningCloudKubeConfigImport ? appString(.addClusterConnectingEllipsis) : idleTitle)"))
        XCTAssertTrue(rootViewSource.contains("isAddClusterProviderAdvancedImportExpanded ? appString(.addClusterAddWithCLI) : action.title"))
        XCTAssertTrue(rootViewSource.contains(".keyboardShortcut(isAddClusterProviderAdvancedImportExpanded ? nil : .defaultAction)"))
        XCTAssertTrue(rootViewSource.contains("Image(systemName: \"icloud.and.arrow.down\")"))
        XCTAssertTrue(rootViewSource.contains("let canRunCredentialImport = canRunProviderCredentialImport(provider)"))
        XCTAssertTrue(rootViewSource.contains("let credentialCommand = providerCredentialCommand(provider, canRunCredentialImport: canRunCredentialImport)"))
        XCTAssertTrue(rootViewSource.contains("let runHelp = providerCredentialRunHelp(provider, canRunCredentialImport: canRunCredentialImport)"))
        XCTAssertTrue(rootViewSource.contains(".disabled(!canRunCredentialImport || viewModel.isRunningCloudKubeConfigImport)"))
        XCTAssertTrue(rootViewSource.contains(".help(runHelp)"))
        XCTAssertTrue(rootViewSource.contains("return appString(.addClusterProviderImportRunning)"))
        XCTAssertTrue(rootViewSource.contains("return interfaceLanguage.text(.addClusterEnterFieldsToRunImport, [\"fields\": missingFields])"))
        XCTAssertTrue(providerPresentationSource.contains(".copyExternalCommand, title: language.text(.copy)"))
        XCTAssertTrue(providerPresentationSource.contains(".importKubeconfig, title: language.text(.addClusterImportFile)"))
        XCTAssertTrue(rootViewSource.contains("copyToPasteboard(credentialCommand)"))
        XCTAssertTrue(rootViewSource.contains(".addClusterCopyProviderCommandHelp"))
        XCTAssertTrue(rootViewSource.contains("if !presentation.fields.isEmpty"))
        XCTAssertTrue(rootViewSource.contains("&& provider != .local"))
        XCTAssertTrue(rootViewSource.contains(".addClusterRefreshImportedContextsHelp"))
        XCTAssertTrue(providerPresentationSource.contains(".runAuthDoctor, title: language.text(.addClusterDoctor)"))
        XCTAssertTrue(rootViewSource.contains(".help(appString(.addClusterRunAuthDoctorHelp))"))
        XCTAssertTrue(rootViewSource.contains("presentation.credentialSectionTitle"))
        XCTAssertTrue(providerPresentationSource.contains("return RuneLanguage.current.text(.addClusterServicePrincipal)"))
        XCTAssertTrue(providerPresentationSource.contains("return RuneLanguage.current.text(.addClusterAccessKeys)"))
        XCTAssertTrue(providerPresentationSource.contains("return RuneLanguage.current.text(.addClusterServiceAccount)"))
        XCTAssertTrue(rootViewSource.contains("addClusterProviderFormSection(appString(.addClusterTools))"))
        XCTAssertTrue(rootViewSource.contains("func addClusterProviderFormSection<Content: View>("))
        XCTAssertTrue(rootViewSource.contains("content()\n                .runeInsetCard(padding: 12)"))
        XCTAssertTrue(rootViewSource.contains("LazyVGrid(columns: addClusterProviderActionColumns, spacing: RuneUILayoutMetrics.dialogControlSpacing)"))
        XCTAssertTrue(rootViewSource.contains(".adaptive(minimum: RuneAddClusterProviderActionLayout.minimumButtonWidth)"))
        XCTAssertTrue(rootViewSource.contains("spacing: RuneAddClusterProviderActionLayout.columnSpacing"))
        XCTAssertTrue(rootViewSource.contains("AddClusterProviderCredentialGrid(fields: fields)"))
        XCTAssertTrue(providerCredentialFieldSource.contains(".adaptive(minimum: RuneAddClusterProviderActionLayout.minimumCredentialFieldWidth)"))
        XCTAssertTrue(providerCredentialFieldSource.contains("columns: columns"))
        XCTAssertTrue(rootViewSource.contains("alignment: .top"))
        XCTAssertTrue(rootViewSource.contains("if dynamicTypeSize.isAccessibilitySize"))
        XCTAssertTrue(providerSheetLayoutSource.contains("RuneAddClusterProviderActionLayout.dialogWidth"))
        XCTAssertTrue(providerSheetLayoutSource.contains(".frame(maxHeight: RuneUILayoutMetrics.providerDialogMaxHeight)"))
        XCTAssertTrue(rootViewSource.contains("let bodyMinimumHeight = presentation.executionMode == .nativeOnly"))
        XCTAssertTrue(providerSheetLayoutSource.contains("minHeight: bodyMinimumHeight"))
        XCTAssertTrue(rootViewSource.contains("let bodyIdealHeight: CGFloat = if presentation.executionMode != .nativeOnly"))
        XCTAssertTrue(providerSheetLayoutSource.contains("idealHeight: bodyIdealHeight"))
        XCTAssertTrue(providerSheetLayoutSource.contains("maxHeight: RuneUILayoutMetrics.providerDialogBodyMaxHeight"))
        XCTAssertTrue(rootViewSource.contains(".animation(.easeInOut(duration: 0.18), value: isAddClusterProviderAdvancedImportExpanded)"))
        XCTAssertTrue(rootViewSource.contains(".animation(.easeInOut(duration: 0.18), value: isAddClusterProviderToolsExpanded)"))
        XCTAssertTrue(rootViewSource.contains("RuneDialogActionBar {"))
        XCTAssertTrue(rootViewSource.contains("RuneDialogButtonLabel(appString(.close))"))
        XCTAssertTrue(rootViewSource.contains("providerPrimaryAction("))
        XCTAssertTrue(rootViewSource.contains("viewModel.runCloudKubeConfigImport"))
        XCTAssertTrue(rootViewSource.contains("openAddClusterProviderSheet(provider)"))
        XCTAssertTrue(rootViewSource.contains("func openAddClusterProviderSheet(_ provider: RuneAddClusterProvider)"))
        XCTAssertTrue(rootViewSource.contains(": .externalCLI,"))
        XCTAssertTrue(rootViewSource.contains("let diagnostic = viewModel.cloudKubeConfigImportDiagnostic"))
        XCTAssertTrue(rootViewSource.contains("if let diagnostic = viewModel.cloudKubeConfigImportDiagnostic"))
        XCTAssertTrue(rootViewSource.contains("addClusterCloudImportDiagnosticView(diagnostic, provider: provider)"))
        XCTAssertTrue(rootViewSource.contains("func addClusterCloudImportDiagnosticView("))
        XCTAssertTrue(rootViewSource.contains("return AddClusterProviderSheetLayout("))
        XCTAssertTrue(providerSheetLayoutSource.contains("ScrollViewReader { proxy in"))
        XCTAssertTrue(providerSheetLayoutSource.contains(".onChange(of: noticeToken)"))
        XCTAssertTrue(providerSheetLayoutSource.contains("proxy.scrollTo(\"rune.add-cluster.provider.body-top\", anchor: .top)"))
        XCTAssertTrue(rootViewSource.contains("} content: {\n                VStack"))
        XCTAssertTrue(rootViewSource.contains("rune.add-cluster.provider.diagnostic"))
        XCTAssertTrue(rootViewSource.contains("appString(.addClusterDismissProviderWarning)"))
        XCTAssertTrue(rootViewSource.contains("exclamationmark.octagon.fill"))
        XCTAssertTrue(rootViewSource.contains("appString(.addClusterSignInToAzureAndRetry)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.signInToAzureAndRetry"))
        XCTAssertTrue(rootViewSource.contains("Text(diagnostic.operationShape)"))
        XCTAssertTrue(rootViewSource.contains("Link(destination: diagnostic.documentationURL)"))
        XCTAssertTrue(rootViewSource.contains("closeAddClusterProviderSheet(showPopover: true)"))
        XCTAssertTrue(rootViewSource.contains("Image(systemName: \"chevron.left\")"))
        XCTAssertTrue(rootViewSource.contains(".help(appString(.addClusterBackToAddCluster))"))
        XCTAssertTrue(rootViewSource.contains(".keyboardShortcut(.cancelAction)"))
        XCTAssertTrue(rootViewSource.contains("func resetAddClusterProviderSheetStateIfIdle()"))
        XCTAssertTrue(rootViewSource.contains("guard !viewModel.isRunningCloudKubeConfigImport,\n              !viewModel.isSigningInToAzure else { return }"))
        XCTAssertTrue(rootViewSource.contains("cloudCredentialDraft = CloudCredentialDraft()"))
        XCTAssertTrue(rootViewSource.contains("viewModel.clearCloudKubeConfigImportStatus()"))
        XCTAssertTrue(rootViewSource.contains("if presentation.showsCommandDetails"))
        XCTAssertTrue(rootViewSource.contains("appString(.addClusterCommandDetails)"))
        XCTAssertTrue(rootViewSource.contains("AddClusterProviderPresentation.resolve("))
        XCTAssertTrue(rootViewSource.contains("let primaryAction = presentation.primaryAction("))
        XCTAssertTrue(rootViewSource.contains("let utilityActions = presentation.utilityActions("))
        XCTAssertTrue(rootViewSource.contains("let visibleUtilityActions = utilityActions.filter"))
        XCTAssertTrue(rootViewSource.contains("let advancedImportActions = optionalCredentialPresentation.utilityActions.filter"))
        XCTAssertTrue(rootViewSource.contains("ForEach(generalUtilityActions)"))
        XCTAssertTrue(rootViewSource.contains("AddClusterNativeContextSection("))
        XCTAssertTrue(rootViewSource.contains("AddClusterNativeContextResolver.compatibleOptions("))
        XCTAssertTrue(rootViewSource.contains("viewModel.connectEKSNativeAuth("))
        XCTAssertTrue(rootViewSource.contains("viewModel.connectAKSNativeAuth("))
        XCTAssertTrue(rootViewSource.contains("viewModel.chooseAndConnectGKENativeAuth(request:"))
        XCTAssertTrue(rootViewSource.contains("viewModel.disconnectNativeAuth("))
        XCTAssertFalse(rootViewSource.contains("viewModel.disconnectSelectedNativeAuth()"))
        XCTAssertTrue(rootViewSource.contains("case .awsAccessKeyID:"))
        XCTAssertTrue(providerCredentialFieldSource.contains("if field.input == .secureText"))
        XCTAssertTrue(providerCredentialFieldSource.contains("TextField(\"\", text: $text)"))
        XCTAssertTrue(providerCredentialFieldSource.contains("SecureField(\"\", text: $text)"))
        XCTAssertTrue(providerPresentationSource.contains(".runNativeImport"))
        XCTAssertTrue(providerPresentationSource.contains("requiresCompatibleImportedContext: false"))
        XCTAssertTrue(providerPresentationSource.contains("showsCommandDetails: false"))
        XCTAssertTrue(nativeContextSectionSource.contains("Picker(language.text(.addClusterNativeAuthContext)"))
        XCTAssertTrue(nativeContextSectionSource.contains(".addClusterCredentialsConnected"))
        XCTAssertTrue(rootViewSource.contains("func providerCredentialCommand(_ provider: RuneAddClusterProvider, canRunCredentialImport: Bool) -> String"))
        XCTAssertTrue(rootViewSource.contains("guard canRunCredentialImport, let cloudProvider = provider.cloudProvider else {"))
        XCTAssertTrue(rootViewSource.contains("func canRunProviderCredentialImport(_ provider: RuneAddClusterProvider) -> Bool"))
        XCTAssertTrue(rootViewSource.contains("providerCredentialFields(presentation.fields)"))
        XCTAssertTrue(providerPresentationSource.contains("title: language.text(.addClusterFieldClusterName), isRequired: true"))
        XCTAssertTrue(providerPresentationSource.contains("title: language.text(.addClusterFieldRoleARN), isRequired: false"))
        XCTAssertTrue(providerPresentationSource.contains("title: language.text(.addClusterFieldSubscriptionIDOrName)"))
        XCTAssertTrue(providerPresentationSource.contains("title: language.text(.addClusterFieldProjectID), isRequired: true"))
        XCTAssertTrue(providerCredentialFieldSource.contains("requirementText(requirementTitle)"))
        XCTAssertTrue(providerCredentialFieldSource.contains(".accessibilityLabel(titleText)"))
        XCTAssertTrue(providerCredentialFieldSource.contains(".accessibilityHint(accessibilityRequirementHint)"))
        XCTAssertTrue(providerCredentialFieldSource.contains(".accessibilityIdentifier(fieldAccessibilityIdentifier)"))
        XCTAssertTrue(providerPresentationSource.contains("kind, k3s, k3d, minikube"))
        XCTAssertTrue(rootViewSource.contains("kind get clusters && minikube status && k3d cluster list && k3s kubectl config current-context"))
        XCTAssertTrue(rootViewSource.contains("sudo cat /etc/rancher/k3s/k3s.yaml"))
        XCTAssertTrue(rootViewSource.contains("k3d kubeconfig get <cluster-name>"))
        XCTAssertTrue(rootViewSource.contains("kind get kubeconfig --name <cluster-name>"))
        XCTAssertTrue(rootViewSource.contains("minikube start"))
        XCTAssertTrue(rootViewSource.contains("minikube stop"))
        XCTAssertTrue(viewModelSource.contains("func addDefaultKubeConfig()"))
        XCTAssertTrue(viewModelSource.contains("func syncKubeConfigSourcesFromDiscovery(\n        reason: String,"))
        XCTAssertTrue(viewModelSource.contains("func runCloudKubeConfigImport"))
        XCTAssertTrue(viewModelSource.contains("func clearCloudKubeConfigImportStatus()"))
        XCTAssertTrue(viewModelSource.contains("isRunningCloudKubeConfigImport"))
        XCTAssertTrue(viewModelSource.contains("cloudKubeConfigImportDiagnostic"))
        XCTAssertTrue(viewModelSource.contains("AddClusterCloudImportWorkflow.diagnostic(for: error, provider: request.provider)"))
        XCTAssertTrue(viewModelSource.contains("state.clearError()"))
        XCTAssertTrue(viewModelSource.contains("AddClusterCloudImportWorkflow.blockingFailure"))
        XCTAssertTrue(viewModelSource.contains("state.setAuthDoctorChecks(failure.checks)"))
        XCTAssertTrue(viewModelSource.contains("AddClusterCloudImportWorkflow.cloudLoginFailureChecks"))
        XCTAssertTrue(viewModelSource.contains("self.runAuthDoctor()"))
        XCTAssertTrue(viewModelSource.contains("CloudKubeConfigImporting"))
        XCTAssertTrue(viewModelSource.contains("kubeConfigSourceSyncNanoseconds"))
        XCTAssertTrue(viewModelSource.contains("state.resourceYAMLHasUnsavedEdits"))
        XCTAssertTrue(viewModelSource.contains("APP_SANDBOX_CONTAINER_ID"))
        XCTAssertTrue(viewModelSource.contains("pickDefaultKubeConfig(at: url)"))
        XCTAssertTrue(viewModelSource.contains("getpwuid(getuid())"))
        XCTAssertTrue(viewModelSource.contains("seen.insert(standardizedPath).inserted"))
        XCTAssertTrue(viewModelSource.contains("merged.append(source)"))
        XCTAssertTrue(pickerSource.contains("func pickDefaultKubeConfig(at defaultURL: URL) throws -> URL?"))
        XCTAssertTrue(pickerSource.contains("panel.showsHiddenFiles = true"))
        XCTAssertFalse(genericPickerSource.contains("allowedContentTypes"))
        XCTAssertTrue(pickerSource.contains("panel.allowedContentTypes = [.json]"))
        XCTAssertTrue(kubernetesClientSource.contains("access.retainAccess(to: url)"))
    }

    func testAddClusterProviderSheetDefaultsToPrimaryActionInsteadOfClose() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let sheetBlock = try functionBlock(
            named: "func addClusterProviderSheet(_ provider: RuneAddClusterProvider) -> some View",
            endingBefore: "var addClusterProviderActionColumns",
            in: rootViewSource
        )
        let primaryActionBlock = try functionBlock(
            named: "func providerPrimaryAction(",
            endingBefore: "func nativeCloudAuthConnectButton",
            in: rootViewSource
        )
        let nativeActionBlock = try functionBlock(
            named: "func nativeCloudAuthConnectButton",
            endingBefore: "func providerCredentialCommand",
            in: rootViewSource
        )

        XCTAssertTrue(
            primaryActionBlock.contains("case .importKubeconfig:")
                && primaryActionBlock.contains("Label(action.title, systemImage: action.systemImage)")
                && primaryActionBlock.contains(".buttonStyle(RuneToolbarButtonStyle(isProminent: true))\n            .keyboardShortcut(.defaultAction)"),
            "Local and native Add Cluster should default Return to Import when a kubeconfig is needed."
        )
        XCTAssertTrue(
            primaryActionBlock.contains("Image(systemName: \"icloud.and.arrow.down\")")
                && primaryActionBlock.contains(".disabled(!canRunCredentialImport || viewModel.isRunningCloudKubeConfigImport)"),
            "Cloud Add Cluster should default Return to the primary Run action once required fields are valid."
        )
        XCTAssertTrue(
            primaryActionBlock.contains("case .connectNativeCredentials, .chooseServiceAccountJSON:")
                && primaryActionBlock.contains("nativeCloudAuthConnectButton(provider)"),
            "Native credential actions should only render after the presentation selects them."
        )
        XCTAssertEqual(
            nativeActionBlock.components(separatedBy: "selectedAddClusterNativeContextOption == nil").count - 1,
            3,
            "Every native provider must require an explicit imported-context selection before connecting credentials."
        )
        XCTAssertTrue(sheetBlock.contains("RuneDialogButtonLabel(appString(.close))"))
        XCTAssertTrue(sheetBlock.contains(".keyboardShortcut(.cancelAction)"))
        XCTAssertFalse(sheetBlock.contains("RuneDialogCloseButton"))
        XCTAssertTrue(sheetBlock.contains("providerPrimaryAction("))
    }

    func testAuthDoctorPanelExposesSupportBundleQuickAction() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let authDoctorBlock = try functionBlock(
            named: "var authDoctorPanel: some View",
            endingBefore: "func authDoctorSymbol",
            in: rootViewSource
        )

        XCTAssertTrue(authDoctorBlock.contains("Label(interfaceLanguage.text(.authDoctor), systemImage: \"stethoscope\")"))
        XCTAssertTrue(authDoctorBlock.contains("isAuthDoctorPanelExpanded.toggle()"))
        XCTAssertTrue(authDoctorBlock.contains("func authDoctorHeader(runLabel: String) -> some View"))
        XCTAssertFalse(authDoctorBlock.contains("ViewThatFits(in: .horizontal)"))
        XCTAssertFalse(authDoctorBlock.contains("ScrollView(.horizontal"))
        XCTAssertTrue(authDoctorBlock.contains("RuneCollapsingLabel(runLabel,"))
        XCTAssertTrue(authDoctorBlock.contains("if showsDoctorMetrics { requestMetricsSummaryRow }"))
        XCTAssertTrue(authDoctorBlock.contains("var authDoctorDisclosureButton: some View"))
        XCTAssertTrue(authDoctorBlock.contains("RuneDisclosureRow("))
        XCTAssertFalse(authDoctorBlock.contains("minWidth: 154"), "a fixed width made the row wider than a narrow pane")
        XCTAssertTrue(authDoctorBlock.contains("func authDoctorActions(runLabel: String) -> some View"))
        XCTAssertTrue(authDoctorBlock.contains(".buttonStyle(RuneToolbarButtonStyle())"))
        XCTAssertTrue(authDoctorBlock.contains(".controlSize(.small)"))
        XCTAssertTrue(authDoctorBlock.contains(".fixedSize(horizontal: true, vertical: false)"))
        XCTAssertTrue(authDoctorBlock.contains("authDoctorSummaryChip"))
        XCTAssertTrue(authDoctorBlock.contains("requestMetricsSummaryRow"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.refreshKubernetesRequestMetricsSummary()"))
        XCTAssertTrue(authDoctorBlock.contains("shouldReserveAuthDoctorPanel"))
        XCTAssertTrue(authDoctorBlock.contains(".menuRunAuthDoctor"))
        XCTAssertTrue(authDoctorBlock.contains(".authDoctorStatusReady"))
        XCTAssertTrue(authDoctorBlock.contains("Button(interfaceLanguage.text(.saveBundle))"))
        XCTAssertTrue(authDoctorBlock.contains("Button(interfaceLanguage.text(.saveBundleToExportFolder))"))
        XCTAssertTrue(authDoctorBlock.contains("Button(interfaceLanguage.text(.saveBundleAndOpen))"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.saveSupportBundle()"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.saveSupportBundleToExportFolder(openAfterSave: false)"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.saveSupportBundleToExportFolder(openAfterSave: true)"))
        XCTAssertTrue(authDoctorBlock.contains("Label(interfaceLanguage.text(.clear), systemImage: \"xmark.circle\")"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.clearAuthDoctorOutput()"))
        XCTAssertTrue(authDoctorBlock.contains("if isAuthDoctorPanelExpanded"))
        XCTAssertTrue(authDoctorBlock.contains("authDoctorCheckRow(check)"))
        XCTAssertTrue(authDoctorBlock.contains("AuthDoctorEntryActionResolver.resolve"))
        XCTAssertTrue(authDoctorBlock.contains("performAuthDoctorEntryAction(action)"))
        XCTAssertTrue(authDoctorBlock.contains("func performAuthDoctorEntryAction(_ action: AuthDoctorEntryResolution)"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.setSection(.workloads)"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.selectPod(pod)"))
        XCTAssertTrue(authDoctorBlock.contains("podInspectorTab = .logs"))
        XCTAssertTrue(authDoctorBlock.contains("podInspectorTab = .exec"))
        XCTAssertTrue(authDoctorBlock.contains("podInspectorTab = .portForward"))
        XCTAssertTrue(authDoctorBlock.contains("case let .section(section):"))
        XCTAssertTrue(authDoctorBlock.contains("case let .resource(section, kind):"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.setSection(section)"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.setWorkloadKind(kind)"))
        XCTAssertTrue(authDoctorBlock.contains("case let .rbacCanIPreset(verb, resource, apiGroup, subresource, scope):"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.useRBACCanIPreset"))
        XCTAssertTrue(authDoctorBlock.contains("viewModel.reviewLoadedKubeConfigSources()"))
        XCTAssertTrue(authDoctorBlock.contains("addClusterPopoverPresented = true"))
        XCTAssertTrue(authDoctorBlock.contains("NSWorkspace.shared.open(url)"))

        let authDoctorVisibilityBlock = try functionBlock(
            named: "var shouldReserveAuthDoctorPanel: Bool",
            endingBefore: "@ViewBuilder\n    var authDoctorSummaryChip",
            in: rootViewSource
        )
        XCTAssertTrue(authDoctorVisibilityBlock.contains("guard !simpleMode else { return false }"))
        XCTAssertTrue(authDoctorVisibilityBlock.contains("case .overview"))
        XCTAssertFalse(authDoctorVisibilityBlock.contains("case .overview, .workloads"))

        let workloadsBlock = try functionBlock(
            named: "var workloadsPane: some View",
            endingBefore: "var networkingPane",
            in: rootViewSource
        )
        XCTAssertFalse(workloadsBlock.contains("authDoctorPanel"))
    }

    func testAuthDoctorPanelExposesRequestMetricsDebugSummary() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let requestMetricsBlock = try functionBlock(
            named: "var requestMetricsSummaryRow: some View",
            endingBefore: "func authDoctorCheckRow",
            in: rootViewSource
        )
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(requestMetricsBlock.contains("Text(interfaceLanguage.text(.apiAttempts))"))
        XCTAssertTrue(requestMetricsBlock.contains("summary.requestCountText"))
        XCTAssertTrue(requestMetricsBlock.contains("summary.outcomeText"))
        XCTAssertTrue(requestMetricsBlock.contains("summary.transferText"))
        XCTAssertTrue(requestMetricsBlock.contains("summary.retainedText"))
        XCTAssertTrue(requestMetricsBlock.contains("Text(interfaceLanguage.text(.apiRetainedEndpointHighlights))"))
        XCTAssertTrue(requestMetricsBlock.contains("ForEach(summary.endpointHighlights)"))
        XCTAssertTrue(requestMetricsBlock.contains("endpoint.maxDurationText"))
        XCTAssertTrue(requestMetricsBlock.contains("Label(interfaceLanguage.text(.refresh), systemImage: \"arrow.clockwise\")"))
        XCTAssertTrue(requestMetricsBlock.contains("viewModel.refreshKubernetesRequestMetricsSummary()"))
        XCTAssertTrue(requestMetricsBlock.contains("viewModel.isRefreshingKubernetesRequestMetricsSummary"))
        XCTAssertTrue(rootViewSource.contains(".task(id: viewModel.state.selectedContext?.name)"))
        XCTAssertTrue(viewModelSource.contains("KubernetesRequestMetricsDebugPresentation"))
        XCTAssertTrue(viewModelSource.contains("public func refreshKubernetesRequestMetricsSummary()"))
        XCTAssertFalse(viewModelSource.contains("kubeClient.restRequestMetricsReport()"))
        XCTAssertFalse(viewModelSource.contains("restRequestMetricsReport(contextName:"))
        XCTAssertTrue(viewModelSource.contains("from: selection.sources"))
        XCTAssertTrue(viewModelSource.contains("context: selection.context"))
        XCTAssertTrue(viewModelSource.contains("KubernetesRequestMetricsDebugPresentation(report: report)"))
        XCTAssertTrue(viewModelSource.contains("stableSelectedContextRequestMetricsReport()"))
        XCTAssertTrue(viewModelSource.contains("sourceFingerprint: KubeConfigSourceFingerprint"))
        XCTAssertTrue(viewModelSource.contains("guard !selection.sources.isEmpty else { return .empty }"))
        XCTAssertTrue(viewModelSource.contains("selectedKubernetesRequestMetricsSelection() == selection"))
    }

    func testAuthDoctorStaysReadOnlyAndDoesNotRunMutatingActions() throws {
        let viewModelSource = try RuneAppViewModelSource.text()
        let authDoctorBlock = try functionBlock(
            named: "public func runAuthDoctor()",
            endingBefore: "public func loadDemoCluster()",
            in: viewModelSource
        )

        XCTAssertTrue(authDoctorBlock.contains("listContexts"))
        XCTAssertTrue(authDoctorBlock.contains("listNamespaces"))
        XCTAssertTrue(authDoctorBlock.contains("canI"))
        XCTAssertTrue(authDoctorBlock.contains("AuthDoctorRBACProjector.accessSummary"))
        XCTAssertTrue(authDoctorBlock.contains("AuthDoctorFailureProjector.checks"))
        XCTAssertTrue(authDoctorBlock.contains("execCredentialCacheDiagnostic"))
        XCTAssertTrue(authDoctorBlock.contains("AuthDoctorExecAuthCacheProjector.check"))
        XCTAssertTrue(authDoctorBlock.contains("AuthDoctorRBACPreflightTarget.emptyViewTargets"))
        XCTAssertTrue(authDoctorBlock.contains("listPodStatuses("))
        XCTAssertFalse(authDoctorBlock.contains("listPods("), "The access probe does not need usage metrics")
        XCTAssertTrue(authDoctorBlock.contains("podLogs"))
        XCTAssertFalse(authDoctorBlock.contains("applyYAML"))
        XCTAssertFalse(authDoctorBlock.contains("delete"))
        XCTAssertFalse(authDoctorBlock.contains("rollback"))
        XCTAssertFalse(authDoctorBlock.contains("execInPod"))
        XCTAssertFalse(authDoctorBlock.contains("helmCommandRunner"))
        XCTAssertFalse(authDoctorBlock.contains("confirmPendingWriteAction("))
        XCTAssertFalse(authDoctorBlock.contains("patchCronJobSuspend"))
        XCTAssertFalse(authDoctorBlock.contains("startTerminalSession"))
        XCTAssertFalse(authDoctorBlock.contains("startPortForward"))
        XCTAssertFalse(authDoctorBlock.contains("stopPortForward"))
        XCTAssertFalse(authDoctorBlock.contains("dryRunRollbackDeploymentRollout"))
        XCTAssertFalse(authDoctorBlock.contains("runDeploymentRollback"))
    }

    func testRBACInspectorExposesReadOnlyCanISimulator() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let rbacDetailsBlock = try functionBlock(
            named: "var rbacDetails: some View",
            endingBefore: "var helmDetails: some View",
            in: rootViewSource
        )
        let simulatorSource = try String(contentsOfFile: rbacCanISimulatorPanelPath, encoding: .utf8)
        let viewModelSource = try RuneAppViewModelSource.text()
        let simulatorActionBlock = try functionBlock(
            named: "public func runRBACCanISimulator()",
            endingBefore: "private func currentRBACCanIRequest()",
            in: viewModelSource
        )

        XCTAssertTrue(rbacDetailsBlock.contains("if !simpleMode {\n                RBACCanISimulatorPanel(viewModel: viewModel)"))
        XCTAssertTrue(rbacDetailsBlock.contains("ResourceRelationshipSection(title: appString(.referencedRole))"))
        XCTAssertTrue(rbacDetailsBlock.contains("viewModel.openRBACBindingReferencedRole(role)"))
        XCTAssertTrue(rbacDetailsBlock.contains("ResourceRelationshipSection(title: appString(.relatedBindings), rowCount: relatedBindings.count)"))
        XCTAssertTrue(rbacDetailsBlock.contains("viewModel.openRBACRoleRelatedBinding(binding)"))
        XCTAssertTrue(simulatorSource.contains("language.text(.rbacCanITitle)"))
        XCTAssertTrue(simulatorSource.contains("viewModel.runRBACCanISimulator()"))
        XCTAssertTrue(simulatorSource.contains("viewModel.useSelectedRBACResourceForCanI()"))
        XCTAssertTrue(simulatorSource.contains("RBACCanIScope.allCases"))
        XCTAssertTrue(simulatorSource.contains("RuneSurfaceBackground(kind: .panel)"))
        XCTAssertTrue(simulatorActionBlock.contains("rbacCanICheck"))
        XCTAssertTrue(viewModelSource.contains("public var selectedRBACBindingReferencedRole"))
        XCTAssertTrue(viewModelSource.contains("public var selectedRBACRoleRelatedBindings"))
        XCTAssertTrue(viewModelSource.contains("public func openRBACBindingReferencedRole"))
        XCTAssertTrue(viewModelSource.contains("public func openRBACRoleRelatedBinding"))
        XCTAssertFalse(simulatorActionBlock.contains("applyYAML"))
        XCTAssertFalse(simulatorActionBlock.contains("delete"))
        XCTAssertFalse(simulatorActionBlock.contains("rollback"))
    }

    func testLogInspectorTabsReloadWhenSelectedDirectly() throws {
        let rootViewSource = try RuneRootViewSource.text()

        XCTAssertTrue(rootViewSource.contains(".onChange(of: podInspectorTab)"))
        XCTAssertTrue(rootViewSource.contains("if tab == .logs"))
        XCTAssertTrue(rootViewSource.contains(".onChange(of: deploymentInspectorTab)"))
        XCTAssertTrue(rootViewSource.contains("if tab == .unifiedLogs"))
        XCTAssertTrue(rootViewSource.contains(".onChange(of: serviceInspectorTab)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.reloadLogsForSelection()"))
    }

    func testLogReloadErrorsStayInLogInspectorInsteadOfGlobalErrorBanner() throws {
        let viewModelSource = try RuneAppViewModelSource.text()

        guard let reloadStart = viewModelSource.range(of: "private func startLogsReloadForSelection"),
              let saveLogsStart = viewModelSource.range(of: "func cancelPendingLogReload", range: reloadStart.upperBound..<viewModelSource.endIndex) else {
            XCTFail("Could not locate log reload implementation in RuneAppViewModel.swift")
            return
        }

        let reloadBlock = String(viewModelSource[reloadStart.lowerBound..<saveLogsStart.lowerBound])
        XCTAssertTrue(reloadBlock.contains("state.setLastLogFetchError"))
        XCTAssertFalse(reloadBlock.contains("state.clearError()"))
        XCTAssertFalse(reloadBlock.contains("state.setError(error)"))
    }

    func testCancelledSnapshotWorkDoesNotSurfaceAsGlobalPartialLoadError() throws {
        let viewModelSource = try RuneAppViewModelSource.text()

        let scheduleBlock = try functionBlock(
            named: "func scheduleRefreshCurrentView",
            endingBefore: "private func performRefreshCurrentView",
            in: viewModelSource
        )
        XCTAssertTrue(scheduleBlock.contains("guard !Task.isCancelled else { return }"))

        let unwrapBlock = try functionBlock(
            named: "private func unwrap<T>",
            endingBefore: "private nonisolated static func capture",
            in: viewModelSource
        )
        XCTAssertTrue(unwrapBlock.contains("Self.isBenignCancellationError(error)"))
        XCTAssertTrue(unwrapBlock.contains("return fallback"))
        XCTAssertTrue(unwrapBlock.contains("warnings.append"))

        guard let namespaceFailure = viewModelSource.range(of: "case let .failure(error):\n                if Self.isBenignCancellationError(error)"),
              let manualNamespaceMode = viewModelSource.range(of: "state.setManualNamespaceMode")
        else {
            XCTFail("Namespace snapshot cancellation handling was not found")
            return
        }
        XCTAssertLessThan(namespaceFailure.lowerBound, manualNamespaceMode.lowerBound)
        XCTAssertFalse(viewModelSource.contains("warnings.append(\"namespaces: \\(error.localizedDescription)\")"))

        XCTAssertTrue(viewModelSource.contains("nonisolated static func isBenignCancellationError"))
        XCTAssertTrue(viewModelSource.contains("[\"cancelled\", \"canceled\", \"the action was cancelled.\"].contains(normalized)"))
        XCTAssertFalse(
            viewModelSource.contains("normalized.contains(\"cancelled\") || normalized.contains(\"canceled\")"),
            "A server message that only contains the word is an error to show, not a cancellation."
        )
    }

    func testNamespaceMenuExposesManualNamespaceAffordance() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(viewModelSource.contains("public var manualNamespaceOptions"))
        XCTAssertTrue(viewModelSource.contains("currentContextManualNamespaces()"))
        XCTAssertTrue(rootViewSource.contains("var manualNamespaceMenuOptions"))
        XCTAssertTrue(rootViewSource.contains("Section(interfaceLanguage.text(.manualNamespacesSection))"))
        XCTAssertTrue(rootViewSource.contains("Label(namespace, systemImage: \"square.and.pencil\")"))
    }

    func testHelmDetailsDiscardStaleLoadsBeforeWritingGlobalErrors() throws {
        let viewModelSource = try RuneAppViewModelSource.text()
        let helmDetailsBlock = try functionBlock(
            named: "func loadHelmDetailsForCurrentSelectionAsync() async",
            endingBefore: "private func isCurrentHelmDetailsRequest",
            in: viewModelSource
        )

        XCTAssertTrue(helmDetailsBlock.contains("latestHelmDetailsRequestID = requestID"))
        XCTAssertTrue(helmDetailsBlock.contains("isCurrentHelmDetailsRequest(requestID, context: context, release: release)"))
        XCTAssertTrue(helmDetailsBlock.contains("isCurrentHelmDetailsRequest(requestID)"))
        XCTAssertTrue(helmDetailsBlock.contains("Self.isBenignCancellationError(error)"))
        XCTAssertTrue(helmDetailsBlock.contains("state.setError(error)"))
    }

    func testLogsExposeTailModeAndSessionCache() throws {
        let logsViewSource = try String(contentsOfFile: resourceLogsInspectorViewPath, encoding: .utf8)
        let viewModelSource = try RuneAppViewModelSource.text()
        let stateSource = try String(contentsOfFile: runeAppStatePath, encoding: .utf8)

        XCTAssertTrue(logsViewSource.contains("private var tailControl: some View"))
        XCTAssertTrue(logsViewSource.contains(".accessibilityIdentifier(\"log-tail-playback\")"))
        XCTAssertTrue(logsViewSource.contains(".accessibilityLabel(tailActionTitle)"))
        XCTAssertTrue(logsViewSource.contains("Button(t(.stopTail))"))
        XCTAssertFalse(logsViewSource.contains("Toggle(\"Tail\""))
        XCTAssertFalse(logsViewSource.contains("Button(isStreamPaused ? \"Resume\" : \"Pause\""))
        XCTAssertTrue(logsViewSource.contains("contentStyle: .ansiLogs"))
        XCTAssertTrue(logsViewSource.contains("Label(t(.saveLogs), systemImage: \"square.and.arrow.down\")"))
        XCTAssertTrue(logsViewSource.contains("Label(t(.more), systemImage: \"ellipsis.circle\")"))
        XCTAssertTrue(logsViewSource.contains("Label(t(.exportVisibleResultsZip), systemImage: \"doc.zipper\")"))
        XCTAssertTrue(logsViewSource.contains("Label(t(.exportFullUnfilteredZip), systemImage: \"archivebox\")"))
        XCTAssertTrue(logsViewSource.contains("Label(t(.exportAllPodsFullZip), systemImage: \"shippingbox\")"))
        XCTAssertTrue(logsViewSource.contains("allowsAutomaticLargeTextSurface: false"))
        XCTAssertTrue(logsViewSource.contains("deferredOutputThreshold"))
        XCTAssertTrue(logsViewSource.contains("ResourceLogSearchResult.makeForInspector"))
        XCTAssertTrue(viewModelSource.contains("isLogTailModeEnabled"))
        XCTAssertTrue(viewModelSource.contains("isLogStreamPaused"))
        XCTAssertTrue(viewModelSource.contains("tailLogsReloadNanoseconds"))
        XCTAssertTrue(viewModelSource.contains("guard isLogTailModeEnabled, !isLogStreamPaused else { return }"))
        XCTAssertTrue(viewModelSource.contains("private func logArchiveMetadata("))
        XCTAssertTrue(viewModelSource.contains("metadata: logArchiveMetadata("))
        XCTAssertTrue(viewModelSource.contains("metadata: self.logArchiveMetadata("))
        XCTAssertTrue(stateSource.contains("sessionLogCache"))
        XCTAssertTrue(stateSource.contains("appendPodLogRead"))
        XCTAssertTrue(stateSource.contains("replacePodLogRead"))
        XCTAssertTrue(stateSource.contains("appendUnifiedServiceLogRead"))
        XCTAssertTrue(stateSource.contains("replaceUnifiedServiceLogRead"))
        XCTAssertTrue(viewModelSource.contains("commitPodLogFetch"))
        XCTAssertTrue(viewModelSource.contains("commitUnifiedLogFetch"))
    }

    func testLaunchExperienceDefersWorkspaceChromeUntilAfterFirstRender() throws {
        let rootViewSource = try RuneRootViewSource.text()

        XCTAssertTrue(rootViewSource.contains("@State var hasMountedWorkspaceChrome = false"))
        XCTAssertTrue(rootViewSource.contains("if shouldMountWorkspaceChrome"))
        XCTAssertTrue(rootViewSource.contains("var shouldMountWorkspaceChrome"))
        XCTAssertTrue(rootViewSource.contains("func scheduleWorkspaceChromeMount()"))
        XCTAssertTrue(rootViewSource.contains("try? await Task.sleep(nanoseconds: workspaceChromeMountDelayNanoseconds)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.bootstrapIfNeeded()"))
    }

    func testCenterResourceRowsExposeOperationalContextMenus() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let appKitPodTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuOpenLogs)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuDescribe)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuOpenYAML)"))
        XCTAssertTrue(rootViewSource.contains("AppKitDeploymentListView("))
        XCTAssertTrue(appKitPodTableSource.contains("struct AppKitDeploymentListView"))
        XCTAssertTrue(appKitPodTableSource.contains("private enum DeploymentColumn"))
        XCTAssertTrue(appKitPodTableSource.contains("DeploymentListSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortColumn: viewModel.deploymentSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortAscending: viewModel.deploymentSortAscending"))
        XCTAssertTrue(rootViewSource.contains("onToggleSort: viewModel.toggleDeploymentSort"))
        XCTAssertTrue(appKitPodTableSource.contains("let headerView = RuneAppKitResourceTableHeaderView()"))
        XCTAssertTrue(appKitPodTableSource.contains("updateDeploymentSortIndicator"))
        XCTAssertTrue(appKitPodTableSource.contains("func tableView(_ tableView: NSTableView, didClick tableColumn: NSTableColumn)"))
        XCTAssertTrue(appKitPodTableSource.contains("case replicas"))
        XCTAssertTrue(appKitPodTableSource.contains("case favorite"))
        XCTAssertFalse(appKitPodTableSource.contains("deploymentTrailingBreathingRoom"))
        XCTAssertFalse(appKitPodTableSource.contains("resourceMaximumContentWidth"))
        XCTAssertFalse(appKitPodTableSource.contains("deploymentMaximumContentWidth"))
        XCTAssertFalse(appKitPodTableSource.contains("serviceMaximumContentWidth"))
        XCTAssertFalse(appKitPodTableSource.contains("genericMaximumContentWidth"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.podColumnWidths("))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.deploymentColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.serviceColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.genericColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.helmColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.eventColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.operatorColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.enclosingScrollView?.widthBesideScroller"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.setFrameSize(NSSize(width: tableWidth, height: tableView.frame.height))"))
        XCTAssertTrue(appKitPodTableSource.contains("static func renderedTableWidth(in tableView: NSTableView) -> CGFloat"))
        XCTAssertTrue(appKitPodTableSource.contains("actionColumnTrailingPadding = RuneAppKitResourceListLayout.viewportTrailingPadding"))
        XCTAssertTrue(appKitPodTableSource.contains("let minimumContentWidth = columnContentWidth(in: tableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("return max(minimumContentWidth, viewportWidth.rounded(.toNearestOrAwayFromZero))"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceColumnResizeNotificationGate.withSuppressedNotifications(for: tableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("synchronizeResourceTableSortDescriptors("))
        XCTAssertTrue(appKitPodTableSource.contains("RuneGenericResourceColumnPresentation.resolve(for:"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneGenericResourceColumnPresentation.tableID(for:"))
        XCTAssertTrue(appKitPodTableSource.contains("tableColumn.headerToolTip = column.headerToolTip(presentation: presentation)"))
        XCTAssertTrue(appKitPodTableSource.contains("static func updateRenderedTableWidth(on tableView: NSTableView?, updatesVisibleCellsImmediately: Bool = true)"))
        XCTAssertTrue(appKitPodTableSource.contains("headerView.setFrameSize(headerSize)"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.headerView?.needsDisplay = true"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.needsLayout = true"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.layoutSubtreeIfNeeded()"))
        XCTAssertTrue(appKitPodTableSource.contains("scrollView.reflectScrolledClipView(scrollView.contentView)"))
        XCTAssertTrue(appKitPodTableSource.contains("let visibleRows = tableView.rows(in: tableView.visibleRect)"))
        XCTAssertTrue(appKitPodTableSource.contains("rowView.layoutSubtreeIfNeeded()"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.view(atColumn: column, row: row, makeIfNecessary: false)"))
        XCTAssertTrue(appKitPodTableSource.contains("cellView.layoutSubtreeIfNeeded()"))
        XCTAssertTrue(appKitPodTableSource.contains("tableView.displayIfNeeded()"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableStyle.updateRenderedTableWidth(on: tableView)"))
        XCTAssertFalse(appKitPodTableSource.contains("let tableWidth = RuneAppKitResourceTableStyle.renderedTableWidth(in: tableView)\n            if abs(tableView.frame.width - tableWidth) >= 1"))
        XCTAssertTrue(appKitPodTableSource.contains("applyImmediateResourceContextMenuSelection"))
        XCTAssertTrue(appKitPodTableSource.contains("coordinator?.selectRowForContextMenu(row, in: tableView)"))
        XCTAssertTrue(appKitPodTableSource.contains("let menu = onContextMenu?(row, self)"))
        XCTAssertTrue(
            appKitPodTableSource.contains("menu?.autoenablesItems = false"),
            "With automatic enabling AppKit turns Delete back on in read-only mode."
        )
        XCTAssertTrue(appKitPodTableSource.contains("DispatchQueue.main.async { [weak self]"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListScrollView"))
        XCTAssertTrue(appKitPodTableSource.contains("onVisibleWidthChanged"))
        XCTAssertTrue(appKitPodTableSource.contains("override func layout()"))
        XCTAssertTrue(appKitPodTableSource.contains("coordinator?.updateColumnWidths()"))
        XCTAssertTrue(appKitPodTableSource.contains("let renderedWidth = tableView.map(RuneAppKitResourceTableStyle.renderedTableWidth(in:))"))
        XCTAssertTrue(appKitPodTableSource.contains("let contentWidth = (superview as? NSTableView)"))
        XCTAssertTrue(appKitPodTableSource.contains(".map(RuneAppKitResourceTableStyle.renderedTableWidth(in:))"))
        XCTAssertTrue(appKitPodTableSource.contains(".tableColumns"))
        XCTAssertTrue(appKitPodTableSource.contains("min(bounds.width, contentWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitFavoriteButtonCell"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceTableRowView(horizontalInset: RuneAppKitResourceTableStyle.rowHorizontalInset)"))
        XCTAssertFalse(rootViewSource.contains("List(viewModel.visibleDeployments)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuOpenUnifiedLogs)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuOpenRollout)"))
        XCTAssertTrue(rootViewSource.contains("AppKitServiceListView("))
        XCTAssertTrue(appKitPodTableSource.contains("struct AppKitServiceListView"))
        XCTAssertTrue(appKitPodTableSource.contains("private enum ServiceColumn"))
        XCTAssertTrue(appKitPodTableSource.contains("ServiceListSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortColumn: viewModel.serviceSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortAscending: viewModel.serviceSortAscending"))
        XCTAssertTrue(rootViewSource.contains("onToggleSort: viewModel.toggleServiceSort"))
        XCTAssertTrue(appKitPodTableSource.contains("updateServiceSortIndicator"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.serviceColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertFalse(rootViewSource.contains("serviceResourceContextMenu(service)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuPortForward)"))
        XCTAssertTrue(rootViewSource.contains("AppKitGenericResourceListView("))
        XCTAssertTrue(appKitPodTableSource.contains("struct AppKitGenericResourceListView"))
        XCTAssertTrue(appKitPodTableSource.contains("private enum GenericResourceColumn"))
        XCTAssertTrue(appKitPodTableSource.contains("GenericResourceListSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortColumn: viewModel.genericResourceSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortAscending: viewModel.genericResourceSortAscending"))
        XCTAssertTrue(rootViewSource.contains("onToggleSort: viewModel.toggleGenericResourceSort"))
        XCTAssertTrue(appKitPodTableSource.contains("updateGenericSortIndicator"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.genericColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuOpenYAML)"))
        XCTAssertTrue(appKitPodTableSource.contains("menu.addItem(menuItem(language.text(.menuDescribe)"))
        XCTAssertTrue(rootViewSource.contains("AppKitHelmReleaseListView("))
        XCTAssertTrue(rootViewSource.contains("enum HelmBrowserTab"))
        XCTAssertTrue(rootViewSource.contains("@State var helmBrowserTab: HelmBrowserTab = .releases"))
        XCTAssertTrue(rootViewSource.contains("RuneTabBar("))
        XCTAssertFalse(rootViewSource.contains("RuneAdaptiveSegmentedPicker("))
        XCTAssertTrue(rootViewSource.contains("var effectiveHelmBrowserTab: HelmBrowserTab"))
        XCTAssertTrue(rootViewSource.contains("if viewModel.state.selectedOperatorResource != nil"))
        XCTAssertTrue(rootViewSource.contains("get: { effectiveHelmBrowserTab }"))
        XCTAssertTrue(rootViewSource.contains("viewModel.setHelmBrowserResourceFamily(tab.resourceListFamily)"))
        XCTAssertTrue(rootViewSource.contains("case .releases:"))
        XCTAssertTrue(rootViewSource.contains("helmReleaseBrowser"))
        XCTAssertTrue(rootViewSource.contains("case .operatorResources:"))
        XCTAssertFalse(rootViewSource.contains("Text(\"Operator Views\")"))
        XCTAssertTrue(appKitPodTableSource.contains("struct AppKitHelmReleaseListView"))
        XCTAssertTrue(appKitPodTableSource.contains("private enum HelmReleaseColumn"))
        XCTAssertTrue(appKitPodTableSource.contains("HelmReleaseListSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortColumn: viewModel.helmReleaseSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortAscending: viewModel.helmReleaseSortAscending"))
        XCTAssertTrue(rootViewSource.contains("onToggleSort: viewModel.toggleHelmReleaseSort"))
        XCTAssertTrue(appKitPodTableSource.contains("updateHelmSortIndicator"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.helmColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertFalse(rootViewSource.contains("ForEach(viewModel.visibleHelmReleases)"))
        XCTAssertTrue(rootViewSource.contains("AppKitEventListView("))
        XCTAssertTrue(appKitPodTableSource.contains("struct AppKitEventListView"))
        XCTAssertTrue(appKitPodTableSource.contains("private enum EventColumn"))
        XCTAssertTrue(appKitPodTableSource.contains("EventListSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortColumn: viewModel.eventSortColumn"))
        XCTAssertTrue(rootViewSource.contains("sortAscending: viewModel.eventSortAscending"))
        XCTAssertTrue(rootViewSource.contains("onToggleSort: viewModel.toggleEventSort"))
        XCTAssertTrue(appKitPodTableSource.contains("updateEventSortIndicator"))
        XCTAssertTrue(appKitPodTableSource.contains("RuneAppKitResourceListLayout.eventColumnWidths(visibleWidth: visibleWidth)"))
        XCTAssertFalse(rootViewSource.contains("List(viewModel.visibleEvents)"))
        XCTAssertTrue(appKitPodTableSource.contains("language.text(.menuOpenUnifiedLogs)"))
    }

    func testAppKitFavoriteResourceListsExposeKeyboardToggle() throws {
        let source = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)

        XCTAssertTrue(source.contains("private func runeAppKitEventIsFavoriteToggle(_ event: NSEvent) -> Bool"))
        XCTAssertTrue(source.contains("let disallowedModifiers: NSEvent.ModifierFlags = [.command, .control, .option]"))
        XCTAssertTrue(source.contains("event.charactersIgnoringModifiers?.lowercased() == \"f\""))

        XCTAssertEqual(
            source.components(
                separatedBy: "final class RuneAppKitResourceTableView: NSTableView"
            ).count - 1,
            1
        )
        XCTAssertEqual(source.components(separatedBy: "override func keyDown(with event: NSEvent)").count - 1, 1)
        XCTAssertEqual(source.components(separatedBy: "runeAppKitEventIsFavoriteToggle(event)").count - 1, 1)
        XCTAssertEqual(source.components(separatedBy: "onFavoriteToggle: {").count - 1, 5)
        XCTAssertTrue(source.contains("onFavoriteToggle()"))
        XCTAssertEqual(source.components(separatedBy: "func toggleFavoriteForSelectedRow(in tableView: NSTableView)").count - 1, 5)
    }

    func testGenericResourceBulkSelectionExposesQuickCompareAction() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(rootViewSource.contains("Label(appString(.compareSelected), systemImage: \"rectangle.split.2x1\")"))
        XCTAssertTrue(rootViewSource.contains("Label(appString(.selectionActionsMenu), systemImage: \"ellipsis.circle\")"))
        XCTAssertTrue(rootViewSource.contains("isGenericResourceComparisonPresented = true"))
        XCTAssertTrue(rootViewSource.contains("genericResourceComparisonPopover"))
        XCTAssertTrue(rootViewSource.contains("Button(appString(.copySummary))"))
        XCTAssertTrue(rootViewSource.contains("viewModel.copySelectedGenericResourceComparisonToClipboard()"))
        XCTAssertTrue(rootViewSource.contains("viewModel.canCopySelectedGenericResourceComparison"))
        XCTAssertTrue(viewModelSource.contains("selectedGenericResourceComparisonText"))
        XCTAssertTrue(viewModelSource.contains("copySelectedGenericResourceComparisonToClipboard"))
    }

    func testOverviewClusterSignalsExposeHoverExplanations() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let clusterSignalsSource = try String(contentsOfFile: overviewClusterSignalsPanelViewPath, encoding: .utf8)
        let recentEventsSource = try String(contentsOfFile: overviewRecentEventsPanelViewPath, encoding: .utf8)

        XCTAssertTrue(rootViewSource.contains("OverviewClusterSignalsPanelView("))
        XCTAssertTrue(rootViewSource.contains("OverviewRecentEventsPanelView("))
        XCTAssertTrue(rootViewSource.contains("overviewEventsCardHelp"))
        XCTAssertTrue(rootViewSource.contains(".runeHelp(viewModel.state.selectedEvent.map(eventHint(for:)) ?? \"\", enabled: showHoverTooltips)"))
        XCTAssertTrue(clusterSignalsSource.contains("overviewClusterSignalsHelp"))
        XCTAssertTrue(clusterSignalsSource.contains("overviewInsightHelp(for:"))
        XCTAssertTrue(clusterSignalsSource.contains("overviewSignalRowHelp("))
        XCTAssertTrue(clusterSignalsSource.contains("gitOpsSection(id: .gitOps, items: gitOpsRollups)"))
        XCTAssertTrue(clusterSignalsSource.contains("overviewGitOpsRowHelp("))
        XCTAssertTrue(clusterSignalsSource.contains("onOpenGitOpsRollup(item)"))
        XCTAssertTrue(clusterSignalsSource.contains("title: language.text(.clusterSignalsGitOps)"))
        XCTAssertTrue(clusterSignalsSource.contains("overviewDependencyRowHelp("))
        XCTAssertTrue(clusterSignalsSource.contains("language.text(.clusterSignalsGitOpsHelp)"))
        XCTAssertTrue(clusterSignalsSource.contains("language.text(.clusterSignalsIncidentTimelineHelp)"))
        XCTAssertTrue(clusterSignalsSource.contains(".runeHelp(overviewClusterSignalsHelp, enabled: showHoverTooltips)"))
        XCTAssertTrue(clusterSignalsSource.contains(".runeHelp(help, enabled: showHoverTooltips)"))
        XCTAssertTrue(rootViewSource.contains("gitOpsRollups: viewModel.overviewGitOpsRollupItems"))
        XCTAssertTrue(rootViewSource.contains("onOpenGitOpsRollup: viewModel.openOverviewGitOpsRollup"))
        XCTAssertTrue(recentEventsSource.contains("language.text(.overviewRecentEventsHelp)"))
        XCTAssertTrue(recentEventsSource.contains("overviewEventRowHelp("))
        XCTAssertTrue(recentEventsSource.contains("@RuneSetting(RuneSettingsKeys.showHoverTooltips)"))
        XCTAssertTrue(recentEventsSource.contains(".runeHelp(overviewRecentEventsHelp, enabled: showHoverTooltips)"))
        XCTAssertTrue(recentEventsSource.contains(".runeHelp(overviewEventRowHelp(event), enabled: showHoverTooltips)"))
    }

    func testToolbarUsesNavigationPaneTogglesAndIconActions() throws {
        let rootViewSource = try RuneRootViewSource.text()

        guard let toolbarStart = rootViewSource.range(of: ".toolbar {"),
              let toolbarEnd = rootViewSource.range(of: ".toolbarBackground", range: toolbarStart.upperBound..<rootViewSource.endIndex) else {
            XCTFail("Could not locate main toolbar block in RuneRootView.swift")
            return
        }

        let toolbarBlock = String(rootViewSource[toolbarStart.lowerBound..<toolbarEnd.lowerBound])
        XCTAssertTrue(toolbarBlock.contains("Image(systemName: \"sidebar.left\")"))
        XCTAssertTrue(toolbarBlock.contains("Image(systemName: \"sidebar.right\")"))
        XCTAssertTrue(toolbarBlock.contains("Image(systemName: \"arrow.clockwise\")"))
        XCTAssertTrue(toolbarBlock.contains("Image(systemName: \"command\")"))
        XCTAssertTrue(toolbarBlock.contains("Image(systemName: \"gearshape\")"))
        XCTAssertTrue(toolbarBlock.contains(".keyboardShortcut(.leftArrow, modifiers: [.command, .option])"))
        XCTAssertTrue(toolbarBlock.contains(".keyboardShortcut(.rightArrow, modifiers: [.command, .option])"))
        XCTAssertFalse(toolbarBlock.contains("Button(\"Palette\")"))
        XCTAssertFalse(toolbarBlock.contains("Button(\"Reload\")"))
    }

    func testHistoryKeyboardMonitorAcceptsCommandOptionArrowKeys() throws {
        let rootViewSource = try RuneRootViewSource.text()

        XCTAssertTrue(rootViewSource.contains("configuredActionBaseKey(for event: NSEvent)"))
        XCTAssertTrue(rootViewSource.contains("configuredActionShiftedSymbolKey(for event: NSEvent)"))
        XCTAssertTrue(rootViewSource.contains("symbolModifiers.remove(.shift)"))
        XCTAssertTrue(rootViewSource.contains("case 123:"))
        XCTAssertTrue(rootViewSource.contains("return \"left\""))
        XCTAssertTrue(rootViewSource.contains("case 124:"))
        XCTAssertTrue(rootViewSource.contains("return \"right\""))
        XCTAssertTrue(rootViewSource.contains("let disallowedModifiers: NSEvent.ModifierFlags = [.function]"))
    }

    func testTabNavigationCanSkipClusterPaneFromSections() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let settingsSource = try String(contentsOfFile: runeSettingsKeysPath, encoding: .utf8)
        let tabHandlingBlock = try functionBlock(
            named: "func shouldHandleTabNavigation(_ event: NSEvent) -> Bool",
            endingBefore: "func shouldHandleConfiguredActionKey",
            in: rootViewSource
        )

        XCTAssertTrue(settingsSource.contains("skipClusterOnTabNavigationFromSections"))
        XCTAssertTrue(settingsSource.contains("skipClusterOnTabNavigationFromSections: false"))
        XCTAssertTrue(preferencesSource.contains("@AppStorage(RuneSettingsKeys.skipClusterOnTabNavigationFromSections)"))
        XCTAssertTrue(preferencesSource.contains("settingsString(.settingsSkipClusterOnTab)"))
        XCTAssertEqual(RuneLanguage.english.text(.settingsSkipClusterOnTab), "Skip Cluster on Tab navigation from Sections")
        XCTAssertTrue(rootViewSource.contains("skipClusterOnTabNavigationFromSections = bool("))
        XCTAssertTrue(rootViewSource.contains("RuneRootKeyboardPaneNavigation.availablePanes("))
        XCTAssertTrue(tabHandlingBlock.contains("RuneRootKeyboardWindowScope.owns("))
        XCTAssertTrue(tabHandlingBlock.contains("workspaceWindowReference.windowNumber"))
        XCTAssertTrue(tabHandlingBlock.contains("keyWindowNumber: NSApp.keyWindow?.windowNumber"))
        XCTAssertTrue(tabHandlingBlock.contains("textInputFocus != nil || !navigationContext.editableTextResponderActive"))
        XCTAssertTrue(rootViewSource.contains("onOwningWindowChange: { windowNumber in"))
        XCTAssertTrue(rootViewSource.contains("workspaceWindowReference.windowNumber = windowNumber"))
        XCTAssertFalse(rootViewSource.contains("@State private var workspaceWindowNumber"))
        XCTAssertFalse(rootViewSource.contains("workspaceWindowNumber = window?.windowNumber"))
        XCTAssertFalse(rootViewSource.contains("workspaceWindowReference.windowNumber = nil"))
        XCTAssertTrue(rootViewSource.contains("NSApp.keyWindow?.makeFirstResponder(nil)"))
    }

    func testTabNavigationPaneSequenceIncludesOrSkipsClusterAccordingToSetting() {
        let includingCluster = RuneRootKeyboardPaneNavigation.availablePanes(
            sidebarVisible: true,
            detailVisible: true,
            skipsClusterPane: false
        )
        let skippingCluster = RuneRootKeyboardPaneNavigation.availablePanes(
            sidebarVisible: true,
            detailVisible: true,
            skipsClusterPane: true
        )

        XCTAssertEqual(includingCluster, [.sidebarSections, .sidebarContexts, .content, .detail])
        XCTAssertEqual(skippingCluster, [.sidebarSections, .content, .detail])
        XCTAssertEqual(
            RuneRootKeyboardPaneNavigation.advanced(from: .sidebarSections, forward: true, in: skippingCluster),
            .content
        )
        XCTAssertEqual(
            RuneRootKeyboardPaneNavigation.advanced(from: .content, forward: true, in: skippingCluster),
            .detail
        )
        XCTAssertEqual(
            RuneRootKeyboardPaneNavigation.advanced(from: .detail, forward: true, in: skippingCluster),
            .sidebarSections
        )
        XCTAssertEqual(
            RuneRootKeyboardPaneNavigation.advanced(from: .sidebarSections, forward: false, in: skippingCluster),
            .detail
        )
    }

    func testKeyboardWindowScopeRejectsMissingAndForeignWindows() {
        XCTAssertFalse(RuneRootKeyboardWindowScope.owns(
            eventWindowNumber: 41,
            workspaceWindowNumber: nil,
            keyWindowNumber: 41
        ))
        XCTAssertFalse(RuneRootKeyboardWindowScope.owns(
            eventWindowNumber: 41,
            workspaceWindowNumber: 42,
            keyWindowNumber: 42
        ))
        XCTAssertTrue(RuneRootKeyboardWindowScope.owns(
            eventWindowNumber: 42,
            workspaceWindowNumber: 42,
            keyWindowNumber: nil
        ))
        XCTAssertTrue(RuneRootKeyboardWindowScope.owns(
            eventWindowNumber: 0,
            workspaceWindowNumber: 42,
            keyWindowNumber: 42
        ))
        XCTAssertFalse(RuneRootKeyboardWindowScope.owns(
            eventWindowNumber: 0,
            workspaceWindowNumber: 42,
            keyWindowNumber: 43
        ))
    }

    func testTabNavigationSkipsClusterThroughRealAppKitWindowEvents() async throws {
        let settingKey = RuneSettingsKeys.skipClusterOnTabNavigationFromSections
        let previousSetting = UserDefaults.standard.persistedTestValue(forKey: settingKey)
        UserDefaults.standard.set(false, forKey: settingKey)
        defer {
            if let previousSetting {
                UserDefaults.standard.set(previousSetting, forKey: settingKey)
            } else {
                UserDefaults.standard.removeObject(forKey: settingKey)
            }
        }

        let state = RuneAppState()
        let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        viewModel.loadDemoCluster()
        viewModel.setSection(.workloads)
        viewModel.setWorkloadKind(.pod)

        let host = NSHostingController(
            rootView: RuneRootView(
                viewModel: viewModel,
                onLayoutSnapshotChange: nil,
                debugDisableBootstrap: true
            )
            .frame(width: 1_280, height: 800)
        )
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1_280, height: 800),
            styleMask: [.titled, .closable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.contentViewController = host
        window.makeKeyAndOrderFront(nil)
        defer {
            window.contentViewController = nil
            RuneTestWindow.close(window)
        }
        try await settle(window: window)
        XCTAssertEqual(state.selectedSection, .workloads)
        XCTAssertEqual(state.selectedWorkloadKind, .pod)

        UserDefaults.standard.set(true, forKey: settingKey)
        try await settle(window: window)

        NSApp.sendEvent(keyDownEvent(
            window: window,
            characters: "\t",
            charactersIgnoringModifiers: "\t",
            keyCode: 48
        ))
        try await settle(window: window)
        NSApp.sendEvent(keyDownEvent(
            window: window,
            characters: "\u{F703}",
            charactersIgnoringModifiers: "\u{F703}",
            keyCode: 124
        ))
        try await settle(window: window)

        XCTAssertEqual(
            state.selectedWorkloadKind,
            .deployment,
            "Tab from Sections must skip Contexts and put Right-arrow navigation in the content pane."
        )

        NSApp.sendEvent(keyDownEvent(
            window: window,
            characters: "\u{F702}",
            charactersIgnoringModifiers: "\u{F702}",
            keyCode: 123
        ))
        try await settle(window: window)
        XCTAssertEqual(state.selectedWorkloadKind, .pod)

        NSApp.sendEvent(keyDownEvent(
            window: window,
            modifierFlags: .shift,
            characters: "\t",
            charactersIgnoringModifiers: "\t",
            keyCode: 48
        ))
        try await settle(window: window)
        NSApp.sendEvent(keyDownEvent(
            window: window,
            characters: "\t",
            charactersIgnoringModifiers: "\t",
            keyCode: 48
        ))
        try await settle(window: window)
        NSApp.sendEvent(keyDownEvent(
            window: window,
            characters: "\u{F703}",
            charactersIgnoringModifiers: "\u{F703}",
            keyCode: 124
        ))
        try await settle(window: window)

        XCTAssertEqual(
            state.selectedWorkloadKind,
            .deployment,
            "Shift-Tab from content must return to Sections, so the next Tab reaches content instead of the skipped Contexts pane."
        )
    }

    func testKeyboardNavigationIsScopedToItsOwningAppKitWindow() async throws {
        let settingKey = RuneSettingsKeys.skipClusterOnTabNavigationFromSections
        let previousSetting = UserDefaults.standard.persistedTestValue(forKey: settingKey)
        UserDefaults.standard.set(true, forKey: settingKey)
        defer {
            if let previousSetting {
                UserDefaults.standard.set(previousSetting, forKey: settingKey)
            } else {
                UserDefaults.standard.removeObject(forKey: settingKey)
            }
        }

        func makeWorkspace() -> (RuneAppState, NSHostingController<AnyView>, NSWindow) {
            let state = RuneAppState()
            let viewModel = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
            viewModel.loadDemoCluster()
            viewModel.setSection(.workloads)
            viewModel.setWorkloadKind(.pod)
            let host = NSHostingController(
                rootView: AnyView(RuneRootView(
                    viewModel: viewModel,
                    onLayoutSnapshotChange: nil,
                    debugDisableBootstrap: true
                )
                .frame(width: 1_280, height: 800))
            )
            let window = NSWindow(
                contentRect: NSRect(x: 0, y: 0, width: 1_280, height: 800),
                styleMask: [.titled, .closable, .resizable],
                backing: .buffered,
                defer: false
            )
            window.contentViewController = host
            return (state, host, window)
        }

        let first = makeWorkspace()
        let second = makeWorkspace()
        first.2.makeKeyAndOrderFront(nil)
        try await settle(window: first.2)
        second.2.makeKeyAndOrderFront(nil)
        try await settle(window: second.2)
        first.2.makeKeyAndOrderFront(nil)
        try await settle(window: first.2)
        defer {
            first.2.contentViewController = nil
            second.2.contentViewController = nil
            RuneTestWindow.close(first.2)
            RuneTestWindow.close(second.2)
            _ = first.1
            _ = second.1
        }
        NSApp.sendEvent(keyDownEvent(
            window: first.2,
            characters: "\t",
            charactersIgnoringModifiers: "\t",
            keyCode: 48
        ))
        NSApp.sendEvent(keyDownEvent(
            window: first.2,
            characters: "\u{F703}",
            charactersIgnoringModifiers: "\u{F703}",
            keyCode: 124
        ))
        try await settle(window: first.2)

        XCTAssertEqual(first.0.selectedWorkloadKind, .deployment)
        XCTAssertEqual(second.0.selectedWorkloadKind, .pod, "The inactive second window must remain unchanged.")
    }

    func testDetailPaneArrowKeysCycleInspectorTabsAcrossSections() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let navigationContextBlock = try functionBlock(
            named: "var keyboardNavigationContext: RuneRootKeyboardNavigationContext",
            endingBefore: "var keyboardNavigationSuspended: Bool",
            in: rootViewSource
        )
        let localKeyBlock = try functionBlock(
            named: "func handleLocalKeyEvent(_ event: NSEvent) -> NSEvent?",
            endingBefore: "func shouldHandleTabNavigation",
            in: rootViewSource
        )
        let arrowGuardBlock = try functionBlock(
            named: "func shouldHandlePaneArrowNavigation(_ event: NSEvent) -> Bool",
            endingBefore: "func configuredAction(for event: NSEvent) -> RuneKeyBindingAction?",
            in: rootViewSource
        )
        let detailMoveBlock = try functionBlock(
            named: "func moveDetailInspectorTab(_ direction: MoveCommandDirection)",
            endingBefore: "func advancedTab",
            in: rootViewSource
        )

        XCTAssertTrue(navigationContextBlock.contains("RuneRootKeyboardNavigationContext("))
        XCTAssertTrue(navigationContextBlock.contains("kubeConfigImportReviewPresented:"))
        XCTAssertTrue(navigationContextBlock.contains("addClusterPopoverPresented:"))
        XCTAssertTrue(navigationContextBlock.contains("addClusterProviderPresented:"))
        XCTAssertTrue(navigationContextBlock.contains("pendingWriteConfirmationPresented:"))
        XCTAssertTrue(navigationContextBlock.contains("editableTextResponderActive:"))
        XCTAssertTrue(localKeyBlock.contains("shouldHandlePaneArrowNavigation(event)"))
        XCTAssertTrue(localKeyBlock.contains("moveKeyboardSelection(.left)"))
        XCTAssertTrue(localKeyBlock.contains("moveKeyboardSelection(.right)"))
        XCTAssertTrue(arrowGuardBlock.contains("event.keyCode == 123 || event.keyCode == 124"))
        XCTAssertTrue(arrowGuardBlock.contains("keyboardPaneFocus == .detail || (keyboardPaneFocus == .content && viewModel.state.selectedSection != .terminal)"))
        XCTAssertTrue(arrowGuardBlock.contains("[.command, .option, .control, .shift, .function]"))
        XCTAssertTrue(rootViewSource.contains("let nextTab = advancedTab(current: effectiveHelmBrowserTab, direction: direction)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.setHelmBrowserResourceFamily(nextTab.resourceListFamily)"))
        XCTAssertTrue(detailMoveBlock.contains("case .operatorResource:"))
        XCTAssertTrue(detailMoveBlock.contains("genericResourceManifestTab = advancedTab(current: genericResourceManifestTab, direction: direction)"))
        XCTAssertTrue(detailMoveBlock.contains("case .release:"))
        XCTAssertTrue(detailMoveBlock.contains("helmInspectorTab = advancedTab(current: helmInspectorTab, direction: direction)"))
        XCTAssertTrue(detailMoveBlock.contains("case .terminal:"))
        XCTAssertTrue(detailMoveBlock.contains("terminalInspectorTab = advancedTab(current: terminalInspectorTab, direction: direction)"))
    }

    func testOperatorResourcesSupportDescribeAndYAMLKeyboardNavigation() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let describeBlock = try functionBlock(
            named: "func openDescribeInspectorForSelection() -> Bool",
            endingBefore: "func openYAMLInspectorForSelection",
            in: rootViewSource
        )
        let yamlBlock = try functionBlock(
            named: "func openYAMLInspectorForSelection() -> Bool",
            endingBefore: "func openYAMLEditorForSelection",
            in: rootViewSource
        )

        for block in [describeBlock, yamlBlock] {
            XCTAssertTrue(block.contains("case .helm:"))
            XCTAssertTrue(block.contains("guard selectedHelmInspectorMode == .operatorResource else { return false }"))
            XCTAssertTrue(block.contains("genericResourceManifestTab ="))
        }
        XCTAssertTrue(describeBlock.contains("genericResourceManifestTab = .describe"))
        XCTAssertTrue(yamlBlock.contains("genericResourceManifestTab = .yaml"))
    }

    func testHelmContentKeyboardNavigationUsesTheActiveBrowserTab() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let moveSelectionBlock = try functionBlock(
            named: "func moveContentSelection(_ direction: MoveCommandDirection)",
            endingBefore: "func moveOverviewCardSelection",
            in: rootViewSource
        )

        XCTAssertTrue(moveSelectionBlock.contains("switch effectiveHelmBrowserTab"))
        XCTAssertTrue(moveSelectionBlock.contains("case .releases:"))
        XCTAssertTrue(moveSelectionBlock.contains("items: viewModel.visibleHelmReleases"))
        XCTAssertTrue(moveSelectionBlock.contains("case .operatorResources:"))
        XCTAssertTrue(moveSelectionBlock.contains("items: viewModel.pagedOperatorResources"))
        XCTAssertTrue(moveSelectionBlock.contains("viewModel.selectOperatorResource(next)"))
    }

    func testHelmKeyboardTabChangeSynchronizesTheLoadedResourceFamily() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let moveKindBlock = try functionBlock(
            named: "func moveContentKindIfNeeded(_ direction: MoveCommandDirection) -> Bool",
            endingBefore: "func contentKindsForSelectedSection",
            in: rootViewSource
        )

        XCTAssertTrue(moveKindBlock.contains("let nextTab = advancedTab(current: effectiveHelmBrowserTab, direction: direction)"))
        XCTAssertTrue(moveKindBlock.contains("helmBrowserTab = nextTab"))
        XCTAssertTrue(moveKindBlock.contains("viewModel.setHelmBrowserResourceFamily(nextTab.resourceListFamily)"))
    }

    func testPreferencesExposeArrowKeysForHistoryBindings() throws {
        let testFile = URL(fileURLWithPath: #filePath)
        let root = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let preferencesPath = root.appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift").path
        let preferencesSource = try String(contentsOfFile: preferencesPath, encoding: .utf8)

        XCTAssertTrue(preferencesSource.contains("[\"[\", \"]\", \"/\", \".\", \":\", \"?\", \"left\", \"right\"]"))
    }

    func testPreferencesExposeSupportedK9sStyleActionBindings() throws {
        let testFile = URL(fileURLWithPath: #filePath)
        let root = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let preferencesPath = root.appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift").path
        let keyBindingsPath = root.appendingPathComponent("Sources/RuneCore/Models/RuneKeyBindings.swift").path
        let rootViewSource = try RuneRootViewSource.text()
        let preferencesSource = try String(contentsOfFile: preferencesPath, encoding: .utf8)
        let keyBindingsSource = try String(contentsOfFile: keyBindingsPath, encoding: .utf8)

        XCTAssertTrue(preferencesSource.contains("Button(settingsString(.settingsResetToDefault))"))
        XCTAssertFalse(preferencesSource.contains("Reset to k9s-style defaults"))
        XCTAssertTrue(preferencesSource.contains("detail: settingsString(.settingsDefaultShortcutsDetail)"))
        XCTAssertTrue(preferencesSource.contains("Toggle(\"⌃\""))
        XCTAssertTrue(keyBindingsSource.contains("case commandPalette"))
        XCTAssertTrue(keyBindingsSource.contains("case filterResources"))
        XCTAssertTrue(keyBindingsSource.contains("case edit"))
        XCTAssertTrue(keyBindingsSource.contains("case delete"))
        XCTAssertTrue(keyBindingsSource.contains("case saveLogs"))
        XCTAssertTrue(keyBindingsSource.contains("case saveToExportFolder"))
        XCTAssertTrue(keyBindingsSource.contains("case saveAndOpen"))
        XCTAssertTrue(keyBindingsSource.contains("RuneKeyboardShortcut(key: \":\", requiresShift: false)"))
        XCTAssertTrue(keyBindingsSource.contains("RuneKeyboardShortcut(key: \"/\", requiresShift: false)"))
        XCTAssertTrue(keyBindingsSource.contains("RuneKeyboardShortcut(key: \"e\", requiresShift: false)"))
        XCTAssertTrue(keyBindingsSource.contains("RuneKeyboardShortcut(key: \"d\", requiresShift: false, requiresControl: true)"))
        XCTAssertTrue(keyBindingsSource.contains("RuneKeyboardShortcut(key: \"s\", requiresShift: false, requiresCommand: true)"))
        XCTAssertTrue(keyBindingsSource.contains("RuneKeyboardShortcut(key: \"s\", requiresShift: false, requiresControl: true)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.presentCommandPalette()"))
        XCTAssertTrue(rootViewSource.contains("return focusResourceFilterFromKeyBinding()"))
        XCTAssertTrue(rootViewSource.contains("return openYAMLEditorForSelection()"))
        XCTAssertTrue(rootViewSource.contains("return saveCurrentDetailFromKeyBinding()"))
        XCTAssertTrue(rootViewSource.contains("return saveCurrentDetailToExportFolder(openAfterSave: false)"))
        XCTAssertTrue(rootViewSource.contains("return saveCurrentDetailToExportFolder(openAfterSave: true)"))
        XCTAssertTrue(rootViewSource.contains(".onChange(of: viewModel.workspaceCommandRequest)"))
        XCTAssertTrue(rootViewSource.contains("handleWorkspaceCommand(request.command)"))
        XCTAssertTrue(rootViewSource.contains("return deleteSelectionFromKeyBinding()"))
    }

    func testSaveShortcutExportsFocusedDetailPanel() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let saveBlock = try functionBlock(
            named: "func saveCurrentDetailFromKeyBinding() -> Bool",
            endingBefore: "func openShellOrScaleInspectorForSelection",
            in: rootViewSource
        )

        XCTAssertTrue(saveBlock.contains("guard keyboardPaneFocus == .content || keyboardPaneFocus == .detail else { return false }"))
        XCTAssertTrue(saveBlock.contains("podInspectorTab"))
        XCTAssertTrue(saveBlock.contains("deploymentInspectorTab"))
        XCTAssertTrue(saveBlock.contains("serviceInspectorTab"))
        XCTAssertTrue(saveBlock.contains("genericResourceManifestTab"))
        XCTAssertTrue(saveBlock.contains("helmInspectorTab"))
        XCTAssertTrue(saveBlock.contains("switch selectedHelmInspectorMode"))
        XCTAssertTrue(saveBlock.contains("case .operatorResource:"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentLogs()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentResourceYAML()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentResourceDescribe()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentRolloutHistory()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentHelmValues()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentHelmManifest()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentHelmHistory()"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentLogsToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentResourceYAMLToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentResourceDescribeToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentRolloutHistoryToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentHelmValuesToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentHelmManifestToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveCurrentHelmHistoryToExportFolder(openAfterSave: openAfterSave)"))
        XCTAssertTrue(saveBlock.contains("viewModel.saveActiveTerminalTranscriptToExportFolder(openAfterSave: openAfterSave)"))
    }

    func testAppCommandsExposeHistoryArrowShortcuts() throws {
        let testFile = URL(fileURLWithPath: #filePath)
        let root = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let appPath = root.appendingPathComponent("Sources/RuneApp/RuneApp.swift").path
        let appSource = try String(contentsOfFile: appPath, encoding: .utf8)

        XCTAssertTrue(appSource.contains("Button(language.text(.back))"))
        XCTAssertTrue(appSource.contains("Button(language.text(.forward))"))
        XCTAssertTrue(appSource.contains(".keyboardShortcut(.leftArrow, modifiers: [.command, .option])"))
        XCTAssertTrue(appSource.contains(".keyboardShortcut(.rightArrow, modifiers: [.command, .option])"))
    }

    func testAppShortcutsExposeParameterizedContextAndWorkspaceLaunches() throws {
        let shortcutsSource = try String(contentsOfFile: runeAppShortcutsPath, encoding: .utf8)
        let rootSource = try RuneRootViewSource.text()

        XCTAssertTrue(shortcutsSource.contains("struct OpenRuneContextIntent: AppIntent"))
        XCTAssertTrue(shortcutsSource.contains("@Parameter(title: \"Context Name\")"))
        XCTAssertTrue(shortcutsSource.contains("RunePendingLaunchRequest(action: .recentContexts, query: contextName)"))
        XCTAssertTrue(shortcutsSource.contains("struct OpenRuneWorkspaceIntent: AppIntent"))
        XCTAssertTrue(shortcutsSource.contains("@Parameter(title: \"Workspace Name\")"))
        XCTAssertTrue(shortcutsSource.contains("RunePendingLaunchRequest(action: .savedWorkspaces, query: workspaceName)"))
        XCTAssertTrue(rootSource.contains("consumeRunePendingLaunchRequest()"))
        XCTAssertTrue(rootSource.contains("launchCommandPaletteQuery(prefix: \":ctx\", query: request.query)"))
        XCTAssertTrue(rootSource.contains("launchCommandPaletteQuery(prefix: \":ws\", query: request.query)"))
    }

    func testContextMenuDeleteOnlyArmsConfirmationWithoutSelectingOrReloading() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()

        XCTAssertTrue(viewModelSource.contains("func requestDeleteResource(kind: KubeResourceKind, name: String)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestDeleteResource(kind: .pod, name: pod.name)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestDeleteResource(kind: .deployment, name: deployment.name)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestDeleteResource(kind: .service, name: service.name)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.requestDeleteResource(kind: resource.kind, name: resource.name)"))
        XCTAssertFalse(rootViewSource.contains("viewModel.selectPod(pod)\n            viewModel.requestDeleteSelectedResource()"))
        XCTAssertFalse(rootViewSource.contains("viewModel.selectDeployment(deployment)\n            viewModel.requestDeleteSelectedResource()"))
        XCTAssertFalse(rootViewSource.contains("viewModel.selectService(service)\n            viewModel.requestDeleteSelectedResource()"))
        XCTAssertFalse(rootViewSource.contains("action(resource)\n            viewModel.requestDeleteSelectedResource()"))
    }

    func testWriteRefreshDoesNotDuplicateInspectorDetailsLoad() throws {
        let viewModelSource = try RuneAppViewModelSource.text()
        let confirmBlock = try functionBlock(
            named: "public func confirmPendingWriteAction()",
            endingBefore: "private func auditDetails",
            in: viewModelSource
        )

        XCTAssertTrue(confirmBlock.contains("try await loadResourceSnapshot("))
        XCTAssertFalse(confirmBlock.contains("shouldReloadResourceInspectorAfterWrite"))
        XCTAssertFalse(confirmBlock.contains("loadResourceDetailsForCurrentSelection()"))
    }

    func testProductionDestructiveWriteHasSecondConfirmationGate() throws {
        let viewModelSource = try RuneAppViewModelSource.text()
        let confirmBlock = try functionBlock(
            named: "public func confirmPendingWriteAction()",
            endingBefore: "private func auditDetails",
            in: viewModelSource
        )

        XCTAssertTrue(viewModelSource.contains("public internal(set) var pendingProductionDestructiveConfirmation"))
        XCTAssertTrue(viewModelSource.contains("text(.writeConfirmProductionSecondConfirmationMessage"))
        XCTAssertTrue(viewModelSource.contains("struct PendingWriteScopeSnapshot"))
        XCTAssertTrue(viewModelSource.contains("let kubeConfigSources: [KubeConfigSource]"))
        XCTAssertTrue(viewModelSource.contains("let namespace: String"))
        XCTAssertTrue(viewModelSource.contains("let isProduction: Bool"))
        XCTAssertTrue(confirmBlock.contains("scope.isProduction"))
        XCTAssertTrue(confirmBlock.contains("action.isDestructive"))
        XCTAssertTrue(confirmBlock.contains("requiresProductionSecondConfirmation"))
        XCTAssertTrue(confirmBlock.contains("pendingProductionDestructiveConfirmation != action"))
        XCTAssertTrue(confirmBlock.contains("pendingProductionDestructiveConfirmationScopeID != scope.id"))
        XCTAssertTrue(confirmBlock.contains("pendingProductionDestructiveConfirmation = action"))
        XCTAssertTrue(confirmBlock.contains("from: scope.kubeConfigSources"))
        XCTAssertTrue(confirmBlock.contains("context: scope.context"))
        XCTAssertTrue(confirmBlock.contains("namespace: scope.namespace"))
    }

    func testPendingWriteDialogDismissDoesNotCancelProductionReviewStep() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let bindingBlock = try functionBlock(
            named: "var pendingWriteActionPresentedBinding",
            endingBefore: "func confirmPendingWriteActionFromDialog",
            in: rootViewSource
        )
        let confirmBlock = try functionBlock(
            named: "func confirmPendingWriteActionFromDialog()",
            endingBefore: "func cancelPendingWriteActionFromDialog",
            in: rootViewSource
        )

        XCTAssertTrue(rootViewSource.contains("@State var isConfirmingPendingWriteActionFromDialog = false"))
        XCTAssertTrue(bindingBlock.contains("get: { viewModel.pendingWriteAction != nil }"))
        XCTAssertTrue(bindingBlock.contains("guard !isConfirmingPendingWriteActionFromDialog else { return }"))
        XCTAssertTrue(confirmBlock.contains("isConfirmingPendingWriteActionFromDialog = true"))
        XCTAssertTrue(confirmBlock.contains("viewModel.confirmPendingWriteAction()"))
        XCTAssertTrue(confirmBlock.contains("isConfirmingPendingWriteActionFromDialog = false"))
        XCTAssertTrue(rootViewSource.contains("func cancelPendingWriteActionFromDialog()"))
    }

    func testContextMenuExposesManualProductionMarking() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()
        let stateSource = try String(contentsOfFile: runeAppStatePath, encoding: .utf8)
        let preferencesSource = try String(contentsOfFile: contextPreferencesStorePath, encoding: .utf8)

        XCTAssertTrue(preferencesSource.contains("loadManualProductionContextIDs"))
        XCTAssertTrue(preferencesSource.contains("rune.manual.production.contexts"))
        XCTAssertTrue(stateSource.contains("manualProductionContextIDs"))
        XCTAssertTrue(viewModelSource.contains("public func toggleProductionMark(for context: KubeContext)"))
        XCTAssertTrue(viewModelSource.contains("public func isManuallyMarkedProduction(_ context: KubeContext)"))
        XCTAssertTrue(rootViewSource.contains(".contextMarkAsProduction"))
        XCTAssertTrue(rootViewSource.contains(".contextUnmarkProduction"))
        XCTAssertTrue(rootViewSource.contains("viewModel.isProductionContext(context)"))
        XCTAssertTrue(rootViewSource.contains(".productionContextActive"))
        XCTAssertTrue(rootViewSource.contains(".nonProductionContext"))
    }

    func testCustomResourceBrowserUsesPaginationAndPinnedColumns() throws {
        let rootViewSource = try RuneRootViewSource.text()
        let viewModelSource = try RuneAppViewModelSource.text()
        let kubeClientSource = try String(contentsOfFile: kubernetesClientPath, encoding: .utf8)

        XCTAssertTrue(viewModelSource.contains("static let operatorResourcePageSize = 40"))
        XCTAssertTrue(viewModelSource.contains("OperatorResourceFocus"))
        XCTAssertTrue(viewModelSource.contains("public func setOperatorResourceFocus(_ focus: OperatorResourceFocus)"))
        XCTAssertTrue(viewModelSource.contains("public static func isGitOpsOperatorResource"))
        XCTAssertTrue(viewModelSource.contains("public var pagedOperatorResources"))
        XCTAssertTrue(viewModelSource.contains("OperatorResourceListSortColumn"))
        XCTAssertTrue(viewModelSource.contains("toggleOperatorResourceSort"))
        XCTAssertTrue(rootViewSource.contains("appString(.operatorResourceFocusAccessibility)"))
        XCTAssertTrue(rootViewSource.contains("ForEach(OperatorResourceFocus.allCases)"))
        XCTAssertTrue(rootViewSource.contains("viewModel.setOperatorResourceFocus(focus)"))
        XCTAssertTrue(rootViewSource.contains("scopeDescription: operatorResourceScopeDescription"))
        XCTAssertTrue(rootViewSource.contains("var helmResourceListToolbarActions: some View"))
        XCTAssertTrue(rootViewSource.contains("var operatorResourceToolbarActions: some View"))
        XCTAssertTrue(rootViewSource.contains("helmNamespaceScopeMenu(compact:"))
        XCTAssertTrue(rootViewSource.contains("AppKitOperatorResourceListView("))
        XCTAssertTrue(rootViewSource.contains("resources: viewModel.pagedOperatorResources"))
        XCTAssertTrue(rootViewSource.contains("sortColumn: viewModel.operatorResourceSortColumn"))
        XCTAssertTrue(rootViewSource.contains("onToggleSort: viewModel.toggleOperatorResourceSort"))
        XCTAssertTrue(rootViewSource.contains("viewModel.toggleOperatorPrinterColumnsForCurrentFamily()"))
        XCTAssertTrue(rootViewSource.contains("showsPrinterColumns: viewModel.showsOperatorPrinterColumnsForCurrentFamily"))
        XCTAssertTrue(viewModelSource.contains("resource.printerColumns"))
        XCTAssertTrue(viewModelSource.contains("hiddenOperatorPrinterColumnFamilies"))
        XCTAssertTrue(viewModelSource.contains("contextPreferences.saveHiddenOperatorPrinterColumnFamilies"))
        XCTAssertTrue(kubeClientSource.contains(".prefix(48)"))
        XCTAssertTrue(kubeClientSource.contains(".prefix(16)"))
        XCTAssertTrue(kubeClientSource.contains("if output.count >= 500 { return output }"))
        XCTAssertTrue(kubeClientSource.contains("/apis/apiextensions.k8s.io/v1/customresourcedefinitions"))
        XCTAssertTrue(kubeClientSource.contains("parseCRDPrinterColumnDefinitions"))
        XCTAssertTrue(kubeClientSource.contains("value(atJSONPath: definition.jsonPath"))
        let appKitSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)
        XCTAssertTrue(appKitSource.contains("case printerColumns"))
        XCTAssertTrue(appKitSource.contains("return RuneLanguage.current.text(.columnPrinterColumns)"))
        XCTAssertTrue(appKitSource.contains("operatorPrinterColumnsColumnWidth"))
        XCTAssertTrue(appKitSource.contains("unavailable: parent.showsPrinterColumns ? [] : [OperatorResourceColumn.printerColumns.rawValue]"))
    }

    private var runeRootViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/RuneRootView.swift").path
    }

    private var kubernetesConnectionOnboardingViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent(
            "Sources/RuneUI/Views/KubernetesConnectionOnboardingView.swift"
        ).path
    }

    private var runeAppShortcutsPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneApp/RuneAppShortcuts.swift").path
    }

    private var rbacCanISimulatorPanelPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/RBACCanISimulatorPanel.swift").path
    }

    private var resourceRelationshipViewsPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/ResourceRelationshipViews.swift").path
    }

    private var deploymentRolloutHistoryViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/DeploymentRolloutHistoryView.swift").path
    }

    private var kubeConfigImportReviewPanelPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/KubeConfigImportReviewPanel.swift").path
    }

    private var kubeConfigImportReviewSheetPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/KubeConfigImportReviewSheet.swift").path
    }

    private var addClusterProviderPresentationPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent(
            "Sources/RuneUI/Presentation/AddClusterProviderPresentation.swift"
        ).path
    }

    private var addClusterNativeContextSectionPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent(
            "Sources/RuneUI/Views/AddClusterNativeContextSection.swift"
        ).path
    }

    private var addClusterProviderCredentialFieldPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent(
            "Sources/RuneUI/Views/AddClusterProviderCredentialField.swift"
        ).path
    }

    private var addClusterPopoverViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/AddClusterPopoverView.swift").path
    }

    private var contextSidebarRowPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/ContextSidebarRow.swift").path
    }

    private var appKitPodTableViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/AppKitPodTableView.swift").path
    }

    private var overviewClusterSignalsPanelViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/OverviewClusterSignalsPanelView.swift").path
    }

    private var overviewRecentEventsPanelViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/OverviewRecentEventsPanelView.swift").path
    }

    private func functionBlock(named startMarker: String, endingBefore endMarker: String, in source: String) throws -> String {
        guard let start = source.range(of: startMarker),
              let end = source.range(of: endMarker, range: start.upperBound..<source.endIndex) else {
            throw XCTSkip("Could not locate source block between \(startMarker) and \(endMarker)")
        }
        return String(source[start.lowerBound..<end.lowerBound])
    }

    private func settle(window: NSWindow) async throws {
        for _ in 0..<8 {
            window.contentView?.layoutSubtreeIfNeeded()
            try await Task.sleep(nanoseconds: 30_000_000)
        }
    }

    private func keyDownEvent(
        window: NSWindow,
        modifierFlags: NSEvent.ModifierFlags = [],
        characters: String,
        charactersIgnoringModifiers: String,
        keyCode: UInt16
    ) -> NSEvent {
        NSEvent.keyEvent(
            with: .keyDown,
            location: .zero,
            modifierFlags: modifierFlags,
            timestamp: ProcessInfo.processInfo.systemUptime,
            windowNumber: window.windowNumber,
            context: nil,
            characters: characters,
            charactersIgnoringModifiers: charactersIgnoringModifiers,
            isARepeat: false,
            keyCode: keyCode
        )!
    }

    private func findConstrainedOverflowingScrollView(in view: NSView) -> NSScrollView? {
        allScrollViews(in: view)
            .filter { scrollView in
                let documentHeight = scrollView.documentView?.frame.height ?? 0
                let viewportHeight = scrollView.contentView.bounds.height
                return documentHeight > viewportHeight + 400
                    && viewportHeight >= 80
                    && viewportHeight < 360
            }
            .min { lhs, rhs in
                lhs.frame.minX < rhs.frame.minX
            }
    }

    private func allScrollViews(in view: NSView) -> [NSScrollView] {
        var scrollViews: [NSScrollView] = []
        if let scrollView = view as? NSScrollView {
            scrollViews.append(scrollView)
        }

        for subview in view.subviews {
            scrollViews.append(contentsOf: allScrollViews(in: subview))
        }

        return scrollViews
    }

    private func allTextViews(in view: NSView) -> [NSTextView] {
        var textViews: [NSTextView] = []
        if let textView = view as? NSTextView {
            textViews.append(textView)
        }

        for subview in view.subviews {
            textViews.append(contentsOf: allTextViews(in: subview))
        }

        return textViews
    }

    private func allPopUpButtons(in view: NSView) -> [NSPopUpButton] {
        var popUpButtons: [NSPopUpButton] = []
        if let popUpButton = view as? NSPopUpButton {
            popUpButtons.append(popUpButton)
        }

        for subview in view.subviews {
            popUpButtons.append(contentsOf: allPopUpButtons(in: subview))
        }

        return popUpButtons
    }

    private func allSegmentedControls(in view: NSView) -> [NSSegmentedControl] {
        var segmentedControls: [NSSegmentedControl] = []
        if let segmentedControl = view as? NSSegmentedControl {
            segmentedControls.append(segmentedControl)
        }

        for subview in view.subviews {
            segmentedControls.append(contentsOf: allSegmentedControls(in: subview))
        }

        return segmentedControls
    }

    private func findTerminalTranscriptScrollView(in view: NSView) -> NSScrollView? {
        allScrollViews(in: view).first { scrollView in
            guard let textView = scrollView.documentView as? NSTextView else { return false }
            return textView.string.contains("wide terminal line")
        }
    }

    private var kubeConfigPickerPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Services/KubeConfigPicker.swift").path
    }

    private var resourceTerminalInspectorViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/ResourceTerminalInspectorView.swift").path
    }

    private var terminalShellPanelViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalShellPanelView.swift").path
    }

    private var terminalPortForwardPanelViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalPortForwardPanelView.swift").path
    }

    private var terminalSessionTabBarPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalSessionTabBar.swift").path
    }

    private var terminalLogTabBarPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalLogTabBar.swift").path
    }

    private var terminalTabStripPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalTabStrip.swift").path
    }

    private var terminalSessionControlRowPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalSessionControlRow.swift").path
    }

    private var terminalPodSelectorRowPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalPodSelectorRow.swift").path
    }

    private var favoritePodPickerPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/FavoritePodPicker.swift").path
    }

    private var terminalTranscriptSurfacePath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalTranscriptSurface.swift").path
    }

    private var terminalKubectlCommandBuilderPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalKubectlCommandBuilder.swift").path
    }

    private var runePreferencesViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift").path
    }

    private var kubernetesClientPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneKube/KubernetesClient.swift").path
    }

    private var kubernetesRESTClientPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneKube/KubernetesAPI/KubernetesRESTClient.swift").path
    }

    private var runeGlassShellPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Design/Components/RuneGlassShell.swift").path
    }

    private var runeDesignComponentsPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Design/Components/RuneDesignComponents.swift").path
    }

    private var runeThemePalettePath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Design/Tokens/RuneThemePalette.swift").path
    }

    private var runeThemePresentationPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Design/Tokens/RuneThemePresentation.swift").path
    }

    private var appKitManifestTextViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/AppKitManifestTextView.swift").path
    }

    private var resourceLogsInspectorViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/ResourceLogsInspectorView.swift").path
    }

    private var resourceDescribeInspectorViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/ResourceDescribeInspectorView.swift").path
    }

    private var resourceYAMLInspectorViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/ResourceYAMLInspectorView.swift").path
    }

    private var commandPaletteViewPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Views/CommandPaletteView.swift").path
    }

    private var runeAppStatePath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneCore/State/RuneAppState.swift").path
    }

    private var contextPreferencesStorePath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneUI/Services/ContextPreferencesStore.swift").path
    }

    private var runeSettingsKeysPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("Sources/RuneCore/RuneSettingsKeys.swift").path
    }

    private var localK8sIntegrationReportScriptPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("scripts/run-local-k8s-integration-report.sh").path
    }

    private var localK8sVersionMatrixScriptPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("scripts/run-local-k8s-version-matrix.sh").path
    }

    private var dockerComposeFilePath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("docker-compose/docker-compose.fake-k8s.yml").path
    }

    private var dockerComposeReadmePath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("docker-compose/README.md").path
    }

    private var dockerComposeOrbitBootstrapManifestPath: String {
        let testFile = URL(fileURLWithPath: #filePath)
        let repoRoot = testFile
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        return repoRoot.appendingPathComponent("docker-compose/manifests/orbit/bootstrap.yaml").path
    }
}
