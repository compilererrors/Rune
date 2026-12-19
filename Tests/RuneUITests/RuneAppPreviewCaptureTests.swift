// The scripted scenario it drives exists only in debug builds.
#if DEBUG
import AppKit
import AVFoundation
import CoreVideo
import RuneCore
@testable import RuneUI
import XCTest

/// Footage for the three App Store App Previews, against the local Docker
/// Compose K3s clusters: overview, logs and access. Each test records Rune's
/// own window at 2880 by 1620 (a 1440 by 810 point window, 16 by 9, so the
/// renderer can zoom in and stay sharp) into
/// `<name>-recording.mov`, with `<name>-markers.json` saying where each scene
/// starts, in seconds; the marketing renderer cuts the previews from them.
/// Needs no screen recording or accessibility permission.
///
/// Runs only when `RUNE_UI_APPPREVIEW_DIR` is set; see
/// `RuneAppStoreCaptureFixture` for the rest. Run one test at a time.
@MainActor
final class RuneAppPreviewCaptureTests: XCTestCase {
    /// One scene from each part of Rune.
    func testRecordOverviewPreviewFootage() async throws {
        try await record("overview", steps: [
            (.overview, 4),
            (.workloadPodLogs, 6),
            (.workloadDeploymentUnifiedLogs, 5),
            (.terminalLogs, 7),
            (.workloadDeploymentYAMLValidation, 4),
            (.authDoctor, 6),
            (.rbacCanI, 4)
        ]) { step, take in
            switch step {
            case .terminalLogs:
                await take.pause(0.7)
                for character in "ps -o pid,comm" {
                    take.viewModel.terminalSessionInput.append(character)
                    await take.pause(0.09)
                }
                take.viewModel.sendTerminalSessionInput()
            case .authDoctor:
                // Run it again on camera so the checks fill in.
                await take.pause(0.5)
                take.viewModel.runAuthDoctor()
            default:
                break
            }
        } after: { take in
            let viewModel = take.viewModel
            viewModel.setSection(.workloads)
            viewModel.setWorkloadKind(.pod)
            await take.pause(1.5)
            take.mark("commandPalette")
            viewModel.presentCommandPalette()
            await take.pause(0.7)
            await take.typeSlowly(":po log", every: 0.14)
            await take.pause(1.4)
            take.press("\r", keyCode: 36)
            await take.pause(3)
            if take.state.isCommandPalettePresented { viewModel.dismissCommandPalette() }
            viewModel.setSection(.overview)
            await take.pause(1.5)
            take.mark("closing")
            await take.pause(5)
        }
    }

    /// Every container in one timeline, timestamps, one container, how many
    /// lines, search, a whole deployment, a service, log tabs beside the
    /// shell, and saving from the palette.
    func testRecordLogsPreviewFootage() async throws {
        try await record("logs", steps: [
            (.workloadPodLogs, 0),
            (.workloadDeploymentUnifiedLogs, 5),
            (.networkingServiceUnifiedLogs, 4.5),
            (.terminalLogs, 4.5)
        ], prepare: { fixture in
            // Off at first, so the preview can turn them on.
            fixture.setSetting(false, forKey: RuneSettingsKeys.logsShowTimestamps)
        }) { step, take in
            let viewModel = take.viewModel
            switch step {
            case .workloadPodLogs:
                await take.pause(2.8)
                take.mark("timestamps")
                take.fixture.setSetting(true, forKey: RuneSettingsKeys.logsShowTimestamps)
                await take.pause(3.2)
                take.mark("oneContainer")
                viewModel.selectedLogContainer = "sidecar"
                viewModel.reloadLogsForSelection()
                await take.pause(2.8)
                take.mark("range")
                viewModel.selectedLogContainer = ""
                viewModel.selectedLogPreset = .customOne
                viewModel.reloadLogsForSelection()
                await take.pause(2.2)
                viewModel.selectedLogPreset = .largeTail
                viewModel.reloadLogsForSelection()
                await take.pause(2.4)
                take.mark("search")
                take.press("f", keyCode: 3, modifiers: .command)
                await take.pause(0.5)
                await take.typeSlowly("index=1", every: 0.13)
                await take.pause(2.6)
            case .workloadDeploymentUnifiedLogs:
                await take.pause(1)
                viewModel.isLogTailModeEnabled = true
            default:
                break
            }
        } after: { take in
            let viewModel = take.viewModel
            take.mark("save")
            viewModel.presentCommandPalette()
            await take.pause(0.7)
            await take.typeSlowly(":so", every: 0.16)
            await take.pause(3.2)
            viewModel.dismissCommandPalette()
            await take.pause(1)
            take.mark("closing")
            await take.pause(5)
        }
    }

    /// Finding what failed in a busy log: lines stream in, errors stand out,
    /// the Levels menu leaves only them, and a search with a regular
    /// expression leaves one kind. Needs the `checkout-api` Deployment, a
    /// made-up shop, freshly started in alpha-zone: it writes 12 lines, and
    /// then a few a second once /tmp/go exists.
    func testRecordLogFiltersDemoFootage() async throws {
        try await record("log-filters", steps: [(.workloadPodLogs, 0)], prepare: { fixture in
            // The lines carry their own time.
            fixture.setSetting(false, forKey: RuneSettingsKeys.logsShowTimestamps)
            setenv("RUNE_DEBUG_LAYOUT_DETAIL_WIDTH", "850", 1)
        }) { _, take in
            let viewModel = take.viewModel
            let state = take.state
            viewModel.isSidebarVisible = false
            state.resourceSearchQuery = "checkout"
            guard let pod = state.pods.first(where: { $0.name.hasPrefix("checkout-api") }) else {
                return XCTFail("The checkout-api demo pod is missing")
            }
            viewModel.selectPod(pod)
            viewModel.reloadLogsForSelection()
            try? await take.fixture.waitUntil(timeout: 15) { state.podLogs.contains("/checkout") && !state.isLoadingLogs }
            viewModel.isLogTailModeEnabled = true
            await take.pause(4)

            // The shop waits with its next lines until this file is there, so
            // they all come in while the log still fits in the window.
            take.mark("follow")
            let admin = RuneAppStoreCaptureFixture.repoRoot
                .appendingPathComponent("docker-compose/generated/rune-fake-kubeconfig.yaml").path
            let go = ["--kubeconfig", admin, "--context", "fake-orbit-mesh", "-n", "alpha-zone", "exec", pod.name, "--", "touch", "/tmp/go"]
            Task.detached { _ = try? await PreviewViewer.kubectl(go) }
            await take.pause(8)

            take.mark("levels")
            await take.pause(0.5)
            take.chooseInLogSearchOptions("Levels", "Errors")
            await take.pause(0.2)
            take.mark("errors")
            await take.pause(7)

            take.chooseInLogSearchOptions("Levels", "Show All Levels", quickly: true)
            take.chooseInLogSearchOptions("Regular expression", quickly: true)
            take.chooseInLogSearchOptions("Line filter", "Show Only Matching Lines", quickly: true)
            await take.pause(1.5)
            take.mark("search")
            take.press("f", keyCode: 3, modifiers: .command)
            await take.pause(0.6)
            await take.typeSlowly("order \\d+ (created|paid)", every: 0.09)
            await take.pause(6)
        } after: { take in
            take.mark("closing")
            await take.pause(5)
        }
    }

    /// From a restart to its fix: Overview shows which pod restarted, the pod
    /// says why, the previous run's log shows what led to it, and the memory
    /// limit is raised in the YAML with a review first. Needs the made-up
    /// shop in the namespace `shop`, where `checkout` has run out of memory.
    func testRecordRestartStoryFootage() async throws {
        try await record("restart-story", steps: [(.overview, 0)], prepare: { fixture in
            fixture.setSetting(false, forKey: RuneSettingsKeys.logsShowTimestamps)
            setenv("RUNE_DEBUG_LAYOUT_NAMESPACE", "shop", 1)
        }) { _, take in
            let viewModel = take.viewModel
            let state = take.state
            viewModel.setNamespace("shop")
            viewModel.setSection(.overview)
            try? await take.fixture.waitUntil(timeout: 30) {
                state.overviewPods.contains { $0.totalRestarts > 0 && $0.name.hasPrefix("checkout") } && !state.isLoading
            }
            await take.pause(2)
            take.mark("restarts")
            await take.pause(1.4)
            take.scroll(at: 530, 600, to: 528, over: 1.3)
            await take.pause(2.4)
            await take.click(350, 412)
            await take.pause(2.8)
            await take.click(400, 446)
            try? await take.fixture.waitUntil(timeout: 10) { state.selectedPod?.totalRestarts == 3 && !state.isLoading }
            await take.pause(0.8)
            take.mark("reason")
            await take.pause(1.8)
            await take.click(944, 286)
            await take.pause(4.4)
            await take.click(1017, 385)
            try? await take.fixture.waitUntil(timeout: 10) { state.podLogs.contains("63 of 64 MB") && !state.isLoadingLogs }
            take.mark("previousLog")
            await take.pause(6.5)

            take.mark("deployment")
            await take.pause(1.2)
            await take.click(378, 150)
            try? await take.fixture.waitUntil(timeout: 20) { !state.deployments.isEmpty && !state.isLoading }
            viewModel.includePreviousLogs = false
            await take.pause(1.1)
            await take.click(330, 311)
            // The table takes no selection from a click made here.
            viewModel.selectDeployment(state.deployments.first { $0.name == "checkout" })
            try? await take.fixture.waitUntil(timeout: 10) { state.selectedDeployment?.name == "checkout" }
            await take.pause(1.1)
            await take.click(1167, 150)
            try? await take.fixture.waitUntil(timeout: 20) { state.resourceYAML.contains("memory: 64Mi") }
            await take.pause(1.2)
            await take.click(1014, 194)
            await take.pause(0.6)
            let editor = try? XCTUnwrap(take.showInEditor("memory: 64Mi"))
            await take.pause(1)

            take.mark("fix")
            await take.pause(1.6)
            if let editor {
                let limit = (editor.string as NSString).range(of: "memory: 64Mi")
                editor.setSelectedRange(NSRange(location: limit.location + 8, length: 4))
                await take.pause(0.5)
                for character in "256Mi" {
                    editor.insertText(String(character), replacementRange: editor.selectedRange())
                    await take.pause(0.16)
                }
            }
            await take.pause(2)
            await take.click(881, 194)
            try? await take.fixture.waitUntil(timeout: 15) { viewModel.pendingWriteAction != nil }
            await take.pause(0.6)
            take.mark("review")
            await take.pause(5.6)
            await take.click(887, 559)
            // The dialog is a window of its own, which the click doesn't reach.
            if viewModel.pendingWriteAction != nil { viewModel.confirmPendingWriteAction() }
            await take.pause(3)
        } after: { take in
            take.mark("closing")
            await take.pause(5)
        }
    }

    /// One story about access, as a user who may read but not exec: the
    /// shell is refused, Auth Doctor shows the login is fine, and RBAC Can I,
    /// filled in on camera, says exec is denied and logs are allowed.
    func testRecordAccessPreviewFootage() async throws {
        let viewer = try PreviewViewer.makeKubeconfig()
        try await record("access", steps: [
            (.authDoctor, 0),
            (.rbacCanI, 0)
        ], context: PreviewViewer.context, extraKubeconfigs: [viewer]) { step, take in
            let viewModel = take.viewModel
            let state = take.state
            switch step {
            case .authDoctor:
                // A wide shell for the pod, so the whole refusal fits on a line.
                await take.fixture.selectLogMatrixPod()
                viewModel.isDetailPaneVisible = false
                viewModel.setSection(.terminal)
                await take.pause(1.2)
                take.mark("denied")
                let name = RuneAppStoreCaptureFixture.podName
                if !state.terminalSessions.contains(where: { $0.podName == name }),
                   let pod = state.pods.first(where: { $0.name == name }) {
                    viewModel.startTerminalSession(for: pod)
                }
                await take.pause(5.5)
                viewModel.isDetailPaneVisible = true
                viewModel.setSection(.overview)
                await take.pause(0.8)
                take.mark("authDoctorRun")
                viewModel.runAuthDoctor()
                await take.pause(6)
            case .rbacCanI:
                // The scenario's own check ran first; start from empty fields.
                viewModel.rbacCanIVerb = ""
                viewModel.rbacCanIResource = ""
                viewModel.rbacCanISubresource = ""
                await take.pause(1.2)
                take.mark("canIExec")
                await take.pause(0.6)
                await take.fill(\.rbacCanIVerb, "create")
                await take.fill(\.rbacCanIResource, "pods")
                await take.fill(\.rbacCanISubresource, "exec")
                await take.pause(0.5)
                viewModel.runRBACCanISimulator()
                await take.pause(5)
                take.mark("canILogs")
                await take.pause(0.4)
                viewModel.rbacCanIVerb = ""
                viewModel.rbacCanISubresource = ""
                await take.fill(\.rbacCanIVerb, "get")
                await take.fill(\.rbacCanISubresource, "log")
                await take.pause(0.5)
                viewModel.runRBACCanISimulator()
                await take.pause(4.5)
            default:
                break
            }
        } after: { take in
            take.mark("closing")
            await take.pause(5)
        }
    }

    private typealias Steps = [(RuneRootLiveDebugScenarioStep, TimeInterval)]

    /// Runs the scenario's steps while recording. `during` runs once each step
    /// has settled, after its marker; the step's time is recorded after it.
    /// `after` runs once the scenario is done.
    private func record(
        _ name: String,
        steps: Steps,
        context: String = "fake-orbit-mesh",
        extraKubeconfigs: [URL] = [],
        prepare: (RuneAppStoreCaptureFixture) -> Void = { _ in },
        during: @escaping @MainActor (RuneRootLiveDebugScenarioStep, PreviewTake) async -> Void,
        after: @MainActor (PreviewTake) async throws -> Void
    ) async throws {
        let fixture = try await RuneAppStoreCaptureFixture(
            self,
            outputVariable: "RUNE_UI_APPPREVIEW_DIR",
            steps: steps.map(\.0),
            windowSize: NSSize(width: 1440, height: 810),
            context: context,
            extraKubeconfigs: extraKubeconfigs
        )
        prepare(fixture)
        let movie = fixture.output.appendingPathComponent("\(name)-recording.mov")
        try? FileManager.default.removeItem(at: movie)

        var settled = 0
        var current: PreviewTake?
        RuneRootLayoutDebug.liveScenarioSnapshotHandler = { step in
            guard let take = current, let dwell = steps.first(where: { $0.0 == step })?.1 else { return }
            await fixture.keepWindowSize()
            if step == .workloadPodLogs {
                await fixture.selectLogMatrixPod()
            }
            take.mark(step.rawValue)
            await during(step, take)
            await take.pause(dwell)
            settled += 1
        }
        defer { RuneRootLayoutDebug.liveScenarioSnapshotHandler = nil }

        // The recorder is in place before the scenario's first step can run.
        let window = fixture.openWindow()
        defer { fixture.closeWindow() }
        let recorder = try RuneWindowRecorder(url: movie, windowID: CGWindowID(window.windowNumber))
        let take = PreviewTake(fixture: fixture, recorder: recorder, window: window)
        current = take
        recorder.start()
        await fixture.keepWindowSize()

        try await fixture.waitUntil(timeout: 400) { settled == steps.count }
        try await after(take)

        let result = await recorder.finish()
        XCTAssertNil(result.error, "recording finished")
        XCTAssertGreaterThan(result.frames, 300, "frames recorded")
        let markers = result.markers.map { ["name": $0.name, "seconds": $0.seconds] as [String: Any] }
        let json = try JSONSerialization.data(withJSONObject: markers, options: [.prettyPrinted, .sortedKeys])
        try json.write(to: fixture.output.appendingPathComponent("\(name)-markers.json"))
        let names = Set(result.markers.map(\.name))
        XCTAssertTrue(names.isSuperset(of: steps.map(\.0.rawValue) + ["closing"]), "scene markers")
    }
}

/// A user of the orbit test cluster who may read everything but not exec,
/// for the access preview. Made with kubectl against the local Docker
/// Compose stack only; the kubeconfig goes to a temporary folder.
@MainActor
enum PreviewViewer {
    static let context = "fake-orbit-viewer"
    private static let manifest = """
    apiVersion: v1
    kind: ServiceAccount
    metadata:
      name: preview-viewer
      namespace: kube-system
    ---
    apiVersion: rbac.authorization.k8s.io/v1
    kind: ClusterRole
    metadata:
      name: preview-viewer
    rules:
      - apiGroups: ["*"]
        resources: ["*"]
        verbs: ["get", "list", "watch"]
    ---
    apiVersion: rbac.authorization.k8s.io/v1
    kind: ClusterRoleBinding
    metadata:
      name: preview-viewer
    subjects:
      - kind: ServiceAccount
        name: preview-viewer
        namespace: kube-system
    roleRef:
      apiGroup: rbac.authorization.k8s.io
      kind: ClusterRole
      name: preview-viewer
    """

    /// Skips, before touching any cluster, unless the preview capture is
    /// switched on and the kubeconfig is the local-only fake-cluster one.
    static func makeKubeconfig() throws -> URL {
        let environment = ProcessInfo.processInfo.environment
        guard environment["RUNE_UI_APPPREVIEW_DIR"]?.isEmpty == false,
              environment["RUNE_RUN_LOCAL_K8S_INTEGRATION_TESTS"] == "1" else {
            throw XCTSkip("Set RUNE_UI_APPPREVIEW_DIR and RUNE_RUN_LOCAL_K8S_INTEGRATION_TESTS=1 to record the preview.")
        }
        let admin = RuneAppStoreCaptureFixture.repoRoot
            .appendingPathComponent("docker-compose/generated/rune-fake-kubeconfig.yaml").path
        guard let contents = try? String(contentsOfFile: admin, encoding: .utf8),
              contents.contains("server: https://127.0.0.1:16443") else {
            throw XCTSkip("The Docker Compose kubeconfig is not the local-only fake-cluster fixture.")
        }
        let base = ["--kubeconfig", admin, "--context", "fake-orbit-mesh"]
        _ = try kubectl(base + ["apply", "-f", "-"], input: manifest)
        let token = try kubectl(base + ["create", "token", "preview-viewer", "-n", "kube-system", "--duration=1h"])
            .trimmingCharacters(in: .whitespacesAndNewlines)
        let config = """
        apiVersion: v1
        kind: Config
        clusters:
          - name: \(context)
            cluster:
              server: https://127.0.0.1:16443
              insecure-skip-tls-verify: true
        users:
          - name: \(context)
            user:
              token: \(token)
        contexts:
          - name: \(context)
            context:
              cluster: \(context)
              user: \(context)
              namespace: alpha-zone
        current-context: \(context)
        """
        let folder = FileManager.default.temporaryDirectory.appendingPathComponent("rune-preview-viewer-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: folder, withIntermediateDirectories: true)
        let url = folder.appendingPathComponent("viewer-kubeconfig.yaml")
        try config.write(to: url, atomically: true, encoding: .utf8)
        return url
    }

    @discardableResult
    static func kubectl(_ arguments: [String], input: String? = nil) throws -> String {
        guard let path = ["/opt/homebrew/bin/kubectl", "/usr/local/bin/kubectl"]
            .first(where: FileManager.default.isExecutableFile(atPath:)) else {
            throw XCTSkip("kubectl is needed to make the read-only preview user.")
        }
        let process = Process()
        process.executableURL = URL(fileURLWithPath: path)
        process.arguments = arguments
        let output = Pipe()
        process.standardOutput = output
        process.standardError = Pipe()
        let stdin = Pipe()
        process.standardInput = stdin
        try process.run()
        if let input { stdin.fileHandleForWriting.write(Data(input.utf8)) }
        try stdin.fileHandleForWriting.close()
        let data = output.fileHandleForReading.readDataToEndOfFile()
        process.waitUntilExit()
        guard process.terminationStatus == 0 else {
            throw XCTSkip("kubectl \(arguments.dropFirst(4).joined(separator: " ")) failed.")
        }
        return String(decoding: data, as: UTF8.self)
    }
}

/// What a preview's script works with while it is being recorded.
@MainActor
final class PreviewTake {
    let fixture: RuneAppStoreCaptureFixture
    let recorder: RuneWindowRecorder
    let window: NSWindow

    init(fixture: RuneAppStoreCaptureFixture, recorder: RuneWindowRecorder, window: NSWindow) {
        self.fixture = fixture
        self.recorder = recorder
        self.window = window
    }

    var viewModel: RuneAppViewModel { fixture.viewModel }
    var state: RuneAppState { fixture.state }

    func mark(_ name: String) {
        recorder.mark(name)
    }

    func pause(_ seconds: TimeInterval) async {
        guard seconds > 0 else { return }
        try? await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
    }

    /// Types into one of the view model's text fields a character at a time.
    func fill(_ field: ReferenceWritableKeyPath<RuneAppViewModel, String>, _ text: String, every seconds: TimeInterval = 0.11) async {
        for character in text {
            viewModel[keyPath: field].append(character)
            await pause(seconds)
        }
        await pause(0.25)
    }

    func typeSlowly(_ text: String, every seconds: TimeInterval) async {
        for character in text {
            press(String(character), keyCode: 0)
            await pause(seconds)
        }
    }

    /// Scrolls the document under a point to an offset, as a steady wheel would.
    func scroll(at x: CGFloat, _ y: CGFloat, to offset: CGFloat, over seconds: TimeInterval) {
        guard let content = window.contentView else { return }
        let point = NSPoint(x: x, y: content.bounds.height - y)
        guard let clip = (Self.views(in: content, where: {
            $0 is NSScrollView && $0.convert($0.bounds, to: nil).contains(point)
        }).last as? NSScrollView)?.contentView else {
            return XCTFail("Nothing to scroll at \(x), \(y)")
        }
        NSAnimationContext.runAnimationGroup { context in
            context.duration = seconds
            context.timingFunction = CAMediaTimingFunction(name: .easeInEaseOut)
            clip.animator().setBoundsOrigin(NSPoint(x: clip.bounds.minX, y: offset))
        }
    }

    /// A click at a point of the window, counted from its top left, marked
    /// in the recording.
    func click(_ x: CGFloat, _ y: CGFloat) async {
        let point = NSPoint(x: x, y: window.frame.height - y)
        func send(_ type: NSEvent.EventType, later: Bool = false) {
            guard let event = NSEvent.mouseEvent(
                with: type, location: point, modifierFlags: [],
                timestamp: ProcessInfo.processInfo.systemUptime, windowNumber: window.windowNumber,
                context: nil, eventNumber: 0, clickCount: 1, pressure: type == .leftMouseDown ? 1 : 0
            ) else { return }
            if later { NSApp.postEvent(event, atStart: false) } else { window.sendEvent(event) }
        }
        // The film draws a pointer, so it needs to know where and when.
        recorder.mark("click \(Int(x)) \(Int(y))")
        // An AppKit control waits for the release inside the press. Anything
        // else leaves it in the queue, which nothing empties here.
        send(.leftMouseUp, later: true)
        send(.leftMouseDown)
        while let left = NSApp.nextEvent(matching: .leftMouseUp, until: nil, inMode: .default, dequeue: true) {
            window.sendEvent(left)
        }
        await pause(0.05)
    }

    /// Opens the menu in the log search field with a click and chooses an
    /// item by the start of its title, through a submenu if two are named.
    /// Returns once the menu has closed.
    func chooseInLogSearchOptions(_ titles: String..., quickly: Bool = false) {
        guard let field = Self.views(in: window.contentView, where: { ($0 as? NSTextField)?.placeholderString == "Search" }).last else {
            return XCTFail("The log search field is missing")
        }
        // The magnifying glass with its chevron is right before the text.
        let point = field.convert(NSPoint(x: -26, y: field.bounds.midY), to: nil)
        let chooser = MenuChooser(titles: titles, step: quickly ? 0.05 : 0.9)
        defer { chooser.stop() }
        // The menu opens on the press and then reads the release itself.
        for type in [NSEvent.EventType.leftMouseUp, .leftMouseDown] {
            guard let event = NSEvent.mouseEvent(
                with: type, location: point, modifierFlags: [], timestamp: ProcessInfo.processInfo.systemUptime,
                windowNumber: window.windowNumber, context: nil, eventNumber: 0, clickCount: 1, pressure: 1
            ) else { continue }
            if type == .leftMouseUp { NSApp.postEvent(event, atStart: false) } else { window.sendEvent(event) }
        }
        RunLoop.main.run(until: Date().addingTimeInterval(0.4))
        XCTAssertTrue(chooser.opened, "the search options menu opened")
    }

    /// Brings a line of the YAML editor to the middle of its pane.
    func showInEditor(_ text: String) -> NSTextView? {
        guard let editor = Self.views(in: window.contentView, where: {
            ($0 as? NSTextView)?.string.contains(text) == true
        }).last as? NSTextView, let layout = editor.layoutManager, let container = editor.textContainer,
            let clip = editor.enclosingScrollView?.contentView else { return nil }
        window.makeFirstResponder(editor)
        let range = (editor.string as NSString).range(of: text)
        layout.ensureLayout(forCharacterRange: NSRange(location: 0, length: NSMaxRange(range)))
        let line = layout.boundingRect(forGlyphRange: layout.glyphRange(forCharacterRange: range, actualCharacterRange: nil), in: container)
        clip.scroll(to: NSPoint(x: 0, y: max(0, line.midY - clip.bounds.height * 0.45)))
        editor.enclosingScrollView?.reflectScrolledClipView(clip)
        return editor
    }

    private static func views(in view: NSView?, where matches: (NSView) -> Bool) -> [NSView] {
        guard let view else { return [] }
        return (matches(view) ? [view] : []) + view.subviews.flatMap { views(in: $0, where: matches) }
    }

    /// A key press delivered to the window that has keyboard focus, as if
    /// typed: needs no accessibility permission because it stays in process.
    /// A shortcut with modifiers goes through the window's key equivalents
    /// first, as a menu or button shortcut would.
    func press(_ characters: String, keyCode: UInt16, modifiers: NSEvent.ModifierFlags = []) {
        let target = window.attachedSheet ?? NSApp.keyWindow ?? window
        for type in [NSEvent.EventType.keyDown, .keyUp] {
            guard let event = NSEvent.keyEvent(
                with: type,
                location: .zero,
                modifierFlags: modifiers,
                timestamp: ProcessInfo.processInfo.systemUptime,
                windowNumber: target.windowNumber,
                context: nil,
                characters: characters,
                charactersIgnoringModifiers: characters,
                isARepeat: false,
                keyCode: keyCode
            ) else { continue }
            if type == .keyDown, !modifiers.isEmpty, target.performKeyEquivalent(with: event) {
                continue
            }
            target.sendEvent(event)
        }
    }
}

/// Points at and chooses items in the next menu that opens, at a pace one
/// can follow. A menu runs its own event loop, so this works from timers.
@MainActor
private final class MenuChooser: NSObject {
    private var titles: [String]
    private let step: TimeInterval
    private var root: NSMenu?
    private var menu: NSMenu?
    private var chosen: Int?
    var opened: Bool { root != nil }

    init(titles: [String], step: TimeInterval) {
        self.titles = titles
        self.step = step
        super.init()
        NotificationCenter.default.addObserver(
            self, selector: #selector(didOpen), name: NSMenu.didBeginTrackingNotification, object: nil
        )
    }

    func stop() { NotificationCenter.default.removeObserver(self) }

    @objc private func didOpen(_ note: Notification) {
        guard root == nil, let opened = note.object as? NSMenu else { return }
        root = opened
        menu = opened
        next()
    }

    private func next() {
        let timer = Timer(timeInterval: step, target: self, selector: #selector(advance), userInfo: nil, repeats: false)
        RunLoop.main.add(timer, forMode: .common)
    }

    @objc private func advance() {
        guard let menu else { return }
        if let chosen {
            menu.performActionForItem(at: chosen)
            root?.cancelTracking()
            return
        }
        let title = titles.removeFirst()
        guard let index = menu.items.firstIndex(where: { $0.title.hasPrefix(title) }) else {
            XCTFail("No menu item \(title) in \(menu.items.map(\.title))")
            root?.cancelTracking()
            return
        }
        menu.perform(NSSelectorFromString("highlightItem:"), with: menu.items[index])
        if !titles.isEmpty, let submenu = menu.items[index].submenu {
            // Right arrow opens it on screen, as it does for a person.
            if let arrow = NSEvent.keyEvent(
                with: .keyDown, location: .zero, modifierFlags: [.numericPad, .function],
                timestamp: ProcessInfo.processInfo.systemUptime, windowNumber: 0, context: nil,
                characters: "\u{F703}", charactersIgnoringModifiers: "\u{F703}", isARepeat: false, keyCode: 124
            ) {
                NSApp.postEvent(arrow, atStart: false)
            }
            submenu.update()
            self.menu = submenu
        } else {
            chosen = index
        }
        next()
    }
}

/// Records one window of this process, with any sheet, popover or menu of
/// the process above it, into a 2880 by 1620 H.264 movie on a background
/// thread. `CGImage(windowListFromArrayScreenBounds:)` of the process's own
/// windows needs no screen recording permission.
final class RuneWindowRecorder: @unchecked Sendable {
    struct Marker: Sendable {
        let name: String
        let seconds: Double
    }

    struct Result: Sendable {
        let frames: Int
        let markers: [Marker]
        let error: String?
    }

    private static let size = CGSize(width: 2880, height: 1620)
    private static let frameInterval = 1.0 / 30

    private let writer: AVAssetWriter
    private let input: AVAssetWriterInput
    private let adaptor: AVAssetWriterInputPixelBufferAdaptor
    private let windowID: CGWindowID
    private let lock = NSLock()
    private let stopped = DispatchSemaphore(value: 0)
    private var isRunning = false
    private var origin: CFTimeInterval = 0
    private var markers: [Marker] = []
    private var frames = 0

    init(url: URL, windowID: CGWindowID) throws {
        self.windowID = windowID
        writer = try AVAssetWriter(outputURL: url, fileType: .mov)
        input = AVAssetWriterInput(mediaType: .video, outputSettings: [
            AVVideoCodecKey: AVVideoCodecType.h264,
            AVVideoWidthKey: Int(Self.size.width),
            AVVideoHeightKey: Int(Self.size.height),
            AVVideoCompressionPropertiesKey: [
                AVVideoAverageBitRateKey: 60_000_000,
                AVVideoProfileLevelKey: AVVideoProfileLevelH264HighAutoLevel
            ]
        ])
        input.expectsMediaDataInRealTime = true
        adaptor = AVAssetWriterInputPixelBufferAdaptor(assetWriterInput: input, sourcePixelBufferAttributes: [
            kCVPixelBufferPixelFormatTypeKey as String: kCVPixelFormatType_32BGRA,
            kCVPixelBufferWidthKey as String: Int(Self.size.width),
            kCVPixelBufferHeightKey as String: Int(Self.size.height)
        ])
        writer.add(input)
    }

    func start() {
        writer.startWriting()
        writer.startSession(atSourceTime: .zero)
        lock.withLock {
            isRunning = true
            origin = CACurrentMediaTime()
        }
        let thread = Thread { [self] in run() }
        thread.qualityOfService = .userInitiated
        thread.start()
    }

    func mark(_ name: String) {
        lock.withLock {
            markers.append(Marker(name: name, seconds: CACurrentMediaTime() - origin))
        }
    }

    func finish() async -> Result {
        lock.withLock { isRunning = false }
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            DispatchQueue.global().async { [stopped] in
                stopped.wait()
                continuation.resume()
            }
        }
        input.markAsFinished()
        await writer.finishWriting()
        return lock.withLock {
            Result(frames: frames, markers: markers, error: writer.error.map { "\($0)" })
        }
    }

    private func run() {
        var next = CACurrentMediaTime()
        var last = -1.0
        while lock.withLock({ isRunning }) {
            let now = CACurrentMediaTime()
            let seconds = now - lock.withLock { origin }
            if seconds > last, input.isReadyForMoreMediaData, let image = capture(),
               let buffer = pixelBuffer(drawing: image) {
                if adaptor.append(buffer, withPresentationTime: CMTime(seconds: seconds, preferredTimescale: 6000)) {
                    last = seconds
                    lock.withLock { frames += 1 }
                }
            }
            next += Self.frameInterval
            let wait = next - CACurrentMediaTime()
            if wait > 0 {
                Thread.sleep(forTimeInterval: wait)
            } else {
                next = CACurrentMediaTime()
            }
        }
        stopped.signal()
    }

    /// The window and the process's other on-screen windows inside its
    /// bounds, front to back as the window server lists them.
    private func capture() -> CGImage? {
        let process = getpid()
        guard let list = CGWindowListCopyWindowInfo([.optionOnScreenOnly], kCGNullWindowID) as? [[String: Any]] else {
            return nil
        }
        var windows: [CGWindowID] = []
        var bounds: CGRect?
        for entry in list where (entry[kCGWindowOwnerPID as String] as? Int32) == process {
            guard let number = entry[kCGWindowNumber as String] as? CGWindowID else { continue }
            windows.append(number)
            if number == windowID, let frame = entry[kCGWindowBounds as String] as? NSDictionary {
                bounds = CGRect(dictionaryRepresentation: frame as CFDictionary)
            }
        }
        guard let bounds, !windows.isEmpty else { return nil }
        var pointers = windows.map { UnsafeRawPointer(bitPattern: UInt($0)) }
        guard let array = CFArrayCreate(nil, &pointers, pointers.count, nil) else { return nil }
        return CGImage(windowListFromArrayScreenBounds: bounds, windowArray: array, imageOption: [.bestResolution])
    }

    private func pixelBuffer(drawing image: CGImage) -> CVPixelBuffer? {
        guard let pool = adaptor.pixelBufferPool else { return nil }
        var created: CVPixelBuffer?
        CVPixelBufferPoolCreatePixelBuffer(nil, pool, &created)
        guard let buffer = created else { return nil }
        CVPixelBufferLockBaseAddress(buffer, [])
        defer { CVPixelBufferUnlockBaseAddress(buffer, []) }
        guard let context = CGContext(
            data: CVPixelBufferGetBaseAddress(buffer),
            width: Int(Self.size.width),
            height: Int(Self.size.height),
            bitsPerComponent: 8,
            bytesPerRow: CVPixelBufferGetBytesPerRow(buffer),
            space: CGColorSpace(name: CGColorSpace.sRGB) ?? CGColorSpaceCreateDeviceRGB(),
            bitmapInfo: CGImageAlphaInfo.premultipliedFirst.rawValue | CGBitmapInfo.byteOrder32Little.rawValue
        ) else { return nil }
        let frame = CGRect(origin: .zero, size: Self.size)
        context.setFillColor(CGColor(red: 0.04, green: 0.03, blue: 0.03, alpha: 1))
        context.fill(frame)
        context.interpolationQuality = .high
        context.draw(image, in: frame)
        return buffer
    }
}
#endif
