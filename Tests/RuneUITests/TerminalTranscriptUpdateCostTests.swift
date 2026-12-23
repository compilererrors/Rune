import AppKit
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// The shell transcript is an AppKit text view inside SwiftUI, updated on
/// every render of the Terminal section (pod refreshes, streamed logs,
/// other tabs). A render that does not change the transcript must not touch
/// its text: re-colouring or re-laying out the whole transcript on each
/// render pinned the CPU, and invalidating sizes inside the update made
/// AppKit abort ("more Update Constraints passes than there are views").
@MainActor
final class TerminalTranscriptUpdateCostTests: XCTestCase {
    @MainActor
    private final class Edits {
        var lengths: [Int] = []

        func observe(_ storage: NSTextStorage) -> NSObjectProtocol {
            NotificationCenter.default.addObserver(
                forName: NSTextStorage.didProcessEditingNotification, object: storage, queue: .main
            ) { [weak self] notification in
                guard let length = (notification.object as? NSTextStorage)?.editedRange.length else { return }
                MainActor.assumeIsolated { self?.lengths.append(length) }
            }
        }
    }

    private final class Model: ObservableObject {
        @Published var text: String
        @Published var unrelated = 0
        init(text: String) { self.text = text }
    }

    private struct Host: View {
        @ObservedObject var model: Model
        var width: CGFloat? = 800
        var body: some View {
            VStack(spacing: 0) {
                Text("renders \(model.unrelated)")
                // As in the app: fresh closures and the theme's palette on every render.
                TerminalTranscriptSurface(
                    text: model.text, height: 400, resetID: "shell", fontSize: 12,
                    onPasteText: { _ in }, onInputSequence: { _ in }, onResizeGrid: { _, _ in }
                )
            }
            .frame(width: width, height: 460)
            .environment(\.runeThemePalette, RuneAppearanceTheme.fjord.palette)
        }
    }

    func testRendersThatDoNotChangeTheTranscriptLeaveItsTextAlone() async throws {
        let transcript = (0..<4_000).map { "line \($0) of build output with some width to it\n" }.joined() + "$ "
        let model = Model(text: transcript)
        let window = try await mount(Host(model: model))
        defer { RuneTestWindow.close(window) }
        let storage = try XCTUnwrap(transcriptTextView(in: window)?.textStorage)

        let edits = Edits()
        let observer = edits.observe(storage)
        defer { NotificationCenter.default.removeObserver(observer) }

        let started = ContinuousClock.now
        for render in 1...60 {
            model.unrelated = render
            try await Task.sleep(nanoseconds: 5_000_000)
        }
        let elapsed = started.duration(to: .now)
        XCTAssertEqual(edits.lengths.count, 0, "renders without a transcript change edited its text \(edits.lengths.count) times")
        XCTAssertLessThan(elapsed, .milliseconds(1_500), "60 unrelated renders over a 4,000-line transcript")
    }

    func testAppendedOutputEditsOnlyTheNewText() async throws {
        let transcript = (0..<20_000).map { "line \($0)\n" }.joined() + "$ "
        let model = Model(text: transcript)
        let window = try await mount(Host(model: model))
        defer { RuneTestWindow.close(window) }
        let textView = try XCTUnwrap(transcriptTextView(in: window))
        let storage = try XCTUnwrap(textView.textStorage)

        let edits = Edits()
        let observer = edits.observe(storage)
        defer { NotificationCenter.default.removeObserver(observer) }

        for chunk in 0..<20 {
            model.text += "ls\nfile-\(chunk)\n$ "
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        XCTAssertEqual(textView.string, model.text)
        XCTAssertFalse(edits.lengths.isEmpty)
        XCTAssertLessThan(edits.lengths.max() ?? 0, 1_000, "an append re-styled far more than the new text: \(edits.lengths.max() ?? 0) characters")
    }

    func testLiveTranscriptBurstAndBackgroundSessionKPI() async throws {
        let state = RuneAppState()
        for id in ["front", "other"] {
            state.setTerminalSession(PodTerminalSession(
                id: id, contextName: "fixture", namespace: "demo", podName: "sample",
                containerName: nil, shell: "sh", transcript: "", status: .connected
            ))
        }
        let window = try await mount(TerminalLiveTranscriptSurface(
            transcripts: state.terminalTranscripts, sessionID: "front", placeholder: "Waiting",
            height: 400, fontSize: 12, onPasteText: { _ in }, onInputSequence: { _ in }, onResizeGrid: { _, _ in }
        ))
        defer { RuneTestWindow.close(window) }
        let view = try XCTUnwrap(transcriptTextView(in: window))
        let storage = try XCTUnwrap(view.textStorage)
        XCTAssertEqual(view.string, "Waiting")
        let edits = Edits()
        let observation = edits.observe(storage)
        defer { NotificationCenter.default.removeObserver(observation) }

        func drain() async {
            await withCheckedContinuation { continuation in
                DispatchQueue.main.async { continuation.resume() }
            }
        }
        var transcript = String(repeating: "line of output\n", count: 2_000)
        state.replaceTerminalSessionTranscript(id: "front", text: transcript)
        await drain()
        XCTAssertEqual(view.string, transcript)
        let before = edits.lengths.count
        for n in 0..<32 { state.replaceTerminalSessionTranscript(id: "other", text: "background \(n)") }
        await drain()
        XCTAssertEqual(edits.lengths.count, before)
        var samples = [Double]()
        for n in 0..<30 {
            let editCount = edits.lengths.count
            let start = ContinuousClock.now
            for line in 0..<8 {
                transcript += "\(n) \(line) åäö 🐚\n"
                state.replaceTerminalSessionTranscript(id: "front", text: transcript)
            }
            await drain()
            samples.append(RuneBenchmarkRecord.seconds(start.duration(to: .now)))
            XCTAssertEqual(edits.lengths.count - editCount, 1, "Coalesce a burst into one text edit")
            XCTAssertTrue(view.string.utf8.elementsEqual(transcript.utf8))
        }
        RuneBenchmarkRecord.emit("terminal_live_burst_8_writes", samplesSeconds: samples)
        XCTAssertLessThan(samples.sorted()[27], 0.033, "An eight-write burst should fit one terminal flush interval")
        for value in ["é", "e\u{301}", "é💡", ""] {
            state.replaceTerminalSessionTranscript(id: "front", text: value)
            await drain()
            XCTAssertEqual(Array(view.string.utf8), Array((value.isEmpty ? "Waiting" : value).utf8))
        }
    }

    func testOutputFollowsTheEndWithoutDisplacingAScrolledReader() async throws {
        let model = Model(text: String(repeating: "line of output\n", count: 400))
        let window = try await mount(Host(model: model))
        defer { RuneTestWindow.close(window) }
        let view = try XCTUnwrap(transcriptTextView(in: window))
        let scroll = try XCTUnwrap(view.enclosingScrollView)
        let clip = scroll.contentView
        XCTAssertEqual(clip.bounds.maxY, view.frame.maxY, accuracy: 1)
        model.text += String(repeating: "next line\n", count: 80)
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(view.string, model.text)
        XCTAssertEqual(clip.bounds.maxY, view.frame.maxY, accuracy: 1)
        clip.scroll(to: NSPoint(x: 0, y: 120))
        scroll.reflectScrolledClipView(clip)
        model.text += "more\n"
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(view.string, model.text)
        XCTAssertEqual(clip.bounds.minY, 120, accuracy: 1)
    }

    func testLegacyShellSettlesAfterResizingWhileOutputGrowsAndClears() async throws {
        try await VolatileTestDefaults(self).setScrollBars("Always")
        let model = Model(text: "$ ")
        let window = try await mount(Host(model: model, width: nil))
        defer { RuneTestWindow.close(window) }
        let view = try XCTUnwrap(transcriptTextView(in: window))
        let scroll = try XCTUnwrap(view.enclosingScrollView)
        XCTAssertEqual(scroll.scrollerStyle, .legacy)
        let initialWidth = scroll.frame.width
        let wide = String(repeating: "W", count: 160)
        let tall = String(repeating: "output\n", count: 150)
        for width in [460, 461, 460, 800] {
            for value in [tall, tall + wide, wide, "$ "] {
                model.text = value
                window.setContentSize(NSSize(width: width, height: 460))
                let deadline = ContinuousClock.now + .seconds(2)
                while view.string != value && .now < deadline {
                    try await Task.sleep(for: .milliseconds(10))
                }
                XCTAssertEqual(view.string, value)
                window.layoutIfNeeded()
                window.displayIfNeeded()
                let frame = scroll.contentView.frame
                if width == 460 { XCTAssertLessThan(scroll.frame.width, initialWidth) }
                if value.hasPrefix(tall) {
                    XCTAssertGreaterThan(view.frame.height, frame.height)
                }
                // This surface can hide its scroll bars. One transition is
                // expected, continued retiling with unchanged output is not.
                try await Task.sleep(for: .milliseconds(30))
                window.layoutIfNeeded()
                window.displayIfNeeded()
                XCTAssertTrue(view.window === window)
                XCTAssertEqual(scroll.contentView.frame, frame)
                if value == "$ " { XCTAssertTrue(scroll.verticalScroller?.isHidden ?? true) }
            }
        }
    }

    func testLiveTranscriptChangesRendererAndRestoresTheCurrentSession() async throws {
        let state = RuneAppState()
        state.setTerminalSession(PodTerminalSession(
            id: "front", contextName: "fixture", namespace: "demo", podName: "sample",
            containerName: nil, shell: "sh", transcript: "short", status: .connected
        ))
        let window = try await mount(TerminalLiveTranscriptSurface(
            transcripts: state.terminalTranscripts, sessionID: "front", placeholder: "",
            height: 400, fontSize: 12, onPasteText: { _ in }, onInputSequence: { _ in }, onResizeGrid: { _, _ in }
        ))
        defer { RuneTestWindow.close(window) }
        let original = try XCTUnwrap(transcriptTextView(in: window))
        state.replaceTerminalSessionTranscript(id: "front", text: String(repeating: "large 🐚 ", count: 25_001))
        for _ in 0..<100 where transcriptTextView(in: window) === original {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertFalse(transcriptTextView(in: window) === original)
        state.replaceTerminalSessionTranscript(id: "front", text: "new output")
        for _ in 0..<100 where transcriptTextView(in: window)?.string != "new output" {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertEqual(transcriptTextView(in: window)?.string, "new output")
        XCTAssertEqual(original.string, "short")
    }

    private func mount<V: View>(_ view: V) async throws -> NSWindow {
        let host = NSHostingController(rootView: view)
        host.sizingOptions = []
        let window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 800, height: 460), styleMask: [.titled], backing: .buffered, defer: false)
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: 800, height: 460))
        window.orderFront(nil)
        try await Task.sleep(nanoseconds: 600_000_000)
        return window
    }

    private func transcriptTextView(in window: NSWindow) -> NSTextView? {
        func find(_ view: NSView) -> NSTextView? {
            if let textView = view as? NSTextView, !textView.isEditable { return textView }
            for subview in view.subviews { if let found = find(subview) { return found } }
            return nil
        }
        return window.contentView.flatMap(find)
    }
}
