import AppKit
import Combine
import RuneCore
@testable import RuneUI
import SwiftUI
import XCTest

/// A followed log from the read to the text on screen: a read that brings
/// nothing new changes nothing, and one that brings 50 lines to a
/// 10,000-line log draws those 50.
@MainActor
final class LogFollowPollPipelineTests: XCTestCase {
    private struct LogHost: View {
        @ObservedObject var state: RuneAppState
        var body: some View {
            AppKitManifestTextView(text: .constant(state.podLogs), isEditable: false, contentStyle: .ansiLogs)
                .frame(width: 900, height: 500)
                .environment(\.runeResolvedTheme, RuneAppearanceTheme.fjord.resolvedTheme)
                .environment(\.runeThemePalette, RuneAppearanceTheme.fjord.palette)
        }
    }

    private let start = Date(timeIntervalSince1970: 1_800_000_000)

    func testAReadWithNothingNewPublishesNoLogText() {
        let state = RuneAppState()
        read(lines(0..<200), poll: 0, into: state)
        var textPublishes = 0
        var cachePublishes = 0
        let observations = [
            state.$podLogs.dropFirst().sink { _ in textPublishes += 1 },
            state.$sessionLogCache.dropFirst().sink { _ in cachePublishes += 1 }
        ]
        defer { observations.forEach { $0.cancel() } }

        for poll in 1...5 {
            read(lines(0..<200), poll: poll, into: state)
        }

        XCTAssertEqual(textPublishes, 0)
        XCTAssertEqual(cachePublishes, 0)
        XCTAssertEqual(state.lastLogUpdatedAt, start.addingTimeInterval(15))
    }

    func testAReadWithFiftyNewLinesLandsWithinACoupleOfFrames() async throws {
        let state = RuneAppState()
        var next = 10_000
        var log = lines(0..<next)
        read(log, poll: 0, into: state)
        let window = try await mount(LogHost(state: state))
        defer { RuneTestWindow.close(window) }
        let textView = try XCTUnwrap(firstTextView(in: window))
        XCTAssertTrue(textView.string.hasSuffix("request 9999 handled in \(9_999 % 97) ms"))

        var samples: [Double] = []
        for poll in 1...12 {
            log += "\n" + lines(next..<(next + 50))
            next += 50
            let ending = "request \(next - 1) handled in \((next - 1) % 97) ms"
            let started = ContinuousClock.now
            read(log, poll: poll, into: state)
            try await waitUntil { textView.string.hasSuffix(ending) }
            window.contentView?.layoutSubtreeIfNeeded()
            window.displayIfNeeded()
            samples.append(RuneBenchmarkRecord.seconds(started.duration(to: .now)))
        }
        RuneBenchmarkRecord.emit("log_follow_poll_append", samplesSeconds: samples)

        let median = samples.sorted()[samples.count / 2] * 1_000
        XCTAssertLessThan(median, 50, "KPI: a read that adds 50 lines to a followed 10,000-line log should land in under 50 ms (median of 12); took \(Int(median)) ms.")
    }

    private func lines(_ range: Range<Int>) -> String {
        range.map { "2026-01-01T10:00:00Z \u{1B}[32mINFO\u{1B}[0m request \($0) handled in \($0 % 97) ms" }
            .joined(separator: "\n")
    }

    private func read(_ log: String, poll: Int, into state: RuneAppState) {
        state.replacePodLogRead(
            log + "\n",
            contextName: "sample-context",
            namespace: "default",
            podName: "sample-pod",
            loadedAt: start.addingTimeInterval(Double(poll) * 3)
        )
    }

    private func waitUntil(timeout: TimeInterval = 10, _ condition: () -> Bool) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        while !condition() {
            if Date() > deadline { return XCTFail("timed out") }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
    }

    private func mount<V: View>(_ view: V) async throws -> NSWindow {
        let host = NSHostingController(rootView: view)
        host.sizingOptions = []
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 900, height: 500),
            styleMask: [.titled],
            backing: .buffered,
            defer: false
        )
        window.isReleasedWhenClosed = false
        window.contentViewController = host
        window.setContentSize(NSSize(width: 900, height: 500))
        window.orderFront(nil)
        try await Task.sleep(nanoseconds: 800_000_000)
        return window
    }

    private func firstTextView(in window: NSWindow) -> NSTextView? {
        func find(_ view: NSView) -> NSTextView? {
            if let textView = view as? NSTextView { return textView }
            for subview in view.subviews {
                if let found = find(subview) { return found }
            }
            return nil
        }
        return window.contentView.flatMap(find)
    }
}
