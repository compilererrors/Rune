import AppKit
import RuneCore
@testable import RuneUI
import XCTest

@MainActor
final class RuneMouseHistoryTests: XCTestCase {
    private func mouse(_ button: UInt32, type: CGEventType = .otherMouseDown, flags: CGEventFlags = []) throws -> NSEvent {
        let raw = try XCTUnwrap(CGEvent(mouseEventSource: nil, mouseType: type, mouseCursorPosition: .zero, mouseButton: .center))
        raw.setIntegerValueField(.mouseEventButtonNumber, value: Int64(button))
        raw.flags = flags
        return try XCTUnwrap(NSEvent(cgEvent: raw))
    }

    func testThumbButtonsNavigateOncePerClickFromTheFirstOverviewLink() throws {
        let state = RuneAppState()
        let model = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        let view = RuneRootView(viewModel: model, onLayoutSnapshotChange: nil, debugDisableBootstrap: true)
        let history = RuneMouseHistory()
        model.openOverviewModule(.pods)
        XCTAssertEqual(state.selectedSection, .workloads)
        func handle(_ button: UInt32, _ type: CGEventType) throws -> Bool {
            let event = try mouse(button, type: type)
            return history.handle(event, workspace: 42, keyWindow: 42, blocked: false, perform: view.performConfiguredAction)
        }
        XCTAssertTrue(try handle(3, .otherMouseDown))
        XCTAssertEqual(state.selectedSection, .overview)
        XCTAssertTrue(try handle(3, .otherMouseDragged))
        XCTAssertTrue(try handle(3, .otherMouseUp))
        XCTAssertFalse(try handle(3, .otherMouseDown))
        XCTAssertFalse(try handle(3, .otherMouseUp))
        XCTAssertTrue(try handle(4, .otherMouseDown))
        XCTAssertTrue(try handle(4, .otherMouseUp))
        XCTAssertEqual(state.selectedSection, .workloads)
        XCTAssertFalse(model.canNavigateForward)
    }

    func testHistoryRoundTripKPI() throws {
        let state = RuneAppState()
        let model = RuneAppViewModel(state: state, bookmarkManager: .inMemory())
        let view = RuneRootView(viewModel: model, onLayoutSnapshotChange: nil, debugDisableBootstrap: true)
        let history = RuneMouseHistory()
        let events = try [mouse(3), mouse(3, type: .otherMouseUp), mouse(4), mouse(4, type: .otherMouseUp)]
        model.openOverviewModule(.pods)
        var samples = [Double]()
        for _ in 0..<15 {
            let start = ContinuousClock.now
            let handled = events.allSatisfy {
                history.handle($0, workspace: 42, keyWindow: 42, blocked: false, perform: view.performConfiguredAction)
            }
            samples.append(RuneBenchmarkRecord.seconds(start.duration(to: .now)))
            XCTAssertTrue(handled)
            XCTAssertEqual(state.selectedSection, .workloads)
            XCTAssertFalse(model.canNavigateForward)
        }
        RuneBenchmarkRecord.emit("mouse-history-round-trip", samplesSeconds: samples)
        XCTAssertLessThan(samples.sorted()[samples.count / 2], 0.016)
    }

    func testBrowserButtonEmulationRespectsUserBindingsAndTyping() throws {
        let back = RuneKeyBindingInput(baseKey: "[", modifiers: [.command])
        let forward = RuneKeyBindingInput(baseKey: "]", modifiers: [.command])
        let resolver = RuneKeyBindingResolver()
        XCTAssertEqual(resolver.action(for: back), .historyBack)
        XCTAssertEqual(resolver.action(for: forward), .historyForward)
        XCTAssertNil(resolver.action(for: .init(baseKey: "[", modifiers: [.command], isTextInputFocused: true)))
        XCTAssertNil(resolver.action(for: .init(baseKey: "]", modifiers: [.command], isNavigationSuspended: true)))
        let shortcut = try XCTUnwrap(RuneKeyboardShortcut(key: "[", requiresShift: false, requiresCommand: true))
        let custom = RuneKeyBindingResolver { $0 == .logs ? shortcut : $0.defaultShortcut }
        XCTAssertEqual(custom.action(for: back), .logs)
    }

    func testWheelExtraButtonsModifiersSheetsAndOtherWindowsPassThrough() throws {
        let history = RuneMouseHistory()
        let buttons = try [mouse(0, type: .leftMouseDown), mouse(1, type: .rightMouseDown), mouse(2), mouse(5),
                           mouse(3, flags: .maskControl), mouse(4, flags: .maskCommand)]
        for event in buttons {
            XCTAssertFalse(history.handle(event, workspace: 42, keyWindow: 42, blocked: false) { _ in
                XCTFail("Unexpected navigation")
                return true
            })
        }
        for (window, blocked) in [(42, true), (99, false)] {
            XCTAssertFalse(history.handle(try mouse(3), workspace: 42, keyWindow: window, blocked: blocked) { _ in
                XCTFail("Navigation escaped its window")
                return true
            })
        }
    }
}
