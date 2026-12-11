import AppKit
@testable import RuneUI
import XCTest

/// A real arrow key press always has the function and numeric-pad flags
/// set. They belong to the key, so a shortcut such as Command-Shift-Left
/// (Focus Previous Pane) must not be refused because of them.
@MainActor
final class RuneArrowKeyShortcutModifierTests: XCTestCase {
    func testArrowKeysDoNotCountTheirOwnFunctionAndNumericPadFlags() throws {
        for keyCode in [123, 124, 125, 126] as [UInt16] {
            let event = try keyDown(keyCode: keyCode, flags: [.command, .shift, .function, .numericPad])

            XCTAssertEqual(RuneRootView.heldModifiers(of: event), [.command, .shift], "key code \(keyCode)")
        }
    }

    func testOtherKeysKeepTheFunctionModifier() throws {
        let event = try keyDown(keyCode: 37, flags: [.function, .command])

        XCTAssertTrue(RuneRootView.heldModifiers(of: event).contains(.function))
    }

    private func keyDown(keyCode: UInt16, flags: NSEvent.ModifierFlags) throws -> NSEvent {
        try XCTUnwrap(NSEvent.keyEvent(
            with: .keyDown,
            location: .zero,
            modifierFlags: flags,
            timestamp: 0,
            windowNumber: 0,
            context: nil,
            characters: "",
            charactersIgnoringModifiers: "",
            isARepeat: false,
            keyCode: keyCode
        ))
    }
}
