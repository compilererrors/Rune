import AppKit
import SwiftUI
import XCTest
@testable import RuneUI

@MainActor
final class ResourceLogSearchAccessoriesTests: XCTestCase {
    func testResultUpdatesKeepControlsAndInvokeOnlyTheLatestResourceAction() throws {
        let view = ResourceLogSearchAccessories.Controls()
        var oldActions: [ResourceLogSearchAccessories.Action] = []
        var currentActions: [ResourceLogSearchAccessories.Action] = []
        view.update(from: value { oldActions.append($0) })
        let controls = view.buttons
        for index in 0..<100 {
            view.update(from: value(matches: index.isMultiple(of: 2), status: "\(index + 1) of 100") { currentActions.append($0) })
        }
        for (action, button) in controls { XCTAssertTrue(view.buttons[action] === button) }
        XCTAssertEqual(view.statusButton.title, "100 of 100")
        XCTAssertEqual(view.statusButton.attributedTitle.attribute(.foregroundColor, at: 0, effectiveRange: nil) as? NSColor, NSColor(Color.secondary))
        XCTAssertFalse(try XCTUnwrap(view.buttons[.next]).isEnabled)
        view.update(from: value { currentActions.append($0) })
        for action in [ResourceLogSearchAccessories.Action.clear, .previous, .next, .jump] {
            try XCTUnwrap(view.buttons[action]).performClick(nil)
        }
        XCTAssertTrue(oldActions.isEmpty)
        XCTAssertEqual(currentActions, [.clear, .previous, .next, .jump])
        view.invalidate()
        try XCTUnwrap(view.buttons[.next]).performClick(nil)
        XCTAssertEqual(currentActions, [.clear, .previous, .next, .jump])
    }

    /// Previous and next are always buttons beside the count; only the
    /// options live in the field's menu.
    func testPreviousAndNextAreAlwaysVisibleAndFitTheirWidth() throws {
        let view = ResourceLogSearchAccessories.Controls()
        var actions: [ResourceLogSearchAccessories.Action] = []
        view.update(from: value(matches: false, status: "…") { actions.append($0) })
        let next = try XCTUnwrap(view.buttons[.next])
        let previous = try XCTUnwrap(view.buttons[.previous])
        XCTAssertFalse(next.isEnabled)
        XCTAssertFalse(previous.isEnabled)
        XCTAssertFalse(view.statusButton.isEnabled)
        view.update(from: value { actions.append($0) })
        XCTAssertTrue(next.isEnabled)
        XCTAssertTrue(view.statusButton.isEnabled)
        next.performClick(nil)
        previous.performClick(nil)
        XCTAssertEqual(actions, [.next, .previous])
        for button in [previous, next, view.statusButton] {
            XCTAssertFalse(button.isHidden)
            XCTAssertLessThanOrEqual(button.frame.maxX, ResourceLogSearchAccessories.width + 0.5)
        }
        XCTAssertGreaterThan(next.frame.minX, previous.frame.minX)
        XCTAssertGreaterThan(previous.frame.minX, view.statusButton.frame.minX)
    }

    private func value(matches: Bool = true, status: String = "1 of 100", action: @escaping (ResourceLogSearchAccessories.Action) -> Void) -> ResourceLogSearchAccessories {
        ResourceLogSearchAccessories(hasQuery: true, hasMatches: matches,
                                     status: status, statusLabel: "Search match \(status)", statusColor: .secondary,
                                     action: action)
    }
}
