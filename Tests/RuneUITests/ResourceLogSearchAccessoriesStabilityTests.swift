import AppKit
@testable import RuneUI
import SwiftUI
import XCTest

/// The log search accessories are AppKit controls inside SwiftUI. An update
/// with unchanged inputs must not touch them: a new title or hidden state
/// changes their size, which re-lays out the SwiftUI host, which updates
/// them again. That loop pinned the CPU and AppKit aborted the app ("more
/// Update Constraints passes than there are views").
@MainActor
final class ResourceLogSearchAccessoriesStabilityTests: XCTestCase {
    func testUpdatingWithUnchangedValuesLeavesTheControlsAlone() {
        for statusColor in [Color.secondary, Color.accentColor, Color(nsColor: .systemRed), Color(red: 0.4, green: 0.6, blue: 0.8)] {
            let controls = ResourceLogSearchAccessories.Controls()
            let value = accessories(status: "3/12", statusColor: statusColor)
            controls.update(from: value)
            let title = controls.statusButton.attributedTitle
            let tints = controls.buttons.mapValues { $0.contentTintColor }

            controls.update(from: value)
            controls.update(from: accessories(status: "3/12", statusColor: statusColor))

            XCTAssertTrue(controls.statusButton.attributedTitle === title, "status title rewritten with no change (\(statusColor))")
            for (action, button) in controls.buttons {
                XCTAssertTrue(button.contentTintColor === tints[action] ?? nil, "tint of \(action) reassigned with no change")
            }
        }
    }

    /// Clear keeps its slot while hidden, so the count and arrows never move.
    func testClearKeepsItsSlotWhetherShownOrNot() throws {
        let controls = ResourceLogSearchAccessories.Controls()
        let next = try XCTUnwrap(controls.buttons[.next])
        let frames = (controls.statusButton.frame, next.frame)
        controls.update(from: ResourceLogSearchAccessories(
            hasQuery: false, hasMatches: false, status: "", statusLabel: "", statusColor: .secondary
        ) { _ in })
        XCTAssertTrue(try XCTUnwrap(controls.buttons[.clear]).isHidden)
        XCTAssertEqual(controls.statusButton.frame, frames.0)
        XCTAssertEqual(next.frame, frames.1)
        XCTAssertLessThanOrEqual(next.frame.maxX, ResourceLogSearchAccessories.width + 0.5)
    }

    private func accessories(status: String, statusColor: Color) -> ResourceLogSearchAccessories {
        ResourceLogSearchAccessories(
            hasQuery: true,
            hasMatches: true,
            status: status,
            statusLabel: "Match 3 of 12",
            statusColor: statusColor
        ) { _ in }
    }
}
