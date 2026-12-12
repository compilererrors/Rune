import AppKit
import SwiftUI
import XCTest
@testable import RuneUI

final class RuneIconButtonTests: XCTestCase {
    @MainActor
    func testIconButtonKeepsTwentyEightPointGeometryAcrossStates() {
        let regularHost = NSHostingView(rootView: RuneIconButton(
            "Refresh",
            systemImage: "arrow.clockwise",
            action: {}
        ))
        let selectedHost = NSHostingView(rootView: RuneIconButton(
            "Favorite",
            systemImage: "star.fill",
            isSelected: true,
            selectedTint: .yellow,
            action: {}
        ))
        let disabledHost = NSHostingView(rootView: RuneIconButton(
            "Next match",
            systemImage: "chevron.down",
            isDisabled: true,
            action: {}
        ))

        for host in [regularHost, selectedHost, disabledHost] {
            XCTAssertGreaterThanOrEqual(host.fittingSize.width, RuneUILayoutMetrics.iconButtonSize)
            XCTAssertGreaterThanOrEqual(host.fittingSize.height, RuneUILayoutMetrics.iconButtonSize)
            XCTAssertLessThanOrEqual(host.fittingSize.width, RuneUILayoutMetrics.iconButtonSize + 1)
            XCTAssertLessThanOrEqual(host.fittingSize.height, RuneUILayoutMetrics.iconButtonSize + 1)
        }
    }

    @MainActor
    func testBorderedIconButtonKeepsToolbarGeometryWithoutChangingPlainIcons() {
        let borderedHost = NSHostingView(rootView: RuneBorderedIconButton(
            "Open logs",
            systemImage: "doc.text.magnifyingglass",
            action: {}
        ))

        XCTAssertEqual(
            borderedHost.fittingSize.width,
            RuneUILayoutMetrics.inspectorToolbarControlMinHeight,
            accuracy: 0.5
        )
        XCTAssertGreaterThanOrEqual(
            borderedHost.fittingSize.height,
            RuneUILayoutMetrics.inspectorToolbarControlMinHeight
        )
        XCTAssertLessThanOrEqual(
            borderedHost.fittingSize.height,
            RuneUILayoutMetrics.inspectorToolbarControlMinHeight + 1
        )
    }

    func testIconButtonOwnsHelpAccessibilityAndStateSemantics() throws {
        let source = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)

        XCTAssertTrue(source.contains("struct RuneIconButton: View"))
        XCTAssertTrue(source.contains(".buttonStyle(RuneCompactButtonStyle(isSelected: isSelected == true, tint: selectedTint))"))
        XCTAssertTrue(source.contains("width: RuneUILayoutMetrics.iconButtonSize"))
        XCTAssertTrue(source.contains("height: RuneUILayoutMetrics.iconButtonSize"))
        XCTAssertTrue(source.contains(".contentShape(Rectangle())"))
        XCTAssertTrue(source.contains(".disabled(isDisabled)"))
        XCTAssertTrue(source.contains(".help(helpText)"))
        XCTAssertTrue(source.contains(".accessibilityLabel(accessibilityLabel)"))
        XCTAssertTrue(source.contains(".accessibilityValue(language.text(isSelected ? .selected : .notSelected))"))
        XCTAssertTrue(source.contains(".accessibilityAddTraits(isSelected ? .isSelected : [])"))
        XCTAssertTrue(source.contains("struct RuneBorderedIconButton: View"))
        XCTAssertTrue(source.contains(".buttonStyle(RuneToolbarButtonStyle(isIconOnly: true))"))
    }

    func testIconButtonAdoptionStaysSelectiveAndComponentScoped() throws {
        let designSource = try String(contentsOfFile: runeDesignComponentsPath, encoding: .utf8)
        let findSource = try String(contentsOfFile: inspectorFindPath, encoding: .utf8)
        let contextRowSource = try String(contentsOfFile: contextSidebarRowPath, encoding: .utf8)
        let preferencesSource = try String(contentsOfFile: runePreferencesViewPath, encoding: .utf8)
        let logTabSource = try String(contentsOfFile: terminalLogTabBarPath, encoding: .utf8)
        let sessionTabSource = try String(contentsOfFile: terminalSessionTabBarPath, encoding: .utf8)
        let appKitTableSource = try String(contentsOfFile: appKitPodTableViewPath, encoding: .utf8)
        let rootSource = try RuneRootViewSource.text()

        XCTAssertTrue(designSource.contains("RuneIconButton(\n                language.text(.noticeDismissLabel)"))
        XCTAssertTrue(designSource.contains("RuneIconButton(accessibilityLabel, systemImage: \"xmark\", action: action)"))
        XCTAssertTrue(findSource.contains("RuneIconButton(\n                language.text(.findPreviousMatch)"))
        XCTAssertTrue(findSource.contains("RuneIconButton(\n                language.text(.findNextMatch)"))
        XCTAssertTrue(findSource.contains("RuneIconButton(language.text(.findClose), systemImage: \"xmark\")"))
        XCTAssertTrue(contextRowSource.contains("isSelected: isFavorite"))
        XCTAssertTrue(contextRowSource.contains("selectedTint: .yellow"))
        XCTAssertTrue(preferencesSource.contains("RuneIconButton(\n            language.text(.settingsMoreInfo)"))
        XCTAssertTrue(logTabSource.contains("isSelected: tab.isFavorite"))
        XCTAssertTrue(logTabSource.contains("tab.isFavorite ? .terminalUnpinTab : .terminalPinTab"))
        XCTAssertTrue(logTabSource.contains("language.text(.terminalLogsCloseTabFor, [\"title\": tab.title])"))
        XCTAssertTrue(logTabSource.contains(".accessibilityElement(children: .contain)"))
        // Tab accessories are the small tab buttons; the whole tab selects.
        XCTAssertTrue(logTabSource.contains("Button {\n            onSelectTab(tab.id)"))
        XCTAssertFalse(logTabSource.contains(".onTapGesture {\n            onSelectTab(tab.id)"))
        XCTAssertTrue(sessionTabSource.contains("TerminalTabAccessoryButton(accessibilityLabel: language.text(.terminalCloseTerminalTab), systemImage: \"xmark\")"))
        XCTAssertTrue(sessionTabSource.contains(".accessibilityElement(children: .contain)"))
        XCTAssertTrue(sessionTabSource.contains("return Button {\n            activateSession(session)"))
        XCTAssertTrue(sessionTabSource.contains("onSelectSession(session.id)"))
        XCTAssertFalse(sessionTabSource.contains(".onTapGesture"))
        XCTAssertTrue(appKitTableSource.contains("button.widthAnchor.constraint(equalToConstant: RuneUILayoutMetrics.iconButtonSize)"))
        XCTAssertTrue(appKitTableSource.contains("button.heightAnchor.constraint(equalToConstant: RuneUILayoutMetrics.iconButtonSize)"))
        XCTAssertTrue(appKitTableSource.contains("button.setAccessibilityValue(language.text(isFavorite ? .tableToggleSelected : .tableToggleNotSelected))"))
        XCTAssertTrue(appKitTableSource.contains("button.setAccessibilityHelp(button.toolTip)"))
        // Fact copy is one hover button in the shared fact row, not a button per call site.
        XCTAssertFalse(rootSource.contains("RuneIconButton(\n                \"Copy \\(label)\","))
        XCTAssertTrue(designSource.contains("language.text(.factRowCopy, [\"field\": language == .english ? title.lowercased() : title])"))
        XCTAssertTrue(rootSource.contains("RuneIconButton(\n            appString(.refreshInspector),"))
        XCTAssertFalse(rootSource.contains(".frame(width: 22, height: 22)"))
    }

    private var runeDesignComponentsPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Design/Components/RuneDesignComponents.swift").path
    }

    private var inspectorFindPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Views/InspectorFind.swift").path
    }

    private var contextSidebarRowPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Views/ContextSidebarRow.swift").path
    }

    private var runePreferencesViewPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift").path
    }

    private var terminalLogTabBarPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalLogTabBar.swift").path
    }

    private var terminalSessionTabBarPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Views/TerminalSessionTabBar.swift").path
    }

    private var appKitPodTableViewPath: String {
        repoRoot.appendingPathComponent("Sources/RuneUI/Views/AppKitPodTableView.swift").path
    }


    private var repoRoot: URL {
        URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
    }
}
