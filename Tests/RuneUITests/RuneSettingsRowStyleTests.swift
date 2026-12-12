import XCTest

/// Settings rows look the same on every pane: a 13 pt regular title, a small
/// secondary description, and controls that stay together.
final class RuneSettingsRowStyleTests: XCTestCase {
    func testRowTitlesAreRegularOnEveryPane() throws {
        let source = try preferencesSource()
        // Hand-built row labels used a bold title and a different description size.
        XCTAssertFalse(source.contains("Text(title)\n                    .runeInterfaceFont(weight: .semibold)"), "limit rows")
        XCTAssertFalse(source.contains("Text(settingsString(.settingsRecentThemes))\n                                .runeInterfaceFont(weight: .semibold)"), "theme picker row")
        XCTAssertFalse(source.contains("Text(settingsString(.settingsThemeJSONFiles))\n                            .runeInterfaceFont(weight: .semibold)"), "custom themes row")
        XCTAssertFalse(source.contains("Text(action.localizedTitle(interfaceLanguage))\n                                .runeText(.microEmphasis)"), "key binding rows")
        XCTAssertFalse(source.contains("Text(settingsString(.settingsLogFile))\n                            .runeText(.microEmphasis)"), "debug trace file row")
        XCTAssertFalse(source.contains(".runeInterfaceFont(relativeSize: -1)\n                    .foregroundStyle(.runeSecondary)\n                    .fixedSize(horizontal: false, vertical: true)"), "limit row descriptions")
    }

    func testLimitStepperSitsBesideItsField() throws {
        let source = try preferencesSource()
        let editor = try block(from: "struct RuneSettingsIntegerLimitEditor: View {", to: "private var normalizedValue: Int", in: source)
        let field = try XCTUnwrap(editor.range(of: "TextField(title, value: normalizedBinding"))
        let stepper = try XCTUnwrap(editor.range(of: "Stepper(language.text(.settingsLimitAdjust, [\"title\": title])"))
        let suffix = try XCTUnwrap(editor.range(of: "Text(valueSuffix)"))
        XCTAssertLessThan(field.lowerBound, stepper.lowerBound)
        XCTAssertLessThan(stepper.lowerBound, suffix.lowerBound, "the stepper follows the field, then the unit")
    }

    func testDebugTraceFileShowsAShortSingleLinePath() throws {
        let source = try preferencesSource()
        let row = try block(from: "Text(settingsString(.settingsLogFile))", to: "debugTraceManagementMenu", in: source)
        XCTAssertTrue(row.contains("displayDebugTraceFilePath"), "the path starts with ~ like the themes folder")
        XCTAssertTrue(row.contains(".lineLimit(1)"))
    }

    private func block(from start: String, to end: String, in source: String) throws -> String {
        let lower = try XCTUnwrap(source.range(of: start), "missing \(start)")
        let upper = try XCTUnwrap(source.range(of: end, range: lower.upperBound..<source.endIndex), "missing \(end)")
        return String(source[lower.lowerBound..<upper.lowerBound])
    }

    private func preferencesSource() throws -> String {
        let url = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent().deletingLastPathComponent().deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift")
        return try String(contentsOf: url, encoding: .utf8)
    }
}
