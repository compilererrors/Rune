import RuneCore
import RuneDiagnostics
import RuneSecurity
@testable import RuneUI
import XCTest

/// Support bundles, traces and logs are read by whoever handles support, so
/// they stay English whatever language the window shows. A server's own
/// message stays unchanged inside them.
@MainActor
final class SupportTextStaysEnglishTests: XCTestCase {
    private let strings = RuneLocalizedStrings.shared
    private let swedish = RuneLanguage.swedish

    func testSupportBundleRecordsRunesOwnTextInEnglish() throws {
        let english = RuneLanguage.english
        let state = RuneAppState()
        state.setAuthDoctorChecks([
            RuneHealthCheck(
                id: "pods",
                title: swedish.text(.cloudImportCLIUnavailableTitle),
                status: .failed,
                message: swedish.text(.authDoctorCannotListPods, ["namespace": "team-alpha"])
            ),
            RuneHealthCheck(id: "server", title: "Forbidden", status: .failed, message: "pods is forbidden: User \"sample\" cannot list resource \"pods\"")
        ])
        state.setPortForwardSessions([
            PortForwardSession(
                id: "pf",
                contextName: "sample-cluster",
                namespace: "team-alpha",
                targetKind: .pod,
                targetName: "sample-api",
                localPort: 8080,
                remotePort: 80,
                address: "127.0.0.1",
                status: .stopped,
                lastMessage: swedish.text(.portForwardStoppedMessage)
            )
        ])
        XCTAssertNotEqual(swedish.text(.portForwardStoppedMessage), english.text(.portForwardStoppedMessage), "the test needs real Swedish text")

        let request = SupportBundleRequest.snapshot(
            state: state,
            generatedAt: "2026-12-12T00:00:00Z",
            resourceCounts: [:],
            selectedResourceKind: nil,
            selectedResourceName: nil,
            englishText: { [strings, swedish] in strings.englishText(for: $0, language: swedish) }
        )
        let data = try JSONSupportBundleBuilder().buildBundle(from: request)
        let decoded = try JSONDecoder().decode(SupportBundleRequest.self, from: data)

        XCTAssertEqual(decoded.authDoctorChecks[0].title, english.text(.cloudImportCLIUnavailableTitle))
        XCTAssertEqual(decoded.authDoctorChecks[0].message, "Cannot list pods in namespace team-alpha.")
        XCTAssertEqual(decoded.authDoctorChecks[1].message, "pods is forbidden: User \"sample\" cannot list resource \"pods\"", "a server's message stays as it came")
        XCTAssertEqual(decoded.portForwardSessions.first?.lastMessage, english.text(.portForwardStoppedMessage))
    }

    func testEnglishTextKeepsSlotValuesAndPluralCounts() {
        let localized = swedish.text(.portForwardLocalPortInUse, ["endpoint": "127.0.0.1:8080", "resource": "pod/sample-api"])
        XCTAssertEqual(
            strings.englishText(for: localized, language: swedish),
            "Local port 127.0.0.1:8080 is already used by pod/sample-api. Stop that row or choose another local port."
        )
        XCTAssertEqual(strings.englishText(for: swedish.text(.lineCount, count: 1_500), language: swedish), "1,500 lines")
        XCTAssertEqual(strings.englishText(for: swedish.text(.lineCount, count: 1), language: swedish), "1 line")
        XCTAssertEqual(strings.englishText(for: "connection refused", language: swedish), "connection refused")
        XCTAssertEqual(strings.englishText(for: "Klar", language: .english), "Klar", "English text is never rewritten")
    }

    func testCloudImportDiagnosticKeepsAnEnglishTwinForSupport() {
        let defaults = UserDefaults.standard
        let saved = defaults.persistedTestValue(forKey: RuneSettingsKeys.interfaceLanguage)
        defer {
            if let saved {
                defaults.set(saved, forKey: RuneSettingsKeys.interfaceLanguage)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.interfaceLanguage)
            }
        }
        defaults.set(swedish.rawValue, forKey: RuneSettingsKeys.interfaceLanguage)
        XCTAssertEqual(RuneLanguage.current, swedish)

        let error = CloudKubeConfigImportError.externalCommandsUnavailable(message: "sandbox")
        let diagnostic = AddClusterCloudImportWorkflow.diagnostic(for: error, provider: .eks)
        let english = RuneLanguage.inEnglish {
            AddClusterCloudImportWorkflow.diagnostic(for: error, provider: .eks)
        }

        XCTAssertEqual(diagnostic.title, swedish.text(.cloudImportCLIUnavailableTitle), "the window shows Swedish")
        XCTAssertEqual(diagnostic.supportFields.title, RuneLanguage.english.text(.cloudImportCLIUnavailableTitle))
        XCTAssertEqual(diagnostic.supportFields, english.supportFields)
        XCTAssertEqual(RuneLanguage.current, swedish, "inEnglish only lasts for its block")
    }

    func testCachedStatusTextFollowsTheLanguageAndEnglishScopes() {
        let defaults = UserDefaults.standard
        let saved = defaults.persistedTestValue(forKey: RuneSettingsKeys.interfaceLanguage)
        defer {
            if let saved {
                defaults.set(saved, forKey: RuneSettingsKeys.interfaceLanguage)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.interfaceLanguage)
            }
        }
        let english = RuneLanguage.english.text(.cloudImportRunningStatus, ["provider": "EKS"])
        let swedishText = swedish.text(.cloudImportRunningStatus, ["provider": "EKS"])
        XCTAssertNotEqual(english, swedishText, "the test needs real Swedish text")

        defaults.set(RuneLanguage.english.rawValue, forKey: RuneSettingsKeys.interfaceLanguage)
        XCTAssertEqual(AddClusterCloudImportWorkflow.runningStatus(for: .eks), english)
        defaults.set(swedish.rawValue, forKey: RuneSettingsKeys.interfaceLanguage)
        XCTAssertEqual(AddClusterCloudImportWorkflow.runningStatus(for: .eks), swedishText, "a language change clears the cache")
        XCTAssertEqual(RuneLanguage.inEnglish { AddClusterCloudImportWorkflow.runningStatus(for: .eks) }, english)
        XCTAssertEqual(AddClusterCloudImportWorkflow.runningStatus(for: .eks), swedishText, "the English scope leaves the cache alone")
        let background = expectation(description: "background read")
        DispatchQueue.global().async {
            XCTAssertEqual(AddClusterCloudImportWorkflow.runningStatus(for: .eks), swedishText)
            XCTAssertEqual(RuneLanguage.inEnglish { AddClusterCloudImportWorkflow.runningStatus(for: .eks) }, english)
            background.fulfill()
        }
        wait(for: [background], timeout: 5)
    }

    func testLoggedErrorsAreEnglish() {
        let defaults = UserDefaults.standard
        let saved = defaults.persistedTestValue(forKey: RuneSettingsKeys.interfaceLanguage)
        defer {
            if let saved {
                defaults.set(saved, forKey: RuneSettingsKeys.interfaceLanguage)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.interfaceLanguage)
            }
        }
        defaults.set(swedish.rawValue, forKey: RuneSettingsKeys.interfaceLanguage)

        let error = RuneError.invalidInput(message: swedish.text(.portForwardStoppedMessage))
        XCTAssertEqual(error.runeSupportDescription, "Invalid input: \(RuneLanguage.english.text(.portForwardStoppedMessage))")
        let server = RuneError.commandFailed(command: "kubectl get pods", message: "Unauthorized")
        XCTAssertEqual(server.runeSupportDescription, "Command failed: kubectl get pods: Unauthorized")
    }

    func testCountsAreWrittenTheWayEachLanguageWritesNumbers() {
        // The cached formatters must write numbers exactly as the system's
        // number format style does for each language.
        for language in RuneLanguage.allCases {
            for count in Array(0..<1_001) + [1_500, 12_345, 1_000_000, -3] {
                XCTAssertEqual(
                    RuneLocalizedStrings.formattedCount(count, language: language),
                    count.formatted(.number.locale(Locale(identifier: language.rawValue))),
                    "\(language.rawValue) \(count)"
                )
            }
        }
    }
}
