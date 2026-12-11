import Combine
import Foundation
import RuneCore
import RuneExport
import RuneKube
@testable import RuneUI
import XCTest

/// A printing shell is flushed to the screen up to 30 times a second. Every
/// publish of the app state or of the view model runs the whole root view,
/// so output must reach the transcript without publishing either.
@MainActor
final class TerminalOutputPublishTests: XCTestCase {
    func testOutputFlushesPublishNeitherTheStateNorTheViewModel() async throws {
        let (state, viewModel) = connectedSession(transcript: "[rune] Connected to sample-api-0 in team-alpha.\n$ ")
        var statePublishes = 0
        var viewModelPublishes = 0
        var transcriptPublishes = 0
        let stateObservation = state.objectWillChange.sink { statePublishes += 1 }
        let viewModelObservation = viewModel.objectWillChange.sink { viewModelPublishes += 1 }
        let transcriptObservation = state.terminalTranscripts.objectWillChange.sink { transcriptPublishes += 1 }
        defer {
            stateObservation.cancel()
            viewModelObservation.cancel()
            transcriptObservation.cancel()
        }

        let flushes = 30
        for chunk in 0..<flushes {
            viewModel.enqueueTerminalSessionOutput(id: "shell-1", text: "build step \(chunk) finished\r\n$ ")
            viewModel.flushTerminalSessionOutput()
            let shown = state.terminalTranscripts.text(forSessionID: "shell-1")
            XCTAssertTrue(shown.contains("build step \(chunk) finished"), "flush \(chunk) reached the transcript view")
            XCTAssertEqual(state.terminalSession?.transcript, shown, "the state's transcript is the one on screen")
            XCTAssertEqual(state.terminalSessions.first?.transcript, shown)
        }

        XCTAssertEqual(statePublishes, 0, "\(statePublishes) app state publishes for \(flushes) flushes")
        XCTAssertEqual(viewModelPublishes, 0, "\(viewModelPublishes) view model publishes for \(flushes) flushes")
        XCTAssertGreaterThanOrEqual(transcriptPublishes, flushes, "each flush tells the transcript view")
    }

    /// The menus and the empty tab's label read whether a transcript is empty
    /// or has text to save from the app state, so those changes still publish.
    func testATranscriptThatBecomesEmptyOrGetsTextStillPublishes() {
        let (state, viewModel) = connectedSession(transcript: "")
        var statePublishes = 0
        let observation = state.objectWillChange.sink { statePublishes += 1 }
        defer { observation.cancel() }

        viewModel.enqueueTerminalSessionOutput(id: "shell-1", text: "\r\n")
        viewModel.flushTerminalSessionOutput()
        XCTAssertEqual(statePublishes, 1, "empty to white space: Clear is enabled")
        XCTAssertFalse(state.terminalSession?.hasTranscriptText ?? true)

        viewModel.enqueueTerminalSessionOutput(id: "shell-1", text: "$ ")
        viewModel.flushTerminalSessionOutput()
        XCTAssertEqual(statePublishes, 2, "text to save: Save is enabled")
        XCTAssertTrue(state.terminalSession?.hasTranscriptText ?? false)

        viewModel.enqueueTerminalSessionOutput(id: "shell-1", text: "ls\r\napp\r\n$ ")
        viewModel.flushTerminalSessionOutput()
        XCTAssertEqual(statePublishes, 2, "more text changes nothing the menus show")

        viewModel.clearTerminalSessionTranscript()
        XCTAssertEqual(statePublishes, 3, "Clear empties it")
        XCTAssertEqual(state.terminalSession?.transcript, "")
        XCTAssertEqual(state.terminalTranscripts.text(forSessionID: "shell-1"), "")
    }

    /// Saving takes output still waiting for its flush, and reads the same
    /// text the transcript shows: the active tab, and every tab in the ZIP.
    func testSavingTranscriptsIncludesOutputNotYetFlushed() throws {
        let exporter = RecordingTranscriptExporter()
        let (state, viewModel) = connectedSession(transcript: "$ ", exporter: exporter)
        viewModel.enqueueTerminalSessionOutput(id: "shell-1", text: "echo saved\r\nsaved-marker\r\n$ ")

        viewModel.saveActiveTerminalTranscriptToExportFolder(openAfterSave: false)

        let saved = String(decoding: try XCTUnwrap(exporter.savedData.last), as: UTF8.self)
        let shown = state.terminalTranscripts.text(forSessionID: "shell-1")
        XCTAssertTrue(shown.contains("saved-marker"), "the save flushed the waiting output to the screen too")
        XCTAssertTrue(saved.hasSuffix("Transcript:\n" + shown), saved)

        viewModel.enqueueTerminalSessionOutput(id: "shell-1", text: "zip-marker\r\n$ ")
        viewModel.saveAllTerminalTranscriptsZipToExportFolder(openAfterSave: false)

        let entries = try ZipArchiveTestSupport.entries(from: try XCTUnwrap(exporter.savedData.last))
        let transcriptEntry = try XCTUnwrap(entries.first { $0.key.hasSuffix(".log") }?.value)
        let archived = String(decoding: transcriptEntry, as: UTF8.self)
        XCTAssertTrue(archived.contains("zip-marker"), "the ZIP holds output that was still waiting")
        XCTAssertTrue(archived.hasSuffix("Transcript:\n" + state.terminalTranscripts.text(forSessionID: "shell-1")))
    }

    private func connectedSession(
        transcript: String,
        exporter: ConfiguredExporting = RecordingTranscriptExporter()
    ) -> (RuneAppState, RuneAppViewModel) {
        let state = RuneAppState()
        state.setContexts([KubeContext(name: "sample-cluster")])
        state.selectedContext = KubeContext(name: "sample-cluster")
        state.selectedNamespace = "team-alpha"
        let viewModel = RuneAppViewModel(
            state: state,
            terminalBackend: QuietShell(),
            bookmarkManager: .inMemory(),
            configuredExporter: exporter
        )
        state.setTerminalSession(PodTerminalSession(
            id: "shell-1", contextName: "sample-cluster", namespace: "team-alpha", podName: "sample-api-0",
            shell: "sh", transcript: transcript, status: .connected
        ))
        return (state, viewModel)
    }
}

private final class QuietShell: PodTerminalSessionBackend, @unchecked Sendable {
    func startPodTerminalSession(
        id sessionID: String, from sources: [KubeConfigSource], context: KubeContext, namespace: String,
        podName: String, container: String?, shellCommand: [String],
        onOutput: @escaping @Sendable (String) -> Void, onTermination: @escaping @Sendable (Int32) -> Void
    ) async throws {}
    func writeToPodTerminalSession(id: String, text: String) async throws {}
    func resizePodTerminalSession(id: String, columns: Int, rows: Int) async throws {}
    func stopPodTerminalSession(id: String) async {}
}

private final class RecordingTranscriptExporter: ConfiguredExporting {
    private(set) var savedData: [Data] = []

    func save(
        data: Data,
        suggestedName: String,
        allowedFileTypes: [String],
        kind: ConfiguredExportFileKind,
        openAfterSave: Bool
    ) throws -> URL {
        savedData.append(data)
        return URL(fileURLWithPath: NSTemporaryDirectory()).appendingPathComponent(suggestedName)
    }
}
