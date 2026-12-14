import Foundation
import XCTest
@testable import RuneKube

/// The lines of a streamed log read: whole lines only, the kubelet's time
/// dropped unless it is shown, and lines a read that goes on from a place
/// gets again left out.
final class PodLogLineReaderTests: XCTestCase {
    func testALineSplitBetweenTwoPiecesWaitsForItsEnd() {
        let reader = PodLogLineReader(label: nil, keepTimestamps: false)
        XCTAssertEqual(reader.read(data("2026-04-26T10:00:00.1Z first\n2026-04-26T10:00:00.2Z sec")), "first")
        XCTAssertNil(reader.read(data("ond hal")))
        XCTAssertEqual(reader.read(data("f\r\n2026-04-26T10:00:00.3Z third\n")), "second half\nthird")
        XCTAssertNil(reader.finish())
        XCTAssertEqual(reader.cursor?.timestamp, stamp("2026-04-26T10:00:00.3Z"))
    }

    func testALastLineWithoutALineFeedComesWithTheEnd() {
        let reader = PodLogLineReader(label: nil, keepTimestamps: true)
        XCTAssertNil(reader.read(data("2026-04-26T10:00:00.1Z only")))
        XCTAssertEqual(reader.finish(), "2026-04-26T10:00:00.1Z only")
    }

    func testAMultiByteCharacterSplitBetweenPiecesStaysWhole() {
        let reader = PodLogLineReader(label: nil, keepTimestamps: false)
        let bytes = Array("2026-04-26T10:00:00.1Z grüße\n".utf8)
        let split = bytes.firstIndex(of: 0xC3)! + 1
        XCTAssertNil(reader.read(Data(bytes[..<split])))
        XCTAssertEqual(reader.read(Data(bytes[split...])), "grüße")
    }

    func testLinesOfSeveralContainersCarryTheContainerAndLeaveOutEmptyOnes() {
        let reader = PodLogLineReader(label: "sidecar", keepTimestamps: false)
        XCTAssertEqual(
            reader.read(data("2026-04-26T10:00:00.1Z ready\n2026-04-26T10:00:00.2Z \n2026-04-26T10:00:00.3Z done\n")),
            "[sidecar] ready\n[sidecar] done"
        )
    }

    /// The API server cuts `sinceTime` to the second, so the read that goes
    /// on sends lines already shown, and some may share the last line's time.
    func testAReadThatGoesOnLeavesOutTheLinesAlreadyShown() {
        let first = PodLogLineReader(label: nil, keepTimestamps: false)
        _ = first.read(data("""
        2026-04-26T10:00:00.100Z a
        2026-04-26T10:00:00.500Z b
        2026-04-26T10:00:00.500Z c

        """))
        let cursor = try! XCTUnwrap(first.cursor)
        XCTAssertEqual(cursor.linesAtTimestamp, 2)

        let next = PodLogLineReader(label: nil, keepTimestamps: false, resumingAfter: cursor)
        XCTAssertEqual(next.read(data("""
        2026-04-26T10:00:00.100Z a
        2026-04-26T10:00:00.500Z b
        2026-04-26T10:00:00.500Z c
        2026-04-26T10:00:00.500Z d
        2026-04-26T10:00:01.000Z e

        """)), "d\ne")
        XCTAssertEqual(next.cursor?.timestamp, stamp("2026-04-26T10:00:01.000Z"))
        XCTAssertEqual(next.cursor?.linesAtTimestamp, 1)
    }

    /// A followed read starts at least a kilobyte back, so URLSession, which
    /// holds the first 512 bytes of a plain-text body back, hands on its
    /// lines at once.
    func testAPlaceIsReadyToFollowOnceAKilobyteOfLinesWasShown() {
        let reader = PodLogLineReader(label: nil, keepTimestamps: false)
        _ = reader.read(data("2026-04-26T10:00:00.000Z short\n"))
        XCTAssertNil(reader.cursor?.resumeFrom)
        var position = PodLogStreamPosition()
        position.cursors["app"] = reader.cursor
        XCTAssertFalse(position.canFollow(containers: ["app"]))

        let text = (1...40).map { "2026-04-26T10:00:\(String(format: "%02d", $0)).000Z line \($0) of some length" }.joined(separator: "\n") + "\n"
        _ = reader.read(data(text))
        let resumeFrom = try! XCTUnwrap(reader.cursor?.resumeFrom)
        XCTAssertLessThan(resumeFrom, stamp("2026-04-26T10:00:40.000Z"))
        XCTAssertGreaterThan(resumeFrom, stamp("2026-04-26T10:00:00.000Z"), "only as far back as needed")
        position.cursors["app"] = reader.cursor
        XCTAssertTrue(position.canFollow(containers: ["app"]))
        XCTAssertFalse(position.canFollow(containers: ["app", "sidecar"]))
        XCTAssertEqual(reader.cursor?.sinceTime, resumeFrom.rfc3339)

        let whole = Array(("2026-04-26T10:00:00.000Z short\n" + text).utf8)
        let scanned = whole.withUnsafeBufferPointer { PodLogLineCursor.last(in: $0) }
        XCTAssertEqual(scanned, reader.cursor, "a whole read gives the same place as one read piece by piece")
    }

    /// A large piece is read in one go, a small one line by line: the
    /// lines and the place they leave are the same.
    func testALargePieceGivesTheSameLinesAndPlaceAsSmallOnes() {
        let lines = (0..<200).map { index in
            "2026-04-26T10:00:\(String(format: "%02d", index / 5)).\(String(format: "%09d", (index % 5) / 2 * 1_000))Z request \(index) done"
        }
        let text = lines.joined(separator: "\n") + "\n"
        let whole = PodLogLineReader(label: nil, keepTimestamps: false)
        let wholeText = whole.read(data(text))
        let piecewise = PodLogLineReader(label: nil, keepTimestamps: false)
        let pieceTexts = lines.compactMap { piecewise.read(data($0 + "\n")) }
        XCTAssertEqual(wholeText, pieceTexts.joined(separator: "\n"))
        XCTAssertEqual(wholeText?.components(separatedBy: "\n").last, "request 199 done")
        XCTAssertEqual(whole.cursor, piecewise.cursor)
        XCTAssertEqual(whole.cursor?.linesAtTimestamp, 1)

        // A read that goes on gets the last second again in one large piece.
        let next = PodLogLineReader(label: nil, keepTimestamps: false, resumingAfter: whole.cursor)
        let again = lines.filter { $0.hasPrefix("2026-04-26T10:00:39") }
        let more = (0..<40).map { "2026-04-26T10:00:39.000002000Z more \($0) with enough text to be large" }
        XCTAssertEqual(
            next.read(data((again + more).joined(separator: "\n") + "\n")),
            more.map { String($0.dropFirst(31)) }.joined(separator: "\n")
        )
        XCTAssertEqual(next.cursor?.linesAtTimestamp, 41, "the line it was left at and the forty after it")
    }

    func testTheTimeAFollowedReadAsksForIsTheKubeletsFormat() {
        XCTAssertEqual(stamp("2026-04-26T10:00:03.000000123Z").rfc3339, "2026-04-26T10:00:03.000000123Z")
        XCTAssertEqual(stamp("2026-04-26T12:00:03.5+02:00").rfc3339, "2026-04-26T10:00:03.500000000Z")
    }

    private func data(_ text: String) -> Data {
        Data(text.utf8)
    }

    private func stamp(_ text: String) -> KubernetesLogTimestamp {
        KubernetesLogTimestamp.leadingTimestamp(in: text + " x")!
    }
}
