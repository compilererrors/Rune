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

    /// An empty line the container wrote is a line, also when it comes
    /// alone; a line feed with no time before it is nothing.
    func testAnEmptyLineIsKeptWhereverItComes() {
        let reader = PodLogLineReader(label: nil, keepTimestamps: false)
        XCTAssertEqual(
            reader.read(data("2026-04-26T10:00:00.1Z first\n2026-04-26T10:00:00.2Z \n2026-04-26T10:00:00.3Z third\n")),
            "first\n\nthird"
        )
        XCTAssertEqual(reader.read(data("2026-04-26T10:00:00.4Z \n")), "", "an empty line in a piece of its own")
        XCTAssertEqual(reader.read(data("2026-04-26T10:00:00.5Z fifth\n")), "fifth")
        XCTAssertEqual(reader.cursor?.timestamp, stamp("2026-04-26T10:00:00.5Z"))
        XCTAssertNil(PodLogLineReader(label: nil, keepTimestamps: false).read(data("\n")))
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

    /// A read that goes on gets lines already shown again. When a large
    /// piece ends among them, the place stays at the last line shown.
    func testAPieceOfLinesAlreadyShownLeavesThePlaceWhereItIs() {
        let lines = (0..<60).map {
            "2026-04-26T10:00:\(String(format: "%02d", $0)).000Z request \($0) handled with some more text"
        }
        let first = PodLogLineReader(label: nil, keepTimestamps: false)
        _ = first.read(data(lines.joined(separator: "\n") + "\n"))
        let cursor = try! XCTUnwrap(first.cursor)
        XCTAssertEqual(cursor.timestamp, stamp("2026-04-26T10:00:59.000Z"))

        let next = PodLogLineReader(label: nil, keepTimestamps: false, resumingAfter: cursor)
        XCTAssertNil(next.read(data(lines[20..<50].joined(separator: "\n") + "\n")))
        XCTAssertEqual(next.cursor, cursor, "a piece that ends before the last line shown moves nothing")
        XCTAssertFalse(next.hasHandedOnLines)

        XCTAssertEqual(
            next.read(data(lines[50...].joined(separator: "\n") + "\n2026-04-26T10:01:00.000Z new\n")),
            "new"
        )
        XCTAssertEqual(next.cursor?.timestamp, stamp("2026-04-26T10:01:00.000Z"))
        XCTAssertTrue(next.hasHandedOnLines)
    }

    /// Output with no line feeds at all is handed on in parts instead of
    /// being kept until memory runs out, and no character is cut in two.
    func testALineWithNoEndIsHandedOnInParts() {
        let reader = PodLogLineReader(label: nil, keepTimestamps: false)
        let piece = Data(String(repeating: "progress ░ ", count: 8_192).utf8)
        var shown: [UInt8] = []
        var parts = 0
        var fed = 0
        while fed < PodLogLineReader.longestHeldLineBytes * 2 + piece.count {
            if let text = reader.read(piece) {
                XCTAssertFalse(text.unicodeScalars.contains("\u{FFFD}"))
                shown.append(contentsOf: text.utf8)
                parts += 1
            }
            fed += piece.count
        }
        XCTAssertGreaterThanOrEqual(parts, 2)
        shown.append(contentsOf: (reader.finish() ?? "").utf8)
        XCTAssertEqual(shown.count, fed, "every byte comes out once")
        XCTAssertTrue(String(decoding: shown.prefix(26), as: UTF8.self).hasPrefix("progress ░ progress"))
    }

    /// A line handed on in parts is one line to a read that goes on: when
    /// the server sends it again, all of it is left out, and so are the
    /// lines already shown after it.
    func testALineHandedOnInPartsIsLeftOutWholeWhenItComesAgain() {
        let megabyte = Data(String(repeating: "0123456789abcdef", count: 65_536).utf8)
        var pieces = [data("2026-04-26T10:00:00.100Z before\n2026-04-26T10:00:00.200Z start ")]
        pieces += Array(repeating: megabyte, count: 10)
        pieces.append(data(" end\n2026-04-26T10:00:00.300Z after\n"))

        let first = PodLogLineReader(label: nil, keepTimestamps: false)
        let shown = pieces.compactMap { first.read($0) }
        XCTAssertEqual(shown.first, "before")
        XCTAssertGreaterThanOrEqual(shown.count, 3, "the long line comes in parts")
        XCTAssertTrue(shown[1].hasPrefix("start 0123456789abcdef"))
        XCTAssertEqual(shown.last?.hasSuffix("89abcdef end\nafter"), true)
        XCTAssertEqual(shown.dropFirst().reduce(0) { $0 + $1.utf8.count }, 6 + 10 * megabyte.count + 4 + 6)
        let cursor = try! XCTUnwrap(first.cursor)
        XCTAssertEqual(cursor.timestamp, stamp("2026-04-26T10:00:00.300Z"))

        let next = PodLogLineReader(label: nil, keepTimestamps: false, resumingAfter: cursor)
        for piece in pieces {
            XCTAssertNil(next.read(piece))
        }
        XCTAssertFalse(next.hasHandedOnLines)
        XCTAssertEqual(next.read(data("2026-04-26T10:00:00.400Z new\n")), "new")
    }

    /// A line already shown that comes again in a large piece of its own,
    /// after a piece of older lines, is not counted twice.
    func testALineThatComesAgainInALargePieceIsCountedOnce() {
        let filler = String(repeating: "x", count: 600)
        let last = "2026-04-26T10:00:00.500Z " + String(repeating: "y", count: 1_500)
        let first = PodLogLineReader(label: nil, keepTimestamps: false)
        _ = first.read(data("2026-04-26T10:00:00.200Z \(filler)\n2026-04-26T10:00:00.300Z \(filler)\n\(last)\n"))
        let cursor = try! XCTUnwrap(first.cursor)
        XCTAssertEqual(cursor.linesAtTimestamp, 1)

        for _ in 0..<3 {
            let next = PodLogLineReader(label: nil, keepTimestamps: false, resumingAfter: cursor)
            XCTAssertNil(next.read(data("2026-04-26T10:00:00.200Z \(filler)\n2026-04-26T10:00:00.300Z \(filler)\n")))
            XCTAssertNil(next.read(data("\(last)\n")))
            XCTAssertEqual(next.cursor?.timestamp, cursor.timestamp)
            XCTAssertEqual(next.cursor?.linesAtTimestamp, 1, "the same lines came again: still one line of that time")
        }

        // Two more lines of that same time, in a large piece with it.
        let next = PodLogLineReader(label: nil, keepTimestamps: false, resumingAfter: cursor)
        let more = "2026-04-26T10:00:00.500Z more"
        XCTAssertEqual(next.read(data("\(last)\n\(more) 1\n\(more) 2\n")), "more 1\nmore 2")
        XCTAssertEqual(next.cursor?.linesAtTimestamp, 3)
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
