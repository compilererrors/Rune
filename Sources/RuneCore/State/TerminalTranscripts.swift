import Combine
import Foundation

/// The shell transcripts, for the view that shows them.
///
/// Shell output changes a transcript up to 30 times a second, and every
/// publish of the app state runs the whole root view again. A change to a
/// transcript alone therefore publishes this object instead, and only the
/// transcript view observes it. The app state's sessions stay the one place
/// the text is kept (`PodTerminalSession.transcript`, always current); this
/// is a read-only view of them that the app state renews on every write to
/// its sessions, before the write.
@MainActor
public final class TerminalTranscripts: ObservableObject {
    private var textBySessionID: [String: String]

    /// The transcripts of these sessions. A view built on its own (a test,
    /// a preview) can show fixed ones; the app state's follow its sessions.
    public init(sessions: [PodTerminalSession] = []) {
        textBySessionID = Self.texts(of: sessions)
    }

    /// The transcript of the session, or "" when there is none.
    public func text(forSessionID id: String?) -> String {
        id.flatMap { textBySessionID[$0] } ?? ""
    }

    func update(from sessions: [PodTerminalSession]) {
        objectWillChange.send()
        textBySessionID = Self.texts(of: sessions)
    }

    private static func texts(of sessions: [PodTerminalSession]) -> [String: String] {
        Dictionary(sessions.map { ($0.id, $0.transcript) }, uniquingKeysWith: { first, _ in first })
    }
}
