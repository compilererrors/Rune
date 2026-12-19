import Foundation
import RuneCore

/// The identity a kubeconfig user asks the API server to act as (`as`,
/// `as-uid`, `as-groups`, `as-user-extra`). It is sent with every request, or
/// the request is not sent: without it the request would run with the user's
/// own rights, often the wider ones.
struct KubernetesImpersonation: Equatable, Sendable {
    let headers: [Header]

    struct Header: Equatable, Sendable {
        let name: String
        let value: String
    }

    /// Nil when the kubeconfig names nobody to act as.
    init?(user: String?, uid: String?, groups: [String], extra: [String: [String]]) throws {
        if user?.isEmpty == true {
            throw RuneError.invalidInput(message: "The kubeconfig sets an empty as value that Rune cannot send.")
        }
        let user = user ?? ""
        let uid = uid ?? ""
        guard !user.isEmpty else {
            guard uid.isEmpty, groups.isEmpty, extra.isEmpty else {
                throw RuneError.invalidInput(
                    message: "The kubeconfig user sets as-uid, as-groups or as-user-extra without as. Name the user to act as."
                )
            }
            return nil
        }
        // One header per group is what the API server reads. The system's
        // HTTP client joins repeated headers into one, which would name a
        // single group that does not exist.
        guard groups.count <= 1, extra.values.allSatisfy({ $0.count <= 1 }) else {
            throw RuneError.invalidInput(
                message: "The kubeconfig user acts as \(user) with several as-groups or as-user-extra values. Rune can send only one of each, so nothing was sent. Keep one, or let the cluster give \(user) its groups."
            )
        }

        var headers = [Header(name: "Impersonate-User", value: user)]
        if !uid.isEmpty { headers.append(Header(name: "Impersonate-Uid", value: uid)) }
        headers += groups.map { Header(name: "Impersonate-Group", value: $0) }
        var extraNames = Set<String>()
        for (key, values) in extra.sorted(by: { $0.key < $1.key }) {
            let name = "Impersonate-Extra-" + Self.headerKey(key)
            guard !key.isEmpty, extraNames.insert(name.lowercased()).inserted else {
                throw RuneError.invalidInput(message: "Rune cannot send empty or case-conflicting as-user-extra keys.")
            }
            headers += values.map { Header(name: name, value: $0) }
        }
        guard headers.allSatisfy({ header in
            !header.value.isEmpty && !header.value.hasPrefix(" ") && !header.value.hasSuffix(" ")
                && header.value.unicodeScalars.allSatisfy { $0.value >= 0x20 && $0.value < 0x7F }
        }) else {
            throw RuneError.invalidInput(
                message: "The kubeconfig user acts as a name or value with characters Rune cannot send in a request header."
            )
        }
        self.headers = headers
    }

    /// A key such as `example.test/reason` as part of a header's name:
    /// bytes a name cannot have are percent-encoded, as client-go does.
    private static func headerKey(_ key: String) -> String {
        let allowed = Set("!#$&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ".utf8)
        return key.utf8.map { byte in
            allowed.contains(byte) ? String(UnicodeScalar(byte)) : String(format: "%%%02X", byte)
        }.joined()
    }
}
