import Foundation
import Yams

/// Only a successful PUT can advance a draft to the version that write made.
/// A later GET may already include another writer's changes.
public struct KubernetesManifestVersionChange: Sendable {
    let original: KubernetesManifestIdentity
    let version: String
    private let submitted: String?
    package let savedYAML: String?

    init(original: KubernetesManifestIdentity, version: String, submitted: String? = nil, saved: String? = nil) {
        self.original = original
        self.version = version
        // Keep the user's text when the server only changed the version.
        // Compare mappings independently of the server's JSON key order.
        if let submitted, let saved,
           var sent = (try? Self.document(submitted)).map({ Self.settingManagedFields(nil, in: $0) }),
           let received = (try? Self.document(saved)).map({ Self.settingManagedFields(nil, in: $0) }),
           let newVersion = received["metadata"]?["resourceVersion"] {
            sent["metadata"]?["resourceVersion"] = newVersion
            if sent == received {
                self.submitted = nil
                self.savedYAML = nil
                return
            }
        }
        self.submitted = submitted
        self.savedYAML = saved
    }

    /// `yaml` with the version the object has in `live`, or nil when they are
    /// not the same object. Everything else in it stays as it is.
    package static func yaml(_ yaml: String, atVersionOf live: String, defaultNamespace: String) -> String? {
        guard let original = try? KubernetesManifestIdentity.parse(yaml: yaml, defaultNamespace: defaultNamespace),
              let current = try? KubernetesManifestIdentity.parse(yaml: live, defaultNamespace: defaultNamespace),
              original.kind == current.kind, original.namespace == current.namespace, original.name == current.name,
              original.uid == current.uid, let version = current.resourceVersion else { return nil }
        if original.resourceVersion == version { return yaml }
        return Self(original: original, version: version).replacingVersion(in: yaml)
    }

    private enum MergeError: Error { case conflict }

    /// The server's record of who set what. It is never sent and never
    /// edited, so it takes no part in comparing or merging documents.
    private static func settingManagedFields(_ fields: Node?, in document: Node) -> Node {
        guard var metadata = document["metadata"]?.mapping else { return document }
        metadata["managedFields"] = fields
        var document = document
        document["metadata"] = .mapping(.init(metadata.sorted { $0.key < $1.key }.map { ($0.key, $0.value) }, metadata.tag, metadata.style))
        return document
    }

    private static func document(_ yaml: String) throws -> Node {
        func normalized(_ node: Node) throws -> Node {
            if let mapping = node.mapping {
                var keys = Set<String>()
                let pairs = try mapping.map { key, value -> (Node, Node) in
                    guard let name = key.scalar?.string, keys.insert(name).inserted else { throw MergeError.conflict }
                    return (key, try normalized(value))
                }
                return .mapping(.init(pairs.sorted { $0.0 < $1.0 }, mapping.tag, mapping.style))
            }
            if let sequence = node.sequence {
                return .sequence(.init(try sequence.map(normalized), sequence.tag, sequence.style))
            }
            guard node.scalar != nil else { throw MergeError.conflict }
            return node
        }
        guard let root = try Yams.compose(yaml: yaml) else { throw MergeError.conflict }
        return try normalized(root)
    }

    // Only reconcile independent edits. Two changes to the same scalar or
    // list require a human decision, including deletion versus modification.
    private static func merge(base: Node?, saved: Node?, draft: Node?) throws -> Node? {
        if saved == base || saved == draft { return draft }
        if draft == base { return saved }
        guard base == nil || base?.mapping != nil, let saved = saved?.mapping, let draft = draft?.mapping else {
            throw MergeError.conflict
        }
        let before = Dictionary(uniqueKeysWithValues: base?.mapping?.map { ($0.key, $0.value) } ?? [])
        let after = Dictionary(uniqueKeysWithValues: saved.map { ($0.key, $0.value) })
        let edited = Dictionary(uniqueKeysWithValues: draft.map { ($0.key, $0.value) })
        let keys = Set(before.keys).union(after.keys).union(edited.keys)
        var pairs: [(Node, Node)] = []
        for key in keys.sorted() {
            if let value = try merge(base: before[key], saved: after[key], draft: edited[key]) {
                pairs.append((key, value))
            }
        }
        return .mapping(.init(pairs, draft.tag, draft.style))
    }

    public func matchesSavedVersion(_ yaml: String) -> Bool {
        if let savedYAML { return yaml == savedYAML }
        guard let saved = try? KubernetesManifestIdentity.parse(yaml: yaml, defaultNamespace: original.namespace) else {
            return false
        }
        return saved.kind == original.kind && saved.namespace == original.namespace && saved.name == original.name
            && saved.uid == original.uid && saved.resourceVersion == version
    }

    private static func mayContainComments(_ yaml: String) -> Bool {
        var precededByWhitespace = true
        for character in yaml {
            if character == "#", precededByWhitespace { return true }
            precededByWhitespace = character.isWhitespace
        }
        return false
    }

    public func updating(_ yaml: String) -> String? {
        guard let savedYAML else { return replacingVersion(in: yaml) }
        // Yams cannot round-trip comments. Keep the original draft and
        // signal a conflict if a rewrite could discard them.
        guard let submitted, !Self.mayContainComments(yaml),
              (try? KubernetesManifestIdentity.parse(yaml: yaml, defaultNamespace: original.namespace)) == original,
              let base = try? Self.document(submitted), let saved = try? Self.document(savedYAML),
              let draft = try? Self.document(yaml) else { return nil }
        let fields = draft["metadata"]?["managedFields"] == nil ? nil : saved["metadata"]?["managedFields"]
        guard var merged = try? Self.merge(
            base: Self.settingManagedFields(fields, in: base),
            saved: Self.settingManagedFields(fields, in: saved),
            draft: Self.settingManagedFields(fields, in: draft)
        ) else { return nil }
        if yaml.first(where: { !$0.isWhitespace }) == "{" {
            merged.mapping?.style = .flow
        }
        guard let result = try? Yams.serialize(node: merged, width: -1, allowUnicode: true),
              (try? Self.document(result)) == merged else { return nil }
        return result
    }

    /// Replace just the version token, preserving comments, formatting and edits.
    private func replacingVersion(in yaml: String) -> String? {
        guard let old = original.resourceVersion,
              let root = try? Yams.compose(yaml: yaml),
              let scalar = root["metadata"]?["resourceVersion"]?.scalar,
              let mark = scalar.mark, scalar.string == old,
              (try? KubernetesManifestIdentity.parse(yaml: yaml, defaultNamespace: original.namespace)) == original
        else { return nil }

        let token: String
        switch scalar.style {
        case .doubleQuoted: token = "\"\(old)\""
        case .singleQuoted: token = "'\(old)'"
        case .plain: token = old
        default: return nil
        }

        let lines = yaml.split(omittingEmptySubsequences: false, whereSeparator: \.isNewline)
        guard lines.indices.contains(mark.line - 1) else { return nil }
        let line = lines[mark.line - 1].unicodeScalars
        guard let start = line.index(line.startIndex, offsetBy: mark.column - 1, limitedBy: line.endIndex),
              yaml[start...].hasPrefix(token),
              let replacement = try? JSONEncoder().encode(version) else { return nil }
        var result = yaml
        result.replaceSubrange(start..<yaml.index(start, offsetBy: token.count), with: String(decoding: replacement, as: UTF8.self))
        return result
    }
}
