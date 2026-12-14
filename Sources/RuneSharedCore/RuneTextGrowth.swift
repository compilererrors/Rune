import Foundation

/// Comparisons of texts that grow at the end, such as a followed log, by
/// their UTF-8 bytes. `String.==` and `hasPrefix` compare canonically, and
/// for text that is not plain ASCII (every pod log, with its header rule)
/// that walks it character by character: a quarter of a second for a 13 MB
/// log. These take one `memcmp`, or nothing when the lengths already tell.
public enum RuneTextGrowth {
    /// Whether the two texts hold the same bytes.
    public static func isSame(_ lhs: String, _ rhs: String) -> Bool {
        lhs.utf8.count == rhs.utf8.count && starts(lhs, with: rhs)
    }

    /// Whether `text` is `start` with more, or nothing, after it.
    public static func starts(_ text: String, with start: String) -> Bool {
        guard start.utf8.count <= text.utf8.count else { return false }
        let fast = text.utf8.withContiguousStorageIfAvailable { textBytes in
            start.utf8.withContiguousStorageIfAvailable { startBytes -> Bool in
                guard let textBase = textBytes.baseAddress, let startBase = startBytes.baseAddress else {
                    return startBytes.isEmpty
                }
                // The same storage: a result made from this very text.
                return textBase == startBase || memcmp(textBase, startBase, startBytes.count) == 0
            }
        }
        if let fast, let result = fast { return result }
        return text.utf8.starts(with: start.utf8)
    }
}
