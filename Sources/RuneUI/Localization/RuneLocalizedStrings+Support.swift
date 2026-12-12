import Foundation

extension RuneLocalizedStrings {
    /// The English of a text this catalog wrote in another language, with
    /// its slot values kept. Support bundles, traces and logs are read by
    /// whoever handles support, so they record English. Text the catalog
    /// did not write (a server's message, a name) comes back unchanged.
    public func englishText(for text: String, language: RuneLanguage = .current) -> String {
        guard language != .english, !text.isEmpty else { return text }
        return supportIndex.index(for: language, strings: self).english(for: text) ?? text
    }
}

/// Reverse lookups from one language's texts to English, built the first
/// time a support bundle needs them.
final class RuneSupportTextIndex: @unchecked Sendable {
    private let lock = NSLock()
    private var indexes: [RuneLanguage: LanguageIndex] = [:]

    func index(for language: RuneLanguage, strings: RuneLocalizedStrings) -> LanguageIndex {
        lock.lock()
        defer { lock.unlock() }
        if let index = indexes[language] { return index }
        let index = LanguageIndex(language: language, strings: strings)
        indexes[language] = index
        return index
    }

    struct LanguageIndex {
        private var exact: [String: String] = [:]
        private var patterns: [Pattern] = []

        private struct Pattern {
            let regex: NSRegularExpression
            let slots: [String]
            let literalLength: Int
            let english: (_ values: [String: String]) -> String
        }

        init(language: RuneLanguage, strings: RuneLocalizedStrings) {
            let table = strings.entries(for: language)
            let englishTable = strings.entries(for: .english)
            for (key, entry) in table {
                switch (entry, englishTable[key]) {
                case (.text(let localized), .text(let english)?):
                    add(localized: localized, english: { RuneLocalizedStrings.fill(english, arguments: $0) })
                case (.plural(let forms), .plural(let englishForms)?):
                    for form in forms.values {
                        add(localized: form, english: { values in
                            var values = values
                            let count = (values["count"] ?? "").compactMap(\.wholeNumberValue).reduce(0) { $0 * 10 + $1 }
                            let category = RuneLanguage.english.pluralCategory(for: count).rawValue
                            let template = englishForms[category] ?? englishForms["other"] ?? form
                            values["count"] = RuneLocalizedStrings.formattedCount(count, language: .english)
                            return RuneLocalizedStrings.fill(template, arguments: values)
                        })
                    }
                default:
                    continue
                }
            }
            // The most specific template wins when several could match.
            patterns.sort { $0.literalLength > $1.literalLength }
        }

        private mutating func add(localized: String, english: @escaping ([String: String]) -> String) {
            let slotRegex = try! NSRegularExpression(pattern: "\\{([a-zA-Z]+)\\}")
            let range = NSRange(localized.startIndex..., in: localized)
            let matches = slotRegex.matches(in: localized, range: range)
            guard !matches.isEmpty else {
                if exact[localized] == nil { exact[localized] = english([:]) }
                return
            }
            var pattern = "^"
            var slots: [String] = []
            var literalLength = 0
            var cursor = localized.startIndex
            for match in matches {
                guard let whole = Range(match.range, in: localized), let name = Range(match.range(at: 1), in: localized) else { continue }
                let literal = String(localized[cursor..<whole.lowerBound])
                literalLength += literal.count
                pattern += NSRegularExpression.escapedPattern(for: literal)
                let slot = String(localized[name])
                if let earlier = slots.firstIndex(of: slot) {
                    pattern += "\\\(earlier + 1)"
                } else {
                    slots.append(slot)
                    pattern += "(.+?)"
                }
                cursor = whole.upperBound
            }
            let tail = String(localized[cursor...])
            literalLength += tail.count
            pattern += NSRegularExpression.escapedPattern(for: tail) + "$"
            // A template that is (nearly) only slots would match anything.
            guard literalLength >= 3, let regex = try? NSRegularExpression(pattern: pattern, options: [.dotMatchesLineSeparators]) else { return }
            patterns.append(Pattern(regex: regex, slots: slots, literalLength: literalLength, english: english))
        }

        func english(for text: String) -> String? {
            if let english = exact[text] { return english }
            let range = NSRange(text.startIndex..., in: text)
            for pattern in patterns {
                guard let match = pattern.regex.firstMatch(in: text, range: range) else { continue }
                var values: [String: String] = [:]
                for (offset, slot) in pattern.slots.enumerated() {
                    if let valueRange = Range(match.range(at: offset + 1), in: text) {
                        values[slot] = String(text[valueRange])
                    }
                }
                return pattern.english(values)
            }
            return nil
        }
    }
}
