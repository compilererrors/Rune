import Foundation

/// Decides whether a log search pattern is safe to run on every line of a
/// large log without stalling search. Ported from Quill's log tools: it
/// rejects back-references, look-arounds, possessive and nested quantifiers,
/// quantified groups that hold quantifiers or alternations, overlapping
/// repeated atoms and bounds above 128.
///
/// Rune matches a pattern one line at a time and cancels between lines, so
/// Quill's rule that unbounded quantifiers need a `^` anchor (written for
/// whole-document scans) does not apply: `error.*timeout` is allowed.
public enum RuneLogRegexSafety {
    public static let maximumPatternUTF16Length = 1_024

    public enum Problem: Error, Equatable, Sendable {
        case invalid
        case unsafe
        case tooLong
    }

    /// The compiled pattern, or why it cannot be used.
    public static func compile(_ pattern: String, matchCase: Bool) -> Result<NSRegularExpression, Problem> {
        guard (pattern as NSString).length <= maximumPatternUTF16Length else { return .failure(.tooLong) }
        let expression: NSRegularExpression
        do {
            expression = try NSRegularExpression(pattern: pattern, options: matchCase ? [] : [.caseInsensitive])
        } catch {
            return .failure(.invalid)
        }
        guard usesSafeSubset(pattern) else { return .failure(.unsafe) }
        return .success(expression)
    }

    public static func usesSafeSubset(_ pattern: String) -> Bool {
        regularExpressionUsesSafeSubset(pattern)
    }

    /// How long one search of a log of `utf16Length` may take before it is
    /// given up as too slow: 3 seconds and a tenth more for each megabyte.
    /// The safe subset keeps a pattern from exploding, not from being slow:
    /// `e.*QQQ` starts again at every "e" of a long line, and on a few
    /// megabytes of 8 KB lines that alone takes minutes.
    public static func searchTimeBudget(forUTF16Length utf16Length: Int) -> Duration {
        .seconds(3) + .milliseconds(100) * (utf16Length / 1_000_000)
    }

    private struct RegularExpressionGroupState {
        var containsQuantifier = false
        var containsAmbiguousQuantifier = false
        var containsAlternation = false
    }

    private struct RegularExpressionQuantifier {
        let length: Int
        let minimumRepetition: Int
        let maximumRepetition: Int?
        let exceedsBound: Bool
    }

    private enum RegularExpressionAtomDomain: Equatable {
        case any
        case digit
        case word
        case whitespace
        case literal(UInt16)
        case characterClass(String)
        case opaque(UInt16)
    }

    private static func regularExpressionUsesSafeSubset(_ pattern: String) -> Bool {
        let source = pattern as NSString
        guard regularExpressionAvoidsOverlappingQuantifierExplosion(source),
              regularExpressionAvoidsAmbiguousGroupExplosion(source)
        else {
            return false
        }
        var insideCharacterClass = false
        var groups: [RegularExpressionGroupState] = []
        var index = 0
        while index < source.length {
            let character = source.character(at: index)
            if character == 0x5C {
                guard index + 1 < source.length else {
                    index += 1
                    continue
                }
                let escapedCharacter = source.character(at: index + 1)
                if (escapedCharacter >= 0x30 && escapedCharacter <= 0x39)
                    || [0x45, 0x47, 0x4B, 0x51, 0x65, 0x67, 0x6B, 0x71].contains(escapedCharacter) {
                    return false
                }
                if (escapedCharacter >= 0x41 && escapedCharacter <= 0x5A)
                    || (escapedCharacter >= 0x61 && escapedCharacter <= 0x7A) {
                    let allowedAlphabeticEscapes: Set<UInt16> = [
                        0x41, 0x42, 0x44, 0x53, 0x57, 0x5A,
                        0x62, 0x64, 0x66, 0x6E, 0x72, 0x73, 0x74, 0x76, 0x77, 0x7A,
                    ]
                    guard allowedAlphabeticEscapes.contains(escapedCharacter) else {
                        return false
                    }
                }
                index += 2
                continue
            }

            if insideCharacterClass {
                if character == 0x5B {
                    return false
                }
                if character == 0x5D {
                    insideCharacterClass = false
                }
                index += 1
                continue
            }

            if character == 0x5B {
                insideCharacterClass = true
                index += 1
                continue
            }

            if character == 0x28 {
                guard groups.count < 16 else { return false }
                if index + 1 < source.length,
                   source.character(at: index + 1) == 0x2A {
                    return false
                }
                if index + 1 < source.length,
                   source.character(at: index + 1) == 0x3F {
                    guard index + 2 < source.length,
                          source.character(at: index + 2) == 0x3A else {
                        return false
                    }
                    index += 3
                } else {
                    index += 1
                }
                groups.append(RegularExpressionGroupState())
                continue
            }

            if character == 0x29 {
                guard let group = groups.popLast() else {
                    index += 1
                    continue
                }
                if group.containsAmbiguousQuantifier && group.containsAlternation {
                    return false
                }
                if let quantifier = regularExpressionQuantifier(
                    in: source,
                    at: index + 1
                ) {
                    if quantifier.exceedsBound
                        || group.containsQuantifier
                        || group.containsAlternation
                            && (quantifier.maximumRepetition ?? 2) > 1 {
                        return false
                    }
                }
                if groups.isEmpty == false {
                    groups[groups.count - 1].containsQuantifier =
                        groups[groups.count - 1].containsQuantifier
                            || group.containsQuantifier
                    groups[groups.count - 1].containsAmbiguousQuantifier =
                        groups[groups.count - 1].containsAmbiguousQuantifier
                            || group.containsAmbiguousQuantifier
                    groups[groups.count - 1].containsAlternation =
                        groups[groups.count - 1].containsAlternation
                            || group.containsAlternation
                }
                index += 1
                continue
            }

            if character == 0x7C {
                if groups.isEmpty == false {
                    groups[groups.count - 1].containsAlternation = true
                }
                index += 1
                continue
            }

            if let quantifier = regularExpressionQuantifier(in: source, at: index) {
                guard quantifier.exceedsBound == false else { return false }
                let nextIndex = index + quantifier.length
                if regularExpressionQuantifier(in: source, at: nextIndex) != nil {
                    return false
                }
                if groups.isEmpty == false {
                    groups[groups.count - 1].containsQuantifier = true
                    if regularExpressionAmbiguityChoices(quantifier) > 1 {
                        groups[groups.count - 1].containsAmbiguousQuantifier = true
                    }
                }
                index = nextIndex
                continue
            }

            index += 1
        }
        return true
    }

    private static func regularExpressionAvoidsAmbiguousGroupExplosion(
        _ source: NSString
    ) -> Bool {
        var index = 0
        return regularExpressionGroupAlternatives(
            in: source,
            index: &index,
            endsAtClosingParenthesis: false
        ) != nil
    }

    private static func regularExpressionGroupAlternatives(
        in source: NSString,
        index: inout Int,
        endsAtClosingParenthesis: Bool
    ) -> Int? {
        let maximumAmbiguityBudget = 16
        var alternativeCount = 1
        var previousAmbiguousGroupBudget: Int?

        while index < source.length {
            let character = source.character(at: index)
            if character == 0x29 {
                index += 1
                if endsAtClosingParenthesis {
                    return alternativeCount
                }
                previousAmbiguousGroupBudget = nil
                continue
            }
            if character == 0x7C {
                alternativeCount = min(maximumAmbiguityBudget + 1, alternativeCount + 1)
                previousAmbiguousGroupBudget = nil
                index += 1
                continue
            }
            if character == 0x28 {
                if index + 2 < source.length,
                   source.character(at: index + 1) == 0x3F,
                   source.character(at: index + 2) == 0x3A {
                    index += 3
                } else {
                    index += 1
                }
                guard let nestedAlternativeCount = regularExpressionGroupAlternatives(
                    in: source,
                    index: &index,
                    endsAtClosingParenthesis: true
                ) else {
                    return nil
                }
                let quantifier = regularExpressionQuantifier(in: source, at: index)
                let quantifierChoices = quantifier.map(regularExpressionAmbiguityChoices) ?? 1
                let groupChoices: Int
                if nestedAlternativeCount > maximumAmbiguityBudget / quantifierChoices {
                    groupChoices = maximumAmbiguityBudget + 1
                } else {
                    groupChoices = nestedAlternativeCount * quantifierChoices
                }
                guard groupChoices <= 16 else {
                    return nil
                }
                if groupChoices > 1 {
                    if let previousAmbiguousGroupBudget,
                       previousAmbiguousGroupBudget > maximumAmbiguityBudget / groupChoices {
                        return nil
                    }
                    previousAmbiguousGroupBudget = min(
                        maximumAmbiguityBudget + 1,
                        (previousAmbiguousGroupBudget ?? 1) * groupChoices
                    )
                }
                index += quantifier?.length ?? 0
                continue
            }
            if character == 0x5C {
                guard index + 1 < source.length else { return alternativeCount }
                let escapedCharacter = source.character(at: index + 1)
                if [0x41, 0x42, 0x47, 0x5A, 0x62, 0x7A].contains(escapedCharacter) {
                    index += 2
                    continue
                }
                let atomEnd = index + 2
                let quantifier = regularExpressionQuantifier(in: source, at: atomEnd)
                index = atomEnd + (quantifier?.length ?? 0)
                continue
            }
            if character == 0x5B {
                var closingIndex = index + 1
                var escaped = false
                while closingIndex < source.length {
                    let classCharacter = source.character(at: closingIndex)
                    if escaped {
                        escaped = false
                    } else if classCharacter == 0x5C {
                        escaped = true
                    } else if classCharacter == 0x5D {
                        break
                    }
                    closingIndex += 1
                }
                guard closingIndex < source.length else { return alternativeCount }
                let atomEnd = closingIndex + 1
                let quantifier = regularExpressionQuantifier(in: source, at: atomEnd)
                index = atomEnd + (quantifier?.length ?? 0)
                continue
            }
            if [0x24, 0x5E].contains(character) {
                index += 1
                continue
            }
            if let quantifier = regularExpressionQuantifier(in: source, at: index) {
                index += quantifier.length
                continue
            }

            let atomEnd = index + 1
            let quantifier = regularExpressionQuantifier(in: source, at: atomEnd)
            index = atomEnd + (quantifier?.length ?? 0)
        }
        return alternativeCount
    }

    private static func regularExpressionAvoidsOverlappingQuantifierExplosion(
        _ source: NSString
    ) -> Bool {
        let maximumAmbiguityBudget = 16
        var previousDomain: RegularExpressionAtomDomain?
        var previousAmbiguityBudget = 1
        var index = 0

        while index < source.length {
            let character = source.character(at: index)
            if character == 0x7C {
                previousDomain = nil
                previousAmbiguityBudget = 1
                index += 1
                continue
            }
            if character == 0x5C {
                guard index + 1 < source.length else { return true }
                let escapedCharacter = source.character(at: index + 1)
                if [0x41, 0x42, 0x47, 0x5A, 0x62, 0x7A].contains(escapedCharacter) {
                    index += 2
                    continue
                }
                var atomEnd = index + 2
                var domain = regularExpressionEscapedAtomDomain(escapedCharacter)
                if atomEnd < source.length,
                   source.character(at: atomEnd) == 0x7B {
                    if [0x58, 0x78].contains(escapedCharacter) {
                        return false
                    }
                    if [0x50, 0x70].contains(escapedCharacter) {
                        let closingRange = source.range(
                            of: "}",
                            options: [],
                            range: NSRange(
                                location: atomEnd + 1,
                                length: source.length - atomEnd - 1
                            )
                        )
                        guard closingRange.location != NSNotFound else { return true }
                        atomEnd = closingRange.location + 1
                        domain = .any
                    }
                }
                let quantifier = regularExpressionQuantifier(in: source, at: atomEnd)
                guard updateRegularExpressionQuantifierChain(
                    domain: domain,
                    quantifier: quantifier,
                    previousDomain: &previousDomain,
                    previousAmbiguityBudget: &previousAmbiguityBudget,
                    maximumAmbiguityBudget: maximumAmbiguityBudget
                ) else {
                    return false
                }
                index = atomEnd + (quantifier?.length ?? 0)
                continue
            }
            if character == 0x5B {
                if index + 2 < source.length,
                   source.character(at: index + 1) == 0x5B,
                   source.character(at: index + 2) == 0x3A {
                    return false
                }
                var closingIndex = index + 1
                var escaped = false
                while closingIndex < source.length {
                    let classCharacter = source.character(at: closingIndex)
                    if escaped {
                        escaped = false
                    } else if classCharacter == 0x5C {
                        escaped = true
                    } else if classCharacter == 0x5D {
                        break
                    }
                    closingIndex += 1
                }
                guard closingIndex < source.length else { return true }
                let atomEnd = closingIndex + 1
                let quantifier = regularExpressionQuantifier(in: source, at: atomEnd)
                guard updateRegularExpressionQuantifierChain(
                    domain: .characterClass(
                        source.substring(
                            with: NSRange(location: index, length: atomEnd - index)
                        )
                    ),
                    quantifier: quantifier,
                    previousDomain: &previousDomain,
                    previousAmbiguityBudget: &previousAmbiguityBudget,
                    maximumAmbiguityBudget: maximumAmbiguityBudget
                ) else {
                    return false
                }
                index = atomEnd + (quantifier?.length ?? 0)
                continue
            }
            if character == 0x28 {
                if index + 2 < source.length,
                   source.character(at: index + 1) == 0x3F,
                   source.character(at: index + 2) == 0x3A {
                    index += 3
                } else {
                    index += 1
                }
                continue
            }
            if [0x24, 0x29, 0x5E].contains(character) {
                index += 1
                continue
            }
            if let quantifier = regularExpressionQuantifier(in: source, at: index) {
                index += quantifier.length
                continue
            }

            let atomEnd = index + 1
            let quantifier = regularExpressionQuantifier(in: source, at: atomEnd)
            let domain: RegularExpressionAtomDomain
            if character == 0x2E {
                domain = .any
            } else if character > 0x7F {
                domain = .opaque(character)
            } else {
                domain = .literal(regularExpressionFoldedLiteral(character))
            }
            guard updateRegularExpressionQuantifierChain(
                domain: domain,
                quantifier: quantifier,
                previousDomain: &previousDomain,
                previousAmbiguityBudget: &previousAmbiguityBudget,
                maximumAmbiguityBudget: maximumAmbiguityBudget
            ) else {
                return false
            }
            index = atomEnd + (quantifier?.length ?? 0)
        }
        return true
    }

    private static func updateRegularExpressionQuantifierChain(
        domain: RegularExpressionAtomDomain,
        quantifier: RegularExpressionQuantifier?,
        previousDomain: inout RegularExpressionAtomDomain?,
        previousAmbiguityBudget: inout Int,
        maximumAmbiguityBudget: Int
    ) -> Bool {
        guard let quantifier else {
            if let precedingDomain = previousDomain,
               regularExpressionDomainsOverlap(precedingDomain, domain) == false {
                previousDomain = nil
                previousAmbiguityBudget = 1
            }
            return true
        }
        let ambiguityChoices = regularExpressionAmbiguityChoices(quantifier)
        guard ambiguityChoices > 1 else {
            if let precedingDomain = previousDomain,
               regularExpressionDomainsOverlap(precedingDomain, domain) == false {
                previousDomain = nil
                previousAmbiguityBudget = 1
            }
            return true
        }
        guard let precedingDomain = previousDomain,
              regularExpressionDomainsOverlap(precedingDomain, domain) else {
            previousDomain = domain
            previousAmbiguityBudget = ambiguityChoices
            return true
        }
        guard previousAmbiguityBudget <= maximumAmbiguityBudget / ambiguityChoices else {
            return false
        }
        previousDomain = domain
        previousAmbiguityBudget *= ambiguityChoices
        return true
    }

    private static func regularExpressionAmbiguityChoices(
        _ quantifier: RegularExpressionQuantifier
    ) -> Int {
        guard quantifier.exceedsBound == false else {
            return 4_097
        }
        guard let maximumRepetition = quantifier.maximumRepetition else {
            return 4_097
        }
        guard maximumRepetition >= quantifier.minimumRepetition else {
            return 1
        }
        return min(4_097, maximumRepetition - quantifier.minimumRepetition + 1)
    }

    private static func regularExpressionDomainsOverlap(
        _ lhs: RegularExpressionAtomDomain,
        _ rhs: RegularExpressionAtomDomain
    ) -> Bool {
        if lhs == rhs || lhs == .any || rhs == .any {
            return true
        }
        switch (lhs, rhs) {
        case (.digit, .word), (.word, .digit):
            return true
        case (.digit, .literal(let character)), (.literal(let character), .digit):
            return character >= 0x30 && character <= 0x39
        case (.word, .literal(let character)), (.literal(let character), .word):
            return regularExpressionLiteralIsWord(character)
        case (.whitespace, .literal(let character)), (.literal(let character), .whitespace):
            return [0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20].contains(character)
        case (.characterClass(_), _), (_, .characterClass(_)),
             (.opaque(_), _), (_, .opaque(_)):
            return true
        default:
            return false
        }
    }

    private static func regularExpressionEscapedAtomDomain(
        _ character: UInt16
    ) -> RegularExpressionAtomDomain {
        switch character {
        case 0x44, 0x53, 0x57:
            return .any
        case 0x64:
            return .digit
        case 0x73:
            return .whitespace
        case 0x77:
            return .word
        case 0x6E, 0x72, 0x74:
            return .whitespace
        case 0x24, 0x28, 0x29, 0x2A, 0x2B, 0x2E, 0x3F, 0x5B, 0x5C, 0x5D, 0x5E, 0x7B, 0x7C, 0x7D:
            return .literal(regularExpressionFoldedLiteral(character))
        default:
            return .opaque(character)
        }
    }

    private static func regularExpressionFoldedLiteral(_ character: UInt16) -> UInt16 {
        guard character >= 0x41, character <= 0x5A else { return character }
        return character + 0x20
    }

    private static func regularExpressionLiteralIsWord(_ character: UInt16) -> Bool {
        (character >= 0x30 && character <= 0x39)
            || (character >= 0x61 && character <= 0x7A)
            || character == 0x5F
            || character > 0x7F
    }

    private static func regularExpressionQuantifier(
        in source: NSString,
        at index: Int
    ) -> RegularExpressionQuantifier? {
        guard index >= 0, index < source.length else { return nil }
        switch source.character(at: index) {
        case 0x2A, 0x2B:
            return RegularExpressionQuantifier(
                length: 1,
                minimumRepetition: source.character(at: index) == 0x2B ? 1 : 0,
                maximumRepetition: nil,
                exceedsBound: false
            )
        case 0x3F:
            return RegularExpressionQuantifier(
                length: 1,
                minimumRepetition: 0,
                maximumRepetition: 1,
                exceedsBound: false
            )
        case 0x7B:
            let closingRange = source.range(
                of: "}",
                options: [],
                range: NSRange(
                    location: index + 1,
                    length: source.length - index - 1
                )
            )
            guard closingRange.location != NSNotFound else { return nil }
            let bodyRange = NSRange(
                location: index + 1,
                length: closingRange.location - index - 1
            )
            let body = source.substring(with: bodyRange)
            let components = body.split(
                separator: ",",
                maxSplits: 1,
                omittingEmptySubsequences: false
            )
            guard components.isEmpty == false,
                  components.count <= 2,
                  components[0].isEmpty == false,
                  components[0].allSatisfy({ $0.isNumber }),
                  let lowerBound = Int(components[0]) else {
                return nil
            }
            let upperBound: Int?
            if components.count == 1 {
                upperBound = lowerBound
            } else if components[1].isEmpty {
                upperBound = nil
            } else {
                guard components[1].allSatisfy({ $0.isNumber }),
                      let parsedUpperBound = Int(components[1]) else {
                    return nil
                }
                upperBound = parsedUpperBound
            }
            return RegularExpressionQuantifier(
                length: closingRange.location - index + 1,
                minimumRepetition: lowerBound,
                maximumRepetition: upperBound,
                exceedsBound: lowerBound > 128 || (upperBound ?? 0) > 128
            )
        default:
            return nil
        }
    }
}
