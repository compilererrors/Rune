import Foundation
import RuneCore

// Display titles for log ranges and presets. The English `title`s in RuneCore
// and on `PodLogPreset` stay as they are for logic and tests.

extension PodLogPreset {
    func localizedTitle(_ language: RuneLanguage) -> String {
        switch self {
        case .recentLines: return language.text(.logPresetRecentLines, count: 200)
        case .last5Minutes: return LogTimeFilter.lastMinutes(5).localizedRangeTitle(language) ?? title
        case .last15Minutes: return LogTimeFilter.lastMinutes(15).localizedRangeTitle(language) ?? title
        case .lastHour: return LogTimeFilter.lastHours(1).localizedRangeTitle(language) ?? title
        case .last6Hours: return LogTimeFilter.lastHours(6).localizedRangeTitle(language) ?? title
        case .last24Hours: return LogTimeFilter.lastHours(24).localizedRangeTitle(language) ?? title
        case .last7Days: return LogTimeFilter.lastDays(7).localizedRangeTitle(language) ?? title
        case .largeTail: return language.text(.logPresetAllLogs)
        case .customOne:
            return UserDefaults.standard.runeCustomLogPresetConfig(slot: .one).logMenuTitle(slot: .one, language)
        case .customTwo:
            return UserDefaults.standard.runeCustomLogPresetConfig(slot: .two).logMenuTitle(slot: .two, language)
        }
    }
}

extension LogTimeFilter {
    /// "Last 15m" for time windows; nil for filters without a short range title.
    func localizedRangeTitle(_ language: RuneLanguage) -> String? {
        let duration: String
        switch self {
        case let .lastMinutes(value):
            duration = RuneCustomLogPresetTimeUnit.minutes.logRangeShortTitle(amount: value, language)
        case let .lastHours(value):
            duration = RuneCustomLogPresetTimeUnit.hours.logRangeShortTitle(amount: value, language)
        case let .lastDays(value):
            duration = RuneCustomLogPresetTimeUnit.days.logRangeShortTitle(amount: value, language)
        case .all, .tailLines, .since:
            return nil
        }
        return language.text(.logPresetLastDuration, ["duration": duration])
    }
}

extension RuneCustomLogPresetTimeUnit {
    /// "15m", "6h", "7d".
    func logRangeShortTitle(amount: Int, _ language: RuneLanguage) -> String {
        let normalized = max(1, amount)
        switch self {
        case .minutes: return language.text(.logDurationMinutesShort, count: normalized)
        case .hours: return language.text(.logDurationHoursShort, count: normalized)
        case .days: return language.text(.logDurationDaysShort, count: normalized)
        }
    }
}

extension RuneCustomLogPresetConfig {
    func logMenuTitle(slot: RuneCustomLogPresetSlot, _ language: RuneLanguage) -> String {
        let slotNumber = slot.ordinal.formatted(.number.locale(language.numberLocale))
        switch mode {
        case .lines:
            return language.text(.logPresetCustomLines, count: lines, ["slot": slotNumber])
        case .time:
            return language.text(.logPresetCustomTime, [
                "slot": slotNumber,
                "duration": timeUnit.logRangeShortTitle(amount: timeValue, language)
            ])
        }
    }
}

extension ResourceStructuredLogField {
    /// The field's display name; `title` stays English for search and tests.
    func localizedTitle(_ language: RuneLanguage) -> String {
        switch key {
        case "timestamp": return language.text(.logFieldTimestamp)
        case "level": return language.text(.logFieldLevel)
        case "message": return language.text(.logFieldMessage)
        case "pod": return language.text(.pod)
        case "container": return language.text(.container)
        case "requestID": return language.text(.logFieldRequestID)
        case "traceID": return language.text(.logFieldTraceID)
        case "namespace": return language.text(.logFieldNamespace)
        default: return title
        }
    }
}
