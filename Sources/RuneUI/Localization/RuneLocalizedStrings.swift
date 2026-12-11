import Foundation
import RuneCore

public enum RuneLanguage: String, CaseIterable, Identifiable, Sendable {
    case english = "en"
    case spanish = "es"
    case german = "de"
    case french = "fr"
    case hindi = "hi"
    case simplifiedChinese = "zh-Hans"
    case swedish = "sv"
    case japanese = "ja"
    case korean = "ko"
    case brazilianPortuguese = "pt-BR"
    case italian = "it"
    case dutch = "nl"
    case traditionalChinese = "zh-Hant"
    case polish = "pl"
    case danish = "da"
    case norwegian = "nb"
    case finnish = "fi"
    case turkish = "tr"
    case ukrainian = "uk"
    case russian = "ru"
    case czech = "cs"
    case vietnamese = "vi"
    case indonesian = "id"
    case greek = "el"
    case hungarian = "hu"
    case romanian = "ro"
    case catalan = "ca"
    case croatian = "hr"
    case slovak = "sk"
    case thai = "th"
    case malay = "ms"
    case europeanPortuguese = "pt-PT"

    public var id: String { rawValue }

    public var displayName: String {
        switch self {
        case .english: return "English"
        case .spanish: return "Español"
        case .german: return "Deutsch"
        case .french: return "Français"
        case .hindi: return "हिन्दी"
        case .simplifiedChinese: return "简体中文"
        case .swedish: return "Svenska"
        case .japanese: return "日本語"
        case .korean: return "한국어"
        case .brazilianPortuguese: return "Português (Brasil)"
        case .italian: return "Italiano"
        case .dutch: return "Nederlands"
        case .traditionalChinese: return "繁體中文"
        case .polish: return "Polski"
        case .danish: return "Dansk"
        case .norwegian: return "Norsk bokmål"
        case .finnish: return "Suomi"
        case .turkish: return "Türkçe"
        case .ukrainian: return "Українська"
        case .russian: return "Русский"
        case .czech: return "Čeština"
        case .vietnamese: return "Tiếng Việt"
        case .indonesian: return "Bahasa Indonesia"
        case .greek: return "Ελληνικά"
        case .hungarian: return "Magyar"
        case .romanian: return "Română"
        case .catalan: return "Català"
        case .croatian: return "Hrvatski"
        case .slovak: return "Slovenčina"
        case .thai: return "ไทย"
        case .malay: return "Bahasa Melayu"
        case .europeanPortuguese: return "Português (Portugal)"
        }
    }

    public static func resolved(_ rawValue: String) -> RuneLanguage {
        RuneLanguage(rawValue: rawValue) ?? .english
    }

    /// The first of the Mac's preferred languages that Rune has, or English.
    /// Used until the person picks a language in Settings.
    public static func systemPreferred(
        _ preferredLanguages: [String] = Locale.preferredLanguages
    ) -> RuneLanguage {
        for identifier in preferredLanguages {
            if let language = matching(identifier) {
                return language
            }
        }
        return .english
    }

    /// Makes the Mac's language the interface language for anyone who has
    /// not chosen one; a choice made in Settings still wins.
    public static func registerSystemDefault(
        in defaults: UserDefaults = .standard,
        preferredLanguages: [String] = Locale.preferredLanguages
    ) {
        defaults.register(defaults: [
            RuneSettingsKeys.interfaceLanguage: systemPreferred(preferredLanguages).rawValue
        ])
    }

    static func matching(_ identifier: String) -> RuneLanguage? {
        let locale = Locale(identifier: identifier)
        guard let code = locale.language.languageCode?.identifier.lowercased() else { return nil }
        switch code {
        case "zh":
            let script = locale.language.script?.identifier
            if script == "Hant" { return .traditionalChinese }
            if script == "Hans" { return .simplifiedChinese }
            let region = locale.language.region?.identifier
            return ["TW", "HK", "MO"].contains(region ?? "") ? .traditionalChinese : .simplifiedChinese
        case "pt":
            let region = locale.language.region?.identifier
            return region == nil || region == "BR" ? .brazilianPortuguese : .europeanPortuguese
        case "no", "nn":
            return .norwegian
        default:
            return allCases.first { $0.rawValue == code }
        }
    }
}

public enum RuneLocalizedStringKey: String, CaseIterable, Sendable {
    case allContainers
    case apply
    case applyYAML
    case chooseContainerHelp
    case clusterRoles
    case clusterRoleBindings
    case commands
    case config
    case configMaps
    case copyAll
    case copyAndExportLogOutputHelp
    case copySelection
    case cronJobs
    case daemonSets
    case deployments
    case describe
    case done
    case draft
    case edit
    case endpoints
    case events
    case exec
    case exportAllPodsFullZip
    case exportDescribe
    case exportFullUnfilteredZip
    case exportVisibleResultsZip
    case file
    case findInDescribe
    case findInLogs
    case findInYAML
    case helm
    case hideManaged
    case history
    case horizontalPodAutoscalers
    case ingresses
    case jobs
    case kind
    case logs
    case manifest
    case matchCase
    case networking
    case networkPolicies
    case nodes
    case operatorResources
    case overview
    case persistentVolumeClaims
    case persistentVolumes
    case portForward
    case container
    case language
    case more
    case pause
    case pauseTailHelp
    case pod
    case pods
    case previous
    case previousLogsHelp
    case quickEdit
    case quickSaveLogs
    case quickSaveLogsHelp
    case releases
    case replicaSets
    case reload
    case reloadLogsHelp
    case resume
    case resumeTailHelp
    case rbac
    case roles
    case roleBindings
    case rollout
    case saveCurrentLogsHelp
    case saveLogs
    case searchLogs
    case secrets
    case serviceAccounts
    case services
    case settingsAppearance
    case settingsCache
    case settingsClearCachedClusterData
    case settingsDemoCluster
    case settingsDiagnostics
    case settingsDiagnosticsSubtitle
    case settingsFontSize
    case settingsFontSizeDetail
    case settingsGeneral
    case settingsGeneralSubtitle
    case settingsHideManagedFieldsByDefault
    case settingsHideManagedFieldsByDefaultHelp
    case settingsKeyBindings
    case settingsKeyBindingsSubtitle
    case settingsLanguageDetail
    case settingsLogs
    case settingsLogsSubtitle
    case settingsMaintenance
    case settingsPerformance
    case settingsPerformanceSubtitle
    case settingsPersistNamespaceListCache
    case settingsPersistNamespaceListCacheHelp
    case settingsReset
    case settingsSafety
    case settingsSafetySubtitle
    case settingsShowDemoClusterContext
    case settingsShowDemoClusterContextHelp
    case settingsShowHoverTooltips
    case settingsShowHoverTooltipsHelp
    case settingsShowResourceTableScrollEdgeGlow
    case settingsShowResourceTableScrollEdgeGlowHelp
    case settingsShowSplitResizeHandles
    case settingsShowSplitResizeHandlesHelp
    case settingsSimpleMode
    case settingsSimpleModeHelp
    case settingsSimpleModeManagedFieldsNote
    case settingsThemes
    case settingsThemesSubtitle
    case startTailHelp
    case statefulSets
    case storage
    case storageClasses
    case stopTail
    case tail
    case terminal
    case unifiedLogs
    case unsavedEdits
    case values
    case workloads
    case window
    case yaml
    case yamlEditsStayLocal
    case yamlManifest
    /// "{index} of {total}" for the current search match.
    case matchPosition
    case noResults
}

/// Text that changes with a number. Each language table holds one form per
/// plural category its language uses, every form with a `{count}` slot.
public enum RuneLocalizedPluralKey: String, CaseIterable, Sendable {
    case lineCount
}

/// The CLDR plural categories. Whole numbers only reach zero to other as
/// each language's rules allow; see `RuneLanguage.pluralCategory(for:)`.
public enum RunePluralCategory: String, CaseIterable, Sendable {
    case zero, one, two, few, many, other
}

extension RuneLanguage {
    /// CLDR cardinal plural rules for whole numbers (no decimals, no
    /// compact exponent), which is all Rune counts.
    public func pluralCategory(for count: Int) -> RunePluralCategory {
        let n = count.magnitude
        let mod10 = n % 10
        let mod100 = n % 100
        let isMillions = n != 0 && n % 1_000_000 == 0
        let slavicFew = (2...4).contains(mod10) && !(12...14).contains(mod100)
        switch self {
        case .japanese, .korean, .simplifiedChinese, .traditionalChinese, .vietnamese, .indonesian, .thai, .malay:
            return .other
        case .hindi:
            return n <= 1 ? .one : .other
        case .french, .brazilianPortuguese:
            if n <= 1 { return .one }
            return isMillions ? .many : .other
        case .spanish, .italian, .catalan, .europeanPortuguese:
            if n == 1 { return .one }
            return isMillions ? .many : .other
        case .russian, .ukrainian:
            if mod10 == 1 && mod100 != 11 { return .one }
            return slavicFew ? .few : .many
        case .polish:
            if n == 1 { return .one }
            return slavicFew ? .few : .many
        case .czech, .slovak:
            if n == 1 { return .one }
            return (2...4).contains(n) ? .few : .other
        case .croatian:
            if mod10 == 1 && mod100 != 11 { return .one }
            return slavicFew ? .few : .other
        case .romanian:
            if n == 1 { return .one }
            return n == 0 || (1...19).contains(mod100) ? .few : .other
        case .english, .german, .swedish, .dutch, .danish, .norwegian, .finnish, .turkish, .greek, .hungarian:
            return n == 1 ? .one : .other
        }
    }

    /// The categories whole numbers can reach in this language.
    public var pluralCategories: Set<RunePluralCategory> {
        Set([0, 1, 2, 3, 5, 11, 12, 21, 22, 25, 101, 111, 1_000_000].map(pluralCategory(for:)))
    }

    var numberLocale: Locale { Locale(identifier: rawValue) }
}

public struct RuneLocalizedStrings: Sendable {
    public static let shared = RuneLocalizedStrings()

    /// One language table: plain texts and plural texts share a file, so a
    /// key lives in one place per language.
    enum Entry: Decodable, Sendable, Equatable {
        case text(String)
        case plural([String: String])

        init(from decoder: Decoder) throws {
            let container = try decoder.singleValueContainer()
            if let text = try? container.decode(String.self) {
                self = .text(text)
            } else {
                self = .plural(try container.decode([String: String].self))
            }
        }
    }

    private let tables: [RuneLanguage: [String: Entry]]

    public init() {
        self.init(bundle: Self.defaultBundle())
    }

    public init(bundle: Bundle) {
        var loadedTables: [RuneLanguage: [String: Entry]] = [:]
        for language in RuneLanguage.allCases {
            loadedTables[language] = Self.loadTable(language: language, bundle: bundle)
        }
        tables = loadedTables
    }

    public func string(_ key: RuneLocalizedStringKey, language: RuneLanguage) -> String {
        if case .text(let localized) = tables[language]?[key.rawValue], !localized.isEmpty {
            return localized
        }
        if case .text(let fallback) = tables[.english]?[key.rawValue], !fallback.isEmpty {
            return fallback
        }
        return key.rawValue
    }

    /// A text with named `{slots}` filled in.
    public func string(
        _ key: RuneLocalizedStringKey,
        language: RuneLanguage,
        arguments: [String: String]
    ) -> String {
        Self.fill(string(key, language: language), arguments: arguments)
    }

    /// The form of `key` that fits `count` in `language`, with the number
    /// written the way that language writes numbers.
    public func string(
        _ key: RuneLocalizedPluralKey,
        count: Int,
        language: RuneLanguage,
        arguments: [String: String] = [:]
    ) -> String {
        var values = arguments
        values["count"] = count.formatted(.number.locale(language.numberLocale))
        let category = language.pluralCategory(for: count).rawValue
        let englishCategory = RuneLanguage.english.pluralCategory(for: count).rawValue
        let template: String
        if case .plural(let forms) = tables[language]?[key.rawValue], let form = forms[category] ?? forms["other"] {
            template = form
        } else if case .plural(let forms) = tables[.english]?[key.rawValue], let form = forms[englishCategory] ?? forms["other"] {
            template = form
            values["count"] = count.formatted(.number.locale(RuneLanguage.english.numberLocale))
        } else {
            template = "{count} \(key.rawValue)"
        }
        return Self.fill(template, arguments: values)
    }

    static func fill(_ template: String, arguments: [String: String]) -> String {
        arguments.reduce(template) { text, argument in
            text.replacingOccurrences(of: "{\(argument.key)}", with: argument.value)
        }
    }

    private static func defaultBundle() -> Bundle {
        if let appBundle = appResourceBundle() {
            return appBundle
        }
        return .module
    }

    private static func appResourceBundle() -> Bundle? {
        let bundleNames = ["Rune_RuneUI.bundle", "RuneUI_RuneUI.bundle", "RuneUI.bundle"]
        let baseURLs = [
            Bundle.main.resourceURL,
            Bundle.main.bundleURL
        ].compactMap { $0 }

        return preferredAppResourceBundle(baseURLs: baseURLs, bundleNames: bundleNames)
    }

    static func preferredAppResourceBundle(
        baseURLs: [URL],
        bundleNames: [String] = ["Rune_RuneUI.bundle", "RuneUI_RuneUI.bundle", "RuneUI.bundle"]
    ) -> Bundle? {
        for baseURL in baseURLs {
            for bundleName in bundleNames {
                let url = baseURL.appendingPathComponent(bundleName)
                guard let bundle = Bundle(url: url), containsLocalizationCatalog(in: bundle) else {
                    continue
                }
                return bundle
            }
        }
        return nil
    }

    private static func containsLocalizationCatalog(in bundle: Bundle) -> Bool {
        bundle.url(forResource: RuneLanguage.english.rawValue, withExtension: "json", subdirectory: "RuneLocalizations") != nil
            || bundle.url(forResource: RuneLanguage.english.rawValue, withExtension: "json") != nil
    }

    private static func loadTable(language: RuneLanguage, bundle: Bundle) -> [String: Entry] {
        let url = bundle.url(
            forResource: language.rawValue,
            withExtension: "json",
            subdirectory: "RuneLocalizations"
        ) ?? bundle.url(
            forResource: language.rawValue,
            withExtension: "json"
        )

        guard
            let url,
            let data = try? Data(contentsOf: url),
            let table = try? JSONDecoder().decode([String: Entry].self, from: data)
        else {
            return [:]
        }
        return table
    }
}
