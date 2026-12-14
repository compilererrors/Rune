import XCTest
@testable import RuneCore
@testable import RuneUI

final class RuneLocalizationTests: XCTestCase {
    func testBuiltInLocalizationCatalogLoadsBuiltInLanguages() {
        let strings = RuneLocalizedStrings.shared

        XCTAssertEqual(strings.string(.saveLogs, language: .english), "Save Logs")
        XCTAssertEqual(strings.string(.saveLogs, language: .spanish), "Guardar logs")
        XCTAssertEqual(strings.string(.saveLogs, language: .german), "Logs speichern")
        XCTAssertEqual(strings.string(.saveLogs, language: .french), "Enregistrer les logs")
        XCTAssertEqual(strings.string(.saveLogs, language: .hindi), "लॉग सेव करें")
        XCTAssertEqual(strings.string(.saveLogs, language: .simplifiedChinese), "保存日志")
        XCTAssertEqual(strings.string(.previous, language: .spanish), "Anterior")
        XCTAssertEqual(strings.string(.previous, language: .german), "Vorherige")
        XCTAssertEqual(strings.string(.previous, language: .french), "Précédent")
        XCTAssertEqual(strings.string(.previous, language: .hindi), "पिछला")
        XCTAssertEqual(strings.string(.reload, language: .simplifiedChinese), "重新载入")
        XCTAssertEqual(strings.string(.workloads, language: .spanish), "Cargas de trabajo")
        XCTAssertEqual(strings.string(.terminal, language: .simplifiedChinese), "终端")
        XCTAssertEqual(strings.string(.applyYAML, language: .spanish), "Aplicar YAML")
        XCTAssertEqual(strings.string(.findInYAML, language: .simplifiedChinese), "在 YAML 中查找")
        XCTAssertEqual(strings.string(.overview, language: .german), "Übersicht")
        XCTAssertEqual(strings.string(.saveLogs, language: .swedish), "Spara loggar")
        XCTAssertEqual(strings.string(.saveLogs, language: .japanese), "ログを保存")
        XCTAssertEqual(strings.string(.saveLogs, language: .korean), "로그 저장")
        XCTAssertEqual(strings.string(.saveLogs, language: .brazilianPortuguese), "Salvar logs")
        XCTAssertEqual(strings.string(.saveLogs, language: .italian), "Salva log")
        XCTAssertEqual(strings.string(.saveLogs, language: .dutch), "Bewaar logs")
        XCTAssertEqual(strings.string(.saveLogs, language: .traditionalChinese), "儲存日誌")
        XCTAssertEqual(strings.string(.saveLogs, language: .polish), "Zapisz logi")
        XCTAssertEqual(strings.string(.saveLogs, language: .danish), "Gem logge")
        XCTAssertEqual(strings.string(.saveLogs, language: .norwegian), "Lagre logger")
        XCTAssertEqual(strings.string(.saveLogs, language: .finnish), "Tallenna lokit")
        XCTAssertEqual(strings.string(.saveLogs, language: .turkish), "Günlükleri kaydet")
        XCTAssertEqual(strings.string(.saveLogs, language: .ukrainian), "Зберегти журнали")
        XCTAssertEqual(strings.string(.saveLogs, language: .russian), "Сохранить журналы")
        XCTAssertEqual(strings.string(.saveLogs, language: .czech), "Uložit logy")
        XCTAssertEqual(strings.string(.saveLogs, language: .vietnamese), "Lưu nhật ký")
        XCTAssertEqual(strings.string(.saveLogs, language: .indonesian), "Simpan log")
    }

    /// The lookup falls back to English, so a missing key would pass the
    /// test above unnoticed. Every table must hold exactly the known keys.
    func testEveryLanguageTableHoldsExactlyTheKnownKeys() throws {
        let directory = repoRoot.appendingPathComponent("Sources/RuneUI/Resources/RuneLocalizations")
        let files = try FileManager.default.contentsOfDirectory(atPath: directory.path).filter { $0.hasSuffix(".json") }
        XCTAssertEqual(
            Set(files.map { String($0.dropLast(5)) }),
            Set(RuneLanguage.allCases.map(\.rawValue)),
            "one table per language, and a language for every table"
        )
        let textKeys = Set(RuneLocalizedStringKey.allCases.map(\.rawValue))
        let pluralKeys = Set(RuneLocalizedPluralKey.allCases.map(\.rawValue))
        XCTAssertTrue(textKeys.isDisjoint(with: pluralKeys))
        for language in RuneLanguage.allCases {
            let url = directory.appendingPathComponent("\(language.rawValue).json")
            let raw = try String(contentsOf: url, encoding: .utf8)
            let table = try JSONDecoder().decode([String: RuneLocalizedStrings.Entry].self, from: Data(raw.utf8))
            var texts: Set<String> = []
            var plurals: Set<String> = []
            for (key, entry) in table {
                switch entry {
                case .text(let value):
                    texts.insert(key)
                    XCTAssertFalse(value.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty, "\(language.rawValue) \(key) is empty")
                    XCTAssertEqual(value, value.trimmingCharacters(in: .whitespacesAndNewlines), "\(language.rawValue) \(key) has stray spaces")
                case .plural:
                    plurals.insert(key)
                }
            }
            XCTAssertEqual(texts, textKeys, "texts in \(language.rawValue).json")
            XCTAssertEqual(plurals, pluralKeys, "plural texts in \(language.rawValue).json")
            // JSON keeps the last of two equal keys without a word, so count them in the file.
            let keyLines = raw.components(separatedBy: "\n").filter { $0.hasPrefix("  \"") }
            XCTAssertEqual(keyLines.count, table.count, "\(language.rawValue).json repeats a key")
        }
    }

    func testFrenchKeepsItsNonBreakingSpaces() {
        let strings = RuneLocalizedStrings.shared
        for key in RuneLocalizedStringKey.allCases {
            let text = strings.string(key, language: .french)
            for mark in [" :", " ;", " ?", " !", " »", "« "] {
                XCTAssertFalse(text.contains(mark), "fr \(key.rawValue) breaks a line at \"\(mark)\"")
            }
        }
    }

    func testPlaceholdersMatchEnglishInEveryLanguage() {
        let strings = RuneLocalizedStrings.shared
        func slots(_ text: String) -> Set<String> {
            let regex = try! NSRegularExpression(pattern: "\\{[a-zA-Z]+\\}")
            return Set(regex.matches(in: text, range: NSRange(text.startIndex..., in: text)).map { (text as NSString).substring(with: $0.range) })
        }
        for key in RuneLocalizedStringKey.allCases {
            let english = slots(strings.string(key, language: .english))
            for language in RuneLanguage.allCases {
                XCTAssertEqual(slots(strings.string(key, language: language)), english, "\(language.rawValue) \(key.rawValue)")
            }
        }
    }

    func testPluralRulesFollowEachLanguage() {
        func categories(_ language: RuneLanguage, _ counts: [Int]) -> [String] {
            counts.map { language.pluralCategory(for: $0).rawValue }
        }
        XCTAssertEqual(categories(.english, [0, 1, 2, 21]), ["other", "one", "other", "other"])
        XCTAssertEqual(categories(.french, [0, 1, 2, 1_000_000]), ["one", "one", "other", "many"])
        XCTAssertEqual(categories(.spanish, [0, 1, 2, 1_000_000]), ["other", "one", "other", "many"])
        XCTAssertEqual(categories(.russian, [1, 2, 5, 11, 21, 22, 111, 112]), ["one", "few", "many", "many", "one", "few", "many", "many"])
        XCTAssertEqual(categories(.polish, [1, 2, 5, 12, 21, 22, 25]), ["one", "few", "many", "many", "many", "few", "many"])
        XCTAssertEqual(categories(.czech, [1, 2, 4, 5, 22]), ["one", "few", "few", "other", "other"])
        XCTAssertEqual(categories(.croatian, [1, 2, 5, 11, 21, 22]), ["one", "few", "other", "other", "one", "few"])
        XCTAssertEqual(categories(.romanian, [0, 1, 2, 19, 20, 101, 120]), ["few", "one", "few", "few", "other", "few", "other"])
        XCTAssertEqual(categories(.japanese, [0, 1, 2]), ["other", "other", "other"])
        XCTAssertEqual(categories(.hindi, [0, 1, 2]), ["one", "one", "other"])
    }

    func testEveryPluralTextHasAFormForEachCountItsLanguageReaches() throws {
        let directory = repoRoot.appendingPathComponent("Sources/RuneUI/Resources/RuneLocalizations")
        for language in RuneLanguage.allCases {
            let data = try Data(contentsOf: directory.appendingPathComponent("\(language.rawValue).json"))
            let table = try JSONDecoder().decode([String: RuneLocalizedStrings.Entry].self, from: data)
            for key in RuneLocalizedPluralKey.allCases {
                guard case .plural(let forms) = table[key.rawValue] else {
                    XCTFail("\(language.rawValue) \(key.rawValue) is not a plural text")
                    continue
                }
                XCTAssertNotNil(forms["other"], "\(language.rawValue) \(key.rawValue) has no other form")
                for category in language.pluralCategories {
                    XCTAssertNotNil(forms[category.rawValue], "\(language.rawValue) \(key.rawValue) lacks \(category.rawValue)")
                }
                for (category, form) in forms {
                    XCTAssertNotNil(RunePluralCategory(rawValue: category), "\(language.rawValue) \(key.rawValue) has unknown \(category)")
                    XCTAssertTrue(form.contains("{count}"), "\(language.rawValue) \(key.rawValue).\(category) has no {count}")
                }
            }
        }
    }

    func testCountsReadNaturallyInEachLanguage() {
        let strings = RuneLocalizedStrings.shared
        XCTAssertEqual(strings.string(.lineCount, count: 1, language: .english), "1 line")
        XCTAssertEqual(strings.string(.lineCount, count: 2, language: .english), "2 lines")
        XCTAssertEqual(strings.string(.lineCount, count: 1, language: .swedish), "1 rad")
        XCTAssertEqual(strings.string(.lineCount, count: 5, language: .swedish), "5 rader")
        XCTAssertEqual(strings.string(.lineCount, count: 1, language: .russian), "1 строка")
        XCTAssertEqual(strings.string(.lineCount, count: 3, language: .russian), "3 строки")
        XCTAssertEqual(strings.string(.lineCount, count: 5, language: .russian), "5 строк")
        XCTAssertEqual(strings.string(.lineCount, count: 21, language: .russian), "21 строка")
        XCTAssertEqual(strings.string(.lineCount, count: 22, language: .polish), "22 wiersze")
        XCTAssertEqual(strings.string(.lineCount, count: 25, language: .polish), "25 wierszy")
        XCTAssertEqual(strings.string(.lineCount, count: 3, language: .czech), "3 řádky")
        XCTAssertEqual(strings.string(.lineCount, count: 20, language: .romanian), "20 de linii")
        XCTAssertEqual(strings.string(.lineCount, count: 0, language: .french), "0 ligne")
        XCTAssertTrue(strings.string(.lineCount, count: 1_000_000, language: .french).hasSuffix(" de lignes"))
        XCTAssertEqual(strings.string(.lineCount, count: 1_500, language: .german), "1.500 Zeilen", "numbers are written the language's way")
        XCTAssertEqual(strings.string(.lineCount, count: 1_500, language: .english), "1,500 lines")
        XCTAssertEqual(strings.string(.lineCount, count: 7, language: .japanese), "7 行")
        XCTAssertEqual(
            strings.string(.matchPosition, language: .swedish, arguments: ["index": "2", "total": "5"]),
            "2 av 5"
        )
        XCTAssertEqual(strings.string(.noResults, language: .german), "Keine Treffer")
    }

    func testTranslationsUseTheirLanguagesOwnLetters() throws {
        let strings = RuneLocalizedStrings.shared
        // An earlier catalog spelled German and French without umlauts and accents.
        let germanText = RuneLocalizedStringKey.allCases.map { strings.string($0, language: .german) }.joined(separator: " ")
        for spelledOut in ["fuer", "Uebersicht", "groesse", "loeschen", "waehlen", "Aender"] {
            XCTAssertFalse(germanText.contains(spelledOut), "German spells \(spelledOut) without umlauts")
        }
        let frenchText = RuneLocalizedStringKey.allCases.map { strings.string($0, language: .french) }.joined(separator: " ")
        for spelledOut in ["Precedent", "Reseau", "donnees", "defaut", "Evenements", "Securite"] {
            XCTAssertFalse(frenchText.contains(spelledOut), "French spells \(spelledOut) without accents")
        }
        let spanishText = RuneLocalizedStringKey.allCases.map { strings.string($0, language: .spanish) }.joined(separator: " ")
        // Whole words: the correct plural "actualizaciones" contains "actualizacion".
        for spelledOut in ["Copiar seleccion", "actualizacion", "Tamano", "pestanas", "rapida"] {
            let word = "\\b\(NSRegularExpression.escapedPattern(for: spelledOut))\\b"
            XCTAssertNil(spanishText.range(of: word, options: .regularExpression), "Spanish spells \(spelledOut) without accents")
        }
    }

    func testTheMacsLanguageIsUsedUntilOneIsChosen() {
        XCTAssertEqual(RuneLanguage.systemPreferred(["sv-SE", "en-US"]), .swedish)
        XCTAssertEqual(RuneLanguage.systemPreferred(["is-IS", "sv-SE"]), .swedish, "the first preferred language Rune has wins")
        XCTAssertEqual(RuneLanguage.systemPreferred(["ja-JP"]), .japanese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["ko-KR"]), .korean)
        XCTAssertEqual(RuneLanguage.systemPreferred(["pt-BR"]), .brazilianPortuguese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["pt-PT"]), .europeanPortuguese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["pt"]), .brazilianPortuguese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["el-GR"]), .greek)
        XCTAssertEqual(RuneLanguage.systemPreferred(["hu-HU"]), .hungarian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["ro-RO"]), .romanian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["ca-ES"]), .catalan)
        XCTAssertEqual(RuneLanguage.systemPreferred(["hr-HR"]), .croatian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["sk-SK"]), .slovak)
        XCTAssertEqual(RuneLanguage.systemPreferred(["th-TH"]), .thai)
        XCTAssertEqual(RuneLanguage.systemPreferred(["ms-MY"]), .malay)
        XCTAssertEqual(RuneLanguage.systemPreferred(["it-IT"]), .italian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["nl-NL"]), .dutch)
        XCTAssertEqual(RuneLanguage.systemPreferred(["pl-PL"]), .polish)
        XCTAssertEqual(RuneLanguage.systemPreferred(["zh-Hant-TW"]), .traditionalChinese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["zh-HK"]), .traditionalChinese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["zh-Hans-CN"]), .simplifiedChinese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["es-MX"]), .spanish)
        XCTAssertEqual(RuneLanguage.systemPreferred(["fr-CA"]), .french)
        XCTAssertEqual(RuneLanguage.systemPreferred(["de-AT"]), .german)
        XCTAssertEqual(RuneLanguage.systemPreferred(["hi-IN"]), .hindi)
        XCTAssertEqual(RuneLanguage.systemPreferred(["fi-FI"]), .finnish)
        XCTAssertEqual(RuneLanguage.systemPreferred(["nb-NO"]), .norwegian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["no"]), .norwegian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["nn-NO"]), .norwegian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["da-DK"]), .danish)
        XCTAssertEqual(RuneLanguage.systemPreferred(["tr-TR"]), .turkish)
        XCTAssertEqual(RuneLanguage.systemPreferred(["uk-UA"]), .ukrainian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["ru-RU"]), .russian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["cs-CZ"]), .czech)
        XCTAssertEqual(RuneLanguage.systemPreferred(["vi-VN"]), .vietnamese)
        XCTAssertEqual(RuneLanguage.systemPreferred(["id-ID"]), .indonesian)
        XCTAssertEqual(RuneLanguage.systemPreferred(["is-IS"]), .english)
        XCTAssertEqual(RuneLanguage.systemPreferred([]), .english)

        let suiteName = "rune-language-default-\(UUID().uuidString)"
        let defaults = UserDefaults(suiteName: suiteName)!
        defer { defaults.removePersistentDomain(forName: suiteName) }
        RuneLanguage.registerSystemDefault(in: defaults, preferredLanguages: ["sv-SE"])
        XCTAssertEqual(defaults.runeInterfaceLanguage, RuneLanguage.swedish.rawValue)
        defaults.runeInterfaceLanguage = RuneLanguage.german.rawValue
        XCTAssertEqual(defaults.runeInterfaceLanguage, RuneLanguage.german.rawValue, "a choice made in Settings wins")
    }

    func testAppLaunchRegistersTheMacsLanguage() throws {
        let source = try String(
            contentsOf: repoRoot.appendingPathComponent("Sources/RuneApp/RuneApp.swift"),
            encoding: .utf8
        )
        XCTAssertTrue(source.contains("RuneSettingsKeys.registerDefaults()\n        RuneLanguage.registerSystemDefault()"))
    }

    /// The App Store lists an app's languages from the bundle's declared
    /// localizations, and AppKit's own menu items follow them too.
    func testAppBundleDeclaresEveryLanguage() throws {
        let script = try String(
            contentsOf: repoRoot.appendingPathComponent("scripts/build-macos-app.sh"),
            encoding: .utf8
        )
        let start = try XCTUnwrap(script.range(of: "<key>CFBundleLocalizations</key>\n\t<array>\n"))
        let end = try XCTUnwrap(script.range(of: "\t</array>", range: start.upperBound..<script.endIndex))
        let declared = script[start.upperBound..<end.lowerBound]
            .components(separatedBy: "\n")
            .compactMap { line -> String? in
                let trimmed = line.trimmingCharacters(in: .whitespaces)
                guard trimmed.hasPrefix("<string>"), trimmed.hasSuffix("</string>") else { return nil }
                return String(trimmed.dropFirst(8).dropLast(9))
            }
        XCTAssertEqual(declared, RuneLanguage.allCases.map(\.rawValue))
        XCTAssertTrue(script.contains("<key>CFBundleDevelopmentRegion</key>\n\t<string>en</string>"))
    }

    private var repoRoot: URL {
        URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
    }

    func testBuiltInLocalizationCatalogCoversEveryKnownKey() {
        let strings = RuneLocalizedStrings.shared

        for language in RuneLanguage.allCases {
            for key in RuneLocalizedStringKey.allCases {
                let localized = strings.string(key, language: language)
                XCTAssertNotEqual(
                    localized,
                    key.rawValue,
                    "Missing localization for \(key.rawValue) in \(language.rawValue)"
                )
                XCTAssertFalse(
                    localized.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
                    "Empty localization for \(key.rawValue) in \(language.rawValue)"
                )
            }
        }
    }

    func testLocalizationCatalogFallsBackToEnglishForMissingTablesAndKeys() {
        let strings = RuneLocalizedStrings(bundle: Bundle())

        XCTAssertEqual(strings.string(.saveLogs, language: .spanish), "saveLogs")
        XCTAssertEqual(RuneLanguage.resolved("unknown"), .english)
    }

    func testLocalizationBundleResolverSupportsSignedAppResourceLayout() throws {
        let root = FileManager.default.temporaryDirectory
            .appendingPathComponent("rune-localization-bundle-\(UUID().uuidString)")
        let resources = root
            .appendingPathComponent("Contents")
            .appendingPathComponent("Resources")
        let bundleURL = resources.appendingPathComponent("Rune_RuneUI.bundle")
        try FileManager.default.createDirectory(at: bundleURL, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }

        try #"{"saveLogs":"Signed Resource Logs"}"#
            .write(to: bundleURL.appendingPathComponent("en.json"), atomically: true, encoding: .utf8)

        let bundle = try XCTUnwrap(RuneLocalizedStrings.preferredAppResourceBundle(baseURLs: [resources]))
        let strings = RuneLocalizedStrings(bundle: bundle)

        XCTAssertEqual(bundle.bundleURL.standardizedFileURL, bundleURL.standardizedFileURL)
        XCTAssertEqual(strings.string(.saveLogs, language: .english), "Signed Resource Logs")
    }

    func testInterfaceLanguageSettingHasRegisteredDefaultAndUserDefaultsAccessor() {
        RuneSettingsKeys.registerDefaults()

        let defaults = UserDefaults.standard
        let previous = defaults.persistedTestValue(forKey: RuneSettingsKeys.interfaceLanguage)
        defer {
            if let previous {
                defaults.set(previous, forKey: RuneSettingsKeys.interfaceLanguage)
            } else {
                defaults.removeObject(forKey: RuneSettingsKeys.interfaceLanguage)
            }
        }

        defaults.removeObject(forKey: RuneSettingsKeys.interfaceLanguage)
        XCTAssertEqual(defaults.runeInterfaceLanguage, RuneSettingsKeys.interfaceLanguageDefault)

        defaults.runeInterfaceLanguage = RuneLanguage.spanish.rawValue
        XCTAssertEqual(defaults.runeInterfaceLanguage, RuneLanguage.spanish.rawValue)
    }

    func testResourceLogsToolbarReadsInterfaceLanguageFromSettings() throws {
        let source = try String(contentsOfFile: resourceLogsInspectorViewPath, encoding: .utf8)

        XCTAssertTrue(source.contains("@RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw"))
        XCTAssertTrue(source.contains("interfaceLanguageRaw: interfaceLanguageRaw"))
        XCTAssertTrue(source.contains(".id(interfaceLanguageRaw)"))
        XCTAssertTrue(source.contains("private var language: RuneLanguage"))
        XCTAssertTrue(source.contains("RuneLanguage.resolved(interfaceLanguageRaw)"))
        XCTAssertTrue(source.contains("private func t(_ key: RuneLocalizedStringKey) -> String"))
        XCTAssertTrue(source.contains("RuneLocalizedStrings.shared.string(key, language: language)"))
        XCTAssertTrue(source.contains("Label(t(.saveLogs), systemImage: \"square.and.arrow.down\")"))
        XCTAssertTrue(source.contains("toolbarIconLabel(t(.previous), systemImage: \"clock.arrow.circlepath\""))
        XCTAssertTrue(source.contains("placeholder: t(.logsSearchPlaceholder)"))
        XCTAssertTrue(source.contains("RuneFieldOptionsMenu(title: language.text(.logsSearchOptions)"))
    }

    func testRootAndManifestChromeReadInterfaceLanguageFromSettings() throws {
        let rootSource = try RuneRootViewSource.text()
        let yamlSource = try String(contentsOfFile: resourceYAMLInspectorViewPath, encoding: .utf8)
        let describeSource = try String(contentsOfFile: resourceDescribeInspectorViewPath, encoding: .utf8)
        let manifestPresentationSource = try String(contentsOfFile: resourceManifestPresentationPath, encoding: .utf8)

        XCTAssertTrue(rootSource.contains("interfaceLanguageRaw = string(RuneSettingsKeys.interfaceLanguage"))
        XCTAssertTrue(rootSource.contains("func appString(_ key: RuneLocalizedStringKey) -> String"))
        XCTAssertTrue(rootSource.contains("section.localizedTitle(appString)"))
        XCTAssertTrue(rootSource.contains("viewModel.state.selectedSection.localizedTitle(appString)"))
        XCTAssertTrue(rootSource.contains("kind.localizedTitle(appString)"))
        XCTAssertTrue(rootSource.contains("$0.localizedTitle(appString)"))
        XCTAssertTrue(rootSource.contains("Button(appString(.restartRollout))"))

        XCTAssertTrue(yamlSource.contains("@RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw"))
        XCTAssertTrue(yamlSource.contains("modeNote: isInlineEditing ? t(.yamlEditsStayLocal) : nil"))
        XCTAssertTrue(yamlSource.contains("applyTitle: t(.applyYAML)"))
        XCTAssertTrue(yamlSource.contains("Label(t(.hideManaged), systemImage: \"eye.slash\")"))

        XCTAssertTrue(describeSource.contains("@RuneSetting(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw"))
        XCTAssertTrue(describeSource.contains("Label(t(.editYAMLEllipsis), systemImage: \"square.and.pencil\")"))
        XCTAssertFalse(describeSource.contains(".confirmationDialog("))
        XCTAssertTrue(describeSource.contains("applyTitle: t(.apply)"))
        XCTAssertTrue(describeSource.contains("placeholder: t(.findInDescribe)"))
        XCTAssertTrue(manifestPresentationSource.contains("Button(applyTitle, action: onApply)"))
    }

    func testKubeConfigPickerPromptsComeFromTheCatalogInOneLanguage() throws {
        let source = try String(contentsOfFile: kubeConfigPickerPath, encoding: .utf8)

        XCTAssertTrue(source.contains("panel.prompt = language.text(.importAction)"))
        XCTAssertTrue(source.contains("panel.prompt = language.text(.kubeConfigPickerAddFolder)"))
        XCTAssertTrue(source.contains("panel.message = language.text(.kubeConfigPickerFolderMessage)"))
        XCTAssertTrue(source.contains("panel.prompt = language.text(.kubeConfigPickerUseConfig)"))
        XCTAssertTrue(source.contains("panel.message = language.text(.kubeConfigPickerDefaultConfigMessage)"))
        XCTAssertTrue(source.contains("panel.title = language.text(.gkeCredentialFilePanelTitle)"))
        XCTAssertFalse(source.contains("panel.prompt = \""), "open panel prompts are not hard-coded")
        XCTAssertFalse(source.contains("panel.message = \""), "open panel messages are not hard-coded")
        XCTAssertFalse(source.contains("panel.title = \""), "open panel titles are not hard-coded")
        XCTAssertFalse(source.contains("RuneLanguage.current.text"), "each panel resolves the language once")
        // Every panel reads the language once, before it is set up, so its title, prompt
        // and message can't end up in different languages.
        XCTAssertEqual(
            source.components(separatedBy: "let panel = NSOpenPanel()").count - 1,
            source.components(separatedBy: "let language = RuneLanguage.current\n        let panel = NSOpenPanel()").count - 1
        )

        for language in RuneLanguage.allCases {
            let prompts: [RuneLocalizedStringKey] = [
                .importAction,
                .kubeConfigPickerAddFolder,
                .kubeConfigPickerFolderMessage,
                .kubeConfigPickerUseConfig,
                .kubeConfigPickerDefaultConfigMessage,
            ]
            for key in prompts {
                XCTAssertFalse(language.text(key).isEmpty, "\(language.rawValue) \(key.rawValue)")
            }
        }
        XCTAssertEqual(RuneLanguage.english.text(.importAction), "Import")
        XCTAssertEqual(RuneLanguage.english.text(.kubeConfigPickerAddFolder), "Add Folder")
        XCTAssertEqual(RuneLanguage.english.text(.kubeConfigPickerUseConfig), "Use Config")
    }

    func testSettingsLanguagePickerUsesSharedRightAlignedSettingsGrid() throws {
        let current = URL(fileURLWithPath: #filePath)
        let preferencesPath = current
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Views/RunePreferencesView.swift")
            .path
        let source = try String(contentsOfFile: preferencesPath, encoding: .utf8)

        XCTAssertTrue(source.contains("settingsControlRow(\n                    title: settingsString(.language)"))
        XCTAssertTrue(source.contains("detail: settingsString(.settingsLanguageDetail)"))
        XCTAssertTrue(source.contains("RuneToolbarPicker(title: settingsString(.language), selection: $interfaceLanguageRaw,"))
        XCTAssertTrue(source.contains(".id(interfaceLanguageRaw)"))
        XCTAssertTrue(source.contains("Label(pane.title(settingsString), systemImage: pane.symbol)"), "pane tabs use localized titles")
        XCTAssertTrue(source.contains("title: settingsString(.settingsGeneral)"))
        XCTAssertTrue(source.contains("settingsSection(settingsString(.settingsAppearance))"))
        XCTAssertTrue(source.contains("static let rowControlColumnWidth: CGFloat = 260"))
        XCTAssertTrue(source.contains("static let compactMenuControlWidth: CGFloat = 190"))
        XCTAssertTrue(source.contains("private func settingsGridRow"))
        XCTAssertTrue(source.contains("LabeledContent {"), "rows put the control on the trailing side, as a grouped form does")
        XCTAssertTrue(source.contains("private struct RuneSettingsRowLayout: Layout"))
        XCTAssertTrue(source.contains("RuneSettingsRowLayout(forceStacked: dynamicTypeSize.isAccessibilitySize)"))
        XCTAssertTrue(source.contains("forceStacked || availableWidth < minimumHorizontalWidth"))
        XCTAssertTrue(source.contains("anchor: .topTrailing"))
        XCTAssertTrue(source.contains("anchor: .topLeading"))
        XCTAssertTrue(source.contains("width: RuneSettingsMetrics.compactMenuControlWidth"))
        XCTAssertTrue(source.contains("alignment: .trailing"))
        XCTAssertTrue(source.contains("options: RuneLanguage.allCases.map { ($0.rawValue, $0.displayName) }"))
        XCTAssertFalse(source.contains("ViewThatFits(in: .horizontal)"))
        XCTAssertTrue(source.contains("dynamicTypeSize.isAccessibilitySize"))
        XCTAssertFalse(source.contains("languagePickerWidth"))
        XCTAssertTrue(source.contains("Toggle(isOn: isOn) {"))
        XCTAssertTrue(source.contains(".labelsHidden()"))
        XCTAssertTrue(source.contains("private func settingsString(_ key: RuneLocalizedStringKey) -> String"))
    }

    private var resourceLogsInspectorViewPath: String {
        let current = URL(fileURLWithPath: #filePath)
        return current
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Views/ResourceLogsInspectorView.swift")
            .path
    }

    private var resourceYAMLInspectorViewPath: String {
        let current = URL(fileURLWithPath: #filePath)
        return current
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Views/ResourceYAMLInspectorView.swift")
            .path
    }

    private var resourceDescribeInspectorViewPath: String {
        let current = URL(fileURLWithPath: #filePath)
        return current
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Views/ResourceDescribeInspectorView.swift")
            .path
    }

    private var resourceManifestPresentationPath: String {
        let current = URL(fileURLWithPath: #filePath)
        return current
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Views/ResourceManifestPresentation.swift")
            .path
    }


    private var kubeConfigPickerPath: String {
        let current = URL(fileURLWithPath: #filePath)
        return current
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .appendingPathComponent("Sources/RuneUI/Services/KubeConfigPicker.swift")
            .path
    }
}
