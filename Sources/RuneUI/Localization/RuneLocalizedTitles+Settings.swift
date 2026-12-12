import RuneCore

// Display text for RuneCore types shown in Settings. The English titles in
// RuneCore stay as they are; these are what the Settings window shows.

extension RuneKeyBindingAction {
    func localizedTitle(_ language: RuneLanguage) -> String {
        switch self {
        case .commandPalette: return language.text(.keyBindingCommandPalette)
        case .filterResources: return language.text(.keyBindingFilterResources)
        case .historyBack: return language.text(.keyBindingHistoryBack)
        case .historyForward: return language.text(.keyBindingHistoryForward)
        case .focusPreviousPane: return language.text(.keyBindingFocusPreviousPane)
        case .focusNextPane: return language.text(.keyBindingFocusNextPane)
        case .describe: return language.text(.describe)
        case .logs: return language.text(.logs)
        case .saveLogs: return language.text(.keyBindingSaveLogs)
        case .saveToExportFolder: return language.text(.keyBindingSaveToExportFolder)
        case .saveAndOpen: return language.text(.keyBindingSaveAndOpen)
        case .shell: return language.text(.keyBindingShell)
        case .edit: return language.text(.edit)
        case .yaml: return language.text(.yaml)
        case .delete: return language.text(.delete)
        case .portForward: return language.text(.portForward)
        case .rollout: return language.text(.rollout)
        }
    }

    func localizedDetail(_ language: RuneLanguage) -> String {
        switch self {
        case .commandPalette: return language.text(.keyBindingCommandPaletteDetail)
        case .filterResources: return language.text(.keyBindingFilterResourcesDetail)
        case .historyBack: return language.text(.keyBindingHistoryBackDetail)
        case .historyForward: return language.text(.keyBindingHistoryForwardDetail)
        case .focusPreviousPane: return language.text(.keyBindingFocusPreviousPaneDetail)
        case .focusNextPane: return language.text(.keyBindingFocusNextPaneDetail)
        case .describe: return language.text(.keyBindingDescribeDetail)
        case .logs: return language.text(.keyBindingLogsDetail)
        case .saveLogs: return language.text(.keyBindingSaveLogsDetail)
        case .saveToExportFolder: return language.text(.keyBindingSaveToExportFolderDetail)
        case .saveAndOpen: return language.text(.keyBindingSaveAndOpenDetail)
        case .shell: return language.text(.keyBindingShellDetail)
        case .edit: return language.text(.keyBindingEditDetail)
        case .yaml: return language.text(.keyBindingYAMLDetail)
        case .delete: return language.text(.keyBindingDeleteDetail)
        case .portForward: return language.text(.keyBindingPortForwardDetail)
        case .rollout: return language.text(.keyBindingRolloutDetail)
        }
    }
}

extension RuneCustomLogPresetTimeUnit {
    func settingsTitle(_ language: RuneLanguage) -> String {
        switch self {
        case .minutes: return language.text(.settingsTimeUnitMinutes)
        case .hours: return language.text(.settingsTimeUnitHours)
        case .days: return language.text(.settingsTimeUnitDays)
        }
    }
}

extension RuneTabPinSymbol {
    func settingsTitle(_ language: RuneLanguage) -> String {
        switch self {
        case .pin: return language.text(.settingsPinSymbolPin)
        case .star: return language.text(.settingsPinSymbolStar)
        }
    }
}
