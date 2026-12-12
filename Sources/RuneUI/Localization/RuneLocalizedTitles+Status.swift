import Foundation
import RuneCore

extension RuneError {
    /// The error in the interface language. A message from Kubernetes or a
    /// command stays unchanged inside it.
    func localizedDisplayDescription(in language: RuneLanguage = .current) -> String {
        switch self {
        case .missingKubeConfig:
            return language.text(.errorMissingKubeConfig)
        case let .commandFailed(command, message):
            return language.text(.errorCommandFailed, ["command": command, "message": message])
        case let .parseError(message):
            return language.text(.errorParseData, ["message": message])
        case .readOnlyMode:
            return language.text(.errorReadOnlyMode)
        case let .invalidInput(message):
            return language.text(.errorInvalidInput, ["message": message])
        case .userCancelled:
            return language.text(.errorUserCancelled)
        }
    }
}

extension Error {
    /// User text for an error: a `RuneError` in the interface language,
    /// anything else as the system or server describes it.
    var runeDisplayDescription: String {
        (self as? RuneError)?.localizedDisplayDescription() ?? localizedDescription
    }
}

extension Error {
    /// An error for diagnostics logs and traces: always English, with a
    /// server's or command's own message unchanged inside it.
    var runeSupportDescription: String {
        let strings = RuneLocalizedStrings.shared
        guard let error = self as? RuneError else {
            return strings.englishText(for: localizedDescription)
        }
        switch error {
        case let .commandFailed(command, message):
            return RuneError.commandFailed(command: command, message: strings.englishText(for: message)).localizedDescription
        case let .parseError(message):
            return RuneError.parseError(message: strings.englishText(for: message)).localizedDescription
        case let .invalidInput(message):
            return RuneError.invalidInput(message: strings.englishText(for: message)).localizedDescription
        case .missingKubeConfig, .readOnlyMode, .userCancelled:
            return error.localizedDescription
        }
    }
}
