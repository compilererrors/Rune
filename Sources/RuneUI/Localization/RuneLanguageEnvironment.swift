import os
import RuneCore
import SwiftUI

extension RuneLanguage {
    /// The interface language saved in Settings, for text built outside a
    /// view (view models, menus, AppKit tables).
    /// Cached, because lists and menus ask for it per row; any write to
    /// the standard defaults clears the cache.
    public static var current: RuneLanguage {
        let (language, hasScopes) = RuneCurrentLanguageCache.shared.state
        // The task-local is read only while some code runs inEnglish.
        if hasScopes, let scoped = scopedLanguage { return scoped }
        return language
    }

    @TaskLocal private static var scopedLanguage: RuneLanguage?

    /// Runs `body` with `current` set to English. Support bundles, traces
    /// and logs are read by whoever handles support, so text Rune writes
    /// there is built inside this.
    public static func inEnglish<T>(_ body: () throws -> T) rethrows -> T {
        let onMain = pthread_main_np() != 0
        RuneCurrentLanguageCache.shared.enterScope(onMain: onMain)
        defer { RuneCurrentLanguageCache.shared.leaveScope(onMain: onMain) }
        return try $scopedLanguage.withValue(.english, operation: body)
    }

    public func text(_ key: RuneLocalizedStringKey) -> String {
        RuneLocalizedStrings.shared.string(key, language: self)
    }

    /// A text with named `{slots}` filled in.
    public func text(_ key: RuneLocalizedStringKey, _ arguments: [String: String]) -> String {
        RuneLocalizedStrings.shared.string(key, language: self, arguments: arguments)
    }

    /// The form of a plural text that fits `count`.
    public func text(_ key: RuneLocalizedPluralKey, count: Int, _ arguments: [String: String] = [:]) -> String {
        RuneLocalizedStrings.shared.string(key, count: count, language: self, arguments: arguments)
    }
}

final class RuneCurrentLanguageCache: @unchecked Sendable {
    static let shared = RuneCurrentLanguageCache()

    private struct State {
        var language: RuneLanguage?
        var openScopes = 0
        var memos: [RuneLanguageMemoClearing] = []
    }

    private let lock = OSAllocatedUnfairLock(uncheckedState: State())
    /// inEnglish scopes open on the main thread; read and written there only.
    @exclusivity(unchecked) nonisolated(unsafe) fileprivate var mainThreadScopes = 0
    private var observer: NSObjectProtocol?

    private init() {
        observer = NotificationCenter.default.addObserver(
            forName: UserDefaults.didChangeNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            self?.invalidate()
        }
    }

    /// The saved language, and whether any inEnglish scope is open.
    var state: (language: RuneLanguage, hasScopes: Bool) {
        let current = lock.withLockUnchecked { ($0.language, $0.openScopes > 0) }
        if let language = current.0 { return (language, current.1) }
        let language = RuneLanguage.resolved(UserDefaults.standard.runeInterfaceLanguage)
        lock.withLockUnchecked { $0.language = language }
        return (language, current.1)
    }

    func invalidate() {
        let memos = lock.withLockUnchecked { state -> [RuneLanguageMemoClearing] in
            state.language = nil
            return state.memos
        }
        memos.forEach { $0.clear() }
    }

    func enterScope(onMain: Bool) {
        if onMain { mainThreadScopes += 1 }
        lock.withLockUnchecked { $0.openScopes += 1 }
    }

    func leaveScope(onMain: Bool) {
        if onMain { mainThreadScopes -= 1 }
        lock.withLockUnchecked { $0.openScopes -= 1 }
    }

    fileprivate func register(_ memo: RuneLanguageMemoClearing) {
        lock.withLockUnchecked { $0.memos.append(memo) }
    }
}

fileprivate protocol RuneLanguageMemoClearing: AnyObject, Sendable {
    func clear()
}

/// One value per language, made the first time it is asked for and kept
/// until the language changes: for texts asked for many times a second,
/// such as per-row or per-refresh status lines. On the main thread a hit
/// takes no lock: an inEnglish scope only changes the language for its own
/// thread, so the main thread needs to know only about its own scopes.
final class RuneLanguageMemo<Value: AnyObject>: RuneLanguageMemoClearing, @unchecked Sendable {
    private let make: (RuneLanguage) -> Value
    private let entry = OSAllocatedUnfairLock<(language: RuneLanguage, value: Value)?>(uncheckedState: nil)
    /// Read and written on the main thread only.
    @exclusivity(unchecked) nonisolated(unsafe) private var mainThreadValue: Value?

    init(_ make: @escaping (RuneLanguage) -> Value) {
        self.make = make
        RuneCurrentLanguageCache.shared.register(self)
    }

    func value() -> Value {
        let cache = RuneCurrentLanguageCache.shared
        let onMain = pthread_main_np() != 0
        if onMain, cache.mainThreadScopes == 0, let value = mainThreadValue {
            return value
        }
        let language = RuneLanguage.current
        if let entry = entry.withLockUnchecked({ $0 }), entry.language == language {
            if onMain, cache.mainThreadScopes == 0 { mainThreadValue = entry.value }
            return entry.value
        }
        let value = make(language)
        entry.withLockUnchecked { $0 = (language, value) }
        if onMain, cache.mainThreadScopes == 0 { mainThreadValue = value }
        return value
    }

    fileprivate func clear() {
        entry.withLockUnchecked { $0 = nil }
        if pthread_main_np() != 0 {
            mainThreadValue = nil
        } else {
            DispatchQueue.main.async { self.mainThreadValue = nil }
        }
    }
}

private struct RuneLanguageEnvironmentKey: EnvironmentKey {
    static var defaultValue: RuneLanguage { .current }
}

extension EnvironmentValues {
    /// The interface language. The root view sets it from Settings, so a
    /// view that reads it redraws when the language changes.
    public var runeLanguage: RuneLanguage {
        get { self[RuneLanguageEnvironmentKey.self] }
        set { self[RuneLanguageEnvironmentKey.self] = newValue }
    }
}
