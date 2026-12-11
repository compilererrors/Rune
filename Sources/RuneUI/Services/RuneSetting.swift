import Foundation
import SwiftUI

/// A saved setting a view reads, like `@AppStorage`, but the view updates
/// only when this setting changes. SwiftUI runs the body of a view holding
/// `@AppStorage` with a dotted key on every `UserDefaults` write, whichever
/// key changed, and every Rune key has a dot: dragging a divider or a table
/// column, or running a shell command, ran every such view on screen.
@MainActor
@propertyWrapper
struct RuneSetting<Value: RuneSettingValue>: DynamicProperty {
    @StateObject private var observer: RuneSettingObserver<Value>

    init(wrappedValue: Value, _ key: String, store: UserDefaults = .standard) {
        _observer = StateObject(wrappedValue: RuneSettingObserver(key: key, defaultValue: wrappedValue, defaults: store))
    }

    var wrappedValue: Value {
        get { observer.value }
        nonmutating set { observer.set(newValue) }
    }

    var projectedValue: Binding<Value> {
        let observer = observer
        return Binding(get: { observer.value }, set: { observer.set($0) })
    }
}

@MainActor
final class RuneSettingObserver<Value: RuneSettingValue>: ObservableObject {
    @Published private(set) var value: Value
    private let key: String
    private let defaultValue: Value
    private let defaults: UserDefaults
    nonisolated(unsafe) private var observer: NSObjectProtocol?

    init(key: String, defaultValue: Value, defaults: UserDefaults) {
        self.key = key
        self.defaultValue = defaultValue
        self.defaults = defaults
        value = Value.read(key, from: defaults) ?? defaultValue
        observer = NotificationCenter.default.addObserver(
            forName: UserDefaults.didChangeNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            if Thread.isMainThread {
                MainActor.assumeIsolated { self?.reload() }
            } else {
                Task { @MainActor [weak self] in self?.reload() }
            }
        }
    }

    deinit {
        if let observer {
            NotificationCenter.default.removeObserver(observer)
        }
    }

    func set(_ newValue: Value) {
        defaults.set(newValue, forKey: key)
        reload()
    }

    private func reload() {
        let current = Value.read(key, from: defaults) ?? defaultValue
        if current != value {
            value = current
        }
    }
}

/// The value types Rune keeps in `UserDefaults`.
protocol RuneSettingValue: Equatable {
    static func read(_ key: String, from defaults: UserDefaults) -> Self?
}

extension Bool: RuneSettingValue {
    static func read(_ key: String, from defaults: UserDefaults) -> Bool? {
        (defaults.object(forKey: key) as? NSNumber)?.boolValue
    }
}

extension Int: RuneSettingValue {
    static func read(_ key: String, from defaults: UserDefaults) -> Int? {
        (defaults.object(forKey: key) as? NSNumber)?.intValue
    }
}

extension Double: RuneSettingValue {
    static func read(_ key: String, from defaults: UserDefaults) -> Double? {
        (defaults.object(forKey: key) as? NSNumber)?.doubleValue
    }
}

extension String: RuneSettingValue {
    static func read(_ key: String, from defaults: UserDefaults) -> String? {
        defaults.string(forKey: key)
    }
}
