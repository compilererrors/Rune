import AppKit

/// Rune's scroll bars are always shown.
///
/// With macOS' fading scroll bars there is only a faint knob to aim for,
/// often none, and in a SwiftUI scroll view the click goes to the content
/// behind it: a long log could not be scrolled with its scroll bar.
public enum RuneScrollBars {
    static let settingKey = "AppleShowScrollBars"

    /// Chooses System Settings' "Show scroll bars: Always" for this app only,
    /// so SwiftUI's scroll views and Rune's own are laid out for it. Nothing
    /// is saved. Call it before the first window is made.
    public static func showAlways() {
        let defaults = UserDefaults.standard
        var arguments = defaults.volatileDomain(forName: UserDefaults.argumentDomain)
        arguments[settingKey] = "Always"
        defaults.removeVolatileDomain(forName: UserDefaults.argumentDomain)
        defaults.setVolatileDomain(arguments, forName: UserDefaults.argumentDomain)
    }
}
