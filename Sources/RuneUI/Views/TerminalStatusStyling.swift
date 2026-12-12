import SwiftUI
import RuneCore

enum TerminalStatusStyling {
    static func title(_ status: PodTerminalSessionStatus, language: RuneLanguage = .current) -> String {
        switch status {
        case .connecting: return language.text(.terminalStatusConnecting)
        case .connected: return language.text(.terminalStatusConnected)
        case .disconnected: return language.text(.terminalStatusDisconnected)
        case .failed: return language.text(.terminalStatusFailed)
        }
    }

    static func title(_ status: PortForwardStatus, language: RuneLanguage = .current) -> String {
        switch status {
        case .starting: return language.text(.portForwardStatusStarting)
        case .active: return language.text(.portForwardStatusActive)
        case .stopped: return language.text(.portForwardStatusStopped)
        case .failed: return language.text(.portForwardStatusFailed)
        }
    }

    static func color(_ status: PodTerminalSessionStatus, palette: RuneThemePalette? = nil) -> Color {
        switch status {
        case .connecting: return RuneSemanticColorRole.warning.color(in: palette)
        case .connected: return RuneSemanticColorRole.success.color(in: palette)
        case .disconnected: return .secondary
        case .failed: return RuneSemanticColorRole.danger.color(in: palette)
        }
    }

    static func color(_ status: PortForwardStatus, palette: RuneThemePalette? = nil) -> Color {
        switch status {
        case .starting: return RuneSemanticColorRole.warning.color(in: palette)
        case .active: return RuneSemanticColorRole.success.color(in: palette)
        case .stopped: return .secondary
        case .failed: return RuneSemanticColorRole.danger.color(in: palette)
        }
    }
}

struct TerminalStatusDot: View {
    let color: Color
    var topPadding: CGFloat = 0

    var body: some View {
        RuneStatusDot(color)
            .padding(.top, topPadding)
    }
}
