import AppKit
import OSLog
import RuneCore
import RuneUI
import SwiftUI

private enum RuneWindowLifecycle {
    /// The menu item's title in every language, so the lookup still finds it
    /// when the menu was built before a language change.
    static var openMainWindowCommandTitles: Set<String> {
        Set(RuneLanguage.allCases.map { $0.text(.menuShowRuneWindow) })
    }
    static let initialWindowGraceAttempts = 40
    static let maximumOpenAttempts = 60
}

private struct RuneMainWindowCommands: Commands {
    let openMainWindowTitle: String
    @Environment(\.openWindow) private var openWindow

    var body: some Commands {
        // Rune has one main window. Every window of the group would share the
        // one view model and mirror the others, so this brings the window
        // forward and opens it only when there is none.
        CommandGroup(replacing: .newItem) {
            Button(openMainWindowTitle) {
                if !RuneMainWindow.presentIfPresent() {
                    openWindow(id: RuneApplicationIdentifiers.mainWindowScene)
                }
            }
            .keyboardShortcut("n", modifiers: .command)
        }
    }
}

@MainActor
private enum RuneMainWindow {
    static let title = "Rune"

    static var policyWindows: [RuneWindowPresentationPolicy.Window] {
        NSApp.windows.map(RuneWindowPresentationPolicy.Window.init)
    }

    /// Presents the main window as on launch; false when there is none yet.
    @discardableResult
    static func presentIfPresent() -> Bool {
        let action = RuneWindowPresentationPolicy.launch(windows: policyWindows, title: title)
        if case .openMainWindow = action { return false }
        perform(action)
        return true
    }

    static func perform(_ action: RuneWindowPresentationPolicy.Action) {
        let windows = NSApp.windows
        switch action {
        case .none, .openMainWindow:
            return
        case .deminiaturize(let index):
            // Deminiaturizing is the whole restore; ordering the window out
            // or moving it while it animates back leaves it unreachable.
            NSApp.activate()
            windows[index].deminiaturize(nil)
        case .makeKey(let index):
            NSApp.activate()
            windows[index].makeKeyAndOrderFront(nil)
        case .moveToActiveSpace(let index):
            let window = windows[index]
            let behavior = window.collectionBehavior
            window.collectionBehavior.insert(.moveToActiveSpace)
            NSApp.activate()
            window.makeKeyAndOrderFront(nil)
            window.collectionBehavior = behavior
        }
    }
}

@MainActor
private final class RuneAppDelegate: NSObject, NSApplicationDelegate {
    private var didScheduleActivation = false
    private var didFinishRestoringWindows = false
    private var windowRecoveryTask: Task<Void, Never>?
    private var windowRecoveryGeneration: UInt = 0

    override init() {
        super.init()
        NotificationCenter.default.addObserver(
            self,
            selector: #selector(applicationDidFinishRestoringWindows(_:)),
            name: NSApplication.didFinishRestoringWindowsNotification,
            object: nil
        )
    }

    func applicationWillFinishLaunching(_ notification: Notification) {
        // A tab's "+" opens another window of the group, which would mirror
        // the main window.
        NSWindow.allowsAutomaticWindowTabbing = false
    }

    func applicationDidFinishLaunching(_ notification: Notification) {
        NSApp.setActivationPolicy(.regular)
        scheduleForegroundActivation(reason: "didFinishLaunching")
        if didFinishRestoringWindows {
            scheduleMainWindowRecovery(allowsInitialWindowGrace: true)
        } else {
            // A LaunchServices `-F` start can finish without replaying the
            // restoration notification to a newly constructed SwiftUI delegate.
            // Give AppKit's normal restoration path first chance, then open the
            // main scene through SwiftUI's native OpenWindowAction.
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.5) { [weak self] in
                guard let self, !didFinishRestoringWindows else { return }
                didFinishRestoringWindows = true
                RuneLoggers.app.debug("window restoration completion inferred after launch")
                scheduleMainWindowRecovery(allowsInitialWindowGrace: true)
            }
        }
    }

    func applicationDidBecomeActive(_ notification: Notification) {
        scheduleForegroundActivation(reason: "didBecomeActive")
        // Activation (Cmd-Tab, Dock click, clicking a window) leaves windows
        // as they are; only an app with no main window gets one.
        guard didFinishRestoringWindows else { return }
        if case .openMainWindow = RuneWindowPresentationPolicy.activate(windows: policyWindows, title: mainWindowTitle) {
            scheduleMainWindowRecovery(allowsInitialWindowGrace: false)
        }
    }

    func applicationShouldHandleReopen(
        _ sender: NSApplication,
        hasVisibleWindows flag: Bool
    ) -> Bool {
        let action = RuneWindowPresentationPolicy.reopen(windows: policyWindows, title: mainWindowTitle)
        if case .openMainWindow = action {
            scheduleMainWindowRecovery(allowsInitialWindowGrace: false)
        } else {
            perform(action)
        }
        return false
    }

    @objc
    private func applicationDidFinishRestoringWindows(_ notification: Notification) {
        didFinishRestoringWindows = true
        scheduleForegroundActivation(reason: "didFinishRestoringWindows")
        scheduleMainWindowRecovery(allowsInitialWindowGrace: true)
    }

    private func scheduleForegroundActivation(reason: String) {
        guard !didScheduleActivation else { return }
        didScheduleActivation = true

        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            presentMainWindowIfPresent()

            RuneLoggers.app.debug(
                "activated reason=\(reason, privacy: .public) windows=\(NSApp.windows.count, privacy: .public) keyWindow=\(NSApp.keyWindow?.title ?? "nil", privacy: .private)"
            )
        }
    }

    private func scheduleMainWindowRecovery(allowsInitialWindowGrace: Bool) {
        if presentMainWindowIfPresent() { return }
        if windowRecoveryTask != nil {
            guard !allowsInitialWindowGrace else { return }
            windowRecoveryTask?.cancel()
            windowRecoveryTask = nil
        }

        windowRecoveryGeneration &+= 1
        let generation = windowRecoveryGeneration
        windowRecoveryTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer {
                if windowRecoveryGeneration == generation {
                    windowRecoveryTask = nil
                }
            }

            try? await Task.sleep(for: .milliseconds(100))
            guard didFinishRestoringWindows, !Task.isCancelled else { return }

            // WindowGroup creates its first window asynchronously. Give that
            // native path time to materialize before requesting a recovery
            // window, otherwise cold launch can create two main windows.
            if allowsInitialWindowGrace {
                for _ in 0..<RuneWindowLifecycle.initialWindowGraceAttempts {
                    guard !Task.isCancelled else { return }
                    if presentMainWindowIfPresent() { return }
                    try? await Task.sleep(for: .milliseconds(50))
                }
            }

            var didRequestWindow = false
            for _ in 0..<RuneWindowLifecycle.maximumOpenAttempts {
                guard !Task.isCancelled else { return }
                if presentMainWindowIfPresent() { return }
                if !didRequestWindow,
                   let item = menuItem(
                       titledAnyOf: RuneWindowLifecycle.openMainWindowCommandTitles,
                       in: NSApp.mainMenu
                   ), let action = item.action,
                   NSApp.sendAction(action, to: item.target, from: item) {
                    didRequestWindow = true
                }
                try? await Task.sleep(for: .milliseconds(50))
            }
            RuneLoggers.app.error("main window could not be opened after launch")
        }
    }

    private let mainWindowTitle = RuneMainWindow.title

    private var policyWindows: [RuneWindowPresentationPolicy.Window] {
        RuneMainWindow.policyWindows
    }

    @discardableResult
    private func presentMainWindowIfPresent() -> Bool {
        RuneMainWindow.presentIfPresent()
    }

    private func perform(_ action: RuneWindowPresentationPolicy.Action) {
        RuneMainWindow.perform(action)
    }

    private func menuItem(titledAnyOf titles: Set<String>, in menu: NSMenu?) -> NSMenuItem? {
        guard let menu else { return nil }
        for item in menu.items {
            if titles.contains(item.title) { return item }
            if let match = menuItem(titledAnyOf: titles, in: item.submenu) { return match }
        }
        return nil
    }
}

@main
struct RuneApplication: App {

    @NSApplicationDelegateAdaptor(RuneAppDelegate.self) private var appDelegate
    @StateObject private var viewModel: RuneAppViewModel
    // Read so the menu bar is rebuilt when the interface language changes.
    @AppStorage(RuneSettingsKeys.interfaceLanguage) private var interfaceLanguageRaw = RuneSettingsKeys.interfaceLanguageDefault

    private var language: RuneLanguage {
        RuneLanguage.resolved(interfaceLanguageRaw)
    }

    init() {
        RuneSettingsKeys.registerDefaults()
        RuneLanguage.registerSystemDefault()
        RuneLaunchEnvironment.applyProcessOverrides()
        RuneScrollBars.showAlways()
        _viewModel = StateObject(
            wrappedValue: RuneAppViewModel(
                terminalBackend: RuneDebugShell.fromEnvironment(),
                contextPreferences: FileBackedContextPreferencesStore.applicationSupportStore(),
                lastAppStateStore: JSONLastAppStateStore(),
                terminalWorkspaceStateStore: JSONTerminalWorkspaceStateStore()
            )
        )
    }

    var body: some Scene {
        WindowGroup("Rune", id: RuneApplicationIdentifiers.mainWindowScene) {
            RuneRootView(viewModel: viewModel)
                .frame(
                    minWidth: RuneWindowLayoutDefaults.minimumWidth,
                    minHeight: RuneWindowLayoutDefaults.minimumHeight
                )
                .userActivity(RuneApplicationIdentifiers.openActivityType) { activity in
                    activity.title = "Rune"
                    activity.isEligibleForSearch = true
                }
        }
        Settings {
            RunePreferencesView()
        }
        .commands {
            RuneMainWindowCommands(openMainWindowTitle: language.text(.menuShowRuneWindow))

            // Not "Rune": the application menu already has that name, and a
            // second menu with it sat between View and Window.
            CommandMenu(language.text(.menuCluster)) {
                Button(language.text(.menuImportKubeconfig)) {
                    viewModel.importKubeConfig()
                }

                Button(language.text(.menuPasteKubeconfig)) {
                    viewModel.importKubeConfigFromPasteboard()
                }

                Divider()

                Button(language.text(.commandPalette)) {
                    viewModel.presentCommandPalette()
                }
                .keyboardShortcut("k", modifiers: .command)

                Button(language.text(.reload)) {
                    viewModel.refreshCurrentView(debounced: false)
                }
                .keyboardShortcut("r", modifiers: .command)

                Divider()

                Button(language.text(.menuRunAuthDoctor), systemImage: "stethoscope") {
                    viewModel.isAuthDoctorSheetPresented = true
                    viewModel.runAuthDoctor()
                }
                .disabled(viewModel.isAuthDoctorSheetPresented)

                Button(language.text(.menuLoadDemoCluster)) {
                    viewModel.loadDemoCluster()
                }

                Button(language.text(.menuResetDemoCluster)) {
                    viewModel.resetDemoCluster()
                }

                Divider()

                Button(language.text(viewModel.state.isReadOnlyMode ? .menuDisableReadOnlyMode : .menuEnableReadOnlyMode)) {
                    viewModel.setReadOnlyMode(!viewModel.state.isReadOnlyMode)
                }
            }

            CommandMenu(language.text(.sidebarSections)) {
                ForEach(RuneSection.allCases) { section in
                    Button(section.displayTitle(in: language)) {
                        viewModel.setSection(section)
                    }
                    .keyboardShortcut(KeyEquivalent(section.commandShortcut), modifiers: .command)
                }
            }

            // These belong in the system's View menu; a `CommandMenu` named
            // "View" would add a second one beside it.
            CommandGroup(before: .toolbar) {
                Button(language.text(.back)) {
                    viewModel.navigateBack()
                }
                .keyboardShortcut(.leftArrow, modifiers: [.command, .option])
                .disabled(!viewModel.canNavigateBack)

                Button(language.text(.forward)) {
                    viewModel.navigateForward()
                }
                .keyboardShortcut(.rightArrow, modifiers: [.command, .option])
                .disabled(!viewModel.canNavigateForward)

                Divider()

                Button(language.text(viewModel.isSidebarVisible ? .menuHideSidebar : .menuShowSidebar)) {
                    viewModel.toggleSidebarVisibility()
                }
                .keyboardShortcut("b", modifiers: .command)

                Button(language.text(viewModel.isDetailPaneVisible ? .menuHideInspector : .menuShowInspector)) {
                    viewModel.toggleDetailPaneVisibility()
                }
                .keyboardShortcut("b", modifiers: [.command, .shift])

                Divider()
            }
        }
    }
}
