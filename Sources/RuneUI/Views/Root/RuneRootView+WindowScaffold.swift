import AppKit
import OSLog
import RuneCore
import RuneSecurity
import SwiftUI

extension RuneRootView {
    var configuredMainSplitContainer: some View {
        mainSplitContainer
            .toolbar {
                ToolbarItemGroup(placement: .navigation) {
                    Button {
                        viewModel.navigateBack()
                    } label: {
                        Image(systemName: "chevron.left")
                    }
                    .help(interfaceLanguage.text(.toolbarBackHelp))
                    .accessibilityLabel(interfaceLanguage.text(.back))
                    .keyboardShortcut(.leftArrow, modifiers: [.command, .option])
                    .disabled(!viewModel.canNavigateBack)

                    Button {
                        viewModel.navigateForward()
                    } label: {
                        Image(systemName: "chevron.right")
                    }
                    .help(interfaceLanguage.text(.toolbarForwardHelp))
                    .accessibilityLabel(interfaceLanguage.text(.forward))
                    .keyboardShortcut(.rightArrow, modifiers: [.command, .option])
                    .disabled(!viewModel.canNavigateForward)

                    Button {
                        viewModel.toggleSidebarVisibility()
                    } label: {
                        Image(systemName: "sidebar.left")
                    }
                    .help(interfaceLanguage.text(viewModel.isSidebarVisible ? .menuHideSidebar : .menuShowSidebar))
                    .accessibilityLabel(interfaceLanguage.text(viewModel.isSidebarVisible ? .menuHideSidebar : .menuShowSidebar))

                    Button {
                        viewModel.toggleDetailPaneVisibility()
                    } label: {
                        Image(systemName: "sidebar.right")
                    }
                    .help(interfaceLanguage.text(viewModel.isDetailPaneVisible ? .menuHideInspector : .menuShowInspector))
                    .accessibilityLabel(interfaceLanguage.text(viewModel.isDetailPaneVisible ? .menuHideInspector : .menuShowInspector))

                    Menu {
                        ForEach(viewModel.contextMenuOptions) { context in
                            Button(context.name) {
                                viewModel.setContext(context)
                            }
                        }
                        if let context = viewModel.state.selectedContext {
                            Divider()
                            Button {
                                viewModel.toggleProductionMark(for: context)
                            } label: {
                                Label(
                                    interfaceLanguage.text(viewModel.isManuallyMarkedProduction(context) ? .contextUnmarkProduction : .contextMarkAsProduction),
                                    systemImage: viewModel.isManuallyMarkedProduction(context) ? "shield.slash" : "exclamationmark.shield"
                                )
                            }
                        }
                    } label: {
                        Text(viewModel.state.selectedContext?.name ?? interfaceLanguage.text(.toolbarNoContext))
                            .runeInterfaceFont(weight: .medium)
                            .lineLimit(1)
                    }
                    .help(viewModel.state.selectedContext?.name ?? interfaceLanguage.text(.toolbarNoContext))

                    Menu {
                        ForEach(namespaceSuggestions, id: \.self) { namespace in
                            Button(namespace) {
                                viewModel.setNamespace(namespace)
                            }
                        }
                        if !manualNamespaceMenuOptions.isEmpty {
                            Divider()
                            Section(interfaceLanguage.text(.manualNamespacesSection)) {
                                ForEach(manualNamespaceMenuOptions, id: \.self) { namespace in
                                    Button {
                                        viewModel.setNamespace(namespace)
                                    } label: {
                                        Label(namespace, systemImage: "square.and.pencil")
                                    }
                                }
                            }
                        }
                        Divider()
                        Button {
                            viewModel.toggleFavoriteNamespace(viewModel.state.selectedNamespace)
                        } label: {
                            Label(
                                interfaceLanguage.text(
                                    viewModel.isFavoriteNamespace(viewModel.state.selectedNamespace)
                                        ? .namespaceRemoveFavorite
                                        : .namespaceFavorite
                                ),
                                systemImage: viewModel.isFavoriteNamespace(viewModel.state.selectedNamespace) ? "star.slash" : "star"
                            )
                        }
                        .disabled(viewModel.state.selectedNamespace.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                        Button(interfaceLanguage.text(.enterNamespaceMenu)) {
                            manualNamespaceInput = viewModel.state.selectedNamespace
                            isManualNamespaceSheetPresented = true
                        }
                    } label: {
                        Text(namespaceMenuTitle)
                            .runeInterfaceFont(weight: .medium)
                            .lineLimit(1)
                    }
                    .help(namespaceMenuTitle)
                }

                ToolbarItemGroup(placement: .primaryAction) {
                    Button {
                        viewModel.refreshCurrentView(debounced: false)
                    } label: {
                        Image(systemName: "arrow.clockwise")
                    }
                    .help(interfaceLanguage.text(.reload))
                    .accessibilityLabel(interfaceLanguage.text(.reload))
                    .keyboardShortcut("r", modifiers: .command)

                    // Shows what a click does, as media controls do: pause
                    // while updates are live, play while they are paused.
                    Button {
                        viewModel.isLiveStatusUpdatesEnabled.toggle()
                    } label: {
                        Image(systemName: viewModel.isLiveStatusUpdatesEnabled ? "pause.circle" : "play.circle")
                    }
                    .help(interfaceLanguage.text(viewModel.isLiveStatusUpdatesEnabled ? .liveStatusUpdatesPauseHelp : .liveStatusUpdatesTurnOnHelp))
                    .accessibilityLabel(interfaceLanguage.text(.liveStatusUpdates))
                    .accessibilityValue(interfaceLanguage.text(viewModel.isLiveStatusUpdatesEnabled ? .logsToggleOn : .logsToggleOff))

                    Button {
                        viewModel.presentCommandPalette()
                    } label: {
                        Image(systemName: "command")
                    }
                    .accessibilityIdentifier("rune.command-palette.open")
                    .help(interfaceLanguage.text(.commandPalette))
                    .accessibilityLabel(interfaceLanguage.text(.commandPalette))
                    .keyboardShortcut("k", modifiers: .command)

                    Button {
                        openSettingsWindow()
                    } label: {
                        Image(systemName: "gearshape")
                    }
                    .help(interfaceLanguage.text(.toolbarSettings))
                    .accessibilityLabel(interfaceLanguage.text(.toolbarSettings))
                    .accessibilityIdentifier("rune.settings.open")
                }
            }
            .toolbarBackground(.visible, for: .windowToolbar)
            .sheet(isPresented: $viewModel.isAuthDoctorSheetPresented, onDismiss: {
                if let action = pendingDoctorDestination {
                    pendingDoctorDestination = nil
                    performAuthDoctorEntryAction(action)
                }
            }) {
                authDoctorSheet
            }
            .sheet(isPresented: commandPalettePresentedBinding) {
                CommandPaletteView(viewModel: viewModel)
            }
            .sheet(isPresented: $isYAMLEditorSheetPresented) {
                yamlManifestEditorSheet()
                    .runePendingWriteConfirmation(
                        isPresented: pendingWriteActionPresentedBinding,
                        title: viewModel.pendingWriteActionTitle,
                        confirmLabel: viewModel.pendingWriteActionConfirmLabel,
                        isDestructive: viewModel.pendingWriteActionIsDestructive,
                        message: viewModel.pendingWriteActionMessage,
                        targetSummary: viewModel.pendingWriteActionTargetSummary,
                        commandPreview: viewModel.pendingWriteActionKubectlCommand,
                        showsCopyCommandAction: !viewModel.pendingWriteActionKubectlCommand.isEmpty,
                        onConfirm: confirmPendingWriteActionFromDialog,
                        onCancel: cancelPendingWriteActionFromDialog,
                        onCopyCommand: viewModel.copyPendingWriteActionKubectlCommand
                    )
            }
            .sheet(item: $selectedAddClusterProvider, onDismiss: {
                addClusterNativeContextRefreshGate.advanceScope()
                isCheckingAddClusterNativeProfiles = false
                viewModel.cancelNativeCloudClusterImport()
            }) { provider in
                addClusterProviderSheet(provider)
            }
            .sheet(isPresented: $isManualNamespaceSheetPresented) {
                manualNamespaceSheet
            }
            .runePendingWriteConfirmation(
                isPresented: rootPendingWriteActionPresentedBinding,
                title: viewModel.pendingWriteActionTitle,
                confirmLabel: viewModel.pendingWriteActionConfirmLabel,
                isDestructive: viewModel.pendingWriteActionIsDestructive,
                message: viewModel.pendingWriteActionMessage,
                targetSummary: viewModel.pendingWriteActionTargetSummary,
                commandPreview: viewModel.pendingWriteActionKubectlCommand,
                showsCopyCommandAction: !viewModel.pendingWriteActionKubectlCommand.isEmpty,
                onConfirm: confirmPendingWriteActionFromDialog,
                onCancel: cancelPendingWriteActionFromDialog,
                onCopyCommand: viewModel.copyPendingWriteActionKubectlCommand
            )
    }

    var resolvedShellVariant: RuneRootShellVariant {
        RuneRootShellVariant.resolved(override: forcedShellVariant)
    }

    var resolvedManifestInlineEditorImplementation: ManifestInlineEditorImplementation {
        ManifestInlineEditorImplementation.resolved(override: forcedManifestInlineEditorImplementation)
    }

    var manualNamespaceSheet: some View {
        return VStack(alignment: .leading, spacing: RuneUILayoutMetrics.dialogSectionSpacing) {
            Text(interfaceLanguage.text(.enterNamespaceTitle))
                .runeText(.title)
                .accessibilityAddTraits(.isHeader)
            Text(interfaceLanguage.text(.enterNamespaceDetail))
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
                .fixedSize(horizontal: false, vertical: true)

            TextField(interfaceLanguage.text(.enterNamespacePlaceholder), text: $manualNamespaceInput)
                .textFieldStyle(RuneControlTextFieldStyle())
                .runeTextInputCursor()

            RuneDialogActionBar {
                Button {
                    isManualNamespaceSheetPresented = false
                } label: {
                    RuneDialogButtonLabel(interfaceLanguage.text(.cancel))
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .keyboardShortcut(.cancelAction)

                Button {
                    viewModel.setNamespace(manualNamespaceInput)
                    isManualNamespaceSheetPresented = false
                } label: {
                    RuneDialogButtonLabel(interfaceLanguage.text(.enterNamespaceUse))
                }
                .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
                .keyboardShortcut(.defaultAction)
                .disabled(manualNamespaceInput.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
            }
        }
        .padding(RuneUILayoutMetrics.dialogContentPadding)
        .frame(width: RuneUILayoutMetrics.compactDialogWidth)
        .runePointerCursor()
    }
}
