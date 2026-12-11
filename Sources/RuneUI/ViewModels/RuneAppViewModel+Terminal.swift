import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func startTerminalSessionInSelectedPod() {
        guard let pod = state.selectedPod else { return }
        startTerminalSession(for: pod)
    }

    public func startTerminalSession(
        for pod: PodSummary,
        container: String? = nil,
        replacingSessionID: String? = nil
    ) {
        guard writeActionsEnabled else {
            state.setError(RuneError.readOnlyMode)
            return
        }
        guard let context = state.selectedContext else { return }

        let kubeConfigSources = state.kubeConfigSources
        let namespace = state.selectedNamespace
        // With several containers and none chosen, the API server refuses
        // the exec; use the one kubectl would (the default-container
        // annotation, else the first) and say so.
        let chosenContainer = Self.normalizedTerminalContainerSelection(container, pod: pod)
        let defaultedContainer = chosenContainer == nil && pod.containerNames.count > 1 ? pod.defaultExecContainerName : nil
        let containerName = chosenContainer ?? defaultedContainer
        if let replacingSessionID {
            // A session kept from before a container was chosen for it has
            // none; reconnecting it to the default container is the same target.
            guard let replaced = state.terminalSessions.first(where: { $0.id == replacingSessionID }),
                  replaced.targets(
                      contextName: context.name,
                      namespace: namespace,
                      podName: pod.name,
                      containerName: replaced.containerName == nil && defaultedContainer != nil ? nil : containerName
                  ) else {
                state.setError(
                    RuneError.invalidInput(
                        message: "The terminal target changed. Open a new shell tab for the current context, namespace, pod, and container."
                    )
                )
                return
            }
        }
        if replacingSessionID == nil,
           let existing = state.terminalSessions.first(where: {
               $0.targets(
                   contextName: context.name,
                   namespace: namespace,
                   podName: pod.name,
                   containerName: containerName
               )
           }) {
            state.selectTerminalSession(id: existing.id)
            terminalSessionInput = ""
            if existing.status == .disconnected || existing.status == .failed {
                startTerminalSession(for: pod, container: containerName, replacingSessionID: existing.id)
            }
            return
        }

        let sessionID = replacingSessionID ?? UUID().uuidString
        let attemptID = UUID()
        terminalSessionAttemptByID[sessionID] = attemptID
        let existingTranscript = replacingSessionID.flatMap { id in
            state.terminalSessions.first(where: { $0.id == id })?.transcript
        } ?? ""
        var initialTranscript = existingTranscript.isEmpty
            ? ""
            : existingTranscript + "\n[rune] Reconnecting to \(pod.name) in \(namespace)...\n"
        if let defaultedContainer {
            initialTranscript += "[rune] Using container \(defaultedContainer) of \(pod.containerNames.joined(separator: ", ")). Choose another in the container menu.\n"
        }
        state.setTerminalSession(
            PodTerminalSession(
                id: sessionID,
                contextName: context.name,
                namespace: namespace,
                podName: pod.name,
                containerName: containerName,
                shell: terminalShellCommand.joined(separator: " "),
                transcript: initialTranscript,
                status: .connecting
            )
        )
        terminalScreenEmulatorBySessionID[sessionID] = TerminalScreenEmulator(
            maxScrollbackLines: UserDefaults.standard.runeTerminalScrollbackLineLimit,
            initialText: initialTranscript
        )
        forgetTerminalInputTracking(sessionID: sessionID)
        terminalSessionInput = ""
        state.selectedSection = .terminal

        if context.name == demoContextName {
            demoTerminalSessionIDs.insert(sessionID)
        } else {
            demoTerminalSessionIDs.remove(sessionID)
        }
        let backend = terminalBackend(forSessionID: sessionID)
        Task {
            do {
                try await backend.startPodTerminalSession(
                    id: sessionID,
                    from: kubeConfigSources,
                    context: context,
                    namespace: namespace,
                    podName: pod.name,
                    container: containerName,
                    shellCommand: terminalShellCommand,
                    onOutput: { [weak self] chunk in
                        Task { @MainActor [weak self] in
                            guard let self,
                                  self.terminalSessionAttemptByID[sessionID] == attemptID else { return }
                            self.enqueueTerminalSessionOutput(id: sessionID, text: chunk)
                        }
                    },
                    onTermination: { [weak self] exitCode in
                        Task { @MainActor [weak self] in
                            guard let self,
                                  self.terminalSessionAttemptByID[sessionID] == attemptID else { return }
                            self.terminalSessionAttemptByID.removeValue(forKey: sessionID)
                            self.enqueueTerminalSessionOutput(
                                id: sessionID,
                                text: "\n[rune] Session ended (exit \(exitCode)).\n"
                            )
                            self.flushTerminalSessionOutput()
                            let status: PodTerminalSessionStatus = exitCode == 0 ? .disconnected : .failed
                            self.state.updateTerminalSessionStatus(id: sessionID, status: status, exitCode: exitCode)
                        }
                    }
                )
                guard terminalSessionAttemptByID[sessionID] == attemptID,
                      state.terminalSessions.contains(where: {
                          $0.id == sessionID
                              && $0.targets(
                                  contextName: context.name,
                                  namespace: namespace,
                                  podName: pod.name,
                                  containerName: containerName
                              )
                      }) else {
                    await backend.stopPodTerminalSession(id: sessionID)
                    return
                }
                state.updateTerminalSessionStatus(id: sessionID, status: .connected)
                enqueueTerminalSessionOutput(
                    id: sessionID,
                    text: "[rune] Connected to \(pod.name) in \(namespace).\n"
                )
            } catch {
                guard terminalSessionAttemptByID[sessionID] == attemptID else { return }
                terminalSessionAttemptByID.removeValue(forKey: sessionID)
                if Self.isBenignCancellationError(error) {
                    return
                }
                let diagnostic = PodTerminalSessionDiagnostic.classify(
                    errorMessage: error.localizedDescription,
                    podName: pod.name,
                    containerName: containerName,
                    shell: terminalShellCommand.joined(separator: " ")
                )
                state.updateTerminalSessionStatus(id: sessionID, status: .failed, diagnostic: diagnostic)
                enqueueTerminalSessionOutput(
                    id: sessionID,
                    text: "\(diagnostic.transcriptMessage)\n[rune] Details: \(error.localizedDescription)\n"
                )
                flushTerminalSessionOutput()
                state.setError(error)
            }
        }
    }

    public nonisolated static func normalizedTerminalContainerSelection(
        _ container: String?,
        pod: PodSummary
    ) -> String? {
        let trimmed = container?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        guard !trimmed.isEmpty else { return nil }
        let containers = pod.containerNames
        guard containers.isEmpty || containers.contains(trimmed) else { return nil }
        return trimmed
    }

    public func sendTerminalSessionInput() {
        guard let session = state.terminalSession else { return }
        guard session.status == .connected else { return }
        let command = terminalSessionInput.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !command.isEmpty else { return }
        terminalSessionInput = ""
        awaitTerminalEcho(of: command, sessionID: session.id)

        Task {
            do {
                try await terminalBackend(forSessionID: session.id).writeToPodTerminalSession(id: session.id, text: command + "\n")
            } catch {
                state.setError(error)
            }
        }
    }

    public func sendTerminalControlSequence(_ text: String) {
        guard let session = state.terminalSession else { return }
        guard session.status == .connected else { return }
        guard !text.isEmpty else { return }
        trackTypedTerminalLine(text, in: session)
        // Full-screen tools ask for application cursor keys; follow the
        // shell's mode as far as its output has been read.
        let text = TerminalKeyEncoding.applyingCursorKeyMode(
            text,
            application: terminalScreenEmulatorBySessionID[session.id]?.applicationCursorKeys ?? false
        )

        Task {
            do {
                try await terminalBackend(forSessionID: session.id).writeToPodTerminalSession(id: session.id, text: text)
            } catch {
                state.setError(error)
            }
        }
    }

    public func resizeTerminalSession(id: String, columns: Int, rows: Int) {
        guard let session = state.terminalSessions.first(where: { $0.id == id }) else { return }
        guard session.status == .connected else { return }

        if terminalScreenEmulatorBySessionID[id] != nil {
            terminalScreenEmulatorBySessionID[id]?.resize(columns: columns, rows: rows)
            pendingTerminalOutputSessionIDs.insert(id)
            scheduleTerminalOutputFlush()
        }

        Task {
            do {
                try await terminalBackend(forSessionID: id).resizePodTerminalSession(id: id, columns: columns, rows: rows)
            } catch {
                state.setError(error)
            }
        }
    }

    func enqueueTerminalSessionOutput(id: String, text: String) {
        guard !text.isEmpty else { return }
        if terminalScreenEmulatorBySessionID[id] == nil {
            let initialText = state.terminalSessions.first(where: { $0.id == id })?.transcript ?? ""
            terminalScreenEmulatorBySessionID[id] = TerminalScreenEmulator(
                maxScrollbackLines: UserDefaults.standard.runeTerminalScrollbackLineLimit,
                initialText: initialText
            )
        }
        // Feed in place: copying the emulator out of the dictionary copied
        // its whole screen and scrollback on every chunk.
        if unechoedTerminalLinesBySessionID[id] == nil {
            terminalScreenEmulatorBySessionID[id]?.feed(text)
        } else {
            feedTerminalOutputConfirmingEchoedLines(text, sessionID: id)
        }
        pendingTerminalOutputSessionIDs.insert(id)
        scheduleTerminalOutputFlush()
    }

    /// Shows pending output at most once per frame interval. A throttle, not
    /// a debounce: steady output still reaches the screen while it streams.
    private func scheduleTerminalOutputFlush() {
        guard terminalOutputFlushTask == nil else { return }
        let flushDelay = terminalOutputFlushNanoseconds
        terminalOutputFlushTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: flushDelay)
            guard let self else { return }
            self.terminalOutputFlushTask = nil
            self.flushTerminalSessionOutput()
        }
    }

    func flushTerminalSessionOutput() {
        guard !pendingTerminalOutputSessionIDs.isEmpty else { return }
        let pending = pendingTerminalOutputSessionIDs
        pendingTerminalOutputSessionIDs.removeAll(keepingCapacity: true)
        for id in pending {
            guard let rendered = terminalScreenEmulatorBySessionID[id]?.renderedText else { continue }
            state.replaceTerminalSessionTranscript(id: id, text: rendered)
        }
    }

    public func applySuggestedTerminalCommand(_ command: String, sendImmediately: Bool = false) {
        let trimmed = command.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }
        terminalSessionInput = trimmed
        if sendImmediately {
            sendTerminalSessionInput()
        }
    }

    public func stopTerminalSession(resetState: Bool = false) {
        guard let session = state.terminalSession else { return }
        let sessionID = session.id
        flushTerminalSessionOutput()
        terminalSessionAttemptByID.removeValue(forKey: sessionID)
        pendingTerminalOutputSessionIDs.remove(sessionID)
        terminalScreenEmulatorBySessionID.removeValue(forKey: sessionID)
        forgetTerminalInputTracking(sessionID: sessionID)
        terminalSessionInput = ""
        if resetState {
            state.setTerminalSession(nil)
        } else {
            guard session.status == .connected || session.status == .connecting else { return }
            state.updateTerminalSessionStatus(id: sessionID, status: .disconnected, exitCode: session.lastExitCode)
        }
        let backend = terminalBackend(forSessionID: sessionID)
        Task {
            await backend.stopPodTerminalSession(id: sessionID)
        }
    }

    func stopAndClearTerminalSessions(contextName: String, namespace: String? = nil) {
        let removed = state.removeTerminalSessions(contextName: contextName, namespace: namespace)
        guard !removed.isEmpty else { return }

        let sessionIDs = removed.map(\.id)
        for sessionID in sessionIDs {
            terminalSessionAttemptByID.removeValue(forKey: sessionID)
            pendingTerminalOutputSessionIDs.remove(sessionID)
            terminalScreenEmulatorBySessionID.removeValue(forKey: sessionID)
            forgetTerminalInputTracking(sessionID: sessionID)
        }
        terminalSessionInput = ""
        let backends = sessionIDs.map { terminalBackend(forSessionID: $0) }
        demoTerminalSessionIDs.subtract(sessionIDs)
        Task {
            for (sessionID, backend) in zip(sessionIDs, backends) {
                await backend.stopPodTerminalSession(id: sessionID)
            }
        }
    }

    public func selectTerminalSession(id: String) {
        state.selectTerminalSession(id: id)
        terminalSessionInput = ""
    }

    public func moveTerminalSession(id: String, onto targetID: String) {
        state.moveTerminalSession(id: id, onto: targetID)
    }

    public func closeTerminalSession(id: String) {
        let wasActive = state.activeTerminalSessionID == id
        guard let closed = state.removeTerminalSession(id: id) else { return }
        let target = ClosedTerminalTarget(
            contextName: closed.contextName,
            namespace: closed.namespace,
            podName: closed.podName,
            containerName: closed.containerName
        )
        recentlyClosedTerminalTargets.removeAll { $0 == target }
        recentlyClosedTerminalTargets.append(target)
        if recentlyClosedTerminalTargets.count > 10 { recentlyClosedTerminalTargets.removeFirst() }

        terminalSessionAttemptByID.removeValue(forKey: id)
        pendingTerminalOutputSessionIDs.remove(id)
        terminalScreenEmulatorBySessionID.removeValue(forKey: id)
        forgetTerminalInputTracking(sessionID: id)
        if wasActive {
            terminalSessionInput = ""
        }
        let backend = terminalBackend(forSessionID: id)
        demoTerminalSessionIDs.remove(id)
        Task {
            await backend.stopPodTerminalSession(id: id)
        }
    }

    // MARK: Command history

    public func clearTerminalCommandHistory() {
        terminalCommandHistory.removeAll()
        saveTerminalCommandHistory()
    }

    /// Applies the limit from Settings; a limit of 0 or history turned off
    /// also drops what was kept.
    public func applyTerminalCommandHistoryLimit() {
        let limit = terminalCommandHistoryLimit
        if limit == 0, !unechoedTerminalLinesBySessionID.isEmpty { unechoedTerminalLinesBySessionID.removeAll() }
        // Runs on every settings change: publish only a real change.
        guard terminalCommandHistory.entries.count > limit else { return }
        terminalCommandHistory.apply(limit: limit)
        saveTerminalCommandHistory()
    }

    private var terminalCommandHistoryLimit: Int {
        terminalCommandHistoryDefaults.runeEffectiveTerminalCommandHistoryLimit
    }

    private func recordTerminalCommand(_ command: String, in session: PodTerminalSession) {
        let limit = terminalCommandHistoryLimit
        guard limit > 0 || !terminalCommandHistory.entries.isEmpty else { return }
        terminalCommandHistory.record(
            command,
            contextName: session.contextName,
            namespace: session.namespace,
            podName: session.podName,
            limit: limit
        )
        saveTerminalCommandHistory()
    }

    /// Follows the keys typed in the terminal so the line can be recorded on
    /// Return. Anything that edits it in ways Rune cannot see (cursor keys,
    /// Tab completion, history recall) leaves it unknown and unrecorded, and
    /// so does anything typed into a full-screen tool.
    private func trackTypedTerminalLine(_ text: String, in session: PodTerminalSession) {
        if terminalScreenEmulatorBySessionID[session.id]?.isUsingAlternateScreen == true {
            typedTerminalLineBySessionID.removeValue(forKey: session.id)
            return
        }
        var line = typedTerminalLineBySessionID[session.id] ?? (text: "", isKnown: true)
        for character in text {
            switch character {
            case "\r", "\n", "\r\n":
                if line.isKnown { awaitTerminalEcho(of: line.text, sessionID: session.id) }
                line = (text: "", isKnown: true)
            case "\u{7F}", "\u{8}":
                if !line.text.isEmpty { line.text.removeLast() }
            case "\u{3}", "\u{15}":
                line = (text: "", isKnown: true)
            default:
                if character.unicodeScalars.allSatisfy({ $0.value >= 0x20 && $0.value != 0x7F }) {
                    line.text.append(character)
                } else {
                    line.isKnown = false
                }
            }
        }
        typedTerminalLineBySessionID[session.id] = line
    }

    /// Holds a line sent to the shell until its echo shows it was a command.
    private func awaitTerminalEcho(of line: String, sessionID: String) {
        guard terminalCommandHistoryLimit > 0,
              !line.trimmingCharacters(in: .whitespaces).isEmpty else { return }
        var lines = unechoedTerminalLinesBySessionID[sessionID] ?? []
        lines.append(UnechoedTerminalLine(text: line, sentAt: .now))
        if lines.count > Self.unechoedTerminalLineLimit { lines.removeFirst() }
        unechoedTerminalLinesBySessionID[sessionID] = lines
    }

    private static let unechoedTerminalLineLimit = 16

    /// How long, and over how many lines of output, a sent line may wait for
    /// its echo. Output already on its way when the line was sent comes
    /// first, so the echo is rarely on the very next line break.
    private static let terminalEchoWait: Duration = .seconds(2)

    private static let terminalEchoLineBreakLimit = 64

    /// Feeds output a line at a time while sent lines wait for their echo.
    /// A shell shows what it was sent before it moves to the next line, so
    /// at a line break a waiting line was echoed if it is the text before
    /// the cursor. It is a command only if a shell prompt stands in front
    /// of it: a line a program asked for ("Token: ") is not one, as it is
    /// not in a shell's own history. Lines sent before a recorded command
    /// were passed by (hidden input, answers to a program) and are dropped,
    /// as is a line that has waited too long.
    private func feedTerminalOutputConfirmingEchoedLines(_ text: String, sessionID id: String) {
        var rest = Substring(text)
        while var waiting = unechoedTerminalLinesBySessionID[id], !waiting.isEmpty,
              let lineBreak = rest.firstIndex(where: { $0 == "\n" || $0 == "\r\n" }) {
            terminalScreenEmulatorBySessionID[id]?.feed(String(rest[..<lineBreak]))
            let emulator = terminalScreenEmulatorBySessionID[id]
            // A line shown without a shell prompt in front of it keeps
            // waiting: typed while a command was still running, the terminal
            // shows it at once and the shell shows it again, at its prompt,
            // when it reads it.
            let command = emulator.flatMap { emulator in
                emulator.isUsingAlternateScreen ? nil : waiting.firstIndex { line in
                    emulator.textPreceding(line.text).map(Self.looksLikeShellPrompt) ?? false
                }
            }
            if let command {
                let line = waiting[command].text
                waiting.removeSubrange(...command)
                if let session = state.terminalSessions.first(where: { $0.id == id }) {
                    recordTerminalCommand(line, in: session)
                }
            } else {
                let now = ContinuousClock.now
                waiting = waiting.compactMap { line in
                    var line = line
                    line.lineBreaksSeen += 1
                    let expired = line.lineBreaksSeen >= Self.terminalEchoLineBreakLimit
                        || line.sentAt.duration(to: now) > Self.terminalEchoWait
                    return expired ? nil : line
                }
            }
            unechoedTerminalLinesBySessionID[id] = waiting.isEmpty ? nil : waiting
            let afterLineBreak = rest.index(after: lineBreak)
            terminalScreenEmulatorBySessionID[id]?.feed(String(rest[lineBreak..<afterLineBreak]))
            rest = rest[afterLineBreak...]
        }
        terminalScreenEmulatorBySessionID[id]?.feed(String(rest))
    }

    /// Whether the text a line was typed after ends like a shell prompt:
    /// `$`, `#` or `%`, as sh, bash, ash and zsh print by default. Rune has
    /// no shell integration inside a pod, so this is how it tells a command
    /// from an answer to a program's question.
    nonisolated static func looksLikeShellPrompt(_ text: String) -> Bool {
        let prompt = text.hasSuffix(" ") ? text.dropLast() : Substring(text)
        guard let last = prompt.last else { return false }
        return last == "$" || last == "#" || last == "%"
    }

    private func forgetTerminalInputTracking(sessionID: String) {
        typedTerminalLineBySessionID.removeValue(forKey: sessionID)
        unechoedTerminalLinesBySessionID.removeValue(forKey: sessionID)
    }

    private func saveTerminalCommandHistory() {
        if terminalCommandHistory.entries.isEmpty {
            terminalCommandHistoryDefaults.removeObject(forKey: RuneSettingsKeys.terminalCommandHistory)
        } else if let data = try? JSONEncoder().encode(terminalCommandHistory) {
            terminalCommandHistoryDefaults.set(data, forKey: RuneSettingsKeys.terminalCommandHistory)
        }
    }

    static func loadTerminalCommandHistory(from defaults: UserDefaults) -> TerminalCommandHistory {
        guard let data = defaults.data(forKey: RuneSettingsKeys.terminalCommandHistory),
              var history = try? JSONDecoder().decode(TerminalCommandHistory.self, from: data) else {
            return TerminalCommandHistory()
        }
        let limit = defaults.runeEffectiveTerminalCommandHistoryLimit
        guard limit > 0 else {
            defaults.removeObject(forKey: RuneSettingsKeys.terminalCommandHistory)
            return TerminalCommandHistory()
        }
        history.apply(limit: limit)
        return history
    }

    /// Reopens the most recently closed shell tab of the current context and
    /// namespace whose pod still exists. False when there is none.
    @discardableResult
    public func reopenLastClosedTerminalSession() -> Bool {
        guard let contextName = state.selectedContext?.name else { return false }
        let namespace = state.selectedNamespace
        // A tab whose pod is not listed stays closed but is kept: the pod
        // list may only be reloading.
        for index in recentlyClosedTerminalTargets.indices.reversed() {
            let target = recentlyClosedTerminalTargets[index]
            guard target.contextName == contextName, target.namespace == namespace,
                  let pod = state.pods.first(where: { $0.name == target.podName && $0.namespace == namespace }) else { continue }
            recentlyClosedTerminalTargets.remove(at: index)
            startTerminalSession(for: pod, container: target.containerName)
            return true
        }
        return false
    }

    func terminalBackend(forSessionID id: String) -> PodTerminalSessionBackend {
        demoTerminalSessionIDs.contains(id) ? demoTerminalBackend : terminalBackend
    }

    public func clearTerminalSessionTranscript() {
        if let id = state.activeTerminalSessionID {
            terminalScreenEmulatorBySessionID[id] = TerminalScreenEmulator(
                maxScrollbackLines: UserDefaults.standard.runeTerminalScrollbackLineLimit
            )
            pendingTerminalOutputSessionIDs.remove(id)
        }
        state.clearTerminalSessionTranscript()
    }
}
