import AppKit
import Foundation
import RuneCore
import RuneDiagnostics
import RuneExport
import RuneKube
import RuneSecurity
import RuneStore

extension RuneAppViewModel {
    public func saveCurrentLogs() {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = currentLogsExportPayload(timestamp: timestamp) else { return }
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentLogsToExportFolder(openAfterSave: Bool) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = currentLogsExportPayload(timestamp: timestamp) else { return }
            let savedURL = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .plainText,
                openAfterSave: openAfterSave
            )
            clearRecoveredExportError()
            state.setInfoNotice(
                title: RuneLanguage.current.text(.exportLogsSavedTitle),
                message: RuneLanguage.current.text(.exportSavedToDefaultFolder, ["file": savedURL.lastPathComponent]),
                savedFileURL: savedURL
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    struct LogExportPayload {
        let data: Data
        let suggestedName: String
        let allowedFileTypes: [String]
    }

    public func openSavedLogFile(_ url: URL) {
        do {
            try configuredExporter.openSavedFile(url, kind: .plainText)
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func openSavedLogFolder(_ url: URL) {
        do {
            try configuredExporter.openSavedFolder(for: url)
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    private func currentLogsExportPayload(timestamp: String) -> LogExportPayload? {
        switch state.selectedWorkloadKind {
        case .pod:
            guard let pod = state.selectedPod else { return nil }
            return LogExportPayload(
                data: Data(state.podLogs.utf8),
                suggestedName: "pod-\(pod.name)-logs-\(timestamp).log",
                allowedFileTypes: ["log", "txt"]
            )
        case .service:
            guard let service = state.selectedService else { return nil }
            return LogExportPayload(
                data: Data(state.unifiedServiceLogs.utf8),
                suggestedName: "service-\(service.name)-unified-logs-\(timestamp).log",
                allowedFileTypes: ["log", "txt"]
            )
        case .deployment:
            guard let deployment = state.selectedDeployment else { return nil }
            return LogExportPayload(
                data: Data(state.unifiedServiceLogs.utf8),
                suggestedName: "deployment-\(deployment.name)-unified-logs-\(timestamp).log",
                allowedFileTypes: ["log", "txt"]
            )
        case .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return nil
        }
    }

    public func saveActiveTerminalTranscript() {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = activeTerminalTranscriptExportPayload(timestamp: timestamp) else { return }
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveActiveTerminalTranscriptToExportFolder(openAfterSave: Bool) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = activeTerminalTranscriptExportPayload(timestamp: timestamp) else { return }
            let savedURL = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .plainText,
                openAfterSave: openAfterSave
            )
            clearRecoveredExportError()
            state.setInfoNotice(
                title: RuneLanguage.current.text(.exportTranscriptSavedTitle),
                message: RuneLanguage.current.text(.exportSavedToDefaultFolder, ["file": savedURL.lastPathComponent]),
                savedFileURL: savedURL
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveAllTerminalTranscriptsZip() {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = try allTerminalTranscriptsZipExportPayload(timestamp: timestamp) else { return }
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveAllTerminalTranscriptsZipToExportFolder(openAfterSave: Bool) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = try allTerminalTranscriptsZipExportPayload(timestamp: timestamp) else { return }
            _ = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .archive,
                openAfterSave: openAfterSave
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    /// Output still waiting for its flush is written out first, so a save
    /// holds everything the shell printed up to the click.
    private func activeTerminalTranscriptExportPayload(timestamp: String) -> LogExportPayload? {
        flushTerminalSessionOutput()
        guard let session = state.terminalSession,
              !session.transcript.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        else { return nil }

        return LogExportPayload(
            data: Self.terminalTranscriptData(session: session, generatedAt: timestamp),
            suggestedName: "terminal-\(Self.filenameComponent(session.namespace))-\(Self.filenameComponent(session.podName))-transcript-\(timestamp).log",
            allowedFileTypes: ["log", "txt"]
        )
    }

    private func allTerminalTranscriptsZipExportPayload(timestamp: String) throws -> LogExportPayload? {
        flushTerminalSessionOutput()
        let sessions = state.terminalSessions.filter {
            !$0.transcript.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        }
        guard !sessions.isEmpty else { return nil }

        return LogExportPayload(
            data: try Self.terminalTranscriptArchiveData(sessions: sessions, generatedAt: timestamp),
            suggestedName: "terminal-transcripts-\(timestamp).zip",
            allowedFileTypes: ["zip"]
        )
    }

    nonisolated public static func terminalTranscriptArchiveData(
        sessions: [PodTerminalSession],
        generatedAt: String
    ) throws -> Data {
        let nonEmptySessions = sessions.filter {
            !$0.transcript.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        }
        var entries: [ZipArchiveEntry] = [
            ZipArchiveEntry(
                path: "terminal-transcripts/README.txt",
                data: Data("Rune terminal transcript export\nGenerated: \(generatedAt)\nSessions: \(nonEmptySessions.count)\n".utf8)
            )
        ]

        for (index, session) in nonEmptySessions.enumerated() {
            let path = [
                "terminal-transcripts",
                "session-\(index + 1)-\(filenameComponent(session.namespace))-\(filenameComponent(session.podName))-\(generatedAt).log"
            ].joined(separator: "/")
            entries.append(
                ZipArchiveEntry(
                    path: path,
                    data: terminalTranscriptData(session: session, generatedAt: generatedAt)
                )
            )
        }

        return try ZipArchiveBuilder.build(entries: entries)
    }

    nonisolated private static func terminalTranscriptData(
        session: PodTerminalSession,
        generatedAt: String
    ) -> Data {
        var lines = [
            "Rune terminal transcript",
            "Generated: \(generatedAt)",
            "Context: \(session.contextName)",
            "Namespace: \(session.namespace)",
            "Pod: \(session.podName)",
            "Shell: \(session.shell)",
            "Status: \(session.status.rawValue)"
        ]
        if let lastExitCode = session.lastExitCode {
            lines.append("Exit Code: \(lastExitCode)")
        }
        lines.append("")
        lines.append("Transcript:")
        lines.append(session.transcript)
        return Data(lines.joined(separator: "\n").utf8)
    }

    nonisolated private static func filenameComponent(_ value: String) -> String {
        let allowed = CharacterSet.alphanumerics.union(CharacterSet(charactersIn: "-_."))
        let sanitizedScalars = value.unicodeScalars.map { scalar in
            allowed.contains(scalar) ? Character(scalar) : "-"
        }
        let sanitized = String(sanitizedScalars)
            .trimmingCharacters(in: CharacterSet(charactersIn: "-_."))
        return sanitized.isEmpty ? "item" : sanitized
    }

    public func saveCurrentLogsZip() {
        saveCurrentLogsZip(limitToSelectedPods: true)
    }

    public func saveCurrentLogsZipToExportFolder(openAfterSave: Bool) {
        saveCurrentLogsZip(limitToSelectedPods: true, configuredOpenAfterSave: openAfterSave)
    }

    public func saveAllPodsLogsZip() {
        saveCurrentLogsZip(limitToSelectedPods: false)
    }

    public func saveAllPodsLogsZipToExportFolder(openAfterSave: Bool) {
        saveCurrentLogsZip(limitToSelectedPods: false, configuredOpenAfterSave: openAfterSave)
    }

    public func saveVisibleLogsZip(visibleText: String) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = try visibleLogsZipExportPayload(visibleText: visibleText, timestamp: timestamp) else { return }
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveVisibleLogsZipToExportFolder(visibleText: String, openAfterSave: Bool) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = try visibleLogsZipExportPayload(visibleText: visibleText, timestamp: timestamp) else { return }
            _ = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .archive,
                openAfterSave: openAfterSave
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    private func visibleLogsZipExportPayload(visibleText: String, timestamp: String) throws -> LogExportPayload? {
        switch state.selectedWorkloadKind {
        case .pod:
            guard let pod = state.selectedPod else { return nil }
            let data = try LogArchiveBuilder.buildZip(
                mergedText: visibleText,
                podNames: [pod.name],
                baseName: "pod-\(pod.name)-visible-logs",
                generatedAt: timestamp,
                metadata: logArchiveMetadata(
                    context: state.selectedContext,
                    namespace: state.selectedNamespace,
                    workloadKind: "pod",
                    workloadName: pod.name,
                    selectedPods: [pod.name],
                    scope: "visible",
                    generatedAt: timestamp,
                    previous: includePreviousLogs
                )
            )
            return LogExportPayload(
                data: data,
                suggestedName: "pod-\(pod.name)-visible-logs-\(timestamp).zip",
                allowedFileTypes: ["zip"]
            )
        case .service:
            guard let service = state.selectedService else { return nil }
            let data = try LogArchiveBuilder.buildZip(
                mergedText: visibleText,
                podNames: state.unifiedServiceLogPods,
                baseName: "service-\(service.name)-visible-logs",
                generatedAt: timestamp,
                metadata: logArchiveMetadata(
                    context: state.selectedContext,
                    namespace: state.selectedNamespace,
                    workloadKind: "service",
                    workloadName: service.name,
                    selectedPods: state.unifiedServiceLogPods,
                    scope: "visible",
                    generatedAt: timestamp,
                    previous: includePreviousLogs
                )
            )
            return LogExportPayload(
                data: data,
                suggestedName: "service-\(service.name)-visible-logs-\(timestamp).zip",
                allowedFileTypes: ["zip"]
            )
        case .deployment:
            guard let deployment = state.selectedDeployment else { return nil }
            let data = try LogArchiveBuilder.buildZip(
                mergedText: visibleText,
                podNames: state.unifiedServiceLogPods,
                baseName: "deployment-\(deployment.name)-visible-logs",
                generatedAt: timestamp,
                metadata: logArchiveMetadata(
                    context: state.selectedContext,
                    namespace: state.selectedNamespace,
                    workloadKind: "deployment",
                    workloadName: deployment.name,
                    selectedPods: state.unifiedServiceLogPods,
                    scope: "visible",
                    generatedAt: timestamp,
                    previous: includePreviousLogs
                )
            )
            return LogExportPayload(
                data: data,
                suggestedName: "deployment-\(deployment.name)-visible-logs-\(timestamp).zip",
                allowedFileTypes: ["zip"]
            )
        case .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return nil
        }
    }

    private func saveArchivePayload(_ payload: LogExportPayload, configuredOpenAfterSave: Bool?) throws {
        if let configuredOpenAfterSave {
            _ = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .archive,
                openAfterSave: configuredOpenAfterSave
            )
        } else {
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        }
    }

    private func saveCurrentLogsZip(limitToSelectedPods: Bool, configuredOpenAfterSave: Bool? = nil) {
        guard let context = state.selectedContext else { return }
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace
        let kind = state.selectedWorkloadKind
        let previous = includePreviousLogs
        let pod = state.selectedPod
        let service = state.selectedService
        let deployment = state.selectedDeployment

        state.isLoadingLogs = true
        Task { [weak self] in
            guard let self else { return }
            defer { self.state.isLoadingLogs = false }
            do {
                let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
                switch kind {
                case .pod:
                    guard let pod else { return }
                    let data = try await self.fullPodLogsZipData(
                        pods: [pod],
                        sources: sources,
                        context: context,
                        namespace: namespace,
                        baseName: "pod-\(pod.name)-full-logs",
                        generatedAt: timestamp,
                        previous: previous,
                        metadata: self.logArchiveMetadata(
                            context: context,
                            namespace: namespace,
                            workloadKind: "pod",
                            workloadName: pod.name,
                            selectedPods: [pod.name],
                            scope: "full",
                            generatedAt: timestamp,
                            previous: previous
                        )
                    )
                    try self.saveArchivePayload(
                        LogExportPayload(
                            data: data,
                            suggestedName: "pod-\(pod.name)-full-logs-\(timestamp).zip",
                            allowedFileTypes: ["zip"]
                        ),
                        configuredOpenAfterSave: configuredOpenAfterSave
                    )
                case .service:
                    guard let service else { return }
                    let unified = try await self.kubeClient.unifiedLogsForService(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        service: service,
                        filter: .all,
                        previous: previous,
                        showTimestamps: UserDefaults.standard.runeLogsShowTimestamps
                    )
                    let scoped = limitToSelectedPods
                        ? self.scopedUnifiedLogResult(mergedText: unified.mergedText, podNames: unified.podNames)
                        : (mergedText: unified.mergedText, podNames: unified.podNames)
                    let data = try LogArchiveBuilder.buildZip(
                        mergedText: scoped.mergedText,
                        podNames: scoped.podNames,
                        baseName: "service-\(service.name)-full-logs",
                        generatedAt: timestamp,
                        metadata: self.logArchiveMetadata(
                            context: context,
                            namespace: namespace,
                            workloadKind: "service",
                            workloadName: service.name,
                            selectedPods: scoped.podNames,
                            scope: limitToSelectedPods ? "selected" : "full",
                            generatedAt: timestamp,
                            previous: previous
                        )
                    )
                    try self.saveArchivePayload(
                        LogExportPayload(
                            data: data,
                            suggestedName: "service-\(service.name)-full-logs-\(timestamp).zip",
                            allowedFileTypes: ["zip"]
                        ),
                        configuredOpenAfterSave: configuredOpenAfterSave
                    )
                case .deployment:
                    guard let deployment else { return }
                    let unified = try await self.kubeClient.unifiedLogsForDeployment(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        deployment: deployment,
                        filter: .all,
                        previous: previous,
                        showTimestamps: UserDefaults.standard.runeLogsShowTimestamps
                    )
                    let scoped = limitToSelectedPods
                        ? self.scopedUnifiedLogResult(mergedText: unified.mergedText, podNames: unified.podNames)
                        : (mergedText: unified.mergedText, podNames: unified.podNames)
                    let data = try LogArchiveBuilder.buildZip(
                        mergedText: scoped.mergedText,
                        podNames: scoped.podNames,
                        baseName: "deployment-\(deployment.name)-full-logs",
                        generatedAt: timestamp,
                        metadata: self.logArchiveMetadata(
                            context: context,
                            namespace: namespace,
                            workloadKind: "deployment",
                            workloadName: deployment.name,
                            selectedPods: scoped.podNames,
                            scope: limitToSelectedPods ? "selected" : "full",
                            generatedAt: timestamp,
                            previous: previous
                        )
                    )
                    try self.saveArchivePayload(
                        LogExportPayload(
                            data: data,
                            suggestedName: "deployment-\(deployment.name)-full-logs-\(timestamp).zip",
                            allowedFileTypes: ["zip"]
                        ),
                        configuredOpenAfterSave: configuredOpenAfterSave
                    )
                case .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
                    return
                }
            } catch {
                self.setExportErrorUnlessCancelled(error)
            }
        }
    }

    public func saveSelectedPodLogsZip() {
        saveSelectedPodLogsZip(configuredOpenAfterSave: nil)
    }

    public func saveSelectedPodLogsZipToExportFolder(openAfterSave: Bool) {
        saveSelectedPodLogsZip(configuredOpenAfterSave: openAfterSave)
    }

    private func saveSelectedPodLogsZip(configuredOpenAfterSave: Bool?) {
        let pods = selectedPodsForBulkActions
        guard !pods.isEmpty, let context = state.selectedContext else { return }
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace
        let previous = includePreviousLogs

        state.isLoadingLogs = true
        Task { [weak self] in
            guard let self else { return }
            defer { self.state.isLoadingLogs = false }
            do {
                let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
                let data = try await self.fullPodLogsZipData(
                    pods: pods,
                    sources: sources,
                    context: context,
                    namespace: namespace,
                    baseName: "selected-pod-full-logs",
                    generatedAt: timestamp,
                    previous: previous,
                    metadata: self.logArchiveMetadata(
                        context: context,
                        namespace: namespace,
                        workloadKind: "pod",
                        workloadName: "selected-pods",
                        selectedPods: pods.map(\.name),
                        scope: "selected",
                        generatedAt: timestamp,
                        previous: previous
                    )
                )
                try self.saveArchivePayload(
                    LogExportPayload(
                        data: data,
                        suggestedName: "selected-pod-full-logs-\(timestamp).zip",
                        allowedFileTypes: ["zip"]
                    ),
                    configuredOpenAfterSave: configuredOpenAfterSave
                )
            } catch {
                self.setExportErrorUnlessCancelled(error)
            }
        }
    }

    func fullPodLogsZipData(
        pods: [PodSummary],
        sources: [KubeConfigSource],
        context: KubeContext,
        namespace: String,
        baseName: String,
        generatedAt: String,
        previous: Bool,
        metadata: LogArchiveMetadata? = nil
    ) async throws -> Data {
        var records: [PodLogArchiveRecord] = []
        var failures: [(podName: String, containerName: String?, error: Error)] = []
        var successfulFetches = 0

        for pod in pods {
            let containers: [String?] = pod.logContainerNames.isEmpty ? [nil] : pod.logContainerNames.map { Optional($0) }
            for container in containers {
                do {
                    let logs = try await kubeClient.podLogs(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        podName: pod.name,
                        container: container,
                        filter: .all,
                        previous: previous,
                        showTimestamps: UserDefaults.standard.runeLogsShowTimestamps
                    )
                    successfulFetches += 1
                    records.append(
                        PodLogArchiveRecord(
                            podName: pod.name,
                            containerName: container,
                            logs: logs
                        )
                    )
                } catch {
                    if error is CancellationError {
                        throw error
                    }
                    failures.append((pod.name, container, error))
                }
            }
        }

        if successfulFetches == 0, let firstFailure = failures.first {
            throw firstFailure.error
        }
        records.append(contentsOf: failures.map { failure in
            let containerName = failure.containerName ?? "default"
            return PodLogArchiveRecord(
                podName: failure.podName,
                containerName: failure.containerName,
                logs: "⚠ Logs unavailable for container \(containerName): \(failure.error.localizedDescription)"
            )
        })

        return try LogArchiveBuilder.buildPodContainerZip(
            records: records,
            baseName: baseName,
            generatedAt: generatedAt,
            metadata: metadata
        )
    }

    private func logArchiveMetadata(
        context: KubeContext?,
        namespace: String,
        workloadKind: String,
        workloadName: String,
        selectedPods: [String],
        scope: String,
        generatedAt: String,
        previous: Bool
    ) -> LogArchiveMetadata? {
        guard let context else { return nil }
        return LogArchiveMetadata(
            context: context.name,
            namespace: namespace,
            workloadKind: workloadKind,
            workloadName: workloadName,
            selectedPods: selectedPods,
            timeWindow: selectedLogPreset.id,
            previous: previous,
            tail: isLogTailModeEnabled,
            exportedAt: generatedAt,
            scope: scope
        )
    }

    func scopedUnifiedLogResult(
        mergedText: String,
        podNames: [String]
    ) -> (mergedText: String, podNames: [String]) {
        Self.scopedUnifiedLogResult(
            mergedText: mergedText,
            podNames: podNames,
            selectedPodNames: Set(selectedPodsForBulkActions.map(\.name))
        )
    }

    public static func scopedUnifiedLogResult(
        mergedText: String,
        podNames: [String],
        selectedPodNames: Set<String>
    ) -> (mergedText: String, podNames: [String]) {
        let selectedNames = selectedPodNames
        guard !selectedNames.isEmpty else {
            return (mergedText, podNames)
        }

        let scopedPodNames = podNames.filter { selectedNames.contains($0) }.sorted()
        guard !scopedPodNames.isEmpty else {
            return (mergedText, podNames)
        }

        let scopedNames = Set(scopedPodNames)
        var output = String()
        output.reserveCapacity(min(mergedText.utf8.count, 1_048_576))
        var wroteLine = false

        for line in mergedText.split(separator: "\n", omittingEmptySubsequences: false) {
            guard line.first == "[",
                  let close = line.firstIndex(of: "]"),
                  scopedNames.contains(String(line[line.index(after: line.startIndex)..<close]))
            else { continue }

            if wroteLine {
                output.append("\n")
            }
            output.append(contentsOf: line)
            wroteLine = true
        }

        return (output, scopedPodNames)
    }

    public func saveSelectedPodYAMLZip() {
        let pods = selectedPodsForBulkActions
        guard !pods.isEmpty, let context = state.selectedContext else { return }
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace

        state.isLoadingResourceDetails = true
        Task { [weak self] in
            guard let self else { return }
            defer { self.state.isLoadingResourceDetails = false }
            do {
                let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
                var entries: [ZipArchiveEntry] = []

                for pod in pods {
                    let yaml = try await self.kubeClient.resourceYAML(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        kind: .pod,
                        name: pod.name
                    )
                    entries.append(ZipArchiveEntry(
                        path: "selected-pod-yaml/pods/\(pod.name)-\(timestamp).yaml",
                        data: Data(yaml.utf8)
                    ))
                }

                let data = try ZipArchiveBuilder.build(entries: entries)
                _ = try self.exporter.save(
                    data: data,
                    suggestedName: "selected-pod-yaml-\(timestamp).zip",
                    allowedFileTypes: ["zip"]
                )
            } catch {
                self.setExportErrorUnlessCancelled(error)
            }
        }
    }

    public func saveDeploymentPodYAMLZip() {
        guard let deployment = state.selectedDeployment, let context = state.selectedContext else { return }
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace

        state.isLoadingResourceDetails = true
        Task { [weak self] in
            guard let self else { return }
            defer { self.state.isLoadingResourceDetails = false }
            do {
                let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
                let pods = try await self.kubeClient.podsForDeployment(
                    from: sources,
                    context: context,
                    namespace: namespace,
                    deployment: deployment
                )
                var entries: [ZipArchiveEntry] = []

                for pod in pods.sorted(by: { $0.name < $1.name }) {
                    let yaml = try await self.kubeClient.resourceYAML(
                        from: sources,
                        context: context,
                        namespace: namespace,
                        kind: .pod,
                        name: pod.name
                    )
                    entries.append(
                        ZipArchiveEntry(
                            path: "deployment-\(deployment.name)-pod-yaml/pods/\(pod.name)-\(timestamp).yaml",
                            data: Data(yaml.utf8)
                        )
                    )
                }

                if entries.isEmpty {
                    entries.append(
                        ZipArchiveEntry(
                            path: "deployment-\(deployment.name)-pod-yaml/README.txt",
                            data: Data("No pods matched deployment \(deployment.name) in namespace \(namespace).\n".utf8)
                        )
                    )
                }

                let data = try ZipArchiveBuilder.build(entries: entries)
                _ = try self.exporter.save(
                    data: data,
                    suggestedName: "deployment-\(deployment.name)-pod-yaml-\(timestamp).zip",
                    allowedFileTypes: ["zip"]
                )
            } catch {
                self.setExportErrorUnlessCancelled(error)
            }
        }
    }

    public func saveDeploymentPodLogsZip() {
        saveDeploymentPodLogsZip(configuredOpenAfterSave: nil)
    }

    public func saveDeploymentPodLogsZipToExportFolder(openAfterSave: Bool) {
        saveDeploymentPodLogsZip(configuredOpenAfterSave: openAfterSave)
    }

    private func saveDeploymentPodLogsZip(configuredOpenAfterSave: Bool?) {
        guard let deployment = state.selectedDeployment, let context = state.selectedContext else { return }
        let sources = state.kubeConfigSources
        let namespace = state.selectedNamespace
        let previous = includePreviousLogs

        state.isLoadingLogs = true
        Task { [weak self] in
            guard let self else { return }
            defer { self.state.isLoadingLogs = false }
            do {
                let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
                let pods = try await self.kubeClient.podsForDeployment(
                    from: sources,
                    context: context,
                    namespace: namespace,
                    deployment: deployment
                )
                let baseName = "deployment-\(deployment.name)-pod-logs"
                let data: Data

                if pods.isEmpty {
                    data = try ZipArchiveBuilder.build(entries: [
                        ZipArchiveEntry(
                            path: "\(baseName)/README.txt",
                            data: Data("No pods matched deployment \(deployment.name) in namespace \(namespace).\n".utf8)
                        )
                    ])
                } else {
                    data = try await self.fullPodLogsZipData(
                        pods: pods.sorted(by: { $0.name < $1.name }),
                        sources: sources,
                        context: context,
                        namespace: namespace,
                        baseName: baseName,
                        generatedAt: timestamp,
                        previous: previous,
                        metadata: self.logArchiveMetadata(
                            context: context,
                            namespace: namespace,
                            workloadKind: "deployment",
                            workloadName: deployment.name,
                            selectedPods: pods.map(\.name),
                            scope: "deployment-pods",
                            generatedAt: timestamp,
                            previous: previous
                        )
                    )
                }

                try self.saveArchivePayload(
                    LogExportPayload(
                        data: data,
                        suggestedName: "\(baseName)-\(timestamp).zip",
                        allowedFileTypes: ["zip"]
                    ),
                    configuredOpenAfterSave: configuredOpenAfterSave
                )
            } catch {
                self.setExportErrorUnlessCancelled(error)
            }
        }
    }

    public func copyCurrentLogsToClipboard() {
        let logs: String
        switch state.selectedWorkloadKind {
        case .pod:
            logs = state.podLogs
        case .service, .deployment:
            logs = state.unifiedServiceLogs
        case .statefulSet, .daemonSet, .job, .cronJob, .replicaSet, .horizontalPodAutoscaler, .endpoint, .ingress, .configMap, .secret, .node, .persistentVolumeClaim, .persistentVolume, .storageClass, .networkPolicy, .event, .serviceAccount, .role, .roleBinding, .clusterRole, .clusterRoleBinding:
            return
        }
        guard !logs.isEmpty else { return }
        let pasteboard = NSPasteboard.general
        pasteboard.clearContents()
        pasteboard.setString(logs, forType: .string)
    }

    public func saveVisibleEvents() {
        do {
            guard !visibleEvents.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")

            let lines = visibleEvents.map { event in
                "[\(event.type)] \(event.reason) • \(event.objectName)\n\(event.message)"
            }
            let payload = lines.joined(separator: "\n\n")

            _ = try exporter.save(
                data: Data(payload.utf8),
                suggestedName: "events-\(state.selectedNamespace)-\(timestamp).txt",
                allowedFileTypes: ["txt", "log"]
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentHelmValues() {
        do {
            guard let release = state.selectedHelmRelease, !state.helmValues.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            _ = try exporter.save(
                data: Data(state.helmValues.utf8),
                suggestedName: "helm-\(release.name)-values-\(timestamp).yaml",
                allowedFileTypes: ["yaml", "yml"]
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentHelmValuesToExportFolder(openAfterSave: Bool) {
        do {
            guard let release = state.selectedHelmRelease, !state.helmValues.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            _ = try configuredExporter.save(
                data: Data(state.helmValues.utf8),
                suggestedName: "helm-\(release.name)-values-\(timestamp).yaml",
                allowedFileTypes: ["yaml", "yml"],
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            state.setError(error)
        }
    }

    public func saveCurrentHelmManifest() {
        do {
            guard let release = state.selectedHelmRelease, !state.helmManifest.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            _ = try exporter.save(
                data: Data(state.helmManifest.utf8),
                suggestedName: "helm-\(release.name)-manifest-\(timestamp).yaml",
                allowedFileTypes: ["yaml", "yml"]
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentHelmManifestToExportFolder(openAfterSave: Bool) {
        do {
            guard let release = state.selectedHelmRelease, !state.helmManifest.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            _ = try configuredExporter.save(
                data: Data(state.helmManifest.utf8),
                suggestedName: "helm-\(release.name)-manifest-\(timestamp).yaml",
                allowedFileTypes: ["yaml", "yml"],
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            state.setError(error)
        }
    }

    public func saveCurrentHelmHistory() {
        do {
            guard let release = state.selectedHelmRelease, !state.helmHistory.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            let payload = state.helmHistory.map { entry in
                "Revision \(entry.revision)\nStatus: \(entry.status)\nUpdated: \(entry.updated)\nChart: \(entry.chart)\nApp Version: \(entry.appVersion)\n\(entry.description)"
            }.joined(separator: "\n\n")
            _ = try exporter.save(
                data: Data(payload.utf8),
                suggestedName: "helm-\(release.name)-history-\(timestamp).txt",
                allowedFileTypes: ["txt", "log"]
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentHelmHistoryToExportFolder(openAfterSave: Bool) {
        do {
            guard let release = state.selectedHelmRelease, !state.helmHistory.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            let payload = state.helmHistory.map { entry in
                "Revision \(entry.revision)\nStatus: \(entry.status)\nUpdated: \(entry.updated)\nChart: \(entry.chart)\nApp Version: \(entry.appVersion)\n\(entry.description)"
            }.joined(separator: "\n\n")
            _ = try configuredExporter.save(
                data: Data(payload.utf8),
                suggestedName: "helm-\(release.name)-history-\(timestamp).txt",
                allowedFileTypes: ["txt", "log"],
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            state.setError(error)
        }
    }

    public func saveCurrentResourceYAML() {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = currentResourceYAMLExportPayload(timestamp: timestamp) else { return }
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentResourceYAMLToExportFolder(openAfterSave: Bool) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = currentResourceYAMLExportPayload(timestamp: timestamp) else { return }
            _ = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            state.setError(error)
        }
    }

    public func saveCurrentResourceDescribe() {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = currentResourceDescribeExportPayload(timestamp: timestamp) else { return }
            _ = try exporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentResourceDescribeToExportFolder(openAfterSave: Bool) {
        do {
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            guard let payload = currentResourceDescribeExportPayload(timestamp: timestamp) else { return }
            _ = try configuredExporter.save(
                data: payload.data,
                suggestedName: payload.suggestedName,
                allowedFileTypes: payload.allowedFileTypes,
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            state.setError(error)
        }
    }

    private func currentResourceYAMLExportPayload(timestamp: String) -> LogExportPayload? {
        guard let identity = currentResourceDocumentExportIdentity(), !state.resourceYAML.isEmpty else { return nil }
        guard loadedResourceDetailScopeMatchesCurrentSelection() else { return nil }
        return LogExportPayload(
            data: Data(state.resourceYAML.utf8),
            suggestedName: "\(identity.kind)-\(identity.name)-\(timestamp).yaml",
            allowedFileTypes: ["yaml", "yml"]
        )
    }

    private func currentResourceDescribeExportPayload(timestamp: String) -> LogExportPayload? {
        guard let identity = currentResourceDocumentExportIdentity(), !state.resourceDescribe.isEmpty else { return nil }
        guard loadedResourceDetailScopeMatchesCurrentSelection() else { return nil }
        return LogExportPayload(
            data: Data(state.resourceDescribe.utf8),
            suggestedName: "\(identity.kind)-\(identity.name)-describe-\(timestamp).txt",
            allowedFileTypes: ["txt", "log"]
        )
    }

    private func currentResourceDocumentExportIdentity() -> (kind: String, name: String)? {
        if state.selectedSection == .helm, let resource = state.selectedOperatorResource {
            return (
                Self.filenameComponent(resource.kind.lowercased()),
                Self.filenameComponent(resource.name)
            )
        }
        guard let (kind, name) = currentWritableResource() else { return nil }
        return (kind.kubernetesResourceName, name)
    }

    public func saveCurrentRolloutHistory() {
        do {
            guard let deployment = state.selectedDeployment, !state.deploymentRolloutHistory.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")

            _ = try exporter.save(
                data: Data(state.deploymentRolloutHistory.utf8),
                suggestedName: "deployment-\(deployment.name)-rollout-history-\(timestamp).txt",
                allowedFileTypes: ["txt", "log"]
            )
        } catch {
            setExportErrorUnlessCancelled(error)
        }
    }

    public func saveCurrentRolloutHistoryToExportFolder(openAfterSave: Bool) {
        do {
            guard let deployment = state.selectedDeployment, !state.deploymentRolloutHistory.isEmpty else { return }
            let timestamp = ISO8601DateFormatter().string(from: Date()).replacingOccurrences(of: ":", with: "")
            _ = try configuredExporter.save(
                data: Data(state.deploymentRolloutHistory.utf8),
                suggestedName: "deployment-\(deployment.name)-rollout-history-\(timestamp).txt",
                allowedFileTypes: ["txt", "log"],
                kind: .plainText,
                openAfterSave: openAfterSave
            )
        } catch {
            state.setError(error)
        }
    }

    public func saveSupportBundle() {
        Task { @MainActor in
            do {
                let payload = try await supportBundleExportPayload()
                _ = try exporter.save(
                    data: payload.data,
                    suggestedName: payload.suggestedName,
                    allowedFileTypes: payload.allowedFileTypes
                )
            } catch {
                setExportErrorUnlessCancelled(error)
            }
        }
    }

    public func saveSupportBundleToExportFolder(openAfterSave: Bool) {
        Task { @MainActor in
            do {
                let payload = try await supportBundleExportPayload()
                _ = try configuredExporter.save(
                    data: payload.data,
                    suggestedName: payload.suggestedName,
                    allowedFileTypes: payload.allowedFileTypes,
                    kind: .plainText,
                    openAfterSave: openAfterSave
                )
            } catch {
                setExportErrorUnlessCancelled(error)
            }
        }
    }

    private func supportBundleExportPayload() async throws -> LogExportPayload {
        let metricsReport = await stableSelectedContextRequestMetricsReport()
        let restRequestMetrics = metricsReport.metrics
        let requestMetrics = KubernetesRequestMetricsSupportBundleProjector.metrics(from: restRequestMetrics)
        let requestMetricGroups = metricsReport.endpointGroups.isEmpty
            ? KubernetesRequestMetricsSupportBundleProjector.groups(from: restRequestMetrics)
            : KubernetesRequestMetricsSupportBundleProjector.groups(from: metricsReport.endpointGroups)
        let formatter = ISO8601DateFormatter()
        let generatedAt = formatter.string(from: Date())
        let exportStamp = generatedAt.replacingOccurrences(of: ":", with: "")
        let bundle = try supportBundleBuilder.buildBundle(
            from: SupportBundleRequest.snapshot(
                state: state,
                generatedAt: generatedAt,
                resourceCounts: resourceCounts(),
                selectedResourceKind: selectedResourceKindLabel(),
                selectedResourceName: selectedResourceName(),
                requestMetrics: requestMetrics,
                requestMetricsSummary: KubernetesRequestMetricsSupportBundleProjector.summary(from: metricsReport.summary),
                requestMetricGroups: requestMetricGroups,
                cloudImportDiagnostic: cloudKubeConfigImportDiagnostic.map(\.supportFields).map {
                    SupportBundleCloudImportDiagnostic(
                        title: $0.title,
                        classification: $0.classification,
                        message: $0.message,
                        operationShape: $0.operationShape,
                        nextAction: $0.nextAction
                    )
                },
                englishText: { RuneLocalizedStrings.shared.englishText(for: $0) }
            )
        )
        return LogExportPayload(
            data: bundle,
            suggestedName: "support-bundle-\(exportStamp).json",
            allowedFileTypes: ["json"]
        )
    }

    func stableSelectedContextRequestMetricsReport() async -> KubernetesRESTRequestMetricsReport {
        while true {
            guard let selection = selectedKubernetesRequestMetricsSelection() else {
                return .empty
            }
            guard !selection.sources.isEmpty else { return .empty }
            let report = await kubeClient.restRequestMetricsReport(
                from: selection.sources,
                context: selection.context
            )
            guard selectedKubernetesRequestMetricsSelection() == selection else { continue }
            return report
        }
    }

    private func selectedKubernetesRequestMetricsSelection() -> KubernetesRequestMetricsSelection? {
        guard let context = state.selectedContext else { return nil }
        return KubernetesRequestMetricsSelection(
            sources: state.kubeConfigSources,
            context: context
        )
    }

    func setExportErrorUnlessCancelled(_ error: Error) {
        guard !Self.isUserCancelledExport(error) else { return }
        state.setError(error)
        exportErrorNoticeID = state.activeNotice?.id
    }

    private func clearRecoveredExportError() {
        if let exportErrorNoticeID, state.activeNotice?.id == exportErrorNoticeID {
            state.clearError()
        }
        exportErrorNoticeID = nil
    }

    private static func isUserCancelledExport(_ error: Error) -> Bool {
        if let exportError = error as? FileExportError {
            return exportError == .userCancelled
        }

        let nsError = error as NSError
        return nsError.domain == NSCocoaErrorDomain
            && nsError.code == NSUserCancelledError
    }
}
