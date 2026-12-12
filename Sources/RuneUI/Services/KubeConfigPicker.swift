import AppKit
import Foundation
import UniformTypeIdentifiers

public enum GKECredentialFileSelectionError: LocalizedError, Sendable {
    case unreadable
    case invalidSize

    public var errorDescription: String? {
        let language = RuneLanguage.current
        switch self {
        case .unreadable:
            return language.text(.gkeCredentialFileUnreadable)
        case .invalidSize:
            return language.text(.gkeCredentialFileInvalidSize)
        }
    }
}

public enum GKECredentialFileSelection: Sendable {
    case selected(Data)
    case cancelled
    case failed(GKECredentialFileSelectionError)
}

@MainActor
public protocol GKECredentialFilePicking: AnyObject {
    func beginSelection(
        completion: @escaping @MainActor (GKECredentialFileSelection) -> Void
    )

    func cancelSelection()
}

@MainActor
public final class OpenPanelGKECredentialFilePicker: GKECredentialFilePicking {
    private static let maximumCredentialBytes = 1_048_576
    private var panel: NSOpenPanel?

    public init() {}

    public func beginSelection(
        completion: @escaping @MainActor (GKECredentialFileSelection) -> Void
    ) {
        guard panel == nil else {
            completion(.failed(.unreadable))
            return
        }

        let language = RuneLanguage.current
        let panel = NSOpenPanel()
        panel.title = language.text(.gkeCredentialFilePanelTitle)
        panel.prompt = language.text(.importAction)
        panel.allowedContentTypes = [.json]
        panel.allowsMultipleSelection = false
        panel.canChooseDirectories = false
        panel.canChooseFiles = true
        self.panel = panel

        panel.begin { [weak self] response in
            guard let self, self.panel === panel else { return }
            self.panel = nil
            guard response == .OK, let url = panel.url else {
                completion(.cancelled)
                return
            }
            completion(Self.readCredentialData(from: url))
        }
    }

    public func cancelSelection() {
        guard let panel else { return }
        self.panel = nil
        panel.cancel(nil)
    }

    private static func readCredentialData(from url: URL) -> GKECredentialFileSelection {
        let accessed = url.startAccessingSecurityScopedResource()
        defer {
            if accessed {
                url.stopAccessingSecurityScopedResource()
            }
        }

        do {
            let handle = try FileHandle(forReadingFrom: url)
            defer { try? handle.close() }
            let data = try handle.read(upToCount: maximumCredentialBytes + 1) ?? Data()
            guard !data.isEmpty, data.count <= maximumCredentialBytes else {
                return .failed(.invalidSize)
            }
            return .selected(data)
        } catch {
            return .failed(.unreadable)
        }
    }
}

public protocol KubeConfigPicking {
    @MainActor
    func pickFiles() throws -> [URL]

    @MainActor
    func pickFolder() throws -> URL?

    @MainActor
    func pickDefaultKubeConfig(at defaultURL: URL) throws -> URL?
}

public extension KubeConfigPicking {
    @MainActor
    func pickFolder() throws -> URL? {
        nil
    }
}

public final class OpenPanelKubeConfigPicker: KubeConfigPicking {
    public init() {}

    @MainActor
    public func pickFiles() throws -> [URL] {
        let language = RuneLanguage.current
        let panel = NSOpenPanel()
        panel.allowsMultipleSelection = true
        panel.canChooseDirectories = false
        panel.canChooseFiles = true
        panel.prompt = language.text(.importAction)

        let result = panel.runModal()
        guard result == .OK else {
            return []
        }

        return panel.urls
    }

    @MainActor
    public func pickFolder() throws -> URL? {
        let language = RuneLanguage.current
        let panel = NSOpenPanel()
        panel.allowsMultipleSelection = false
        panel.canChooseDirectories = true
        panel.canChooseFiles = false
        panel.prompt = language.text(.kubeConfigPickerAddFolder)
        panel.message = language.text(.kubeConfigPickerFolderMessage)

        let result = panel.runModal()
        guard result == .OK else {
            return nil
        }

        return panel.url
    }

    @MainActor
    public func pickDefaultKubeConfig(at defaultURL: URL) throws -> URL? {
        let language = RuneLanguage.current
        let panel = NSOpenPanel()
        panel.allowsMultipleSelection = false
        panel.canChooseDirectories = false
        panel.canChooseFiles = true
        panel.directoryURL = defaultURL.deletingLastPathComponent()
        panel.nameFieldStringValue = defaultURL.lastPathComponent
        panel.showsHiddenFiles = true
        panel.prompt = language.text(.kubeConfigPickerUseConfig)
        panel.message = language.text(.kubeConfigPickerDefaultConfigMessage)

        let result = panel.runModal()
        guard result == .OK else {
            return nil
        }

        return panel.url
    }
}
