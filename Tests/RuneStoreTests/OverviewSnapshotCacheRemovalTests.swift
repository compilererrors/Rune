import Foundation
import RuneCore
import RuneStore
import XCTest

/// "Clear cached cluster data" must leave nothing to serve: not the files,
/// and not the entries the store already holds in memory.
final class OverviewSnapshotCacheRemovalTests: XCTestCase {
    func testRemoveAllForgetsSnapshotsInMemoryAndOnDisk() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("rune-overview-removal-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let fileURL = directory.appendingPathComponent("overview.json")
        let entries = JSONOverviewSnapshotCacheStore.entriesDirectoryURL(for: fileURL)
        let store = JSONOverviewSnapshotCacheStore(fileURL: fileURL)

        await store.saveSnapshot(snapshot(podName: "old-cluster-pod"))
        let saved = await store.loadSnapshot(contextName: "default", namespace: "team-a", maxAge: 300)
        XCTAssertEqual(saved?.pods.map(\.name), ["old-cluster-pod"])
        XCTAssertFalse(try FileManager.default.contentsOfDirectory(atPath: entries.path).isEmpty)

        await store.removeAll()

        let afterClear = await store.loadSnapshot(contextName: "default", namespace: "team-a", maxAge: 300)
        XCTAssertNil(afterClear)
        XCTAssertFalse(FileManager.default.fileExists(atPath: entries.path))
        let reopened = JSONOverviewSnapshotCacheStore(fileURL: fileURL)
        let afterRelaunch = await reopened.loadSnapshot(contextName: "default", namespace: "team-a", maxAge: 300)
        XCTAssertNil(afterRelaunch)
    }

    func testTheStoreStillSavesAfterRemoveAll() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("rune-overview-removal-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let store = JSONOverviewSnapshotCacheStore(fileURL: directory.appendingPathComponent("overview.json"))

        await store.removeAll()
        await store.saveSnapshot(snapshot(podName: "new-cluster-pod"))

        let loaded = await store.loadSnapshot(contextName: "default", namespace: "team-a", maxAge: 300)
        XCTAssertEqual(loaded?.pods.map(\.name), ["new-cluster-pod"])
    }

    func testShortFreshnessCheckKeepsTheNewestSnapshotForWarmDisplay() async throws {
        let now = Date()
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("rune-overview-freshness-\(UUID().uuidString)", isDirectory: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let store = JSONOverviewSnapshotCacheStore(
            fileURL: directory.appendingPathComponent("overview.json"),
            nowProvider: { now }
        )

        await store.saveSnapshot(snapshot(podName: "latest-pod", fetchedAt: now.addingTimeInterval(-90)))
        await store.saveSnapshot(snapshot(podName: "older-pod", fetchedAt: now.addingTimeInterval(-120)))

        let fresh = await store.loadSnapshot(contextName: "default", namespace: "team-a", maxAge: 60)
        XCTAssertNil(fresh)
        let warm = await store.loadSnapshot(contextName: "default", namespace: "team-a", maxAge: 300)
        XCTAssertEqual(warm?.pods.map(\.name), ["latest-pod"])
    }

    private func snapshot(podName: String, fetchedAt: Date = Date()) -> PersistedOverviewSnapshot {
        PersistedOverviewSnapshot(
            contextName: "default",
            namespace: "team-a",
            fetchedAt: fetchedAt,
            lastAccessedAt: fetchedAt,
            pods: [PodSummary(name: podName, namespace: "team-a", status: "Running")],
            deploymentsCount: 1,
            servicesCount: 1,
            ingressesCount: 0,
            configMapsCount: 0,
            nodesCount: 1,
            events: []
        )
    }
}
