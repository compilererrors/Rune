import Foundation
import RuneCore

/// True when both arrays are one buffer: the caller handed back the very
/// array it gave last time. Constant time, unlike comparing the elements.
func runeArraysShareStorage<Element>(_ lhs: [Element], _ rhs: [Element]) -> Bool {
    guard lhs.count == rhs.count else { return false }
    guard !lhs.isEmpty else { return true }
    return lhs.withUnsafeBufferPointer { left in
        rhs.withUnsafeBufferPointer { right in left.baseAddress == right.baseAddress }
    }
}

/// A filtered and sorted list kept with what it was made from. The views ask
/// for their list on every update of the root view; it is built again only
/// when the source array or the key (search text, sort, focus) differs, so
/// it needs no invalidation of its own.
struct RuneListMemo<Element, Key: Equatable> {
    private let source: [Element]
    private let key: Key
    private let result: [Element]

    init(source: [Element], key: Key, result: [Element]) {
        self.source = source
        self.key = key
        self.result = result
    }

    /// The kept list, when `source` is the very array it was made from and
    /// the key is equal.
    func result(for source: [Element], key: Key) -> [Element]? {
        key == self.key && runeArraysShareStorage(source, self.source) ? result : nil
    }
}

struct VisibleEventsKey: Equatable {
    let query: String
    let column: EventListSortColumn
    let ascending: Bool
}

struct VisibleHelmReleasesKey: Equatable {
    let query: String
    let column: HelmReleaseListSortColumn
    let ascending: Bool
}

/// A value worked out from a list, kept until the list or the key changes.
struct RuneDerivedMemo<Source, Key: Equatable, Value> {
    private let source: [Source]
    private let key: Key
    private let value: Value

    init(source: [Source], key: Key, value: Value) {
        self.source = source
        self.key = key
        self.value = value
    }

    func value(for source: [Source], key: Key) -> Value? {
        key == self.key && runeArraysShareStorage(source, self.source) ? value : nil
    }
}

/// The order a list was sorted into, kept by the ids of its rows. A list that
/// comes back with the same rows in the same order, as a refresh with new
/// statuses or metrics does, is put in that order again without sorting.
struct RuneSortOrderMemo<Key: Equatable> {
    private let ids: [String]
    private let key: Key
    private let order: [Int]

    init(ids: [String], key: Key, order: [Int]) {
        self.ids = ids
        self.key = key
        self.order = order
    }

    func order(for ids: [String], key: Key) -> [Int]? {
        key == self.key && ids == self.ids ? order : nil
    }
}

struct FavoriteFirstPodsKey: Equatable {
    let favorites: Set<String>
    let contextName: String?
}

struct VisibleRBACResourcesKey: Equatable {
    let kind: KubeResourceKind
    let query: String
    let column: GenericResourceListSortColumn
    let ascending: Bool
    /// The order puts favourites first, and a favourite is named with its context.
    let favorites: Set<String>
    let contextName: String?
}

struct VisibleOperatorResourcesKey: Equatable {
    let query: String
    let column: OperatorResourceListSortColumn
    let ascending: Bool
    let focus: OperatorResourceFocus
    /// The order puts favourites first, and a favourite is named with its context.
    let favorites: Set<String>
    let contextName: String?
}
