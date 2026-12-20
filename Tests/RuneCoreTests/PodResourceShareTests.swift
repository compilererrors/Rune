import RuneCore
import XCTest

final class PodResourceShareTests: XCTestCase {
    private func pod(_ containers: [ContainerResourceUse]?) -> PodSummary {
        PodSummary(name: "sample-api", namespace: "default", status: "Running", containerResources: containers)
    }

    private func memory(_ name: String, used: Int64?, limit: Int64? = nil, request: Int64? = nil) -> ContainerResourceUse {
        ContainerResourceUse(name: name, memory: .init(request: request, limit: limit, used: used))
    }

    /// 140 of 1100 in all looks fine; the sidecar is at 95 of 100.
    func testTheContainerClosestToItsLimitCounts() {
        let share = pod([memory("app", used: 45, limit: 1_000), memory("sidecar", used: 95, limit: 100)]).memoryShare
        XCTAssertEqual(share, PodResourceShare(container: "sidecar", used: 95, allowed: 100, isOfLimit: true))
        XCTAssertEqual(share?.percent, 95)
    }

    func testARequestCountsOnlyWithoutAnyLimit() {
        XCTAssertEqual(pod([memory("a", used: 300, request: 100), memory("b", used: 10, limit: 100)]).memoryShare?.container, "b")
        let share = pod([memory("a", used: 300, request: 100)]).memoryShare
        XCTAssertEqual(share?.percent, 300)
        XCTAssertEqual(share?.isOfLimit, false)
        XCTAssertEqual(PodColorRule().level(of: share), .normal, "more than requested is ordinary")
    }

    func testNothingToCompareIsNoShare() {
        XCTAssertNil(pod(nil).memoryShare)
        XCTAssertNil(pod([memory("a", used: nil, limit: 100)]).memoryShare)
        XCTAssertNil(pod([memory("a", used: 10)]).memoryShare)
        XCTAssertNil(pod([memory("a", used: 10, limit: 0)]).memoryShare)
    }

    func testLevelsFollowTheRule() {
        func level(_ used: Int64, _ rule: PodColorRule) -> PodColorRule.Level { rule.memoryLevel(of: pod([memory("a", used: used, limit: 1_000)])) }
        XCTAssertEqual([699, 700, 899, 900, 1_200].map { level($0, PodColorRule()) }, [.normal, .warning, .warning, .critical, .critical])
        XCTAssertEqual(level(500, PodColorRule(warningPercent: 40, criticalPercent: 50)), .critical)
        XCTAssertEqual(level(1_000, PodColorRule(basis: .cpu)), .normal)
        XCTAssertEqual(level(1_000, PodColorRule(basis: .off)), .normal)
        XCTAssertEqual(level(1_000, PodColorRule(basis: .health)), .critical)
    }

    /// A refreshed list knows the limits and keeps the use that is known.
    func testUseIsKeptByContainerName() {
        let merged = ContainerResourceUse.merging(
            [memory("a", used: nil, limit: 100), memory("new", used: nil, limit: 50)],
            useFrom: [memory("a", used: 80), memory("gone", used: 9)]
        )
        XCTAssertEqual(merged, [memory("a", used: 80, limit: 100), memory("new", used: nil, limit: 50)])
        XCTAssertEqual(ContainerResourceUse.merging(nil, useFrom: [memory("a", used: 80)]), [memory("a", used: 80)])
    }
}
