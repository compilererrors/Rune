import RuneKube
import XCTest

final class KubernetesOutputParserPresentationTests: XCTestCase {
    func testAStaticPodKeepsTheUIDItsKubeletUses() throws {
        let parser = KubernetesOutputParser()
        let object = """
        {"metadata":{"name":"etcd-node-a","namespace":"sample","uid":"mirror","annotations":{"kubernetes.io/config.mirror":"hash"}},
        "status":{"phase":"Running"}}
        """
        let single = try parser.parseSinglePodJSON(namespace: "sample", from: object)
        let row = try XCTUnwrap(parser.parsePodsListJSON(namespace: "sample", from: "{\"items\":[\(object)]}").first)
        for pod in [single, row, row.mergingInspectorDetail(single)] {
            XCTAssertTrue(pod.isObject(withUID: "hash") && pod.isObject(withUID: "mirror"))
            XCTAssertFalse(pod.isObject(withUID: "other"))
        }
    }

    func testPodAndEventIdentityAndCurrentReadinessSurviveParsing() throws {
        let parser = KubernetesOutputParser()
        let object = """
        {"metadata":{"name":"task","namespace":"sample","uid":"current"},"status":{"phase":"Running",
        "conditions":[{"type":"Ready","status":"False"}],"containerStatuses":[{"name":"app","ready":true}]}}
        """
        let single = try parser.parseSinglePodJSON(namespace: "sample", from: object)
        let row = try XCTUnwrap(parser.parsePodsListJSON(namespace: "sample", from: "{\"items\":[\(object)]}").first)
        XCTAssertEqual(row.uid, "current")
        XCTAssertEqual(single.uid, row.uid)
        XCTAssertEqual(row.readyCondition, false)
        XCTAssertEqual(single.readyCondition, false)
        let events = try parser.parseEvents(from: """
        {"items":[{"metadata":{"name":"event","uid":"event-id"},"involvedObject":{"name":"task","kind":"Pod","uid":"old"},
        "eventTime":"2026-01-01T10:00:00Z","series":{"lastObservedTime":"2026-01-01T10:15:00Z"}}]}
        """)
        let event = try XCTUnwrap(events.first)
        XCTAssertEqual(event.eventIdentifier, "event-id")
        XCTAssertEqual(event.involvedUID, "old")
        XCTAssertEqual(event.lastTimestamp, "2026-01-01T10:15:00Z")
    }

    func testConfigMapSummariesUseSpecificPluralizedValueCounts() throws {
        let raw = #"""
        {
          "items": [
            {
              "metadata": { "name": "text-only", "namespace": "sample-namespace" },
              "data": { "setting": "enabled" }
            },
            {
              "metadata": { "name": "mixed-values", "namespace": "sample-namespace" },
              "data": { "first": "one", "second": "two" },
              "binaryData": { "payload": "AA==" }
            }
          ]
        }
        """#

        let summaries = try KubernetesOutputParser().parseConfigMaps(
            namespace: "sample-namespace",
            from: raw
        )

        XCTAssertEqual(summaries.map(\.name), ["mixed-values", "text-only"])
        XCTAssertEqual(summaries[0].primaryText, "3 keys")
        XCTAssertEqual(summaries[0].secondaryText, "2 text values · 1 binary value")
        XCTAssertEqual(summaries[1].primaryText, "1 key")
        XCTAssertEqual(summaries[1].secondaryText, "1 text value · 0 binary values")
    }

    func testGenericSummariesExposeSemanticProgressSelectorsAndPluralization() throws {
        let parser = KubernetesOutputParser()
        let jobs = try parser.parseJobs(
            namespace: "sample-namespace",
            from: #"{"items":[{"metadata":{"name":"batch","namespace":"sample-namespace"},"spec":{"completions":3},"status":{"active":1,"succeeded":2}}]}"#
        )
        let policies = try parser.parseNetworkPolicies(
            namespace: "sample-namespace",
            from: #"{"items":[{"metadata":{"name":"allow-web","namespace":"sample-namespace"},"spec":{"policyTypes":["Ingress"],"podSelector":{"matchLabels":{"app":"sample"}}}}]}"#
        )
        let secrets = try parser.parseSecrets(
            namespace: "sample-namespace",
            from: #"{"items":[{"metadata":{"name":"credentials","namespace":"sample-namespace"},"type":"Opaque","data":{"token":"AA=="}}]}"#
        )

        XCTAssertEqual(jobs.first?.primaryText, "Running (1)")
        XCTAssertEqual(jobs.first?.secondaryText, "2/3 complete")
        XCTAssertEqual(policies.first?.primaryText, "Ingress")
        XCTAssertEqual(policies.first?.secondaryText, "app=sample")
        XCTAssertEqual(secrets.first?.primaryText, "Opaque")
        XCTAssertEqual(secrets.first?.secondaryText, "1 value")
    }

    func testExpressionSelectorsArePresentedAsScopedSelections() throws {
        let parser = KubernetesOutputParser()
        let policies = try parser.parseNetworkPolicies(
            namespace: "sample-namespace",
            from: #"{"items":[{"metadata":{"name":"expression-policy","namespace":"sample-namespace"},"spec":{"policyTypes":["Ingress"],"podSelector":{"matchExpressions":[{"key":"tier","operator":"In","values":["api","web"]}]}}}]}"#
        )
        let statefulSets = try parser.parseStatefulSets(
            namespace: "sample-namespace",
            from: #"{"items":[{"metadata":{"name":"expression-workload","namespace":"sample-namespace"},"spec":{"replicas":2,"selector":{"matchExpressions":[{"key":"deprecated","operator":"DoesNotExist"}]}},"status":{"readyReplicas":1}}]}"#
        )

        XCTAssertEqual(policies.first?.secondaryText, "tier in (api, web)")
        XCTAssertNotEqual(policies.first?.secondaryText, "All pods")
        XCTAssertEqual(statefulSets.first?.secondaryText, "!deprecated")
    }
}
