import SwiftUI

enum RBACCanILayoutMetrics {
    static let panelHorizontalPadding: CGFloat = 12
    static let compactPanelWidth: CGFloat = 264
    static let optionalFieldSpacing: CGFloat = 8
    static let apiGroupMinimumWidth: CGFloat = 150
    static let subresourceMinimumWidth: CGFloat = 120

    static var compactContentWidth: CGFloat {
        compactPanelWidth - panelHorizontalPadding * 2
    }
}

private struct RBACOptionalFieldsLayout: Layout {
    func sizeThatFits(
        proposal: ProposedViewSize,
        subviews: Subviews,
        cache: inout ()
    ) -> CGSize {
        guard subviews.count == 2 else { return .zero }
        let width = proposal.width ?? horizontalMinimumWidth
        let measurements = fieldMeasurements(width: width, subviews: subviews)
        return CGSize(width: width, height: measurements.height)
    }

    func placeSubviews(
        in bounds: CGRect,
        proposal: ProposedViewSize,
        subviews: Subviews,
        cache: inout ()
    ) {
        guard subviews.count == 2 else { return }
        let measurements = fieldMeasurements(width: bounds.width, subviews: subviews)

        if measurements.isHorizontal {
            subviews[0].place(
                at: CGPoint(x: bounds.minX, y: bounds.minY),
                anchor: .topLeading,
                proposal: ProposedViewSize(
                    width: measurements.apiGroupWidth,
                    height: measurements.apiGroupSize.height
                )
            )
            subviews[1].place(
                at: CGPoint(
                    x: bounds.minX
                        + measurements.apiGroupWidth
                        + RBACCanILayoutMetrics.optionalFieldSpacing,
                    y: bounds.minY
                ),
                anchor: .topLeading,
                proposal: ProposedViewSize(
                    width: measurements.subresourceWidth,
                    height: measurements.subresourceSize.height
                )
            )
            return
        }

        subviews[0].place(
            at: bounds.origin,
            anchor: .topLeading,
            proposal: ProposedViewSize(
                width: bounds.width,
                height: measurements.apiGroupSize.height
            )
        )
        subviews[1].place(
            at: CGPoint(
                x: bounds.minX,
                y: bounds.minY
                    + measurements.apiGroupSize.height
                    + RBACCanILayoutMetrics.optionalFieldSpacing
            ),
            anchor: .topLeading,
            proposal: ProposedViewSize(
                width: bounds.width,
                height: measurements.subresourceSize.height
            )
        )
    }

    private var horizontalMinimumWidth: CGFloat {
        RBACCanILayoutMetrics.apiGroupMinimumWidth
            + RBACCanILayoutMetrics.optionalFieldSpacing
            + RBACCanILayoutMetrics.subresourceMinimumWidth
    }

    private func fieldMeasurements(width: CGFloat, subviews: Subviews) -> (
        isHorizontal: Bool,
        apiGroupWidth: CGFloat,
        subresourceWidth: CGFloat,
        apiGroupSize: CGSize,
        subresourceSize: CGSize,
        height: CGFloat
    ) {
        let isHorizontal = width >= horizontalMinimumWidth
        if isHorizontal {
            let extraWidth = width - horizontalMinimumWidth
            let apiGroupWidth = RBACCanILayoutMetrics.apiGroupMinimumWidth + extraWidth / 2
            let subresourceWidth = RBACCanILayoutMetrics.subresourceMinimumWidth + extraWidth / 2
            let apiGroupSize = subviews[0].sizeThatFits(
                ProposedViewSize(width: apiGroupWidth, height: nil)
            )
            let subresourceSize = subviews[1].sizeThatFits(
                ProposedViewSize(width: subresourceWidth, height: nil)
            )
            return (
                true,
                apiGroupWidth,
                subresourceWidth,
                apiGroupSize,
                subresourceSize,
                max(apiGroupSize.height, subresourceSize.height)
            )
        }

        let fieldProposal = ProposedViewSize(width: width, height: nil)
        let apiGroupSize = subviews[0].sizeThatFits(fieldProposal)
        let subresourceSize = subviews[1].sizeThatFits(fieldProposal)
        return (
            false,
            width,
            width,
            apiGroupSize,
            subresourceSize,
            apiGroupSize.height
                + RBACCanILayoutMetrics.optionalFieldSpacing
                + subresourceSize.height
        )
    }
}

enum RBACCanILayoutRegion: Hashable, Sendable {
    case header
    case request
    case optionalFields
    case result
}

struct RBACCanILayoutSnapshot: Equatable, Sendable {
    let frames: [RBACCanILayoutRegion: CGRect]

    subscript(_ region: RBACCanILayoutRegion) -> CGRect? {
        frames[region]
    }
}

struct RBACCanISimulatorPanel: View {
    @ObservedObject var viewModel: RuneAppViewModel
    let onLayoutSnapshotChange: ((RBACCanILayoutSnapshot) -> Void)?
    @Environment(\.runeThemePalette) private var runeThemePalette
    @Environment(\.runeLanguage) private var language

    init(
        viewModel: RuneAppViewModel,
        onLayoutSnapshotChange: ((RBACCanILayoutSnapshot) -> Void)? = nil
    ) {
        self.viewModel = viewModel
        self.onLayoutSnapshotChange = onLayoutSnapshotChange
    }

    var body: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.inset) {
            header
                .rbacCanILayoutProbe(.header, enabled: onLayoutSnapshotChange != nil)
            fields
            result
                .rbacCanILayoutProbe(.result, enabled: onLayoutSnapshotChange != nil)
        }
        .padding(RBACCanILayoutMetrics.panelHorizontalPadding)
        .background(RuneSurfaceBackground(kind: .panel))
        .rbacCanILayoutReporting(onLayoutSnapshotChange)
    }

    private var header: some View {
        RuneAdaptiveToolbar(language.text(.rbacCanIActionsAccessibility)) {
            Label(language.text(.rbacCanITitle), systemImage: "checkmark.shield")
                .runeText(.microEmphasis)
        } secondary: {
            HStack(spacing: RuneSpacing.xs) {
                Button(language.text(.rbacCanIUseSelected)) {
                    viewModel.useSelectedRBACResourceForCanI()
                }
                .buttonStyle(RuneToolbarButtonStyle())
                .controlSize(.small)
                .disabled(viewModel.state.selectedRBACResource == nil)
                Button(language.text(viewModel.isRunningRBACCanI ? .rbacCanIChecking : .rbacCanICheck)) {
                    viewModel.runRBACCanISimulator()
                }
                .buttonStyle(RuneToolbarButtonStyle(isProminent: true))
                .controlSize(.small)
                .disabled(viewModel.isRunningRBACCanI)
            }
        }
    }

    private var fields: some View {
        VStack(alignment: .leading, spacing: RuneSpacing.xs) {
            RuneAdaptiveToolbar(language.text(.rbacCanIRequestAccessibility)) {
                HStack(alignment: .center, spacing: RuneSpacing.xs) {
                    TextField(language.text(.rbacCanIVerbPlaceholder), text: $viewModel.rbacCanIVerb)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .frame(width: 86)
                    TextField(language.text(.rbacCanIResourcePlaceholder), text: $viewModel.rbacCanIResource)
                        .textFieldStyle(RuneControlTextFieldStyle())
                        .frame(minWidth: 130)
                }
            } secondary: {
                RuneTabBar(language.text(.rbacCanIScope), selection: $viewModel.rbacCanIScope, tabs: RBACCanIScope.allCases) { $0.title }
                    .frame(width: 170)
            }
            .rbacCanILayoutProbe(.request, enabled: onLayoutSnapshotChange != nil)

            RBACOptionalFieldsLayout {
                apiGroupField
                subresourceField
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .rbacCanILayoutProbe(.optionalFields, enabled: onLayoutSnapshotChange != nil)
        }
        .controlSize(.small)
    }

    private var apiGroupField: some View {
        TextField(language.text(.rbacCanIAPIGroupPlaceholder), text: $viewModel.rbacCanIApiGroup)
            .textFieldStyle(RuneControlTextFieldStyle())
            .frame(maxWidth: .infinity)
    }

    private var subresourceField: some View {
        TextField(language.text(.rbacCanISubresourcePlaceholder), text: $viewModel.rbacCanISubresource)
            .textFieldStyle(RuneControlTextFieldStyle())
            .frame(maxWidth: .infinity)
    }

    @ViewBuilder
    private var result: some View {
        if let result = viewModel.rbacCanIResult {
            HStack(alignment: .top, spacing: RuneSpacing.xs) {
                Image(systemName: resultSymbol(result))
                    .foregroundStyle(resultColor(result))
                    .frame(width: 16)
                VStack(alignment: .leading, spacing: RuneSpacing.hairline) {
                    Text(result.statusText)
                        .runeText(.microEmphasis)
                    Text(result.errorMessage ?? result.request.summary)
                        .runeText(.micro)
                        .foregroundStyle(.runeSecondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
            }
        } else {
            Text(language.text(.rbacCanIIntro))
                .runeText(.micro)
                .foregroundStyle(.runeSecondary)
        }
    }

    private func resultSymbol(_ result: RBACCanIResult) -> String {
        if let allowed = result.allowed {
            return allowed ? "checkmark.circle.fill" : "xmark.octagon.fill"
        }
        return "exclamationmark.triangle.fill"
    }

    private func resultColor(_ result: RBACCanIResult) -> Color {
        if let allowed = result.allowed {
            return allowed
                ? RuneSemanticColorRole.success.color(in: runeThemePalette)
                : RuneSemanticColorRole.danger.color(in: runeThemePalette)
        }
        return RuneSemanticColorRole.warning.color(in: runeThemePalette)
    }
}

private enum RBACCanILayoutCoordinateSpace {
    static let name = "RBACCanILayoutCoordinateSpace"
}

private struct RBACCanILayoutFramePreferenceKey: PreferenceKey {
    static let defaultValue: [RBACCanILayoutRegion: CGRect] = [:]

    static func reduce(
        value: inout [RBACCanILayoutRegion: CGRect],
        nextValue: () -> [RBACCanILayoutRegion: CGRect]
    ) {
        value.merge(nextValue(), uniquingKeysWith: { _, new in new })
    }
}

private extension View {
    @ViewBuilder
    func rbacCanILayoutProbe(
        _ region: RBACCanILayoutRegion,
        enabled: Bool
    ) -> some View {
        if enabled {
            overlay {
                GeometryReader { proxy in
                    Color.clear.preference(
                        key: RBACCanILayoutFramePreferenceKey.self,
                        value: [
                            region: proxy.frame(in: .named(RBACCanILayoutCoordinateSpace.name))
                        ]
                    )
                }
                .allowsHitTesting(false)
                .accessibilityHidden(true)
            }
        } else {
            self
        }
    }

    @ViewBuilder
    func rbacCanILayoutReporting(
        _ onChange: ((RBACCanILayoutSnapshot) -> Void)?
    ) -> some View {
        if let onChange {
            coordinateSpace(name: RBACCanILayoutCoordinateSpace.name)
                .onPreferenceChange(RBACCanILayoutFramePreferenceKey.self) { frames in
                    onChange(RBACCanILayoutSnapshot(frames: frames))
                }
        } else {
            self
        }
    }
}
