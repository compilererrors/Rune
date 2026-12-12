import SwiftUI

/// The menu and table headers share the same sort state. Choosing the checked
/// column leaves its direction alone; direction is an explicit menu choice.
struct RuneResourceSortMenu<Column: Hashable>: View {
    let options: [(Column, String)]
    let column: Column
    let ascending: Bool
    var ascendingTitle: String?
    var descendingTitle: String?
    let onSelectColumn: (Column) -> Void
    let onReverseDirection: () -> Void
    @Environment(\.runeLanguage) private var language

    var body: some View {
        let ascendingTitle = ascendingTitle ?? language.text(.sortAscending)
        let descendingTitle = descendingTitle ?? language.text(.sortDescending)
        let orderTitle = ascending ? ascendingTitle : descendingTitle
        RuneToolbarMenu {
            Picker(language.text(.sortMenuSortBy), selection: Binding(
                get: { column },
                set: { if $0 != column { onSelectColumn($0) } }
            )) {
                ForEach(options, id: \.0) { option in
                    Text(option.1).tag(option.0)
                }
            }
            .pickerStyle(.inline)

            Divider()

            Picker(language.text(.sortMenuOrder), selection: Binding(
                get: { ascending },
                set: { if $0 != ascending { onReverseDirection() } }
            )) {
                Text(ascendingTitle).tag(true)
                Text(descendingTitle).tag(false)
            }
            .pickerStyle(.inline)
        } label: {
            Label(language.text(.sortMenuSort), systemImage: "arrow.up.arrow.down")
        }
        .help(language.text(.sortMenuHelp, ["column": selectedTitle, "order": orderTitle.lowercased()]))
        .accessibilityLabel(language.text(.sortMenuAccessibilityLabel))
        .accessibilityValue(language.text(.sortMenuAccessibilityValue, ["column": selectedTitle, "order": orderTitle]))
        .accessibilityIdentifier("resource-sort-menu")
    }

    private var selectedTitle: String { options.first { $0.0 == column }?.1 ?? "" }
}
