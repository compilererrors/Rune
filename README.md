# Rune

Rune is a fast native macOS Kubernetes cluster manager for people who debug real clusters every day.

It is built for fast Kubernetes troubleshooting: quick navigation, strong keyboard support, direct access to resources, and no heavy platform console in the way. Rune adds a native macOS interface with more room for logs, YAML, describe output, port-forwarding, metrics, events, and focused troubleshooting without turning into bloat.

![Rune overview](assets/screenshot/ui/3.3/01-overview.png)

## Why Rune

Kubernetes debugging is often about keeping enough context in view: the pod, its controller, related service, current YAML, recent events, and the logs that actually contain the error. Rune keeps those workflows close together.

- Browse contexts, namespaces, workloads, networking, storage, config, RBAC, events, Helm releases, and a terminal view.
- Inspect full pod logs and unified logs across related workloads, or follow them live as new lines stream in.
- Search through multi-pod logs with plain text or regular expressions, show only or hide matching lines, and filter by log level.
- Save full logs as `.log`, choose a pod container when needed, multi-select pods for bulk log/YAML ZIP export, copy all logs, or copy selected log lines.
- Edit YAML with syntax highlighting plus validation feedback for errors and warnings.
- Apply YAML with a server dry-run before the write (on by default), plus a diff preview and copyable `kubectl` command.
- Port-forward pods and services from the resource you are already inspecting.
- Open exec and terminal workflows in context.
- Check pod and node metrics when your cluster exposes metrics.
- Move quickly with a command palette and k9s-style resource jumps.
- Enter namespaces manually and favorite namespaces per context when RBAC prevents listing namespaces.
- Add clusters with zero-config kubeconfig discovery, paste/file/folder import, manual token kubeconfig, or guided EKS, AKS, and GKE cloud import.
- Run Auth Doctor to check kubeconfig, context, namespace, pod/log/exec/port-forward permissions, and API transport.
- Load a small in-memory demo cluster from the Cluster menu without starting a server.
- Use Rune in 32 languages. It follows your Mac's language unless you pick one in Settings.
- Stay local: Rune requires no account, installs no cloud agent, and uses no analytics, tracking, advertising, or telemetry.

## Screenshots

### Featured

[Jump to the full screenshot grid](#full-screenshot-grid).

<p>
  <img src="assets/screenshot/ui/3.3/01-overview.png" alt="Rune cluster overview with health, workload counts and recent events" width="100%">
</p>

<p>
  <img src="assets/screenshot/ui/3.3/04-terminal-with-logs.png" alt="Rune pod shell with pod logs beside it" width="100%">
</p>

<p>
  <img src="assets/screenshot/ui/3.3/03-deployment-logs.png" alt="Rune logs from every pod in a deployment in one view" width="100%">
</p>

## Navigation

- **Main sections:** use the sidebar or **Cmd+1** through **Cmd+9**: Overview, Workloads, Networking, Storage, Config, RBAC, Events, Helm, and Terminal.
- **Toolbar:** choose the Kubernetes context and namespace for the data you browse.
- **Manual namespace:** choose **Enter Namespace...** from the namespace menu, or type `:ns <name>` in the command palette when namespace listing is blocked by RBAC.
- **Namespace favorites:** favorite the current namespace from the namespace menu; favorites sort first per context.
- **History:** use **Cmd+Option+Left Arrow** and **Cmd+Option+Right Arrow** to move back and forward in the navigation stack.
- **Reload:** use **Cmd+R** to refresh the current view.
- **Live state:** the overview banner shows whether the current snapshot is live, refreshing, stale, failed, or not loaded yet.

## Command Palette

Open the palette with **Cmd+K**, or click the **Command Palette** button (⌘) in the toolbar. Search by free text across contexts, namespaces, resources, and actions, or type a `:` prefix to run command-style jumps.

- **Syntax:** `:command` or `:command filter`, for example `:po api`, `:svc billing`, or `:ns kube-system`.
- **Cluster and scope:** `:ctx` switches context and `:ns` switches namespace.
- **Workloads:** `:po` / `:pod`, `:deploy`, `:sts`, `:ds`, and `:wl`.
- **Networking:** `:svc` / `:service` / `:services`, `:ing`, and `:net`.
- **Configuration:** `:cm`, `:sec`, and `:cfg`.
- **RBAC:** `:rbac`, `:role`, `:rb`, `:cr`, and `:crb`.
- **Helm:** `:helm` / `:hr` opens Helm releases and can filter by release name.
- **More:** `:ev`, `:reload`, `:import`, `:ro`, and `:readonly`.

Type `:` by itself to see the built-in command cheat sheet.

## Logs

Rune treats logs as a primary workflow, not a side panel. Pod logs and unified service/deployment logs support search, time presets, previous logs, live follow, stable text selection, pod container selection, `.log` export, ZIP export, selected-pod ZIP export, copy selected lines, and copy all.

- **Search:** **Cmd+F** focuses the search field, and **Cmd+G** / **Cmd+Shift+G** move to the next and previous match. The menu in the search field turns on match case and regular expressions; Rune refuses patterns that could stall the search.
- **Line filter:** highlight matches, show only matching lines, or hide them. A status line says how many lines are hidden.
- **Levels:** show all levels, or narrow the view to errors, warnings, info, debug, or lines without a level. Lines can also be tinted by level.
- **Log insights:** a summary line points out repeated lines. Show it again from the **...** menu after closing it.

ZIP exports include a merged log file plus one file per pod when Rune can split prefixed unified logs.

## Safety

Rune blocks writes in read-only mode, warns when a production-like context is active and by default asks for a second confirmation before writing to it, records write audit entries, shows YAML diffs before apply, runs server dry-run validation before applying YAML (on by default), and exposes a copyable `kubectl` command in write confirmations.

## Auth Doctor and Demo

Run **Cluster > Run Auth Doctor** to check the active kubeconfig path, context list, context namespace, authentication (including exec plugins and native cloud sign-in), namespace listing, API transport, pod listing, pod logs, pod exec permission, and pod port-forward permission. Auth Doctor does not start exec shells or port-forward sessions.

Run **Cluster > Load Demo Cluster** to explore Rune with a small in-memory cluster. It does not start a background server or contact a Kubernetes API. Turn off **Show demo cluster context** in Settings to hide the demo cluster.

## Kubeconfig Import

Rune supports common kubeconfig YAML references, including anchors, aliases, and merge keys, through its native Kubernetes client while discovering contexts and loading imported files. Imported kubeconfigs are reviewed before they are saved, and sensitive tokens, certificates, keys, and local credential paths are redacted in the preview.

## Privacy

Rune requires no account, installs no cloud agent, and does not collect personal data or usage data. It does not use analytics, tracking, advertising, or telemetry, and it does not send your cluster data to a Rune backend.

The only network traffic is the traffic required for Rune to communicate with the Kubernetes clusters and services you choose to connect to. Kubeconfig files, cluster endpoints, credentials, Keychain items, and security-scoped bookmarks are handled locally on your Mac.

See [PRIVACY.md](PRIVACY.md) for the full privacy policy.

## Install with Homebrew

On Apple silicon, run this command in Terminal to install the GitHub edition.

```sh
brew install --cask compilererrors/tap/rune
```

If Homebrew asks for confirmation, check that it names `compilererrors/tap/rune` before you approve.

To update this installation, run `brew update` followed by `brew upgrade --cask compilererrors/tap/rune`. If you installed from the original app tap, use `brew upgrade --cask compilererrors/rune/rune` instead.

The GitHub edition is signed with Developer ID and notarized by Apple. It also supports kubeconfig exec plugins, which the App Store edition disables.

## Requirements

- macOS 14 or later
- Swift 6, for example via Xcode
- Rune talks to Kubernetes through its native in-app Kubernetes client.

## Build and Run

```bash
swift build
swift run RuneApp
```

Release build:

```bash
swift build -c release --product RuneApp
```

## App Bundle

```bash
./scripts/build-macos-app.sh
```

Produces `dist/Rune.app`.

## Development

```bash
swift test
```

## License

Rune is source-available. Personal and other non-commercial use is free.
Business use requires a paid commercial license or an authorized store
purchase, including through the Mac App Store. See [LICENSE](LICENSE).

## Security

Report security problems privately. See [SECURITY.md](SECURITY.md).

## Support Rune

If you want to support Rune development, buy the app on the Mac App Store:

- [Buy RuneApp on the Mac App Store](https://apps.apple.com/us/app/runeapp/id6762515322?mt=12)

You can also support development through PayPal:

- [☕ Send 1 USD](https://paypal.me/viktornyberg1/1USD)
- [🍺 Send 2.99 USD](https://paypal.me/viktornyberg1/2.99USD)
- [🍻 Send 4.99 USD](https://paypal.me/viktornyberg1/4.99USD)

<a id="full-screenshot-grid"></a>

## Full Screenshot Grid

<p>
  <img src="assets/screenshot/ui/3.3/01-overview.png" alt="Rune cluster overview" width="49%">
  <img src="assets/screenshot/ui/3.3/02-pod-logs.png" alt="Rune pod logs from every container with timestamps" width="49%">
</p>

<p>
  <img src="assets/screenshot/ui/3.3/03-deployment-logs.png" alt="Rune logs from every pod in a deployment" width="49%">
  <img src="assets/screenshot/ui/3.3/04-terminal-with-logs.png" alt="Rune pod shell with logs" width="49%">
</p>

<p>
  <img src="assets/screenshot/ui/3.3/05-command-palette.png" alt="Rune command palette" width="49%">
  <img src="assets/screenshot/ui/3.3/06-yaml-validation.png" alt="Rune YAML editing with validation" width="49%">
</p>

<p>
  <img src="assets/screenshot/ui/3.3/07-rbac-can-i.png" alt="Rune RBAC Can I check" width="49%">
  <img src="assets/screenshot/ui/3.3/08-auth-doctor.png" alt="Rune Auth Doctor" width="49%">
</p>

<p>
  <img src="assets/screenshot/ui/3.3/09-networking.png" alt="Rune service networking" width="49%">
  <img src="assets/screenshot/ui/3.3/10-settings-over-app.png" alt="Rune settings" width="49%">
</p>
