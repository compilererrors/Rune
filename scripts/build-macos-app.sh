#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
APP_NAME="Rune"
PRODUCT_NAME="RuneApp"
CONFIGURATION="${CONFIGURATION:-release}"
DIST_DIR="${ROOT_DIR}/dist"
APP_BUNDLE="${APP_BUNDLE:-${DIST_DIR}/${APP_NAME}.app}"
ICON_SOURCE="${ICON_SOURCE:-${ROOT_DIR}/assets/rune_wheel.icns}"
ICON_NAME="AppIcon.icns"
BUNDLE_IDENTIFIER="${BUNDLE_IDENTIFIER:-app.rune.local}"
MARKETING_VERSION="${MARKETING_VERSION:-0.1.0}"
BUNDLE_VERSION="${BUNDLE_VERSION:-1}"
ENABLE_EXTERNAL_COMMANDS="${ENABLE_EXTERNAL_COMMANDS:-1}"

case "${ENABLE_EXTERNAL_COMMANDS}" in
  1|true|TRUE|yes|YES|on|ON)
    ENABLE_EXTERNAL_COMMANDS_PLIST_BOOL="true"
    ;;
  *)
    ENABLE_EXTERNAL_COMMANDS_PLIST_BOOL="false"
    ;;
esac

cd "${ROOT_DIR}"

swift build -c "${CONFIGURATION}" --product "${PRODUCT_NAME}"

BIN_DIR="$(swift build -c "${CONFIGURATION}" --show-bin-path)"
BIN_PATH="${BIN_DIR}/${PRODUCT_NAME}"

if [[ ! -x "${BIN_PATH}" ]]; then
  echo "Could not find binary at: ${BIN_PATH}" >&2
  exit 1
fi

rm -rf "${APP_BUNDLE}"
mkdir -p "${APP_BUNDLE}/Contents/MacOS"
mkdir -p "${APP_BUNDLE}/Contents/Resources"

cp "${BIN_PATH}" "${APP_BUNDLE}/Contents/MacOS/${PRODUCT_NAME}"

# Keep symbols in a dSYM next to dist and ship a stripped binary.
if [[ "${CONFIGURATION}" == "release" && "${STRIP_RELEASE_BINARY:-1}" == "1" ]]; then
  DSYM_PATH="${DSYM_PATH:-${ROOT_DIR}/dist/dSYMs/${PRODUCT_NAME}-${MARKETING_VERSION}-${BUNDLE_VERSION}.dSYM}"
  mkdir -p "$(dirname "${DSYM_PATH}")"
  rm -rf "${DSYM_PATH}"
  xcrun dsymutil "${BIN_PATH}" -o "${DSYM_PATH}"
  xcrun strip "${APP_BUNDLE}/Contents/MacOS/${PRODUCT_NAME}"
fi

if [[ -f "${ICON_SOURCE}" ]]; then
  cp "${ICON_SOURCE}" "${APP_BUNDLE}/Contents/Resources/${ICON_NAME}"
else
  echo "Warning: no app icon found at ${ICON_SOURCE}; continuing without an icon." >&2
fi

for resource_bundle in "${BIN_DIR}"/*.bundle; do
  [[ -d "${resource_bundle}" ]] || continue
  cp -R "${resource_bundle}" "${APP_BUNDLE}/Contents/Resources/"
done

cat > "${APP_BUNDLE}/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
	<key>CFBundleName</key>
	<string>Rune</string>
	<key>CFBundleDisplayName</key>
	<string>Rune</string>
	<key>CFBundleDevelopmentRegion</key>
	<string>en</string>
	<key>CFBundleLocalizations</key>
	<array>
		<string>en</string>
		<string>es</string>
		<string>de</string>
		<string>fr</string>
		<string>hi</string>
		<string>zh-Hans</string>
		<string>sv</string>
		<string>ja</string>
		<string>ko</string>
		<string>pt-BR</string>
		<string>it</string>
		<string>nl</string>
		<string>zh-Hant</string>
		<string>pl</string>
		<string>da</string>
		<string>nb</string>
		<string>fi</string>
		<string>tr</string>
		<string>uk</string>
		<string>ru</string>
		<string>cs</string>
		<string>vi</string>
		<string>id</string>
		<string>el</string>
		<string>hu</string>
		<string>ro</string>
		<string>ca</string>
		<string>hr</string>
		<string>sk</string>
		<string>th</string>
		<string>ms</string>
		<string>pt-PT</string>
	</array>
	<key>CFBundleExecutable</key>
	<string>RuneApp</string>
	<key>CFBundleIdentifier</key>
	<string>__BUNDLE_IDENTIFIER__</string>
	<key>CFBundleIconFile</key>
	<string>AppIcon.icns</string>
	<key>CFBundlePackageType</key>
	<string>APPL</string>
	<key>CFBundleShortVersionString</key>
	<string>__MARKETING_VERSION__</string>
	<key>CFBundleVersion</key>
	<string>__BUNDLE_VERSION__</string>
	<key>RuneDistribution</key>
	<string>direct</string>
	<key>RuneExternalCommandsEnabled</key>
	<__ENABLE_EXTERNAL_COMMANDS__/>
	<key>LSMinimumSystemVersion</key>
	<string>14.0</string>
	<key>LSApplicationCategoryType</key>
	<string>public.app-category.developer-tools</string>
	<key>ITSAppUsesNonExemptEncryption</key>
	<false/>
	<key>NSHighResolutionCapable</key>
	<true/>
	<key>UTExportedTypeDeclarations</key>
	<array>
		<!-- A terminal or log tab while it is dragged within its tab bar; never leaves the app. -->
		<dict>
			<key>UTTypeIdentifier</key>
			<string>app.rune.terminal-tab</string>
			<key>UTTypeDescription</key>
			<string>Rune terminal tab</string>
			<key>UTTypeConformsTo</key>
			<array>
				<string>public.data</string>
			</array>
		</dict>
	</array>
	<key>NSAppTransportSecurity</key>
	<dict>
		<!-- Kubernetes API servers are user-configured dynamic hosts, often with private CAs.
		     Rune still validates TLS explicitly from kubeconfig CA/client settings in code. -->
		<key>NSAllowsArbitraryLoads</key>
		<true/>
	</dict>
</dict>
</plist>
PLIST

perl -0pi \
  -e "s/__BUNDLE_IDENTIFIER__/${BUNDLE_IDENTIFIER}/g; s/__MARKETING_VERSION__/${MARKETING_VERSION}/g; s/__BUNDLE_VERSION__/${BUNDLE_VERSION}/g; s/__ENABLE_EXTERNAL_COMMANDS__/${ENABLE_EXTERNAL_COMMANDS_PLIST_BOOL}/g" \
  "${APP_BUNDLE}/Contents/Info.plist"

if ! command -v codesign >/dev/null 2>&1; then
  echo "codesign is required to seal and verify the completed app bundle." >&2
  exit 1
fi

codesign --force --deep --sign - --timestamp=none "${APP_BUNDLE}"
codesign --verify --deep --strict --verbose=2 "${APP_BUNDLE}"

echo "Byggt: ${APP_BUNDLE}"
echo "Start with: open \"${APP_BUNDLE}\""
echo "Debug (stdout+stderr via tee): RUNE_VERBOSE_DEBUG_TRACE=1 RUNE_DIAGNOSTICS_LOGGING=1 RUNE_LOG_TO_STDERR=1 \"${APP_BUNDLE}/Contents/MacOS/${PRODUCT_NAME}\" 2>&1 | tee ~/Desktop/rune-k8s-debug.log"
