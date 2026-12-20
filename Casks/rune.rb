cask "rune" do
  version "3.5,93"
  sha256 "2b9e897e9efaf1283442be24906e9070eac73bef8b662813effb6e8f1d13438f"

  url "https://github.com/compilererrors/Rune/releases/download/v#{version.csv.first}-build#{version.csv.second}/Rune-#{version.csv.first}-macOS-arm64.zip"
  name "Rune"
  desc "Native Kubernetes cluster manager"
  homepage "https://github.com/compilererrors/Rune"

  depends_on arch: :arm64
  depends_on macos: :sonoma

  app "Rune.app"
end
