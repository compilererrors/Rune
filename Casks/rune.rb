cask "rune" do
  version "3.3,88"
  sha256 "ecd50eeed88027ef15dd9b479450eb816de2f82d68df292c5ac6a62d0204cdd4"

  url "https://github.com/compilererrors/Rune/releases/download/v#{version.csv.first}-build#{version.csv.second}/Rune-#{version.csv.first}-macOS-arm64.zip"
  name "Rune"
  desc "Native Kubernetes cluster manager"
  homepage "https://github.com/compilererrors/Rune"

  depends_on arch: :arm64
  depends_on macos: :sonoma

  app "Rune.app"
end
