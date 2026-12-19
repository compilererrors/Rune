cask "rune" do
  version "3.4,91"
  sha256 "dd5a62ef5585d4ba84cdceff0e5e35b4e5c9506d94a3974fb3589ad71f0ee712"

  url "https://github.com/compilererrors/Rune/releases/download/v#{version.csv.first}-build#{version.csv.second}/Rune-#{version.csv.first}-macOS-arm64.zip"
  name "Rune"
  desc "Native Kubernetes cluster manager"
  homepage "https://github.com/compilererrors/Rune"

  depends_on arch: :arm64
  depends_on macos: :sonoma

  app "Rune.app"
end
