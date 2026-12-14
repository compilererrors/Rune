cask "rune" do
  version "3.3,87"
  sha256 "6d8cae16ad4159e4006be288ed71d045ad66adde4460f4b70ad71ad27ba53ff0"

  url "https://github.com/compilererrors/Rune/releases/download/v#{version.csv.first}-build#{version.csv.second}/Rune-#{version.csv.first}-macOS-arm64.zip"
  name "Rune"
  desc "Native Kubernetes cluster manager"
  homepage "https://github.com/compilererrors/Rune"

  depends_on arch: :arm64
  depends_on macos: :sonoma

  app "Rune.app"
end
