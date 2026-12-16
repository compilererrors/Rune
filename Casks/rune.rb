cask "rune" do
  version "3.3,89"
  sha256 "f1c2ee6c2f87af5d553ff8de5a8be8798dc314ea72b95ef3a7a5eae80a6219cb"

  url "https://github.com/compilererrors/Rune/releases/download/v#{version.csv.first}-build#{version.csv.second}/Rune-#{version.csv.first}-macOS-arm64.zip"
  name "Rune"
  desc "Native Kubernetes cluster manager"
  homepage "https://github.com/compilererrors/Rune"

  depends_on arch: :arm64
  depends_on macos: :sonoma

  app "Rune.app"
end
