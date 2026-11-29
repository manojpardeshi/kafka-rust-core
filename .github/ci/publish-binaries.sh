#!/usr/bin/env bash
set -euo pipefail

tag=${1:?Pass the release tag}
cd "${2:?Pass the directory with the three archives and SHA256SUMS}"
sha256sum --check SHA256SUMS
archives=("kbr-$tag-aarch64-apple-darwin.tar.gz" "kbr-$tag-aarch64-unknown-linux-musl.tar.gz" "kbr-$tag-x86_64-unknown-linux-musl.tar.gz")
for name in "${archives[@]}"; do test -s "$name"; done

# Create new releases as drafts so every download is ready at publication.
# A tag created through GitHub's UI can already have a published release.
existing=$(mktemp -d)
trap 'rm -rf -- "$existing"' EXIT
if ! gh release view "$tag" --json isDraft,assets > "$existing/release.json"; then
  flags=()
  if [[ "${tag%%+*}" == *-* ]]; then flags+=(--prerelease); fi
  gh release create "$tag" --verify-tag --generate-notes --draft "${flags[@]}"
  gh release view "$tag" --json isDraft,assets > "$existing/release.json"
fi
jq -r '.assets[].name' "$existing/release.json" > "$existing/names"
has_asset() { grep -Fxq -- "$1" "$existing/names"; }

# Verify the existing downloads before extending a published manifest. On a
# retry, keep archives already uploaded, even if a rebuild changed tar headers.
while IFS= read -r name; do
  case "$name" in
    "kbr-$tag-"*.tar.gz|SHA256SUMS)
      gh release download "$tag" --pattern "$name" --dir "$existing"
      ;;
  esac
done < "$existing/names"
if has_asset SHA256SUMS; then
  (cd "$existing" && sha256sum --strict --check SHA256SUMS)
fi
for name in "${archives[@]}"; do
  if ! has_asset "$name"; then
    gh release upload "$tag" "$name"
    cp "$name" "$existing/"
  fi
done
(
  cd "$existing"
  LC_ALL=C sha256sum "kbr-$tag-"*.tar.gz > new-manifest
  if ! cmp -s new-manifest SHA256SUMS; then
    if [[ -f SHA256SUMS ]]; then cp SHA256SUMS previous-manifest; fi
    cp new-manifest SHA256SUMS
    if ! gh release upload "$tag" SHA256SUMS --clobber; then
      if [[ -f previous-manifest ]]; then
        cp previous-manifest SHA256SUMS
        gh release upload "$tag" SHA256SUMS || true
      fi
      exit 1
    fi
  fi
)
if jq -e .isDraft "$existing/release.json" >/dev/null; then
  gh release edit "$tag" --draft=false
fi
