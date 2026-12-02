#!/usr/bin/env bash
# One-time Umcode installer for Linux x64: AppImage, desktop entry, CLI and install receipt.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: install-linux.sh [options]

Installs the Umcode desktop AppImage (and the umcode CLI when a CLI archive is present),
creates a desktop entry and writes the install receipt that `umcode update` reads.

Source (default: newest nightly release of UMCEKO/t3code):
  --from-dir DIR      install from a local build folder holding Umcode*.AppImage,
                      an optional SHA256SUMS and an optional umcode-*-linux-x64.tar.gz
  --repo OWNER/NAME   GitHub repository to install from (default: UMCEKO/t3code)
  --channel CHANNEL   nightly or stable (default: nightly)
  --version VERSION   install this exact release instead of the newest one
  --base-url URL      download releases from URL/v<version>/<file> instead of GitHub

Destination:
  --dest PATH         AppImage path (default: ~/.local/share/umcode/Umcode.AppImage)
  --no-cli            do not install the umcode CLI
  -h, --help          show this help

Environment: T3CODE_HOME (default ~/.t3) holds the receipt and the CLI runtime;
T3CODE_INSTALL_BIN_DIR (default ~/.local/bin) receives the umcode command;
XDG_DATA_HOME (default ~/.local/share) receives the desktop entry.
EOF
}

fail() {
  printf 'install-linux.sh: %s\n' "$*" >&2
  exit 1
}

note() {
  printf '%s\n' "$*"
}

repo="UMCEKO/t3code"
channel="nightly"
pinned_version=""
base_url=""
from_dir=""
install_cli=1
data_home="${XDG_DATA_HOME:-$HOME/.local/share}"
dest="${data_home}/umcode/Umcode.AppImage"
t3_home="${T3CODE_HOME:-$HOME/.t3}"
bin_dir="${T3CODE_INSTALL_BIN_DIR:-$HOME/.local/bin}"

need_value() {
  [ "$#" -ge 2 ] && [ -n "$2" ] || fail "$1 needs a value"
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --from-dir) need_value "$@"; from_dir="$2"; shift 2 ;;
    --repo) need_value "$@"; repo="$2"; shift 2 ;;
    --channel) need_value "$@"; channel="$2"; shift 2 ;;
    --version) need_value "$@"; pinned_version="${2#v}"; shift 2 ;;
    --base-url) need_value "$@"; base_url="${2%/}"; shift 2 ;;
    --dest) need_value "$@"; dest="$2"; shift 2 ;;
    --no-cli) install_cli=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; fail "unknown option: $1" ;;
  esac
done

case "$channel" in nightly|stable) ;; *) fail "--channel must be nightly or stable" ;; esac
case "$repo" in */*) ;; *) fail "--repo must look like OWNER/NAME" ;; esac
[ "$(uname -s)" = "Linux" ] || fail "this installer is for Linux"
case "$(uname -m)" in x86_64|amd64) ;; *) fail "only Linux x64 builds are published" ;; esac
case "$dest" in /*) ;; *) dest="$PWD/$dest" ;; esac
[ -z "$from_dir" ] || { [ -d "$from_dir" ] || fail "not a directory: $from_dir"; from_dir="$(cd -- "$from_dir" && pwd)"; }
case "$t3_home" in /*) ;; *) t3_home="$PWD/$t3_home" ;; esac

command -v tar >/dev/null 2>&1 || fail "tar is required"
if command -v sha256sum >/dev/null 2>&1; then
  checksum() { sha256sum < "$1" | cut -d' ' -f1; }
elif command -v shasum >/dev/null 2>&1; then
  checksum() { shasum -a 256 < "$1" | cut -d' ' -f1; }
else
  fail "sha256sum or shasum is required"
fi
if command -v curl >/dev/null 2>&1; then
  fetch() { curl -fsSL --retry 3 --connect-timeout 20 "$1"; }
  download() { curl -fL --retry 3 --connect-timeout 20 --progress-bar -o "$2" "$1"; }
elif command -v wget >/dev/null 2>&1; then
  fetch() { wget -qO- "$1"; }
  download() { wget -q --show-progress -O "$2" "$1"; }
else
  fail "curl or wget is required"
fi

json_escape() {
  printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

work="$(mktemp -d "${TMPDIR:-/tmp}/umcode-install-XXXXXX")"
cleanup() { rm -rf "$work"; }
trap cleanup EXIT

sums_file="${work}/SHA256SUMS"
appimage_src=""
appimage_name=""
cli_src=""
cli_name=""
version=""
source_json=""

sums_entry() {
  awk -v name="$1" '{ file = $2; sub(/^\*/, "", file); if (file == name) { print $1; exit } }' "$sums_file"
}

sums_find() {
  awk -v pattern="$1" '{ file = $2; sub(/^\*/, "", file); if (file ~ pattern) { print file; exit } }' "$sums_file"
}

verify() {
  local file="$1" name="$2" expected actual
  expected="$(sums_entry "$name")"
  [ -n "$expected" ] || fail "SHA256SUMS does not list ${name}"
  actual="$(checksum "$file")"
  [ "$actual" = "$expected" ] || fail "${name} does not match its SHA256SUMS checksum; refusing to install it"
}

if [ -n "$from_dir" ]; then
  # Newest Umcode*.AppImage by modification time.
  appimage_name="$(cd "$from_dir" && ls -t Umcode*.AppImage 2>/dev/null | head -n 1 || true)"
  [ -n "$appimage_name" ] || fail "no Umcode*.AppImage in ${from_dir}"
  appimage_src="${from_dir}/${appimage_name}"
  if [ -f "${from_dir}/SHA256SUMS" ]; then
    cp "${from_dir}/SHA256SUMS" "$sums_file"
    verify "$appimage_src" "$appimage_name"
  else
    note "No SHA256SUMS in ${from_dir}; installing without a checksum check."
  fi
  cli_name="$(cd "$from_dir" && ls -t umcode-*-linux-x64.tar.gz 2>/dev/null | head -n 1 || true)"
  [ -z "$cli_name" ] || cli_src="${from_dir}/${cli_name}"
  version="local-$(checksum "$appimage_src" | cut -c1-12)"
  source_json="{\"kind\":\"local\",\"dir\":\"$(json_escape "$from_dir")\"}"
else
  tag=""
  if [ -n "$pinned_version" ]; then
    tag="v${pinned_version}"
  else
    note "Looking for the newest ${channel} release of ${repo}..."
    index="$(fetch "https://api.github.com/repos/${repo}/releases?per_page=100")" || fail "could not list releases of ${repo}"
    if [ "$channel" = "nightly" ]; then
      tag_pattern='^v[0-9]+\.[0-9]+\.[0-9]+-nightly\.[0-9]{8}\.[0-9]+$'
    else
      tag_pattern='^v[0-9]+\.[0-9]+\.[0-9]+$'
    fi
    tag="$(printf '%s\n' "$index" | grep -o '"tag_name": *"[^"]*"' | sed 's/.*"\([^"]*\)"$/\1/' | grep -E "$tag_pattern" | head -n 1 || true)"
    [ -n "$tag" ] || fail "no published ${channel} release found on ${repo}"
  fi
  version="${tag#v}"
  release_base="${base_url:-https://github.com/${repo}/releases/download}/${tag}"
  fetch "${release_base}/SHA256SUMS" > "$sums_file" || fail "could not download SHA256SUMS of ${tag}"
  appimage_name="$(sums_find '^Umcode.*\.AppImage$')"
  [ -n "$appimage_name" ] || fail "SHA256SUMS of ${tag} lists no Umcode AppImage"
  note "Downloading ${appimage_name} (${version})..."
  appimage_src="${work}/${appimage_name}"
  download "${release_base}/${appimage_name}" "$appimage_src" || fail "could not download ${appimage_name}"
  verify "$appimage_src" "$appimage_name"
  if [ "$install_cli" = 1 ]; then
    cli_name="$(sums_find '^umcode-.*-linux-x64\.tar\.gz$')"
    if [ -n "$cli_name" ]; then
      cli_src="${work}/${cli_name}"
      download "${release_base}/${cli_name}" "$cli_src" || fail "could not download ${cli_name}"
      verify "$cli_src" "$cli_name"
    fi
  fi
  source_json="{\"kind\":\"release\",\"repository\":\"$(json_escape "$repo")\",\"channel\":\"${channel}\""
  [ -z "$base_url" ] || source_json="${source_json},\"baseUrl\":\"$(json_escape "$base_url")\""
  source_json="${source_json}}"
fi

appimage_running=0
for environ in /proc/[0-9]*/environ; do
  if (tr '\0' '\n' < "$environ") 2>/dev/null | grep -qxF "APPIMAGE=${dest}"; then
    appimage_running=1
    break
  fi
done

mkdir -p "$(dirname "$dest")"
dest_tmp="${dest}.install-$$"
cp "$appimage_src" "$dest_tmp"
chmod 755 "$dest_tmp"
mv -f "$dest_tmp" "$dest"
rm -f "${dest}.pending"
note "Installed ${dest}"

desktop_dir="${data_home}/applications"
icon_dir="${data_home}/icons/hicolor/512x512/apps"
icon_name="net.umceko.Umcode"
mkdir -p "$desktop_dir"
# Best effort: the AppImage carries its own icon; a failure only leaves the entry without one.
if (cd "$work" && timeout 30 "$dest" --appimage-extract .DirIcon >/dev/null 2>&1) && [ -f "${work}/squashfs-root/.DirIcon" ]; then
  mkdir -p "$icon_dir"
  cp -L "${work}/squashfs-root/.DirIcon" "${icon_dir}/${icon_name}.png" 2>/dev/null || true
fi
desktop_file="${desktop_dir}/net.umceko.Umcode.desktop"
desktop_exec="${dest//\\/\\\\}"
desktop_exec="${desktop_exec//\"/\\\"}"
cat > "${desktop_file}.tmp" <<EOF
[Desktop Entry]
Type=Application
Name=Umcode
Comment=Unofficial fork based on the T3 Code source code
Exec="${desktop_exec}" %U
Icon=${icon_name}
Terminal=false
Categories=Development;
StartupWMClass=net.umceko.Umcode
MimeType=x-scheme-handler/umcode;
EOF
mv -f "${desktop_file}.tmp" "$desktop_file"
note "Created ${desktop_file}"
if command -v update-desktop-database >/dev/null 2>&1; then
  update-desktop-database "$desktop_dir" >/dev/null 2>&1 || true
fi

if [ "$install_cli" = 1 ] && [ -n "$cli_src" ]; then
  cli_version="${cli_name#umcode-}"
  cli_version="${cli_version%-linux-x64.tar.gz}"
  versions_dir="${t3_home}/runtime/versions"
  target_dir="${versions_dir}/${cli_version}"
  if [ -f "${target_dir}/.install-complete" ] && [ "$(cat "${target_dir}/.install-complete")" = "$cli_version" ]; then
    note "umcode ${cli_version} is already unpacked in ${target_dir}"
  else
    mkdir -p "$versions_dir"
    staging="$(mktemp -d "${versions_dir}/.staging-XXXXXX")"
    tar -xzf "$cli_src" -C "$staging" --strip-components=1
    [ -x "${staging}/umcode" ] || { rm -rf "$staging"; fail "${cli_name} holds no umcode executable"; }
    printf '%s\n' "$cli_version" > "${staging}/.install-complete"
    rm -rf "$target_dir"
    mv "$staging" "$target_dir"
  fi
  launcher="${bin_dir}/umcode"
  mkdir -p "$bin_dir"
  if [ -e "$launcher" ] && ! grep -qF "${versions_dir}/" "$launcher" 2>/dev/null; then
    note "Left ${launcher} alone: it is not an Umcode launcher. Run ${target_dir}/umcode instead."
  else
    launcher_tmp="$(mktemp "${bin_dir}/.umcode.XXXXXX")"
    printf "#!/bin/sh\nexec '%s' \"\$@\"\n" "${target_dir}/umcode" > "$launcher_tmp"
    chmod 755 "$launcher_tmp"
    mv -f "$launcher_tmp" "$launcher"
    launchers="${t3_home}/runtime/launchers"
    grep -qxF "$launcher" "$launchers" 2>/dev/null || printf '%s\n' "$launcher" >> "$launchers"
    note "Installed ${launcher} (umcode ${cli_version})"
    case ":${PATH}:" in *":${bin_dir}:"*) ;; *) note "Add ${bin_dir} to your PATH to run umcode." ;; esac
  fi
elif [ "$install_cli" = 1 ]; then
  note "No umcode CLI archive found; the CLI was not installed."
fi

mkdir -p "$t3_home"
receipt="${t3_home}/fork-install-receipt.json"
printf '{"source":%s,"appImagePath":"%s","installedVersion":"%s","updatedAt":"%s"}\n' \
  "$source_json" "$(json_escape "$dest")" "$(json_escape "$version")" "$(date -u +%Y-%m-%dT%H:%M:%S.000Z)" > "${receipt}.tmp"
mv -f "${receipt}.tmp" "$receipt"
note "Wrote ${receipt}"

if [ "$appimage_running" = 1 ]; then
  note "Umcode from ${dest} is running; quit and restart it to switch to ${version}."
fi
cat <<EOF

Done. Your data stays in ${t3_home}/userdata.

The AUR package is untouched, and a running T3 Code was not stopped. When you are ready,
quit T3 Code and remove the old package once:
  sudo pacman -Rns t3code-nightly-bin
(use your AUR helper's equivalent, e.g. yay -Rns t3code-nightly-bin).
From now on, \`umcode update\` updates the CLI and this AppImage from the receipt.
EOF
