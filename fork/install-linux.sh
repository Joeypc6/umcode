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
  --yes               replace the AppImage even while Umcode is running from it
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
assume_yes=0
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
    --yes|-y) assume_yes=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; fail "unknown option: $1" ;;
  esac
done

# A name or version becomes a path segment and a URL segment, so only plain characters pass.
valid_asset() {
  case "$1" in ''|*[!A-Za-z0-9._+-]*|*..*|[!A-Za-z0-9]*) return 1 ;; esac
  return 0
}

valid_version() {
  case "$1" in ''|*[!A-Za-z0-9._-]*|*..*|[!0-9]*) return 1 ;; esac
  printf '%s\n' "$1" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z][0-9A-Za-z.-]*)?$'
}

case "$channel" in nightly|stable) ;; *) fail "--channel must be nightly or stable" ;; esac
printf '%s\n' "$repo" | grep -Eq '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$' || fail "--repo must look like OWNER/NAME"
[ -z "$pinned_version" ] || valid_version "$pinned_version" || fail "--version is not an exact version: ${pinned_version}"
[ "$(uname -s)" = "Linux" ] || fail "this installer is for Linux"
case "$(uname -m)" in x86_64|amd64) ;; *) fail "only Linux x64 builds are published" ;; esac
case "$dest" in /*) ;; *) dest="$PWD/$dest" ;; esac
[ -z "$from_dir" ] || { [ -d "$from_dir" ] || fail "not a directory: $from_dir"; from_dir="$(cd -- "$from_dir" && pwd)"; }
case "$t3_home" in /*) ;; *) t3_home="$PWD/$t3_home" ;; esac
case "${dest}${t3_home}${bin_dir}" in *[[:cntrl:]]*) fail "paths must not contain control characters" ;; esac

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
lock_file="${t3_home}/fork-update.lock"
lock_held=0
dest_stage=""
cli_stage=""
cli_staging=""
cleanup() {
  rm -rf "$work"
  [ -z "$dest_stage" ] || rm -f "$dest_stage"
  [ -z "$cli_stage" ] || rm -f "$cli_stage"
  [ -z "$cli_staging" ] || rm -rf "$cli_staging"
  if [ "$lock_held" = 1 ]; then rm -f "$lock_file"; fi
}
trap cleanup EXIT

sums_file="${work}/SHA256SUMS"
appimage_src=""
appimage_name=""
cli_src=""
cli_name=""
version=""
source_json=""
have_sums=0

sums_entry() {
  awk -v name="$1" '{ file = $2; sub(/^\*/, "", file); if (file == name) { print $1; exit } }' "$sums_file"
}

sums_find() {
  awk -v pattern="$1" '{ file = $2; sub(/^\*/, "", file); if (file ~ pattern) { print file; exit } }' "$sums_file"
}

# Checks the staged copy, the bytes that get installed, against its SHA256SUMS line.
verify_staged() {
  local file="$1" name="$2" expected actual
  [ "$have_sums" = 1 ] || return 0
  expected="$(sums_entry "$name")"
  [ -n "$expected" ] || fail "SHA256SUMS does not list ${name}"
  actual="$(checksum "$file")"
  [ "$actual" = "$expected" ] || fail "${name} does not match its SHA256SUMS checksum; refusing to install it"
}

if [ -n "$from_dir" ]; then
  appimage_name="$(cd "$from_dir" && ls -t Umcode*.AppImage 2>/dev/null | head -n 1 || true)"
  [ -n "$appimage_name" ] || fail "no Umcode*.AppImage in ${from_dir}"
  valid_asset "$appimage_name" || fail "unsafe AppImage name in ${from_dir}: ${appimage_name}"
  appimage_src="${from_dir}/${appimage_name}"
  if [ -f "${from_dir}/SHA256SUMS" ]; then
    cp -- "${from_dir}/SHA256SUMS" "$sums_file"
    have_sums=1
  else
    note "No SHA256SUMS in ${from_dir}; installing without a checksum check."
  fi
  cli_name="$(cd "$from_dir" && ls -t umcode-*-linux-x64.tar.gz 2>/dev/null | head -n 1 || true)"
  if [ -n "$cli_name" ]; then
    valid_asset "$cli_name" || fail "unsafe CLI archive name in ${from_dir}: ${cli_name}"
    cli_src="${from_dir}/${cli_name}"
  fi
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
  valid_version "$version" || fail "the release version is not an exact version: ${version}"
  release_base="${base_url:-https://github.com/${repo}/releases/download}/${tag}"
  fetch "${release_base}/SHA256SUMS" > "$sums_file" || fail "could not download SHA256SUMS of ${tag}"
  have_sums=1
  appimage_name="$(sums_find '^Umcode.*\.AppImage$')"
  [ -n "$appimage_name" ] || fail "SHA256SUMS of ${tag} lists no Umcode AppImage"
  valid_asset "$appimage_name" || fail "SHA256SUMS of ${tag} names an unsafe AppImage: ${appimage_name}"
  note "Downloading ${appimage_name} (${version})..."
  appimage_src="${work}/${appimage_name}"
  download "${release_base}/${appimage_name}" "$appimage_src" || fail "could not download ${appimage_name}"
  if [ "$install_cli" = 1 ]; then
    cli_name="$(sums_find '^umcode-.*-linux-x64\.tar\.gz$')"
    if [ -n "$cli_name" ]; then
      valid_asset "$cli_name" || fail "SHA256SUMS of ${tag} names an unsafe CLI archive: ${cli_name}"
      cli_src="${work}/${cli_name}"
      download "${release_base}/${cli_name}" "$cli_src" || fail "could not download ${cli_name}"
    fi
  fi
  source_json="{\"kind\":\"release\",\"repository\":\"$(json_escape "$repo")\",\"channel\":\"${channel}\""
  [ -z "$base_url" ] || source_json="${source_json},\"baseUrl\":\"$(json_escape "$base_url")\""
  source_json="${source_json}}"
fi

cli_version=""
if [ "$install_cli" = 1 ] && [ -n "$cli_src" ]; then
  cli_version="${cli_name#umcode-}"
  cli_version="${cli_version%-linux-x64.tar.gz}"
  valid_version "$cli_version" || fail "the CLI archive name holds no exact version: ${cli_name}"
fi

lock_busy() {
  fail "another umcode update is running (lock ${lock_file}); wait for it, or delete ${lock_file} and ${lock_file}.reclaim if none is running"
}

try_lock() {
  if (set -o noclobber; printf '%s\n' "$$" > "$lock_file") 2>/dev/null; then
    lock_held=1
    return 0
  fi
  return 1
}

lock_holder() {
  cat "$lock_file" 2>/dev/null || true
}

# Only the holder of the .reclaim guard unlinks a stale lock, after re-reading it under the guard.
acquire_lock() {
  local holder again guard="${lock_file}.reclaim"
  mkdir -p "$t3_home"
  try_lock && return 0
  holder="$(lock_holder)"
  case "$holder" in ''|*[!0-9]*) lock_busy ;; esac
  [ ! -e "/proc/${holder}" ] || lock_busy
  mkdir "$guard" 2>/dev/null || lock_busy
  again="$(lock_holder)"
  if [ "$again" = "$holder" ]; then rm -f "$lock_file"; fi
  rmdir "$guard" 2>/dev/null || true
  try_lock && return 0
  lock_busy
}
acquire_lock

mkdir -p "$(dirname "$dest")"
dest_real="$(readlink -f -- "$dest" 2>/dev/null || printf '%s' "$dest")"
[ ! -d "$dest_real" ] || fail "${dest} is a directory, not an AppImage; refusing to replace it"
dest_dir="$(dirname "$dest_real")"
mkdir -p "$dest_dir"

# Running, or no process list to tell (the safe answer is not "stopped").
appimage_running=0
procs_seen=0
own_uid="$(id -u)"
# Tests point the process list at a fake tree.
proc_root="${UMCODE_PROC_DIR:-/proc}"
for environ in "$proc_root"/[0-9]*/environ; do
  proc_dir="${environ%/environ}"
  [ -d "$proc_dir" ] || continue
  procs_seen=1
  if ! environ_raw="$({ tr '\0' '\n' < "$environ"; } 2>/dev/null)"; then
    if [ "$(stat -c %u "$environ" 2>/dev/null || true)" = "$own_uid" ]; then
      if comm_raw="$(cat "$proc_dir/comm" 2>/dev/null)"; then
        if printf '%s' "$comm_raw" | grep -qiE 'umcode|t3code|apprun|appimage|electron'; then
          appimage_running=1
          break
        fi
      else
        appimage_running=1
        break
      fi
    fi
    continue
  fi
  environ_text="$(printf '%s\n' "$environ_raw" | sed -n 's/^APPIMAGE=//p')"
  [ -n "$environ_text" ] || continue
  while IFS= read -r value; do
    [ -n "$value" ] || continue
    if [ "$(readlink -f -- "$value" 2>/dev/null || printf '%s' "$value")" = "$dest_real" ]; then
      appimage_running=1
    fi
  done <<< "$environ_text"
  [ "$appimage_running" = 0 ] || break
done
[ "$procs_seen" = 1 ] || appimage_running=1
if [ "$appimage_running" = 1 ]; then
  note "Umcode may be running from ${dest_real}, or /proc could not be checked."
  [ "$assume_yes" = 1 ] || fail "replacing a running AppImage stops running turns and delegates; quit Umcode and rerun, or pass --yes"
fi

versions_dir="${t3_home}/runtime/versions"
target_dir="${versions_dir}/${cli_version}"
dest_stage="$(mktemp "${dest_dir}/.umcode-install-XXXXXX")"
cp -- "$appimage_src" "$dest_stage"
chmod 755 "$dest_stage"
verify_staged "$dest_stage" "$appimage_name"
if [ -n "$from_dir" ]; then
  version="local-$(checksum "$dest_stage" | cut -c1-12)"
fi
cli_unpacked=0
if [ "$install_cli" = 1 ] && [ -n "$cli_src" ]; then
  mkdir -p "$versions_dir"
  cli_stage="$(mktemp "${versions_dir}/.archive-XXXXXX")"
  cp -- "$cli_src" "$cli_stage"
  verify_staged "$cli_stage" "$cli_name"
  cli_sha="$(checksum "$cli_stage")"
  if [ -f "${target_dir}/.install-complete" ] && [ "$(cat "${target_dir}/.install-complete")" = "$cli_version" ] \
    && [ "$(cat "${target_dir}/.umcode-archive-sha256" 2>/dev/null || true)" = "$cli_sha" ]; then
    cli_unpacked=1
    rm -f "$cli_stage"
    cli_stage=""
  else
    # Unpacked and checked before the AppImage is touched, so a bad archive leaves the install as it was.
    cli_staging="$(mktemp -d "${versions_dir}/.staging-XXXXXX")"
    tar -xzf "$cli_stage" -C "$cli_staging" --strip-components=1 || fail "could not extract ${cli_name}"
    rm -f "$cli_stage"
    cli_stage=""
    [ -x "${cli_staging}/umcode" ] || fail "${cli_name} holds no umcode executable"
    printf '%s\n' "$cli_sha" > "${cli_staging}/.umcode-archive-sha256"
    printf '%s\n' "$cli_version" > "${cli_staging}/.install-complete"
  fi
fi
mv -f -- "$dest_stage" "$dest_real"
dest_stage=""
rm -f "${dest_real}.pending" "${dest_real}.pending.json"
note "Installed ${dest}"

desktop_dir="${data_home}/applications"
icon_dir="${data_home}/icons/hicolor/512x512/apps"
icon_name="net.umceko.Umcode"
mkdir -p "$desktop_dir"
# Best effort: the AppImage carries its own icon; a failure only leaves the entry without one.
if command -v timeout >/dev/null 2>&1 && (cd "$work" && timeout 30 "$dest" --appimage-extract .DirIcon >/dev/null 2>&1) && [ -f "${work}/squashfs-root/.DirIcon" ]; then
  mkdir -p "$icon_dir"
  cp -L "${work}/squashfs-root/.DirIcon" "${icon_dir}/${icon_name}.png" 2>/dev/null || true
fi
# Electron rewrites net.umceko.Umcode.desktop as a hidden NoDisplay entry on launch, so the menu entry has its own file.
desktop_file="${desktop_dir}/umcode.desktop"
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
EOF
mv -f "${desktop_file}.tmp" "$desktop_file"
note "Created ${desktop_file}"
if command -v update-desktop-database >/dev/null 2>&1; then
  update-desktop-database "$desktop_dir" >/dev/null 2>&1 || true
fi

if [ "$install_cli" = 1 ] && [ -n "$cli_src" ]; then
  if [ "$cli_unpacked" = 1 ]; then
    note "umcode ${cli_version} is already unpacked in ${target_dir}"
  else
    rm -rf "$target_dir"
    mv "$cli_staging" "$target_dir"
    cli_staging=""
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
  note "Quit and restart Umcode to switch to ${version}."
fi
cat <<EOF

Done. Your data stays in ${t3_home}/userdata.

The AUR package is untouched, and a running T3 Code was not stopped. When you are ready,
quit T3 Code and remove the old package once:
  sudo pacman -Rns t3code-nightly-bin
(use your AUR helper's equivalent, e.g. yay -Rns t3code-nightly-bin).
From now on, \`umcode update\` updates the CLI and this AppImage from the receipt.
EOF
