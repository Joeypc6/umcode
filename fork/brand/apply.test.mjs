import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { applyRebrand } from "./apply.mjs";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

function hasImageTools() {
  for (const cmd of ["magick", "convert"]) {
    try {
      execFileSync("which", [cmd], { stdio: "ignore" });
      return true;
    } catch {
      continue;
    }
  }
  return false;
}

const REQUIRED_FILES = [
  "apps/web/index.html",
  "apps/web/public/manifest.webmanifest",
  "apps/web/vite.config.ts",
  "apps/web/src/branding.ts",
  "apps/web/src/components/T3Wordmark.tsx",
  "apps/web/src/components/sidebar/SidebarChrome.tsx",
  "apps/web/src/components/settings/AboutVersionTitle.tsx",
  "apps/web/src/components/chat/McpAppFrame.tsx",
  "apps/desktop/package.json",
  "apps/desktop/src/app/DesktopEnvironment.ts",
  "apps/desktop/src/app/DesktopEarlyElectronStartup.ts",
  "apps/desktop/src/app/DesktopStatePaths.ts",
  "apps/desktop/src/app/DesktopUserData.ts",
  "apps/desktop/src/app/DesktopCliShim.ts",
  "apps/desktop/src/app/DesktopCliCommand.ts",
  "apps/desktop/src/electron/ElectronProtocol.ts",
  "apps/desktop/resources/linux/com.t3tools.t3code.metainfo.xml",
  "scripts/build-desktop-artifact.ts",
  "apps/server/vite.config.ts",
  "apps/server/src/binCli.ts",
  "apps/server/src/cli/install.ts",
  "scripts/build-cli-archive.ts",
  "scripts/smoke-cli-archive.ts",
];

function writeFile(root, relPath, content) {
  const fullPath = path.join(root, relPath);
  mkdirSync(path.dirname(fullPath), { recursive: true });
  writeFileSync(fullPath, content, "utf8");
}

function makeSyntheticRepo(t) {
  const dir = mkdtempSync(path.join(os.tmpdir(), "umcode-rebrand-synth-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  writeFile(dir, "apps/web/index.html", '<title>T3 Code</title><div aria-label="T3 Code splash screen"><img alt="T3 Code" /></div>');
  writeFile(dir, "apps/web/public/manifest.webmanifest", '{"name": "T3 Code", "short_name": "T3 Code"}');
  writeFile(dir, "apps/web/vite.config.ts", 'const title = formatAppDisplayName({ baseName: "T3 Code", stageLabel });');
  writeFile(dir, "apps/web/src/branding.ts", 'export const APP_BASE_NAME = x ?? "T3 Code";\nexport const DESKTOP_DOWNLOAD_URL = "https://t3.codes/download";');
  writeFile(dir, "apps/web/src/components/T3Wordmark.tsx", "export function T3Wordmark() { return null; }");
  writeFile(dir, "apps/web/src/components/sidebar/SidebarChrome.tsx", '<T3Wordmark aria-label="T3" />');
  writeFile(dir, "apps/web/src/components/settings/AboutVersionTitle.tsx", "<span><code>v</code>\n    </span>");
  writeFile(dir, "apps/web/src/components/chat/McpAppFrame.tsx", "const ua = `t3-code/${APP_VERSION}`;");
  writeFile(dir, "apps/desktop/package.json", '{"productName": "T3 Code (Beta)"}');
  writeFile(dir, "apps/desktop/src/app/DesktopEnvironment.ts", 'const APP_BASE_NAME = "T3 Code";\nconst id = d ? "com.t3tools.t3code.dev" : "com.t3tools.t3code";');
  writeFile(dir, "apps/desktop/src/app/DesktopEarlyElectronStartup.ts", 'const e = d ? "com.t3tools.T3Code.Development.desktop" : "com.t3tools.T3Code.desktop";');
  writeFile(dir, "apps/desktop/src/app/DesktopStatePaths.ts", 'const a = ".t3"; const b = "userdata";');
  writeFile(dir, "apps/desktop/src/app/DesktopUserData.ts", 'const cur = "t3code-v2";');
  writeFile(dir, "apps/desktop/src/app/DesktopCliShim.ts", 'const f = environment.platform === "win32" ? "t3.cmd" : "t3";');
  writeFile(
    dir,
    "apps/desktop/src/app/DesktopCliCommand.ts",
    'const link = path.join(directory, "t3");\nconst n = w ? ["t3.cmd", "t3.exe"] : ["t3"];\nconst m = "Another t3 command is already here";',
  );
  writeFile(dir, "apps/desktop/src/electron/ElectronProtocol.ts", 'const DESKTOP_PRODUCTION_SCHEME = "t3code";\nconst DESKTOP_DEVELOPMENT_SCHEME = "t3code-dev";');
  writeFile(dir, "apps/desktop/resources/linux/com.t3tools.t3code.metainfo.xml", "<component/>");
  writeFile(
    dir,
    "scripts/build-desktop-artifact.ts",
    [
      'const DESKTOP_APP_ID = "com.t3tools.t3code";',
      'const n = isN ? "T3 Code (Nightly)" : (x ?? "T3 Code");',
      'artifactName: "T3-Code-${version}-${arch}.${ext}",',
      'updateChannel === "nightly" ? "T3-Code-Nightly-${arch}.${ext}" : "T3-Code-${arch}.${ext}",',
      'executableName: "t3code",',
      'synopsis: "Desktop GUI for coding agents",',
      'maintainer: "T3 Tools <hello@t3.codes>",',
      'name: "T3 Code",\n          schemes: ["t3code", "t3code-dev"],',
      'StartupWMClass: "com.t3tools.T3Code",',
      'path=/usr/share/metainfo/com.t3tools.t3code.metainfo.xml',
      'path=/usr/share/doc/t3code/copyright',
      'name: "t3code",',
      'description: "T3 Code is an open-source desktop app for coding agents. Work with your existing agent subscriptions, review code changes, and run commands in your projects. Connect from desktop, web, or mobile to continue working remotely.",',
    ].join("\n"),
  );
  writeFile(dir, "apps/server/vite.config.ts", 'fileName: "t3",');
  writeFile(
    dir,
    "apps/server/src/binCli.ts",
    [
      'Command.make("t3", {})',
      '"Run T3 Code in this terminal and open it in your browser. To use it from your other devices, run `t3 up`."',
      'commandPath: ["t3"]',
      'commandPath: ["t3", "connect"]',
    ].join("\n"),
  );
  writeFile(
    dir,
    "scripts/build-cli-archive.ts",
    [
      "return `t3-${version}-${cliArchivePlatformKey(platform, arch)}`;",
      'const executableName = input.platform === "win" ? "t3.exe" : "t3";',
      'const target = `t3-${targetKey}${input.platform === "win" ? ".exe" : ""}`;',
    ].join("\n"),
  );
  writeFile(
    dir,
    "apps/server/src/cli/install.ts",
    'const name = windows ? "t3.cmd" : "t3";\nconst names = windows ? ["t3.cmd", "t3.exe"] : ["t3"];',
  );
  writeFile(dir, "scripts/smoke-cli-archive.ts", 'const exe = platform === "win32" ? "t3.exe" : "t3";');

  return dir;
}

test("applyRebrand transforms branding, embeds unofficial notice, and preserves ~/.t3/userdata", (t) => {
  const dir = makeSyntheticRepo(t);
  const res = applyRebrand({ repoRoot: dir, version: "0.1.13-nightly.20261202.1", skipIcons: true });
  assert.equal(res.isNightly, true);

  const indexHtml = readFileSync(path.join(dir, "apps/web/index.html"), "utf8");
  assert.match(indexHtml, /<title>Umcode<\/title>/);
  assert.doesNotMatch(indexHtml, /T3 Code/);

  const about = readFileSync(path.join(dir, "apps/web/src/components/settings/AboutVersionTitle.tsx"), "utf8");
  assert.match(about, /Unofficial fork based on the T3 Code source code/);

  const desktopCfg = readFileSync(path.join(dir, "scripts/build-desktop-artifact.ts"), "utf8");
  assert.match(desktopCfg, /net\.umceko\.umcode/);
  assert.match(desktopCfg, /Umcode-Nightly-\$\{arch\}\.\$\{ext\}/);
  assert.match(desktopCfg, /executableName: "umcode"/);

  const cliArchive = readFileSync(path.join(dir, "scripts/build-cli-archive.ts"), "utf8");
  assert.match(cliArchive, /umcode-\$\{version\}/);
  assert.match(cliArchive, /"umcode"/);

  const statePaths = readFileSync(path.join(dir, "apps/desktop/src/app/DesktopStatePaths.ts"), "utf8");
  assert.match(statePaths, /"\.t3"/);
  assert.match(statePaths, /"userdata"/);
});

test("applyRebrand fails loudly when upstream drifts or data dir pinning breaks", (t) => {
  const dir = makeSyntheticRepo(t);
  writeFile(dir, "apps/desktop/src/app/DesktopStatePaths.ts", 'const a = ".changed";');
  assert.throws(
    () => applyRebrand({ repoRoot: dir, version: "0.1.13", skipIcons: true }),
    /no longer pins ~\/\.t3\/userdata/,
  );

  const driftDir = makeSyntheticRepo(t);
  writeFile(driftDir, "apps/desktop/src/app/DesktopEnvironment.ts", "const OTHER = 1;");
  assert.throws(
    () => applyRebrand({ repoRoot: driftDir, version: "0.1.13", skipIcons: true }),
    /Rebrand target "desktop APP_BASE_NAME" not found/,
  );
});

test("applyRebrand matches every live upstream file when full checkout is present", (t) => {
  if (!REQUIRED_FILES.every((rel) => existsSync(path.join(REPO_ROOT, rel)))) {
    t.skip("Sparse checkout (fork/ only); live upstream files verified in full checkout.");
    return;
  }

  const staging = mkdtempSync(path.join(os.tmpdir(), "umcode-rebrand-live-"));
  t.after(() => rmSync(staging, { recursive: true, force: true }));

  for (const rel of REQUIRED_FILES) {
    const dest = path.join(staging, rel);
    mkdirSync(path.dirname(dest), { recursive: true });
    cpSync(path.join(REPO_ROOT, rel), dest);
  }

  const renderIcons = hasImageTools();
  applyRebrand({ repoRoot: staging, version: "0.1.13-nightly.20261202.1", skipIcons: !renderIcons });

  if (renderIcons) {
    assert.equal(existsSync(path.join(staging, "assets/nightly/nightly-universal-1024.png")), true);
    assert.equal(existsSync(path.join(staging, "assets/prod/black-universal-1024.png")), true);
    assert.equal(existsSync(path.join(staging, "apps/web/public/favicon.ico")), true);
    assert.equal(existsSync(path.join(staging, "apps/web/public/icon-512x512.png")), true);
  }

  const shim = readFileSync(path.join(staging, "apps/desktop/src/app/DesktopCliShim.ts"), "utf8");
  assert.match(shim, /"umcode"/);
  assert.doesNotMatch(shim, /"t3"/);

  const wordmark = readFileSync(path.join(staging, "apps/web/src/components/T3Wordmark.tsx"), "utf8");
  assert.match(wordmark, /viewBox="0 0 112 56"/);
  assert.doesNotMatch(wordmark, /M33\.4509/);
});
