import * as NodeAssert from "node:assert/strict";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTest from "node:test";
import * as NodeURL from "node:url";

import { applyRebrand } from "./apply.mjs";

const REPO_ROOT = NodePath.resolve(
  NodePath.dirname(NodeURL.fileURLToPath(import.meta.url)),
  "../..",
);

function hasImageTools() {
  for (const cmd of ["magick", "convert"]) {
    try {
      NodeChildProcess.execFileSync("which", [cmd], { stdio: "ignore" });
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
  "apps/web/src/components/chat/TimelineUserMessageRow.tsx",
  "apps/web/src/components/chat/QueuedRunsControl.tsx",
  "apps/web/src/i18n/translations/en.json",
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
  "packages/shared/src/cliRelease.ts",
  "apps/server/src/cloud/pinnedRuntime.ts",
  "apps/server/src/cli/update.ts",
];

function writeFile(root, relPath, content) {
  const fullPath = NodePath.join(root, relPath);
  NodeFS.mkdirSync(NodePath.dirname(fullPath), { recursive: true });
  NodeFS.writeFileSync(fullPath, content, "utf8");
}

function makeSyntheticRepo(t) {
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "umcode-rebrand-synth-"));
  t.after(() => NodeFS.rmSync(dir, { recursive: true, force: true }));

  writeFile(
    dir,
    "apps/web/index.html",
    '<title>T3 Code</title><div aria-label="T3 Code splash screen"><img alt="T3 Code" /></div>',
  );
  writeFile(
    dir,
    "apps/web/public/manifest.webmanifest",
    '{"name": "T3 Code", "short_name": "T3 Code"}',
  );
  writeFile(
    dir,
    "apps/web/vite.config.ts",
    'const title = formatAppDisplayName({ baseName: "T3 Code", stageLabel });',
  );
  writeFile(
    dir,
    "apps/web/src/branding.ts",
    'export const APP_BASE_NAME = x ?? "T3 Code";\nexport const DESKTOP_DOWNLOAD_URL = "https://t3.codes/download";',
  );
  writeFile(
    dir,
    "apps/web/src/components/T3Wordmark.tsx",
    "export function T3Wordmark() { return null; }",
  );
  writeFile(
    dir,
    "apps/web/src/components/sidebar/SidebarChrome.tsx",
    '<T3Wordmark aria-label="T3" />',
  );
  writeFile(
    dir,
    "apps/web/src/components/settings/AboutVersionTitle.tsx",
    "<span><code>v</code>\n    </span>",
  );
  writeFile(
    dir,
    "apps/web/src/components/chat/McpAppFrame.tsx",
    "const ua = `t3-code/${APP_VERSION}`;",
  );
  writeFile(
    dir,
    "apps/web/src/components/chat/TimelineUserMessageRow.tsx",
    "<p><T>Sent by T3 Code</T></p>",
  );
  writeFile(
    dir,
    "apps/web/src/components/chat/QueuedRunsControl.tsx",
    "<p><T>Sent by T3 Code</T></p>",
  );
  writeFile(
    dir,
    "apps/web/src/i18n/translations/en.json",
    '{"de5c52c3f47ff209": "Sent by T3 Code"}',
  );
  writeFile(dir, "apps/desktop/package.json", '{"productName": "T3 Code (Beta)"}');
  writeFile(
    dir,
    "apps/desktop/src/app/DesktopEnvironment.ts",
    'const APP_BASE_NAME = "T3 Code";\nconst id = d ? "com.t3tools.t3code.dev" : "com.t3tools.t3code";',
  );
  writeFile(
    dir,
    "apps/desktop/src/app/DesktopEarlyElectronStartup.ts",
    'const e = d ? "com.t3tools.T3Code.Development.desktop" : "com.t3tools.T3Code.desktop";',
  );
  writeFile(
    dir,
    "apps/desktop/src/app/DesktopStatePaths.ts",
    'const a = ".t3"; const b = "userdata";',
  );
  writeFile(dir, "apps/desktop/src/app/DesktopUserData.ts", 'const cur = "t3code-v2";');
  writeFile(
    dir,
    "apps/desktop/src/app/DesktopCliShim.ts",
    'const f = environment.platform === "win32" ? "t3.cmd" : "t3";',
  );
  writeFile(
    dir,
    "apps/desktop/src/app/DesktopCliCommand.ts",
    'const link = path.join(directory, "t3");\nconst n = w ? ["t3.cmd", "t3.exe"] : ["t3"];\nconst m = "Another t3 command is already here";',
  );
  writeFile(
    dir,
    "apps/desktop/src/electron/ElectronProtocol.ts",
    'const DESKTOP_PRODUCTION_SCHEME = "t3code";\nconst DESKTOP_DEVELOPMENT_SCHEME = "t3code-dev";',
  );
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
      "path=/usr/share/metainfo/com.t3tools.t3code.metainfo.xml",
      "path=/usr/share/doc/t3code/copyright",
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
  writeFile(
    dir,
    "scripts/smoke-cli-archive.ts",
    'const exe = platform === "win32" ? "t3.exe" : "t3";',
  );
  writeFile(
    dir,
    "packages/shared/src/cliRelease.ts",
    [
      'const CLI_RELEASE_REPOSITORY = "pingdotgg/t3code";',
      "export function cliArchiveFileName(version: string, platformKey: K): string {",
      '  return `t3-${version}-${platformKey}.${platformKey.startsWith("win32") ? "zip" : "tar.gz"}`;',
      "}",
    ].join("\n"),
  );
  writeFile(
    dir,
    "apps/server/src/cloud/pinnedRuntime.ts",
    [
      'entryPath: path.join(versionDir, platform === "win32" ? "t3.exe" : "t3"),',
      String.raw`return !path.isAbsolute(relative) && /^(?!\.\.)[^\\/]+[\\/]t3(?:\.exe)?$/i.test(relative);`,
      'path.resolve(cwd, directory || ".", "t3"),',
      'path.join(yield* HostProcess.HomeDirectory, ".local", "bin"),\n        "t3",',
      'const launcherName = platform === "win32" ? "t3.cmd" : "t3";',
    ].join("\n"),
  );
  writeFile(
    dir,
    "apps/server/src/cli/update.ts",
    [
      'const parts = ["t3", "update"];',
      'shimPath: path.join(directory, "t3.cmd"),',
      'if (path.isAbsolute(shimPath) && path.basename(shimPath).toLowerCase() === "t3.cmd") {}',
    ].join("\n"),
  );

  return dir;
}

function assertLauncherNamesBranded(pinnedRuntime) {
  const umcodeExecutable = String.raw`[\\/]umcode(?:\.exe)?$/i`;
  NodeAssert.ok(pinnedRuntime.includes(umcodeExecutable), "isVersionExecutable matches umcode");
  NodeAssert.ok(pinnedRuntime.includes('path.resolve(cwd, directory || ".", "umcode"),'));
  NodeAssert.ok(
    pinnedRuntime.includes('"bin"),\n        "umcode",'),
    "findPosixLauncher default bin",
  );
  NodeAssert.ok(
    pinnedRuntime.includes('const launcherName = platform === "win32" ? "umcode.cmd" : "umcode";'),
  );
  for (const stale of ['"t3"', '"t3.exe"', '"t3.cmd"', String.raw`[\\/]t3(?:\.exe)?$/i`]) {
    NodeAssert.ok(!pinnedRuntime.includes(stale), `no ${stale} launcher check left`);
  }
}

function assertUpdateLauncherNamesBranded(update) {
  NodeAssert.ok(update.includes('["umcode", "update"]'));
  NodeAssert.ok(update.includes('path.join(directory, "umcode.cmd")'));
  NodeAssert.ok(update.includes('toLowerCase() === "umcode.cmd"'));
  NodeAssert.ok(!update.includes('"t3"') && !update.includes('"t3.cmd"'));
}

NodeTest.test(
  "applyRebrand transforms branding, embeds unofficial notice, and preserves ~/.t3/userdata",
  (t) => {
    const dir = makeSyntheticRepo(t);
    const res = applyRebrand({
      repoRoot: dir,
      version: "0.1.13-nightly.20261202.1",
      skipIcons: true,
    });
    NodeAssert.equal(res.isNightly, true);

    const indexHtml = NodeFS.readFileSync(NodePath.join(dir, "apps/web/index.html"), "utf8");
    NodeAssert.match(indexHtml, /<title>Umcode<\/title>/);
    NodeAssert.doesNotMatch(indexHtml, /T3 Code/);

    const about = NodeFS.readFileSync(
      NodePath.join(dir, "apps/web/src/components/settings/AboutVersionTitle.tsx"),
      "utf8",
    );
    NodeAssert.match(about, /Unofficial fork based on the T3 Code source code/);

    for (const rel of [
      "apps/web/src/components/chat/TimelineUserMessageRow.tsx",
      "apps/web/src/components/chat/QueuedRunsControl.tsx",
      "apps/web/src/i18n/translations/en.json",
    ]) {
      const text = NodeFS.readFileSync(NodePath.join(dir, rel), "utf8");
      NodeAssert.match(text, /Sent by Umcode/);
      NodeAssert.doesNotMatch(text, /Sent by T3 Code/);
    }

    const desktopCfg = NodeFS.readFileSync(
      NodePath.join(dir, "scripts/build-desktop-artifact.ts"),
      "utf8",
    );
    NodeAssert.match(desktopCfg, /net\.umceko\.umcode/);
    NodeAssert.match(desktopCfg, /Umcode-Nightly-\$\{arch\}\.\$\{ext\}/);
    NodeAssert.match(desktopCfg, /executableName: "umcode"/);

    const cliArchive = NodeFS.readFileSync(
      NodePath.join(dir, "scripts/build-cli-archive.ts"),
      "utf8",
    );
    NodeAssert.match(cliArchive, /umcode-\$\{version\}/);
    NodeAssert.match(cliArchive, /"umcode"/);

    const cliRelease = NodeFS.readFileSync(
      NodePath.join(dir, "packages/shared/src/cliRelease.ts"),
      "utf8",
    );
    NodeAssert.match(cliRelease, /CLI_RELEASE_REPOSITORY = "UMCEKO\/umcode"/);
    NodeAssert.match(cliRelease, /return `umcode-\$\{version\}-\$\{platformKey\}\./);
    NodeAssert.doesNotMatch(cliRelease, /pingdotgg/);

    const pinnedRuntime = NodeFS.readFileSync(
      NodePath.join(dir, "apps/server/src/cloud/pinnedRuntime.ts"),
      "utf8",
    );
    NodeAssert.match(pinnedRuntime, /"win32" \? "umcode\.exe" : "umcode"\)/);
    assertLauncherNamesBranded(pinnedRuntime);
    assertUpdateLauncherNamesBranded(
      NodeFS.readFileSync(NodePath.join(dir, "apps/server/src/cli/update.ts"), "utf8"),
    );

    const statePaths = NodeFS.readFileSync(
      NodePath.join(dir, "apps/desktop/src/app/DesktopStatePaths.ts"),
      "utf8",
    );
    NodeAssert.match(statePaths, /"\.t3"/);
    NodeAssert.match(statePaths, /"userdata"/);
  },
);

NodeTest.test("applyRebrand fails loudly when upstream drifts or data dir pinning breaks", (t) => {
  const dir = makeSyntheticRepo(t);
  writeFile(dir, "apps/desktop/src/app/DesktopStatePaths.ts", 'const a = ".changed";');
  NodeAssert.throws(
    () => applyRebrand({ repoRoot: dir, version: "0.1.13", skipIcons: true }),
    /no longer pins ~\/\.t3\/userdata/,
  );

  const driftDir = makeSyntheticRepo(t);
  writeFile(driftDir, "apps/desktop/src/app/DesktopEnvironment.ts", "const OTHER = 1;");
  NodeAssert.throws(
    () => applyRebrand({ repoRoot: driftDir, version: "0.1.13", skipIcons: true }),
    /Rebrand target "desktop APP_BASE_NAME" not found/,
  );
});

NodeTest.test(
  "applyRebrand matches every live upstream file when full checkout is present",
  (t) => {
    if (!REQUIRED_FILES.every((rel) => NodeFS.existsSync(NodePath.join(REPO_ROOT, rel)))) {
      t.skip("Sparse checkout (fork/ only); live upstream files verified in full checkout.");
      return;
    }

    const staging = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "umcode-rebrand-live-"));
    t.after(() => NodeFS.rmSync(staging, { recursive: true, force: true }));

    for (const rel of REQUIRED_FILES) {
      const dest = NodePath.join(staging, rel);
      NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true });
      NodeFS.cpSync(NodePath.join(REPO_ROOT, rel), dest);
    }

    const renderIcons = hasImageTools();
    applyRebrand({
      repoRoot: staging,
      version: "0.1.13-nightly.20261202.1",
      skipIcons: !renderIcons,
    });

    if (renderIcons) {
      NodeAssert.equal(
        NodeFS.existsSync(NodePath.join(staging, "assets/nightly/nightly-universal-1024.png")),
        true,
      );
      NodeAssert.equal(
        NodeFS.existsSync(NodePath.join(staging, "assets/prod/black-universal-1024.png")),
        true,
      );
      NodeAssert.equal(
        NodeFS.existsSync(NodePath.join(staging, "apps/web/public/favicon.ico")),
        true,
      );
      NodeAssert.equal(
        NodeFS.existsSync(NodePath.join(staging, "apps/web/public/icon-512x512.png")),
        true,
      );
    }

    const shim = NodeFS.readFileSync(
      NodePath.join(staging, "apps/desktop/src/app/DesktopCliShim.ts"),
      "utf8",
    );
    NodeAssert.match(shim, /"umcode"/);
    NodeAssert.doesNotMatch(shim, /"t3"/);

    const wordmark = NodeFS.readFileSync(
      NodePath.join(staging, "apps/web/src/components/T3Wordmark.tsx"),
      "utf8",
    );
    NodeAssert.match(wordmark, /viewBox="0 0 112 56"/);
    NodeAssert.doesNotMatch(wordmark, /M33\.4509/);

    const cliRelease = NodeFS.readFileSync(
      NodePath.join(staging, "packages/shared/src/cliRelease.ts"),
      "utf8",
    );
    NodeAssert.match(cliRelease, /const CLI_RELEASE_REPOSITORY = "UMCEKO\/umcode";/);
    NodeAssert.match(cliRelease, /return `umcode-\$\{version\}-\$\{platformKey\}\./);

    const pinnedRuntime = NodeFS.readFileSync(
      NodePath.join(staging, "apps/server/src/cloud/pinnedRuntime.ts"),
      "utf8",
    );
    NodeAssert.match(
      pinnedRuntime,
      /entryPath: path\.join\(versionDir, platform === "win32" \? "umcode\.exe" : "umcode"\)/,
    );
    assertLauncherNamesBranded(pinnedRuntime);
    assertUpdateLauncherNamesBranded(
      NodeFS.readFileSync(NodePath.join(staging, "apps/server/src/cli/update.ts"), "utf8"),
    );
  },
);
