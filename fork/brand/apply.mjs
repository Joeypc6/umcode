#!/usr/bin/env node
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

const BRAND_DIR = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const FORK_REPO_URL = "https://github.com/UMCEKO/umcode";
const UNOFFICIAL_NOTICE = "Unofficial fork based on the T3 Code source code";
const UNOFFICIAL_NOTICE_LOWER = "unofficial fork based on the T3 Code source code";

const IS_WINDOWS = process.platform === "win32";

function commandExists(cmd) {
  try {
    NodeChildProcess.execFileSync(IS_WINDOWS ? "where" : "which", [cmd], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
}

function resolveImageTools() {
  const rsvg = commandExists("rsvg-convert") ? "rsvg-convert" : null;
  // On Windows, `convert` resolves to System32\convert.exe (the FAT-to-NTFS disk
  // converter), not ImageMagick, so only ImageMagick 7's `magick` is accepted there.
  const magick = commandExists("magick")
    ? "magick"
    : !IS_WINDOWS && commandExists("convert")
      ? "convert"
      : null;
  if (!magick && !rsvg) {
    throw new Error("Need ImageMagick (magick/convert) or rsvg-convert to render Umcode icons.");
  }
  return { rsvg, magick };
}

function renderPng(tools, svgPath, outPath, size) {
  NodeFS.mkdirSync(NodePath.dirname(outPath), { recursive: true });
  if (tools.rsvg) {
    NodeChildProcess.execFileSync(
      tools.rsvg,
      ["-w", String(size), "-h", String(size), "-o", outPath, svgPath],
      {
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    return;
  }
  NodeChildProcess.execFileSync(
    tools.magick,
    ["-background", "none", svgPath, "-resize", `${size}x${size}`, outPath],
    { stdio: ["ignore", "pipe", "pipe"] },
  );
}

function renderIco(tools, pngPaths, outPath) {
  NodeFS.mkdirSync(NodePath.dirname(outPath), { recursive: true });
  if (!tools.magick) {
    throw new Error("Need ImageMagick (magick/convert) to build .ico icon files.");
  }
  NodeChildProcess.execFileSync(tools.magick, [...pngPaths, outPath], {
    stdio: ["ignore", "pipe", "pipe"],
  });
}

function renderBrandIcons(repoRoot, isNightly) {
  const tools = resolveImageTools();
  const prodSvg = NodePath.join(BRAND_DIR, "icon-prod.svg");
  const nightlySvg = NodePath.join(BRAND_DIR, "icon-nightly.svg");

  const channels = [
    {
      svg: prodSvg,
      dir: "assets/prod",
      files: {
        ios: "black-ios-1024.png",
        mac: "black-macos-1024.png",
        linux: "black-universal-1024.png",
        appleTouch: "t3-black-web-apple-touch-180.png",
        fav16: "t3-black-web-favicon-16x16.png",
        fav32: "t3-black-web-favicon-32x32.png",
        icon192: "t3-black-web-icon-192x192.png",
        icon512: "t3-black-web-icon-512x512.png",
        favIco: "t3-black-web-favicon.ico",
        winIco: "t3-black-windows.ico",
      },
    },
    {
      svg: nightlySvg,
      dir: "assets/nightly",
      files: {
        ios: "nightly-ios-1024.png",
        mac: "nightly-macos-1024.png",
        linux: "nightly-universal-1024.png",
        appleTouch: "nightly-web-apple-touch-180.png",
        fav16: "nightly-web-favicon-16x16.png",
        fav32: "nightly-web-favicon-32x32.png",
        icon192: "nightly-web-icon-192x192.png",
        icon512: "nightly-web-icon-512x512.png",
        favIco: "nightly-web-favicon.ico",
        winIco: "nightly-windows.ico",
      },
    },
    {
      svg: nightlySvg,
      dir: "assets/dev",
      files: {
        ios: "blueprint-ios-1024.png",
        mac: "blueprint-macos-1024.png",
        linux: "blueprint-universal-1024.png",
        appleTouch: "blueprint-web-apple-touch-180.png",
        fav16: "blueprint-web-favicon-16x16.png",
        fav32: "blueprint-web-favicon-32x32.png",
        icon192: "blueprint-web-icon-192x192.png",
        icon512: "blueprint-web-icon-512x512.png",
        favIco: "blueprint-web-favicon.ico",
        winIco: "blueprint-windows.ico",
      },
    },
  ];

  for (const ch of channels) {
    const base = NodePath.join(repoRoot, ch.dir);
    const png1024 = NodePath.join(base, ch.files.linux);
    const png16 = NodePath.join(base, ch.files.fav16);
    const png32 = NodePath.join(base, ch.files.fav32);
    const png180 = NodePath.join(base, ch.files.appleTouch);
    const png192 = NodePath.join(base, ch.files.icon192);
    const png512 = NodePath.join(base, ch.files.icon512);

    renderPng(tools, ch.svg, png1024, 1024);
    NodeFS.copyFileSync(png1024, NodePath.join(base, ch.files.ios));
    NodeFS.copyFileSync(png1024, NodePath.join(base, ch.files.mac));
    renderPng(tools, ch.svg, png16, 16);
    renderPng(tools, ch.svg, png32, 32);
    renderPng(tools, ch.svg, png180, 180);
    renderPng(tools, ch.svg, png192, 192);
    renderPng(tools, ch.svg, png512, 512);
    renderIco(tools, [png16, png32], NodePath.join(base, ch.files.favIco));
    // electron-builder's Windows packager rejects .ico files smaller than 256x256.
    const png256 = NodePath.join(base, `.win-ico-256-${NodePath.basename(ch.files.winIco)}.png`);
    renderPng(tools, ch.svg, png256, 256);
    renderIco(tools, [png16, png32, png192, png256], NodePath.join(base, ch.files.winIco));
    NodeFS.rmSync(png256, { force: true });
  }

  NodeFS.copyFileSync(prodSvg, NodePath.join(repoRoot, "assets/prod/logo.svg"));

  const active = isNightly ? channels[1] : channels[0];
  const publicDir = NodePath.join(repoRoot, "apps/web/public");
  if (NodeFS.existsSync(publicDir)) {
    const activeBase = NodePath.join(repoRoot, active.dir);
    NodeFS.copyFileSync(
      NodePath.join(activeBase, active.files.favIco),
      NodePath.join(publicDir, "favicon.ico"),
    );
    NodeFS.copyFileSync(
      NodePath.join(activeBase, active.files.fav16),
      NodePath.join(publicDir, "favicon-16x16.png"),
    );
    NodeFS.copyFileSync(
      NodePath.join(activeBase, active.files.fav32),
      NodePath.join(publicDir, "favicon-32x32.png"),
    );
    NodeFS.copyFileSync(
      NodePath.join(activeBase, active.files.appleTouch),
      NodePath.join(publicDir, "apple-touch-icon.png"),
    );
    NodeFS.copyFileSync(
      NodePath.join(activeBase, active.files.icon192),
      NodePath.join(publicDir, "icon-192x192.png"),
    );
    NodeFS.copyFileSync(
      NodePath.join(activeBase, active.files.icon512),
      NodePath.join(publicDir, "icon-512x512.png"),
    );
  }
}

function patchFile(repoRoot, relPath, replacements) {
  const fullPath = NodePath.join(repoRoot, relPath);
  if (!NodeFS.existsSync(fullPath)) {
    throw new Error(`Expected file missing during build-time rebrand: ${relPath}`);
  }
  let content = NodeFS.readFileSync(fullPath, "utf8");
  for (const { pattern, replace, label, optional } of replacements) {
    const matched = typeof pattern === "string" ? content.includes(pattern) : pattern.test(content);
    if (!matched) {
      if (optional) continue;
      throw new Error(`Rebrand target "${label}" not found in ${relPath}`);
    }
    content =
      typeof pattern === "string"
        ? content.replaceAll(pattern, replace)
        : content.replace(pattern, replace);
  }
  NodeFS.writeFileSync(fullPath, content, "utf8");
}

function assertDataDirPreserved(repoRoot) {
  const statePathsFile = NodePath.join(repoRoot, "apps/desktop/src/app/DesktopStatePaths.ts");
  const userDataFile = NodePath.join(repoRoot, "apps/desktop/src/app/DesktopUserData.ts");
  if (NodeFS.existsSync(statePathsFile)) {
    const src = NodeFS.readFileSync(statePathsFile, "utf8");
    if (!src.includes('".t3"') || !src.includes('"userdata"')) {
      throw new Error("DesktopStatePaths.ts no longer pins ~/.t3/userdata; refusing to proceed.");
    }
  }
  if (NodeFS.existsSync(userDataFile)) {
    const src = NodeFS.readFileSync(userDataFile, "utf8");
    if (!src.includes('"t3code-v2"')) {
      throw new Error("DesktopUserData.ts no longer pins t3code-v2; refusing to proceed.");
    }
  }
}

function writeWordmarkComponent(repoRoot) {
  const wordmarkSvg = NodeFS.readFileSync(NodePath.join(BRAND_DIR, "wordmark.svg"), "utf8").trim();
  const innerSvg = wordmarkSvg.replace(/^<svg\s+/, "<svg {...props} ");
  const tsx = [
    'import type { SVGProps } from "react";',
    "",
    "export function T3Wordmark(props: SVGProps<SVGSVGElement>) {",
    "  return (",
    ...innerSvg.split("\n").map((line) => `    ${line}`),
    "  );",
    "}",
    "",
  ].join("\n");
  const target = NodePath.join(repoRoot, "apps/web/src/components/T3Wordmark.tsx");
  if (!NodeFS.existsSync(target)) {
    throw new Error("Expected apps/web/src/components/T3Wordmark.tsx to exist.");
  }
  NodeFS.writeFileSync(target, tsx, "utf8");
}

function writeLinuxMetainfo(repoRoot) {
  const target = NodePath.join(
    repoRoot,
    "apps/desktop/resources/linux/com.t3tools.t3code.metainfo.xml",
  );
  if (!NodeFS.existsSync(target)) {
    throw new Error(
      "Expected apps/desktop/resources/linux/com.t3tools.t3code.metainfo.xml to exist.",
    );
  }
  const xml = `<?xml version="1.0" encoding="UTF-8"?>
<component type="desktop-application">
  <id>net.umceko.umcode</id>
  <metadata_license>CC0-1.0</metadata_license>
  <project_license>MIT</project_license>
  <name>Umcode</name>
  <summary>Unofficial fork of T3 Code — desktop GUI for coding agents</summary>
  <developer id="net.umceko">
    <name>umceko</name>
  </developer>
  <description>
    <p>
      Umcode is an ${UNOFFICIAL_NOTICE_LOWER}. It is not affiliated with,
      endorsed by, or maintained by T3 Tools, Inc.
    </p>
  </description>
  <url type="homepage">${FORK_REPO_URL}</url>
  <url type="bugtracker">${FORK_REPO_URL}/issues</url>
  <launchable type="desktop-id">net.umceko.Umcode.desktop</launchable>
</component>
`;
  NodeFS.writeFileSync(target, xml, "utf8");
}

export function applyRebrand({ repoRoot, version = "", skipIcons = false } = {}) {
  const root = repoRoot ?? process.cwd();
  const isNightly = /-nightly\./.test(version);

  assertDataDirPreserved(root);
  if (!skipIcons) {
    renderBrandIcons(root, isNightly);
  }
  writeWordmarkComponent(root);
  writeLinuxMetainfo(root);

  patchFile(root, "apps/web/index.html", [
    { label: "index title", pattern: "<title>T3 Code</title>", replace: "<title>Umcode</title>" },
    {
      label: "splash aria-label",
      pattern: 'aria-label="T3 Code splash screen"',
      replace: 'aria-label="Umcode splash screen"',
    },
    { label: "splash alt", pattern: 'alt="T3 Code"', replace: 'alt="Umcode"' },
  ]);

  patchFile(root, "apps/web/public/manifest.webmanifest", [
    { label: "manifest name", pattern: '"name": "T3 Code"', replace: '"name": "Umcode"' },
    {
      label: "manifest short_name",
      pattern: '"short_name": "T3 Code"',
      replace: '"short_name": "Umcode"',
    },
  ]);

  patchFile(root, "apps/web/vite.config.ts", [
    {
      label: "bootstrapTitlePlugin baseName",
      pattern: 'baseName: "T3 Code"',
      replace: 'baseName: "Umcode"',
    },
  ]);

  patchFile(root, "apps/web/src/branding.ts", [
    { label: "APP_BASE_NAME fallback", pattern: '?? "T3 Code"', replace: '?? "Umcode"' },
    {
      label: "DESKTOP_DOWNLOAD_URL",
      pattern: "https://t3.codes/download",
      replace: `${FORK_REPO_URL}/releases`,
    },
  ]);

  patchFile(root, "apps/web/src/components/sidebar/SidebarChrome.tsx", [
    { label: "sidebar wordmark label", pattern: 'aria-label="T3"', replace: 'aria-label="Umcode"' },
  ]);

  patchFile(root, "apps/web/src/components/settings/AboutVersionTitle.tsx", [
    {
      label: "unofficial notice in AboutVersionTitle",
      pattern: "</code>\n    </span>",
      replace: `</code>\n      <span className="text-2xs text-muted-foreground">Umcode · ${UNOFFICIAL_NOTICE}</span>\n    </span>`,
    },
  ]);

  patchFile(root, "apps/web/src/components/chat/McpAppFrame.tsx", [
    {
      label: "MCP userAgent",
      pattern: "`t3-code/${APP_VERSION}`",
      replace: "`umcode/${APP_VERSION}`",
    },
  ]);

  patchFile(root, "apps/web/src/components/chat/TimelineUserMessageRow.tsx", [
    {
      label: "timeline server attribution",
      pattern: "<T>Sent by T3 Code</T>",
      replace: "<T>Sent by Umcode</T>",
    },
  ]);

  patchFile(root, "apps/web/src/components/chat/QueuedRunsControl.tsx", [
    {
      label: "queued run server attribution",
      pattern: "<T>Sent by T3 Code</T>",
      replace: "<T>Sent by Umcode</T>",
    },
  ]);

  patchFile(root, "apps/web/src/i18n/translations/en.json", [
    {
      label: "en.json server attribution",
      pattern: '"Sent by T3 Code"',
      replace: '"Sent by Umcode"',
    },
  ]);

  patchFile(root, "apps/desktop/package.json", [
    {
      label: "desktop productName",
      pattern: /"productName":\s*"[^"]*"/,
      replace: '"productName": "Umcode"',
    },
  ]);

  patchFile(root, "apps/desktop/src/app/DesktopEnvironment.ts", [
    {
      label: "desktop APP_BASE_NAME",
      pattern: 'const APP_BASE_NAME = "T3 Code";',
      replace: 'const APP_BASE_NAME = "Umcode";',
    },
    {
      label: "desktop dev appUserModelId",
      pattern: '"com.t3tools.t3code.dev"',
      replace: '"net.umceko.umcode.dev"',
    },
    {
      label: "desktop prod appUserModelId",
      pattern: '"com.t3tools.t3code"',
      replace: '"net.umceko.umcode"',
    },
  ]);

  patchFile(root, "apps/desktop/src/app/DesktopEarlyElectronStartup.ts", [
    {
      label: "dev desktop entry",
      pattern: '"com.t3tools.T3Code.Development.desktop"',
      replace: '"net.umceko.Umcode.Development.desktop"',
    },
    {
      label: "prod desktop entry",
      pattern: '"com.t3tools.T3Code.desktop"',
      replace: '"net.umceko.Umcode.desktop"',
    },
  ]);

  patchFile(root, "apps/desktop/src/electron/ElectronProtocol.ts", [
    {
      label: "prod scheme",
      pattern: 'const DESKTOP_PRODUCTION_SCHEME = "t3code";',
      replace: 'const DESKTOP_PRODUCTION_SCHEME = "umcode";',
    },
    {
      label: "dev scheme",
      pattern: 'const DESKTOP_DEVELOPMENT_SCHEME = "t3code-dev";',
      replace: 'const DESKTOP_DEVELOPMENT_SCHEME = "umcode-dev";',
    },
  ]);

  patchFile(root, "scripts/build-desktop-artifact.ts", [
    {
      label: "DESKTOP_APP_ID",
      pattern: 'const DESKTOP_APP_ID = "com.t3tools.t3code";',
      replace: 'const DESKTOP_APP_ID = "net.umceko.umcode";',
    },
    {
      label: "nightly product name",
      pattern: '"T3 Code (Nightly)"',
      replace: '"Umcode (Nightly)"',
    },
    { label: "fallback product name", pattern: '?? "T3 Code"', replace: '?? "Umcode"' },
    {
      label: "generic artifactName",
      pattern: '"T3-Code-${version}-${arch}.${ext}"',
      replace: '"Umcode-${version}-${arch}.${ext}"',
    },
    {
      label: "AppImage nightly artifactName",
      pattern: '"T3-Code-Nightly-${arch}.${ext}"',
      replace: '"Umcode-Nightly-${arch}.${ext}"',
    },
    {
      label: "AppImage stable artifactName",
      pattern: '"T3-Code-${arch}.${ext}"',
      replace: '"Umcode-${arch}.${ext}"',
    },
    {
      label: "linux executableName",
      pattern: 'executableName: "t3code"',
      replace: 'executableName: "umcode"',
    },
    {
      label: "linux synopsis",
      pattern: 'synopsis: "Desktop GUI for coding agents"',
      replace: `synopsis: "Umcode — ${UNOFFICIAL_NOTICE_LOWER}"`,
    },
    {
      label: "linux maintainer",
      pattern: 'maintainer: "T3 Tools <hello@t3.codes>"',
      replace: `maintainer: "umceko <${FORK_REPO_URL}>"`,
    },
    {
      label: "linux protocol name",
      pattern: 'name: "T3 Code",\n          schemes: ["t3code", "t3code-dev"]',
      replace: 'name: "Umcode",\n          schemes: ["umcode", "umcode-dev"]',
    },
    {
      label: "StartupWMClass",
      pattern: 'StartupWMClass: "com.t3tools.T3Code"',
      replace: 'StartupWMClass: "net.umceko.Umcode"',
    },
    {
      label: "deb metainfo target",
      pattern: "=/usr/share/metainfo/com.t3tools.t3code.metainfo.xml",
      replace: "=/usr/share/metainfo/net.umceko.umcode.metainfo.xml",
    },
    {
      label: "deb copyright path",
      pattern: "=/usr/share/doc/t3code/copyright",
      replace: "=/usr/share/doc/umcode/copyright",
    },
    { label: "staged package name", pattern: 'name: "t3code",', replace: 'name: "umcode",' },
    {
      label: "staged package description",
      pattern:
        '"T3 Code is an open-source desktop app for coding agents. Work with your existing agent subscriptions, review code changes, and run commands in your projects. Connect from desktop, web, or mobile to continue working remotely."',
      replace: `"Umcode is an ${UNOFFICIAL_NOTICE_LOWER}. Not affiliated with or endorsed by T3 Tools, Inc."`,
    },
  ]);

  patchFile(root, "apps/server/vite.config.ts", [
    { label: "CLI exe fileName", pattern: 'fileName: "t3",', replace: 'fileName: "umcode",' },
  ]);

  patchFile(root, "apps/server/src/binCli.ts", [
    {
      label: "root CLI command name",
      pattern: 'Command.make("t3",',
      replace: 'Command.make("umcode",',
    },
    {
      label: "root CLI description",
      pattern:
        '"Run T3 Code in this terminal and open it in your browser. To use it from your other devices, run `t3 up`."',
      replace: `"Umcode (${UNOFFICIAL_NOTICE}). Run in this terminal and open in your browser, or run \`umcode up\` for remote access."`,
    },
    {
      label: "help commandPath",
      pattern: 'commandPath: ["t3"]',
      replace: 'commandPath: ["umcode"]',
    },
    {
      label: "connect commandPath",
      pattern: 'commandPath: ["t3", "connect"]',
      replace: 'commandPath: ["umcode", "connect"]',
    },
  ]);

  patchFile(root, "scripts/build-cli-archive.ts", [
    {
      label: "CLI archive stem",
      pattern: "return `t3-${version}-${cliArchivePlatformKey(platform, arch)}`;",
      replace: "return `umcode-${version}-${cliArchivePlatformKey(platform, arch)}`;",
    },
    {
      label: "CLI executableName",
      pattern: 'const executableName = input.platform === "win" ? "t3.exe" : "t3";',
      replace: 'const executableName = input.platform === "win" ? "umcode.exe" : "umcode";',
    },
    {
      label: "CLI targetExecutable",
      pattern: '`t3-${targetKey}${input.platform === "win" ? ".exe" : ""}`',
      replace: '`umcode-${targetKey}${input.platform === "win" ? ".exe" : ""}`',
    },
  ]);

  patchFile(root, "apps/desktop/src/app/DesktopCliShim.ts", [
    {
      label: "desktop CLI shim filename",
      pattern: 'environment.platform === "win32" ? "t3.cmd" : "t3"',
      replace: 'environment.platform === "win32" ? "umcode.cmd" : "umcode"',
    },
  ]);

  patchFile(root, "apps/desktop/src/app/DesktopCliCommand.ts", [
    {
      label: "desktop CLI path join",
      pattern: 'path.join(directory, "t3")',
      replace: 'path.join(directory, "umcode")',
    },
    {
      label: "desktop CLI command names",
      pattern: '["t3.cmd", "t3.exe"] : ["t3"]',
      replace: '["umcode.cmd", "umcode.exe"] : ["umcode"]',
    },
    {
      label: "desktop CLI error message",
      pattern: "Another t3 command is already",
      replace: "Another umcode command is already",
    },
  ]);

  patchFile(root, "apps/server/src/cli/install.ts", [
    {
      label: "server CLI install name",
      pattern: 'windows ? "t3.cmd" : "t3"',
      replace: 'windows ? "umcode.cmd" : "umcode"',
    },
    {
      label: "server CLI install candidates",
      pattern: '["t3.cmd", "t3.exe"] : ["t3"]',
      replace: '["umcode.cmd", "umcode.exe"] : ["umcode"]',
    },
  ]);

  patchFile(root, "packages/shared/src/cliRelease.ts", [
    {
      label: "CLI release repository",
      pattern: 'const CLI_RELEASE_REPOSITORY = "pingdotgg/t3code";',
      replace: 'const CLI_RELEASE_REPOSITORY = "UMCEKO/umcode";',
    },
    {
      label: "CLI archive file name",
      pattern: "return `t3-${version}-${platformKey}.",
      replace: "return `umcode-${version}-${platformKey}.",
    },
  ]);

  patchFile(root, "apps/server/src/cloud/pinnedRuntime.ts", [
    {
      label: "pinned runtime entry binary",
      pattern: 'platform === "win32" ? "t3.exe" : "t3")',
      replace: 'platform === "win32" ? "umcode.exe" : "umcode")',
    },
    {
      label: "pinned runtime isVersionExecutable",
      pattern: String.raw`[\\/]t3(?:\.exe)?$/i`,
      replace: String.raw`[\\/]umcode(?:\.exe)?$/i`,
    },
    {
      label: "pinned runtime PATH launcher candidate",
      pattern: 'path.resolve(cwd, directory || ".", "t3"),',
      replace: 'path.resolve(cwd, directory || ".", "umcode"),',
    },
    {
      label: "pinned runtime default bin launcher",
      pattern: 'path.join(yield* HostProcess.HomeDirectory, ".local", "bin"),\n        "t3",',
      replace: 'path.join(yield* HostProcess.HomeDirectory, ".local", "bin"),\n        "umcode",',
    },
    {
      label: "pinned runtime launcherName",
      pattern: 'const launcherName = platform === "win32" ? "t3.cmd" : "t3";',
      replace: 'const launcherName = platform === "win32" ? "umcode.cmd" : "umcode";',
    },
  ]);

  patchFile(root, "apps/server/src/cli/update.ts", [
    {
      label: "update windows shim candidate",
      pattern: 'shimPath: path.join(directory, "t3.cmd"),',
      replace: 'shimPath: path.join(directory, "umcode.cmd"),',
    },
    {
      label: "update recorded windows shim",
      pattern: 'path.basename(shimPath).toLowerCase() === "t3.cmd"',
      replace: 'path.basename(shimPath).toLowerCase() === "umcode.cmd"',
    },
    {
      label: "update retry command name",
      pattern: 'const parts = ["t3", "update"];',
      replace: 'const parts = ["umcode", "update"];',
    },
  ]);

  patchFile(root, "scripts/smoke-cli-archive.ts", [
    {
      label: "smoke CLI executableName",
      pattern: 'platform === "win32" ? "t3.exe" : "t3"',
      replace: 'platform === "win32" ? "umcode.exe" : "umcode"',
    },
  ]);

  assertDataDirPreserved(root);
  return { root, isNightly };
}

function parseArgs(argv) {
  const options = {};
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--version") options.version = argv[++i] ?? "";
    else if (arg === "--repo") options.repoRoot = argv[++i];
    else if (arg === "--skip-icons") options.skipIcons = true;
    else throw new Error(`Unknown argument: ${arg}`);
  }
  return options;
}

if (
  process.argv[1] &&
  NodePath.resolve(process.argv[1]) === NodeURL.fileURLToPath(import.meta.url)
) {
  try {
    const options = parseArgs(process.argv.slice(2));
    const result = applyRebrand(options);
    console.log(
      `Umcode build-time rebrand applied (channel=${result.isNightly ? "nightly" : "prod"}, dataDir=~/.t3/userdata preserved).`,
    );
  } catch (error) {
    console.error(`rebrand ERROR: ${error instanceof Error ? error.message : String(error)}`);
    process.exit(1);
  }
}
