import * as NodeAssert from "node:assert/strict";
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTest from "node:test";
import * as NodeURL from "node:url";

const FORK_DIR = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const SCRIPT = NodePath.join(FORK_DIR, "install-linux.sh");
const SUPPORTED = /^Linux x86_64\b/.test(
  NodeChildProcess.spawnSync("uname", ["-sm"], { encoding: "utf8" }).stdout ?? "",
);
const CLI_VERSION = "0.1.14-nightly.20261203.9";
const CLI_ARCHIVE = `umcode-${CLI_VERSION}-linux-x64.tar.gz`;
const APPIMAGE = "Umcode-Nightly-x86_64.AppImage";
const APPIMAGE_BODY = "#!/bin/sh\nexit 0\n";

const sha256 = (file) =>
  NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(file)).digest("hex");

function makeSandbox(t) {
  const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "umcode-install-test-"));
  t.after(() => NodeFS.rmSync(root, { recursive: true, force: true }));
  const home = NodePath.join(root, "home");
  NodeFS.mkdirSync(home);
  const proc = NodePath.join(root, "proc");
  NodeFS.mkdirSync(NodePath.join(proc, "1"), { recursive: true });
  NodeFS.writeFileSync(NodePath.join(proc, "1", "environ"), "HOME=/nowhere\0");
  return {
    root,
    home,
    proc,
    dest: NodePath.join(home, ".local/share/umcode/Umcode.AppImage"),
    t3Home: NodePath.join(home, ".t3"),
    binDir: NodePath.join(home, ".local/bin"),
    env: {
      PATH: process.env.PATH,
      HOME: home,
      T3CODE_HOME: NodePath.join(home, ".t3"),
      T3CODE_INSTALL_BIN_DIR: NodePath.join(home, ".local/bin"),
      XDG_DATA_HOME: NodePath.join(home, ".local/share"),
      TMPDIR: root,
      UMCODE_PROC_DIR: proc,
    },
  };
}

function makeBuildDir(sandbox, { cli = true, tamper = false } = {}) {
  const dir = NodePath.join(sandbox.root, "build");
  NodeFS.mkdirSync(dir);
  NodeFS.writeFileSync(NodePath.join(dir, APPIMAGE), APPIMAGE_BODY, { mode: 0o755 });
  const lines = [`${sha256(NodePath.join(dir, APPIMAGE))}  ${APPIMAGE}`];
  if (cli) {
    const stem = `umcode-${CLI_VERSION}-linux-x64`;
    const staging = NodePath.join(sandbox.root, "cli-src", stem);
    NodeFS.mkdirSync(staging, { recursive: true });
    NodeFS.writeFileSync(NodePath.join(staging, "umcode"), '#!/bin/sh\necho "cli-ok $*"\n', {
      mode: 0o755,
    });
    NodeChildProcess.execFileSync("tar", [
      "-czf",
      NodePath.join(dir, CLI_ARCHIVE),
      "-C",
      NodePath.join(sandbox.root, "cli-src"),
      stem,
    ]);
    lines.push(`${sha256(NodePath.join(dir, CLI_ARCHIVE))}  ${CLI_ARCHIVE}`);
  }
  NodeFS.writeFileSync(NodePath.join(dir, "SHA256SUMS"), `${lines.join("\n")}\n`);
  if (tamper) NodeFS.writeFileSync(NodePath.join(dir, APPIMAGE), "#!/bin/sh\necho evil\n");
  return dir;
}

function install(sandbox, args, extraEnv = {}) {
  return NodeChildProcess.spawnSync("bash", [SCRIPT, "--dest", sandbox.dest, ...args], {
    env: { ...sandbox.env, ...extraEnv },
    encoding: "utf8",
  });
}

function readReceipt(sandbox) {
  return JSON.parse(
    NodeFS.readFileSync(NodePath.join(sandbox.t3Home, "fork-install-receipt.json"), "utf8"),
  );
}

NodeTest.describe("fork/install-linux.sh", { skip: !SUPPORTED }, () => {
  NodeTest.test(
    "installs from a build folder: receipt, runnable launcher, visible menu entry",
    (t) => {
      const sandbox = makeSandbox(t);
      const dir = makeBuildDir(sandbox);
      const result = install(sandbox, ["--from-dir", dir]);
      NodeAssert.equal(result.status, 0, result.stderr);

      NodeAssert.equal(NodeFS.readFileSync(sandbox.dest, "utf8"), APPIMAGE_BODY);
      NodeAssert.equal(NodeFS.statSync(sandbox.dest).mode & 0o777, 0o755);
      const receipt = readReceipt(sandbox);
      NodeAssert.deepEqual(receipt.source, { kind: "local", dir });
      NodeAssert.equal(receipt.appImagePath, sandbox.dest);
      NodeAssert.equal(receipt.installedVersion, `local-${sha256(sandbox.dest).slice(0, 12)}`);
      NodeAssert.match(receipt.updatedAt, /^\d{4}-\d\d-\d\dT[\d:.]+Z$/);

      const launcher = NodePath.join(sandbox.binDir, "umcode");
      NodeAssert.equal(
        NodeChildProcess.execFileSync(launcher, ["--version"], { encoding: "utf8" }).trim(),
        "cli-ok --version",
      );
      NodeAssert.ok(
        NodeFS.existsSync(
          NodePath.join(sandbox.t3Home, "runtime/versions", CLI_VERSION, ".install-complete"),
        ),
      );
      NodeAssert.match(
        NodeFS.readFileSync(NodePath.join(sandbox.t3Home, "runtime/launchers"), "utf8"),
        new RegExp(`${launcher}\\n`),
      );
      NodeAssert.deepEqual(
        NodeFS.readdirSync(NodePath.dirname(sandbox.dest)).filter((name) => name.startsWith(".")),
        [],
      );
      NodeAssert.equal(NodeFS.existsSync(NodePath.join(sandbox.t3Home, "fork-update.lock")), false);
    },
  );

  NodeTest.test(
    "the menu entry never shares a file name with the Electron-owned hidden entry",
    (t) => {
      const sandbox = makeSandbox(t);
      NodeAssert.equal(install(sandbox, ["--from-dir", makeBuildDir(sandbox)]).status, 0);
      const applications = NodePath.join(sandbox.home, ".local/share/applications");
      const electronEntry = /"(net\.umceko\.Umcode\.desktop)"/.exec(
        NodeFS.readFileSync(NodePath.join(FORK_DIR, "brand/apply.mjs"), "utf8"),
      )?.[1];
      NodeAssert.equal(electronEntry, "net.umceko.Umcode.desktop");
      NodeAssert.deepEqual(
        NodeFS.readdirSync(applications).filter((name) => name.endsWith(".desktop")),
        ["umcode.desktop"],
      );
      const entry = NodeFS.readFileSync(NodePath.join(applications, "umcode.desktop"), "utf8");
      NodeAssert.doesNotMatch(entry, /NoDisplay/);
      NodeAssert.match(entry, /^StartupWMClass=net\.umceko\.Umcode$/m);
      NodeAssert.match(entry, new RegExp(`^Exec="${sandbox.dest}" %U$`, "m"));
      NodeAssert.doesNotMatch(entry, /MimeType/);
    },
  );

  NodeTest.test("replaces through an aliased AppImage path and keeps the alias", (t) => {
    const sandbox = makeSandbox(t);
    const realDir = NodePath.join(sandbox.root, "real");
    NodeFS.mkdirSync(realDir);
    NodeFS.writeFileSync(NodePath.join(realDir, "Old.AppImage"), "old", { mode: 0o755 });
    NodeFS.mkdirSync(NodePath.dirname(sandbox.dest), { recursive: true });
    NodeFS.symlinkSync(NodePath.join(realDir, "Old.AppImage"), sandbox.dest);
    const result = install(sandbox, [
      "--from-dir",
      makeBuildDir(sandbox, { cli: false }),
      "--no-cli",
    ]);
    NodeAssert.equal(result.status, 0, result.stderr);
    NodeAssert.ok(NodeFS.lstatSync(sandbox.dest).isSymbolicLink());
    NodeAssert.equal(
      NodeFS.readFileSync(NodePath.join(realDir, "Old.AppImage"), "utf8"),
      APPIMAGE_BODY,
    );
    NodeAssert.equal(readReceipt(sandbox).appImagePath, sandbox.dest);
    NodeAssert.deepEqual(NodeFS.readdirSync(realDir), ["Old.AppImage"]);
  });

  NodeTest.test("refuses a running AppImage, found through an alias, unless --yes", (t) => {
    const sandbox = makeSandbox(t);
    NodeFS.mkdirSync(NodePath.dirname(sandbox.dest), { recursive: true });
    NodeFS.writeFileSync(sandbox.dest, "old", { mode: 0o755 });
    const alias = NodePath.join(sandbox.root, "alias.AppImage");
    NodeFS.symlinkSync(sandbox.dest, alias);
    NodeFS.mkdirSync(NodePath.join(sandbox.proc, "2"));
    NodeFS.writeFileSync(
      NodePath.join(sandbox.proc, "2", "environ"),
      `PATH=/bin\0APPIMAGE=${alias}\0`,
    );
    const dir = makeBuildDir(sandbox, { cli: false });
    const refused = install(sandbox, ["--from-dir", dir, "--no-cli"]);
    NodeAssert.notEqual(refused.status, 0);
    NodeAssert.match(refused.stderr, /pass --yes/);
    NodeAssert.equal(NodeFS.readFileSync(sandbox.dest, "utf8"), "old");
    NodeAssert.equal(
      NodeFS.existsSync(NodePath.join(sandbox.t3Home, "fork-install-receipt.json")),
      false,
    );

    const forced = install(sandbox, ["--from-dir", dir, "--no-cli", "--yes"]);
    NodeAssert.equal(forced.status, 0, forced.stderr);
    NodeAssert.match(forced.stdout, /Quit and restart Umcode/);
    NodeAssert.equal(NodeFS.readFileSync(sandbox.dest, "utf8"), APPIMAGE_BODY);
  });

  NodeTest.test(
    "rejects a build folder whose AppImage fails SHA256SUMS and installs nothing",
    (t) => {
      const sandbox = makeSandbox(t);
      NodeFS.mkdirSync(NodePath.dirname(sandbox.dest), { recursive: true });
      NodeFS.writeFileSync(sandbox.dest, "old", { mode: 0o755 });
      const result = install(sandbox, ["--from-dir", makeBuildDir(sandbox, { tamper: true })]);
      NodeAssert.notEqual(result.status, 0);
      NodeAssert.match(result.stderr, /does not match its SHA256SUMS checksum/);
      NodeAssert.equal(NodeFS.readFileSync(sandbox.dest, "utf8"), "old");
      NodeAssert.deepEqual(NodeFS.readdirSync(NodePath.dirname(sandbox.dest)), ["Umcode.AppImage"]);
      NodeAssert.equal(
        NodeFS.existsSync(NodePath.join(sandbox.t3Home, "fork-install-receipt.json")),
        false,
      );
    },
  );

  NodeTest.test("rejects a tampered CLI archive after the staged copy is hashed", (t) => {
    const sandbox = makeSandbox(t);
    const dir = makeBuildDir(sandbox);
    NodeFS.appendFileSync(NodePath.join(dir, CLI_ARCHIVE), "tamper");
    const result = install(sandbox, ["--from-dir", dir]);
    NodeAssert.notEqual(result.status, 0);
    NodeAssert.match(result.stderr, new RegExp(`${CLI_ARCHIVE} does not match`));
    NodeAssert.equal(NodeFS.existsSync(sandbox.dest), false);
    NodeAssert.equal(NodeFS.existsSync(NodePath.join(sandbox.binDir, "umcode")), false);
    NodeAssert.equal(
      NodeFS.existsSync(NodePath.join(sandbox.t3Home, "fork-install-receipt.json")),
      false,
    );
  });

  NodeTest.test("rejects invalid versions, repositories and asset names", (t) => {
    const sandbox = makeSandbox(t);
    for (const args of [
      ["--version", "../etc"],
      ["--version", "1.2"],
      ["--version", "1.2.3/../x"],
      ["--repo", "a/b/c"],
      ["--repo", "no-slash"],
    ]) {
      const result = install(sandbox, args);
      NodeAssert.notEqual(result.status, 0, args.join(" "));
      NodeAssert.match(result.stderr, /--version|--repo/);
    }

    const release = NodePath.join(sandbox.root, "mirror", "v0.1.14-nightly.20261203.9");
    NodeFS.mkdirSync(release, { recursive: true });
    NodeFS.writeFileSync(
      NodePath.join(release, "SHA256SUMS"),
      `${"a".repeat(64)}  Umcode/../evil.AppImage\n`,
    );
    const traversal = install(sandbox, [
      "--version",
      CLI_VERSION,
      "--base-url",
      `file://${NodePath.join(sandbox.root, "mirror")}`,
    ]);
    NodeAssert.notEqual(traversal.status, 0);
    NodeAssert.match(traversal.stderr, /unsafe AppImage/);
    NodeAssert.equal(NodeFS.existsSync(sandbox.dest), false);

    const dir = makeBuildDir(sandbox, { cli: false });
    NodeFS.renameSync(NodePath.join(dir, APPIMAGE), NodePath.join(dir, "Umcode$(x).AppImage"));
    const odd = install(sandbox, ["--from-dir", dir, "--no-cli"]);
    NodeAssert.notEqual(odd.status, 0);
    NodeAssert.match(odd.stderr, /unsafe AppImage name/);
  });

  NodeTest.test("takes the shared lock: a live holder blocks, a dead holder is cleared", (t) => {
    const sandbox = makeSandbox(t);
    const dir = makeBuildDir(sandbox, { cli: false });
    NodeFS.mkdirSync(sandbox.t3Home, { recursive: true });
    const lock = NodePath.join(sandbox.t3Home, "fork-update.lock");
    NodeFS.writeFileSync(lock, `${process.pid}\n`);
    const blocked = install(sandbox, ["--from-dir", dir, "--no-cli"]);
    NodeAssert.notEqual(blocked.status, 0);
    NodeAssert.match(blocked.stderr, /another umcode update is running/);
    NodeAssert.equal(NodeFS.existsSync(sandbox.dest), false);
    NodeAssert.equal(NodeFS.readFileSync(lock, "utf8"), `${process.pid}\n`);

    NodeFS.writeFileSync(lock, "99999999\n");
    const cleared = install(sandbox, ["--from-dir", dir, "--no-cli"]);
    NodeAssert.equal(cleared.status, 0, cleared.stderr);
    NodeAssert.equal(NodeFS.existsSync(lock), false);
  });

  NodeTest.test("drops a stale staged update once the new AppImage is in place", (t) => {
    const sandbox = makeSandbox(t);
    NodeFS.mkdirSync(NodePath.dirname(sandbox.dest), { recursive: true });
    NodeFS.writeFileSync(`${sandbox.dest}.pending`, "stale");
    NodeFS.writeFileSync(`${sandbox.dest}.pending.json`, "{}");
    const result = install(sandbox, [
      "--from-dir",
      makeBuildDir(sandbox, { cli: false }),
      "--no-cli",
    ]);
    NodeAssert.equal(result.status, 0, result.stderr);
    NodeAssert.deepEqual(NodeFS.readdirSync(NodePath.dirname(sandbox.dest)), ["Umcode.AppImage"]);
  });

  NodeTest.test(
    "a CLI archive that cannot be extracted leaves the installed AppImage alone",
    (t) => {
      const sandbox = makeSandbox(t);
      NodeFS.mkdirSync(NodePath.dirname(sandbox.dest), { recursive: true });
      NodeFS.writeFileSync(sandbox.dest, "old", { mode: 0o755 });
      NodeFS.writeFileSync(`${sandbox.dest}.pending`, "staged");
      NodeFS.writeFileSync(`${sandbox.dest}.pending.json`, "{}");
      const dir = makeBuildDir(sandbox);
      NodeFS.writeFileSync(NodePath.join(dir, CLI_ARCHIVE), "not a tarball");
      NodeFS.writeFileSync(
        NodePath.join(dir, "SHA256SUMS"),
        `${sha256(NodePath.join(dir, APPIMAGE))}  ${APPIMAGE}\n${sha256(NodePath.join(dir, CLI_ARCHIVE))}  ${CLI_ARCHIVE}\n`,
      );
      const result = install(sandbox, ["--from-dir", dir]);
      NodeAssert.notEqual(result.status, 0);
      NodeAssert.match(result.stderr, /could not extract/);
      NodeAssert.equal(NodeFS.readFileSync(sandbox.dest, "utf8"), "old");
      NodeAssert.equal(NodeFS.readFileSync(`${sandbox.dest}.pending`, "utf8"), "staged");
      NodeAssert.ok(NodeFS.existsSync(`${sandbox.dest}.pending.json`));
      NodeAssert.equal(
        NodeFS.existsSync(NodePath.join(sandbox.t3Home, "fork-install-receipt.json")),
        false,
      );
      NodeAssert.deepEqual(
        NodeFS.readdirSync(NodePath.join(sandbox.t3Home, "runtime/versions")),
        [],
      );
    },
  );

  NodeTest.test("an unreadable environment of one of our own processes counts as running", (t) => {
    if (process.getuid?.() === 0) return t.skip("root reads every environment");
    const sandbox = makeSandbox(t);
    NodeFS.mkdirSync(NodePath.dirname(sandbox.dest), { recursive: true });
    NodeFS.writeFileSync(sandbox.dest, "old", { mode: 0o755 });
    NodeFS.mkdirSync(NodePath.join(sandbox.proc, "3"));
    NodeFS.writeFileSync(NodePath.join(sandbox.proc, "3", "environ"), "HOME=/x\0", { mode: 0o000 });
    const dir = makeBuildDir(sandbox, { cli: false });
    const refused = install(sandbox, ["--from-dir", dir, "--no-cli"]);
    NodeAssert.notEqual(refused.status, 0);
    NodeAssert.match(refused.stderr, /pass --yes/);
    NodeAssert.equal(NodeFS.readFileSync(sandbox.dest, "utf8"), "old");
    NodeAssert.equal(install(sandbox, ["--from-dir", dir, "--no-cli", "--yes"]).status, 0);
  });

  NodeTest.test("a stale lock is only cleared under the reclaim guard", (t) => {
    const sandbox = makeSandbox(t);
    const dir = makeBuildDir(sandbox, { cli: false });
    NodeFS.mkdirSync(sandbox.t3Home, { recursive: true });
    const lock = NodePath.join(sandbox.t3Home, "fork-update.lock");
    NodeFS.writeFileSync(lock, "99999999\n");
    NodeFS.mkdirSync(`${lock}.reclaim`);
    const blocked = install(sandbox, ["--from-dir", dir, "--no-cli"]);
    NodeAssert.notEqual(blocked.status, 0);
    NodeAssert.match(blocked.stderr, /another umcode update is running/);
    NodeAssert.equal(NodeFS.readFileSync(lock, "utf8"), "99999999\n");
    NodeFS.rmdirSync(`${lock}.reclaim`);
    NodeAssert.equal(install(sandbox, ["--from-dir", dir, "--no-cli"]).status, 0);
    NodeAssert.equal(NodeFS.existsSync(`${lock}.reclaim`), false);
  });

  NodeTest.test(
    "records the archive hash so a rebuilt archive of the same version unpacks again",
    (t) => {
      const sandbox = makeSandbox(t);
      const dir = makeBuildDir(sandbox);
      NodeAssert.equal(install(sandbox, ["--from-dir", dir]).status, 0);
      const versionDir = NodePath.join(sandbox.t3Home, "runtime/versions", CLI_VERSION);
      NodeAssert.equal(
        NodeFS.readFileSync(NodePath.join(versionDir, ".umcode-archive-sha256"), "utf8").trim(),
        sha256(NodePath.join(dir, CLI_ARCHIVE)),
      );
      const again = install(sandbox, ["--from-dir", dir]);
      NodeAssert.match(again.stdout, /already unpacked/);

      const stem = `umcode-${CLI_VERSION}-linux-x64`;
      NodeFS.writeFileSync(
        NodePath.join(sandbox.root, "cli-src", stem, "umcode"),
        '#!/bin/sh\necho "cli-rebuilt"\n',
        {
          mode: 0o755,
        },
      );
      NodeChildProcess.execFileSync("tar", [
        "-czf",
        NodePath.join(dir, CLI_ARCHIVE),
        "-C",
        NodePath.join(sandbox.root, "cli-src"),
        stem,
      ]);
      NodeFS.writeFileSync(
        NodePath.join(dir, "SHA256SUMS"),
        `${sha256(NodePath.join(dir, APPIMAGE))}  ${APPIMAGE}\n${sha256(NodePath.join(dir, CLI_ARCHIVE))}  ${CLI_ARCHIVE}\n`,
      );
      NodeAssert.equal(install(sandbox, ["--from-dir", dir]).status, 0);
      NodeAssert.equal(
        NodeChildProcess.execFileSync(NodePath.join(sandbox.binDir, "umcode"), {
          encoding: "utf8",
        }).trim(),
        "cli-rebuilt",
      );
    },
  );
});
