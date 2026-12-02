// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Digest is one-shot; the AppImage is hashed as a stream.
import * as NodeCrypto from "node:crypto";

import {
  CLI_RELEASE_BASE_URL_ENV,
  CLI_RELEASE_CHECKSUMS_FILE,
  CLI_RELEASES_PAGE_URL,
  cliArchiveFileName,
  cliArchivePlatformKey,
  cliReleaseAssetUrl,
  cliReleaseChannelOf,
  newestCliReleaseVersion,
  parseChecksums,
  releaseAssetUrl,
  updateFeedFileName,
  type CliReleaseChannel,
} from "@t3tools/shared/cliRelease";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { compareSemverVersions } from "@t3tools/shared/semver";
import * as Cause from "effect/Cause";
import * as Console from "effect/Console";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { Prompt } from "effect/cli";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";

import {
  launcherOwnsVersionsDir,
  pinnedRuntimePaths,
  pinnedRuntimeVersionsDir,
  readPosixLauncherTarget,
  recordPinnedRuntimeLauncher,
  writePosixLauncher,
} from "../cloud/pinnedRuntime.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import { managedUpdateMirror, managedUpdateRefusal } from "../policy/managedUpdates.ts";
import * as ProcessRunner from "../processRunner.ts";
import { isProcessAlive } from "../serverRuntimeState.ts";

export const FORK_INSTALL_RECEIPT_FILE = "fork-install-receipt.json";
export const FORK_UPDATE_LOCK_FILE = "fork-update.lock";

const REPOSITORY_PATTERN = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
const VERSION_PATTERN = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z][0-9A-Za-z.-]*)?$/;
const ASSET_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._+-]*$/;
const APPIMAGE_NAME_PATTERN = /^Umcode.*\.AppImage$/;
const INDEX_TIMEOUT = Duration.seconds(30);
const DOWNLOAD_STALL_TIMEOUT = Duration.minutes(1);
const EXTRACT_TIMEOUT = Duration.minutes(5);
const INDEX_MAX_PAGES = 5;
const DEFAULT_REPOSITORY = CLI_RELEASES_PAGE_URL.replace(/^https:\/\/github\.com\//, "").replace(
  /\/releases$/,
  "",
);

export class ForkUpdateError extends Schema.TaggedError<ForkUpdateError>()("ForkUpdateError", {
  reason: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.reason;
  }
}

const ReleaseSource = Schema.Struct({
  kind: Schema.Literal("release"),
  repository: Schema.String.check(Schema.isPattern(REPOSITORY_PATTERN)),
  channel: Schema.Literals(["nightly", "stable"]),
  baseUrl: Schema.optional(Schema.String),
});
const LocalSource = Schema.Struct({ kind: Schema.Literal("local"), dir: Schema.String });
export type ReleaseSource = typeof ReleaseSource.Type;
export type LocalSource = typeof LocalSource.Type;

export const InstallReceipt = Schema.Struct({
  source: Schema.Union([ReleaseSource, LocalSource]),
  appImagePath: Schema.String,
  installedVersion: Schema.String,
  updatedAt: Schema.String,
});
export type InstallReceipt = typeof InstallReceipt.Type;

const decodeReceipt = Schema.decodeUnknownEffect(Schema.fromJsonString(InstallReceipt));
const encodeReceipt = Schema.encodeEffect(Schema.fromJsonString(InstallReceipt));

const PendingMeta = Schema.Struct({ version: Schema.String, sha256: Schema.String });
type PendingMeta = typeof PendingMeta.Type;
const decodePendingMeta = Schema.decodeUnknownEffect(Schema.fromJsonString(PendingMeta));
const encodePendingMeta = Schema.encodeEffect(Schema.fromJsonString(PendingMeta));

const ReleaseIndex = Schema.Array(
  Schema.Struct({ tag_name: Schema.String, draft: Schema.optional(Schema.Boolean) }),
);
const decodeReleaseIndex = Schema.decodeUnknownEffect(Schema.fromJsonString(ReleaseIndex));

export interface ForkUpdateInput {
  readonly baseDir: string;
  readonly assumeYes: boolean;
  readonly githubToken?: string | undefined;
  readonly requestedVersion?: string | undefined;
  readonly channel?: CliReleaseChannel | undefined;
  readonly allowDowngrade?: boolean | undefined;
}

export interface ForkUpdateDeps {
  readonly isTty?: () => boolean;
  readonly isRunning?: (
    appImagePath: string,
  ) => Effect.Effect<boolean, never, FileSystem.FileSystem | Path.Path>;
  readonly confirm?: (message: string) => Effect.Effect<boolean>;
  readonly procDir?: string;
}

const failWith = (reason: string) => (cause: unknown) => new ForkUpdateError({ reason, cause });

export const isSafeVersion = (version: string): boolean =>
  VERSION_PATTERN.test(version) && !version.includes("..");

export const isSafeAssetName = (name: string): boolean =>
  ASSET_NAME_PATTERN.test(name) && !name.includes("..");

const requireSafeVersion = (version: string) =>
  isSafeVersion(version)
    ? Effect.succeed(version)
    : Effect.fail(new ForkUpdateError({ reason: `'${version}' is not an exact version.` }));

const requireSafeAssetName = (name: string, where: string) =>
  isSafeAssetName(name)
    ? Effect.succeed(name)
    : Effect.fail(
        new ForkUpdateError({
          reason: `${where} names an unsafe asset '${name}'; refusing to use it.`,
        }),
      );

export const readInstallReceipt = Effect.fn("fork.update.read_receipt")(function* (
  baseDir: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const receiptPath = path.join(baseDir, FORK_INSTALL_RECEIPT_FILE);
  const text = yield* fs.readFileString(receiptPath).pipe(Effect.option);
  if (Option.isNone(text)) return Option.none<InstallReceipt>();
  const receipt = yield* decodeReceipt(text.value).pipe(
    Effect.mapError(
      (cause) =>
        new ForkUpdateError({
          reason: `The install receipt at ${receiptPath} is not valid.`,
          cause,
        }),
    ),
  );
  return Option.some(receipt);
});

/** Writes the receipt next to its final name and returns the commit step, a single rename. */
const stageInstallReceipt = Effect.fn("fork.update.stage_receipt")(function* (
  baseDir: string,
  receipt: InstallReceipt,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const receiptPath = path.join(baseDir, FORK_INSTALL_RECEIPT_FILE);
  const body = yield* encodeReceipt(receipt).pipe(
    Effect.mapError(
      (cause) => new ForkUpdateError({ reason: "Could not encode the install receipt.", cause }),
    ),
  );
  const temporary = `${receiptPath}.tmp`;
  yield* fs.makeDirectory(baseDir, { recursive: true });
  yield* fs.writeFileString(temporary, `${body}\n`);
  return {
    commit: fs.rename(temporary, receiptPath),
    discard: fs.remove(temporary, { force: true }).pipe(Effect.ignore),
  };
});

export const writeInstallReceipt = Effect.fn("fork.update.write_receipt")(function* (
  baseDir: string,
  receipt: InstallReceipt,
) {
  const staged = yield* stageInstallReceipt(baseDir, receipt);
  yield* staged.commit;
});

const sha256File = Effect.fn("fork.update.sha256_file")(function* (filePath: string) {
  const fs = yield* FileSystem.FileSystem;
  const hash = NodeCrypto.createHash("sha256");
  yield* Stream.runForEach(fs.stream(filePath), (chunk) =>
    Effect.sync(() => {
      hash.update(chunk);
    }),
  );
  return hash.digest("hex");
});

const acquireUpdateLock = Effect.fn("fork.update.acquire_lock")(function* (baseDir: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const lockPath = path.join(baseDir, FORK_UPDATE_LOCK_FILE);
  yield* fs.makeDirectory(baseDir, { recursive: true });
  for (let attempt = 0; attempt < 2; attempt += 1) {
    const created = yield* fs.writeFileString(lockPath, `${process.pid}\n`, { flag: "wx" }).pipe(
      Effect.as(true),
      Effect.catchTags({
        PlatformError: (error) =>
          error.reason._tag === "AlreadyExists" ? Effect.succeed(false) : Effect.fail(error),
      }),
      Effect.mapError(failWith(`Could not create ${lockPath}.`)),
    );
    if (created) return lockPath;
    const holder = Number.parseInt(
      (yield* fs.readFileString(lockPath).pipe(Effect.orElseSucceed(() => ""))).trim(),
      10,
    );
    if (attempt === 0 && Number.isInteger(holder) && holder > 0 && !isProcessAlive(holder)) {
      yield* fs.remove(lockPath, { force: true });
      continue;
    }
    return yield* new ForkUpdateError({
      reason: `Another umcode update is running (lock ${lockPath}). Wait for it to finish, or delete the lock if no update is running.`,
    });
  }
  return yield* new ForkUpdateError({ reason: `Could not take the update lock ${lockPath}.` });
});

const withUpdateLock = <A, E, R>(baseDir: string, effect: Effect.Effect<A, E, R>) =>
  Effect.acquireUseRelease(
    acquireUpdateLock(baseDir),
    () => effect,
    (lockPath) =>
      FileSystem.FileSystem.pipe(
        Effect.flatMap((fs) => fs.remove(lockPath, { force: true })),
        Effect.ignore,
      ),
  );

const fetchText = (
  httpClient: HttpClient.HttpClient,
  url: string,
  headers: Record<string, string>,
  what: string,
) =>
  httpClient.execute(HttpClientRequest.setHeaders(HttpClientRequest.get(url), headers)).pipe(
    Effect.flatMap(HttpClientResponse.filterStatusOk),
    Effect.flatMap((response) => response.text),
    Effect.timeout(INDEX_TIMEOUT),
    Effect.mapError(failWith(`Could not download ${what}.`)),
  );

const resolveNewestRelease = Effect.fn("fork.update.resolve_release")(function* (
  repository: string,
  channel: CliReleaseChannel,
  githubToken: string | undefined,
) {
  const httpClient = yield* HttpClient.HttpClient;
  const headers: Record<string, string> = { Accept: "application/vnd.github+json" };
  if (githubToken !== undefined) headers["Authorization"] = `Bearer ${githubToken}`;
  for (let page = 1; page <= INDEX_MAX_PAGES; page += 1) {
    const body = yield* fetchText(
      httpClient,
      `https://api.github.com/repos/${repository}/releases?per_page=100&page=${page}`,
      headers,
      `the ${repository} release list`,
    );
    const releases = yield* decodeReleaseIndex(body).pipe(
      Effect.mapError(failWith("The release list had an unexpected shape.")),
    );
    const version = newestCliReleaseVersion(releases, channel);
    if (version !== undefined) return version;
    if (releases.length === 0) break;
  }
  return yield* new ForkUpdateError({
    reason: `No published ${channel} release was found on ${repository}.`,
  });
});

const isNewer = (candidate: string, installed: string): boolean =>
  candidate !== installed && compareSemverVersions(candidate, installed) > 0;

const shouldInstall = (candidate: string, installed: string, allowDowngrade: boolean): boolean =>
  candidate !== installed && (allowDowngrade || isNewer(candidate, installed));

/** The file an AppImage path stands for: links resolved, or the path itself when nothing is there yet. */
const resolveTarget = Effect.fn("fork.update.resolve_target")(function* (appImagePath: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const target = yield* fs
    .realPath(appImagePath)
    .pipe(Effect.orElseSucceed(() => path.resolve(appImagePath)));
  const info = yield* fs.stat(target).pipe(Effect.option);
  if (Option.isSome(info) && info.value.type === "Directory") {
    return yield* new ForkUpdateError({
      reason: `${appImagePath} is a directory, not an AppImage; refusing to replace it.`,
    });
  }
  return target;
});

/** True when the app runs from this AppImage or when that cannot be ruled out. */
export const isAppImageRunning = (procDir = "/proc") =>
  Effect.fn("fork.update.is_running")(function* (appImagePath: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const canonical = (candidate: string) =>
      fs.realPath(candidate).pipe(Effect.orElseSucceed(() => path.resolve(candidate)));
    const entries = yield* fs.readDirectory(procDir).pipe(Effect.option);
    if (Option.isNone(entries)) return true;
    const pids = entries.value.filter(
      (entry) => /^\d+$/.test(entry) && entry !== String(process.pid),
    );
    if (pids.length === 0) return true;
    const wanted = yield* canonical(appImagePath);
    const hits = yield* Effect.forEach(
      pids,
      (pid) =>
        fs.readFileString(`${procDir}/${pid}/environ`).pipe(
          Effect.flatMap((environ) =>
            Effect.forEach(
              environ
                .split("\0")
                .filter((entry) => entry.startsWith("APPIMAGE="))
                .map((entry) => entry.slice("APPIMAGE=".length))
                .filter((value) => value.length > 0),
              (value) => canonical(value).pipe(Effect.map((resolved) => resolved === wanted)),
            ),
          ),
          Effect.map((matches) => matches.includes(true)),
          Effect.orElseSucceed(() => false),
        ),
      { concurrency: 16 },
    );
    return hits.includes(true);
  });

const defaultConfirm = (message: string) =>
  Prompt.run(Prompt.Confirm({ message, initial: false })).pipe(
    Effect.catchTags({ QuitError: () => Effect.succeed(false) }),
  );

const defaultIsTty = () => Boolean(process.stdin.isTTY && process.stdout.isTTY);

const pendingPathOf = (target: string) => `${target}.pending`;
const pendingMetaPathOf = (target: string) => `${target}.pending.json`;

const RUNNING_NOTICE =
  "  The Umcode desktop app is running from this AppImage, or that could not be ruled out. Replacing it and restarting the app stops running turns and delegates.";

/** Whether the AppImage may be replaced now: stopped, `--yes`, or confirmed in a terminal. */
const mayReplaceNow = Effect.fn("fork.update.may_replace")(function* (
  target: string,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const running = yield* (deps.isRunning ?? isAppImageRunning(deps.procDir))(target);
  if (!running) return { running, outcome: "replace" as const };
  yield* Console.log(RUNNING_NOTICE);
  if (input.assumeYes) return { running, outcome: "replace" as const };
  if (!(deps.isTty ?? defaultIsTty)()) return { running, outcome: "defer" as const };
  const confirmed = yield* (deps.confirm ?? defaultConfirm)("Replace the running Umcode AppImage?");
  return { running, outcome: confirmed ? ("replace" as const) : ("decline" as const) };
});

/** Moves the verified file into place and commits the receipt right after it. */
const replaceAppImage = Effect.fn("fork.update.replace")(function* (
  receipt: InstallReceipt,
  target: string,
  verified: string,
  version: string,
  input: ForkUpdateInput,
) {
  const fs = yield* FileSystem.FileSystem;
  const now = yield* DateTime.now;
  const next: InstallReceipt = {
    ...receipt,
    installedVersion: version,
    updatedAt: DateTime.formatIso(now),
  };
  const staged = yield* stageInstallReceipt(input.baseDir, next);
  yield* fs.rename(verified, target).pipe(Effect.onError(() => staged.discard));
  yield* staged.commit;
  yield* fs.remove(pendingPathOf(target), { force: true });
  yield* fs.remove(pendingMetaPathOf(target), { force: true });
  return next;
});

type StageOutcome = "replaced" | "staged" | "declined";

const commitStaged = Effect.fn("fork.update.commit")(function* (
  receipt: InstallReceipt,
  target: string,
  staged: { readonly path: string; readonly sha256: string },
  version: string,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const decision = yield* mayReplaceNow(target, input, deps);
  if (decision.outcome === "decline") {
    yield* Console.log("  Left the desktop app as is.");
    return "declined" as StageOutcome;
  }
  if (decision.outcome === "defer") {
    const pending = pendingPathOf(target);
    const meta = yield* encodePendingMeta({ version, sha256: staged.sha256 }).pipe(
      Effect.mapError(failWith("Could not encode the staged update metadata.")),
    );
    yield* fs.writeFileString(`${pendingMetaPathOf(target)}.tmp`, `${meta}\n`);
    yield* fs.rename(`${pendingMetaPathOf(target)}.tmp`, pendingMetaPathOf(target));
    yield* fs.rename(staged.path, pending);
    yield* Console.log(
      `  Not a terminal, so the running app was left alone. The verified update ${version} is staged at ${pending}.\n  Close Umcode, then run \`umcode update\` again to apply it, or add --yes to replace it now.`,
    );
    return "staged" as StageOutcome;
  }
  yield* replaceAppImage(receipt, target, staged.path, version, input);
  yield* Console.log(
    `  Updated the desktop app ${receipt.installedVersion} -> ${version} at ${receipt.appImagePath}`,
  );
  if (decision.running) yield* Console.log("  Restart Umcode to switch to the new version.");
  return "replaced" as StageOutcome;
});

interface PendingState {
  readonly receipt: InstallReceipt;
  readonly stagedVersion: string | undefined;
  readonly stagedSha256: string | undefined;
}

/** Applies a verified `<AppImage>.pending` left by an earlier run, when the app can be replaced. */
const applyPendingUpdate = Effect.fn("fork.update.apply_pending")(function* (
  receipt: InstallReceipt,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const target = yield* resolveTarget(receipt.appImagePath);
  const pending = pendingPathOf(target);
  const unchanged: PendingState = {
    receipt,
    stagedVersion: undefined,
    stagedSha256: undefined,
  };
  if (!(yield* fs.exists(pending))) return unchanged;
  const meta = yield* fs
    .readFileString(pendingMetaPathOf(target))
    .pipe(Effect.flatMap(decodePendingMeta), Effect.option);
  if (Option.isNone(meta) || !isSafeVersion(meta.value.version)) {
    yield* Console.error(
      `  ${pending} has no valid metadata, so it was not applied. The next update replaces it.`,
    );
    return unchanged;
  }
  const actual = yield* sha256File(pending).pipe(Effect.orElseSucceed(() => ""));
  if (actual !== meta.value.sha256) {
    yield* Console.error(
      `  ${pending} does not match its recorded checksum, so it was not applied. The next update replaces it.`,
    );
    return unchanged;
  }
  const staged: PendingState = {
    receipt,
    stagedVersion: meta.value.version,
    stagedSha256: meta.value.sha256,
  };
  const decision = yield* mayReplaceNow(target, input, deps);
  if (decision.outcome !== "replace") {
    yield* Console.log(
      `  The staged update ${meta.value.version} is still waiting. Close Umcode and run \`umcode update\` again, or add --yes.`,
    );
    return staged;
  }
  yield* fs.chmod(pending, 0o755);
  const next = yield* replaceAppImage(receipt, target, pending, meta.value.version, input);
  yield* Console.log(
    `  Applied the staged desktop update ${receipt.installedVersion} -> ${meta.value.version}.`,
  );
  if (decision.running) yield* Console.log("  Restart Umcode to switch to the new version.");
  return {
    receipt: next,
    stagedVersion: undefined,
    stagedSha256: undefined,
  } satisfies PendingState;
});

/** Stages through `fill` into an exclusive temp file beside `target`, then hashes the staged bytes. */
const stageBeside = Effect.fn("fork.update.stage_beside")(function* <E, R>(
  target: string,
  fill: (temporary: string) => Effect.Effect<void, E, R>,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* fs.makeDirectory(path.dirname(target), { recursive: true });
  const temporary = yield* fs.makeTempFileScoped({
    directory: path.dirname(target),
    prefix: ".umcode-update-",
  });
  yield* fill(temporary);
  const sha256 = yield* sha256File(temporary);
  return { path: temporary, sha256 };
});

const updateFromRelease = Effect.fn("fork.update.from_release")(function* (
  receipt: InstallReceipt,
  channel: CliReleaseChannel,
  base: string,
  version: string,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const httpClient = yield* HttpClient.HttpClient;
  const pendingState = yield* applyPendingUpdate(receipt, input, deps);
  const current = pendingState.receipt;
  if (!shouldInstall(version, current.installedVersion, input.allowDowngrade === true)) {
    yield* Console.log(`  The desktop app is already on ${current.installedVersion} (${channel}).`);
    return;
  }
  if (pendingState.stagedVersion === version) {
    yield* Console.log(`  The desktop update ${version} is already staged and verified.`);
    return;
  }
  const checksums = parseChecksums(
    yield* fetchText(
      httpClient,
      cliReleaseAssetUrl(version, CLI_RELEASE_CHECKSUMS_FILE, base),
      {},
      CLI_RELEASE_CHECKSUMS_FILE,
    ),
  );
  const appImages = [...checksums].filter(([name]) => APPIMAGE_NAME_PATTERN.test(name));
  if (appImages.length !== 1) {
    return yield* new ForkUpdateError({
      reason: `${CLI_RELEASE_CHECKSUMS_FILE} of ${version} lists ${appImages.length} Umcode AppImages, expected exactly one.`,
    });
  }
  const [fileName, expected] = appImages[0]!;
  yield* requireSafeAssetName(fileName, CLI_RELEASE_CHECKSUMS_FILE);
  const target = yield* resolveTarget(current.appImagePath);
  yield* Console.log(`  Downloading ${fileName} (${version})...`);
  yield* Effect.scoped(
    Effect.gen(function* () {
      const staged = yield* stageBeside(target, (temporary) =>
        Effect.gen(function* () {
          const response = yield* httpClient
            .get(cliReleaseAssetUrl(version, fileName, base))
            .pipe(
              Effect.flatMap(HttpClientResponse.filterStatusOk),
              Effect.timeout(DOWNLOAD_STALL_TIMEOUT),
              Effect.mapError(failWith(`Could not download ${fileName}.`)),
            );
          yield* Stream.run(
            response.stream.pipe(
              Stream.timeoutOrElse({
                duration: DOWNLOAD_STALL_TIMEOUT,
                orElse: () => Stream.fail(new Cause.TimeoutError()),
              }),
              Stream.mapError(failWith(`Could not download ${fileName}.`)),
            ),
            fs.sink(temporary),
          );
        }),
      );
      if (staged.sha256 !== expected) {
        return yield* new ForkUpdateError({
          reason: `${fileName} does not match its ${CLI_RELEASE_CHECKSUMS_FILE} checksum; refusing to install it.`,
        });
      }
      yield* fs.chmod(staged.path, 0o755);
      const retargeted: InstallReceipt =
        current.source.kind === "release" && (channel === "nightly" || channel === "stable")
          ? { ...current, source: { ...current.source, channel } }
          : current;
      yield* commitStaged(retargeted, target, staged, version, input, deps);
    }),
  );
});

const findLocalAppImage = Effect.fn("fork.update.find_local_appimage")(function* (dir: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const entries = yield* fs
    .readDirectory(dir)
    .pipe(Effect.mapError(failWith(`Could not read the local build folder ${dir}.`)));
  const candidates = entries.filter(
    (name) => APPIMAGE_NAME_PATTERN.test(name) && isSafeAssetName(name),
  );
  if (candidates.length === 0) {
    return yield* new ForkUpdateError({ reason: `No Umcode*.AppImage found in ${dir}.` });
  }
  const dated = yield* Effect.forEach(candidates, (name) =>
    fs.stat(path.join(dir, name)).pipe(
      Effect.map((info) => ({
        name,
        mtime: Option.match(info.mtime, { onNone: () => 0, onSome: (date) => date.getTime() }),
      })),
      Effect.mapError(failWith(`Could not read ${name}.`)),
    ),
  );
  dated.sort((a, b) => b.mtime - a.mtime || b.name.localeCompare(a.name));
  return { name: dated[0]!.name, entries, mtimes: new Map(dated.map((d) => [d.name, d.mtime])) };
});

/** The newest CLI archive of this machine in a local build folder, with its version. */
const findLocalCliArchive = Effect.fn("fork.update.find_local_cli")(function* (
  entries: ReadonlyArray<string>,
  mtimes: ReadonlyMap<string, number>,
  dir: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const platform = yield* HostProcess.Platform;
  const key = cliArchivePlatformKey(platform, yield* HostProcess.Architecture);
  if (key === undefined || platform !== "linux") return undefined;
  const marker = "\u0000";
  const [prefix = "", suffix = ""] = cliArchiveFileName(marker, key).split(marker);
  const found = entries
    .filter((name) => name.startsWith(prefix) && name.endsWith(suffix))
    .map((name) => ({ name, version: name.slice(prefix.length, name.length - suffix.length) }))
    .filter((entry) => isSafeAssetName(entry.name) && isSafeVersion(entry.version));
  if (found.length === 0) return undefined;
  const dated = yield* Effect.forEach(found, (entry) =>
    mtimes.has(entry.name)
      ? Effect.succeed({ ...entry, mtime: mtimes.get(entry.name)! })
      : fs.stat(path.join(dir, entry.name)).pipe(
          Effect.map((info) => ({
            ...entry,
            mtime: Option.match(info.mtime, { onNone: () => 0, onSome: (date) => date.getTime() }),
          })),
          Effect.mapError(failWith(`Could not read ${entry.name}.`)),
        ),
  );
  dated.sort((a, b) => b.mtime - a.mtime || b.name.localeCompare(a.name));
  return dated[0]!;
});

const launcherBinDir = Effect.fn("fork.update.launcher_bin_dir")(function* () {
  const environment = yield* HostProcess.Environment;
  const path = yield* Path.Path;
  return (
    environment["T3CODE_INSTALL_BIN_DIR"] ||
    path.join(yield* HostProcess.HomeDirectory, ".local", "bin")
  );
});

/** Points the umcode launcher at the runtime, unless the file there is not one this install owns. */
const repointLocalLauncher = Effect.fn("fork.update.repoint_launcher")(function* (
  baseDir: string,
  entryPath: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const versionsDir = pinnedRuntimeVersionsDir(path, baseDir);
  const binDir = yield* launcherBinDir();
  const launcher = path.join(binDir, path.basename(entryPath));
  const present = yield* fs.exists(launcher);
  const linkTarget = yield* fs.readLink(launcher).pipe(Effect.option);
  const scriptTarget = yield* readPosixLauncherTarget(launcher);
  const owned =
    (Option.isSome(linkTarget) &&
      launcherOwnsVersionsDir(
        path,
        versionsDir,
        path.resolve(path.dirname(launcher), linkTarget.value),
      )) ||
    (scriptTarget !== undefined && launcherOwnsVersionsDir(path, versionsDir, scriptTarget));
  if ((present || Option.isSome(linkTarget)) && !owned) {
    yield* Console.log(
      `  Left ${launcher} alone: it is not an Umcode launcher. Run ${entryPath} instead.`,
    );
    return;
  }
  yield* fs.makeDirectory(binDir, { recursive: true });
  yield* recordPinnedRuntimeLauncher({ baseDir, launcher });
  yield* writePosixLauncher({ launcher, executable: entryPath, exclusive: false });
  yield* Console.log(`  Pointed ${launcher} at the umcode CLI.`);
});

interface StagedCli {
  readonly archive: { readonly name: string; readonly version: string };
  readonly stagedPath: string;
}

/** Copies the CLI archive beside the runtime versions and checks the staged bytes. */
const stageLocalCli = Effect.fn("fork.update.stage_local_cli")(function* (
  archive: { readonly name: string; readonly version: string },
  sourceDir: string,
  checksums: ReadonlyMap<string, string> | undefined,
  baseDir: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const platform = yield* HostProcess.Platform;
  const expected = checksums?.get(archive.name);
  if (checksums !== undefined && expected === undefined) {
    return yield* new ForkUpdateError({
      reason: `${CLI_RELEASE_CHECKSUMS_FILE} in ${sourceDir} does not list ${archive.name}.`,
    });
  }
  const paths = pinnedRuntimePaths(path, baseDir, archive.version, platform);
  const unpacked = yield* fs.readFileString(paths.sentinelPath).pipe(
    Effect.map((sentinel) => sentinel.trim() === archive.version),
    Effect.orElseSucceed(() => false),
  );
  if (unpacked) return Option.none<StagedCli>();
  const staged = yield* stageBeside(
    path.join(path.dirname(paths.versionDir), archive.name),
    (temporary) =>
      fs
        .copyFile(path.join(sourceDir, archive.name), temporary)
        .pipe(Effect.mapError(failWith(`Could not copy ${archive.name}.`))),
  );
  if (expected !== undefined && staged.sha256 !== expected) {
    return yield* new ForkUpdateError({
      reason: `${archive.name} does not match its ${CLI_RELEASE_CHECKSUMS_FILE} checksum; refusing to install it.`,
    });
  }
  return Option.some<StagedCli>({ archive, stagedPath: staged.path });
});

/** Unpacks the staged CLI archive into runtime/versions/<version> and repoints the launcher. */
const installLocalCli = Effect.fn("fork.update.install_local_cli")(function* (
  archive: { readonly name: string; readonly version: string },
  staged: Option.Option<StagedCli>,
  baseDir: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* ProcessRunner.ProcessRunner;
  const platform = yield* HostProcess.Platform;
  const paths = pinnedRuntimePaths(path, baseDir, archive.version, platform);
  if (Option.isNone(staged)) {
    yield* Console.log(`  umcode ${archive.version} is already unpacked.`);
  } else {
    const staging = yield* fs.makeTempDirectoryScoped({
      directory: path.dirname(paths.versionDir),
      prefix: ".staging-",
    });
    const extracted = yield* runner
      .run({
        command: "tar",
        args: ["-xzf", staged.value.stagedPath, "-C", staging, "--strip-components=1"],
        timeout: EXTRACT_TIMEOUT,
      })
      .pipe(Effect.mapError(failWith(`Could not extract ${archive.name}.`)));
    if (extracted.code !== 0) {
      return yield* new ForkUpdateError({
        reason: `Could not extract ${archive.name} (tar exit code ${String(extracted.code)}).`,
      });
    }
    const entry = path.join(staging, path.basename(paths.entryPath));
    const info = yield* fs.stat(entry).pipe(Effect.option);
    if (Option.isNone(info) || (info.value.mode & 0o111) === 0) {
      return yield* new ForkUpdateError({
        reason: `${archive.name} holds no ${path.basename(paths.entryPath)} executable.`,
      });
    }
    yield* fs.writeFileString(path.join(staging, ".install-complete"), `${archive.version}\n`);
    yield* fs.remove(paths.versionDir, { recursive: true, force: true });
    yield* fs.rename(staging, paths.versionDir);
    yield* Console.log(`  Unpacked umcode ${archive.version} into ${paths.versionDir}`);
  }
  yield* repointLocalLauncher(baseDir, paths.entryPath);
});

const localTargetChannel = (appImageName: string, cliVersion: string | undefined) =>
  cliVersion !== undefined
    ? cliReleaseChannelOf(cliVersion)
    : /nightly/i.test(appImageName)
      ? "nightly"
      : "stable";

const updateFromLocal = Effect.fn("fork.update.from_local")(function* (
  receipt: InstallReceipt,
  source: LocalSource,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const policy = yield* ManagedPolicy.ManagedPolicy;
  const { name, entries, mtimes } = yield* findLocalAppImage(source.dir);
  const cli = yield* findLocalCliArchive(entries, mtimes, source.dir);
  const refusal = managedUpdateRefusal(policy.document, localTargetChannel(name, cli?.version));
  if (refusal !== undefined) return yield* new ForkUpdateError({ reason: refusal });
  const mirror = managedUpdateMirror(policy.document);
  if (mirror !== undefined) {
    yield* Console.log(
      `  ${mirror.organization} manages updates through its update mirror, so the local build folder ${source.dir} was not used.`,
    );
    return;
  }
  const checksums = entries.includes(CLI_RELEASE_CHECKSUMS_FILE)
    ? parseChecksums(
        yield* fs
          .readFileString(path.join(source.dir, CLI_RELEASE_CHECKSUMS_FILE))
          .pipe(
            Effect.mapError(
              failWith(`Could not read ${CLI_RELEASE_CHECKSUMS_FILE} in ${source.dir}.`),
            ),
          ),
      )
    : undefined;
  const expected = checksums?.get(name);
  if (checksums !== undefined && expected === undefined) {
    return yield* new ForkUpdateError({
      reason: `${CLI_RELEASE_CHECKSUMS_FILE} in ${source.dir} does not list ${name}.`,
    });
  }
  yield* withUpdateLock(
    input.baseDir,
    Effect.gen(function* () {
      const pendingState = yield* applyPendingUpdate(receipt, input, deps);
      const current = pendingState.receipt;
      const target = yield* resolveTarget(current.appImagePath);
      yield* Effect.scoped(
        Effect.gen(function* () {
          const staged = yield* stageBeside(target, (temporary) =>
            fs
              .copyFile(path.join(source.dir, name), temporary)
              .pipe(Effect.mapError(failWith(`Could not copy ${name}.`))),
          );
          if (expected !== undefined && staged.sha256 !== expected) {
            return yield* new ForkUpdateError({
              reason: `${name} does not match its ${CLI_RELEASE_CHECKSUMS_FILE} checksum; refusing to install it.`,
            });
          }
          const stagedCli =
            cli === undefined
              ? undefined
              : yield* stageLocalCli(cli, source.dir, checksums, input.baseDir);
          const installed = yield* sha256File(target).pipe(Effect.option);
          let aligned = true;
          if (Option.isSome(installed) && installed.value === staged.sha256) {
            yield* Console.log(`  The desktop app already matches ${name} in ${source.dir}.`);
          } else if (pendingState.stagedSha256 === staged.sha256) {
            yield* Console.log(`  The desktop update from ${name} is already staged and verified.`);
            aligned = false;
          } else {
            yield* fs.chmod(staged.path, 0o755);
            const outcome = yield* commitStaged(
              current,
              target,
              staged,
              `local-${staged.sha256.slice(0, 12)}`,
              input,
              deps,
            );
            aligned = outcome === "replaced";
          }
          if (cli === undefined || stagedCli === undefined) return;
          if (aligned) {
            yield* installLocalCli(cli, stagedCli, input.baseDir);
          } else {
            yield* Console.log(
              "  The CLI stays on its current build until the desktop update is applied, so both move together.",
            );
          }
        }),
      );
    }),
  );
});

const resolveGithubToken = Effect.fn("fork.update.github_token")(function* (
  explicit: string | undefined,
) {
  const environment = yield* HostProcess.Environment;
  return (
    explicit?.trim() ||
    environment["GH_TOKEN"]?.trim() ||
    environment["GITHUB_TOKEN"]?.trim() ||
    undefined
  );
});

/** The version a managed update mirror's feed file offers on `channel`, as the CLI update reads it. */
const resolveMirrorFeedVersion = Effect.fn("fork.update.resolve_mirror")(function* (
  mirror: { readonly organization: string; readonly feedUrl: string },
  channel: CliReleaseChannel,
) {
  const httpClient = yield* HttpClient.HttpClient;
  const fileName = updateFeedFileName(
    channel === "nightly" ? "nightly" : "latest",
    yield* HostProcess.Platform,
    yield* HostProcess.Architecture,
  );
  const unreadable = new ForkUpdateError({
    reason: `Could not read ${fileName} from ${mirror.organization}'s update mirror.`,
  });
  const body = yield* httpClient.get(releaseAssetUrl(mirror.feedUrl, fileName)).pipe(
    Effect.flatMap(HttpClientResponse.filterStatusOk),
    Effect.flatMap((response) => response.text),
    Effect.timeout(INDEX_TIMEOUT),
    Effect.mapError(() => unreadable),
  );
  const version = /^version:\s*["']?([^"'\s]+)/m.exec(body)?.[1];
  if (
    version === undefined ||
    !isSafeVersion(version) ||
    cliReleaseChannelOf(version) !== channel
  ) {
    return yield* unreadable;
  }
  return version;
});

export const runForkUpdate = Effect.fn("fork.update.run")(function* <A, E, R>(
  input: ForkUpdateInput,
  runUpstreamUpdate: (requestedVersion: string | undefined) => Effect.Effect<A, E, R>,
  deps: ForkUpdateDeps = {},
) {
  const receipt = yield* readInstallReceipt(input.baseDir).pipe(
    Effect.catchTags({
      ForkUpdateError: (error) =>
        Console.error(`  ${error.message} The desktop app will not be updated.`).pipe(
          Effect.as(Option.none<InstallReceipt>()),
        ),
    }),
  );
  if (Option.isNone(receipt)) return yield* runUpstreamUpdate(undefined);
  const { source } = receipt.value;
  if (source.kind === "local") {
    yield* Console.log(`  Local build source ${source.dir}: skipping the release check.`);
    yield* updateFromLocal(receipt.value, source, input, deps);
    return undefined;
  }
  const policy = yield* ManagedPolicy.ManagedPolicy;
  const mirror = managedUpdateMirror(policy.document);
  const channel = input.channel ?? source.channel;
  if (input.requestedVersion === undefined && channel === "preview") {
    return yield* new ForkUpdateError({
      reason: "The desktop app has no preview channel; use --channel nightly or stable.",
    });
  }
  const requested = input.requestedVersion;
  const refusal = managedUpdateRefusal(
    policy.document,
    requested === undefined ? channel : cliReleaseChannelOf(requested),
  );
  if (refusal !== undefined) return yield* new ForkUpdateError({ reason: refusal });
  const version = yield* requested !== undefined
    ? requireSafeVersion(requested)
    : (mirror === undefined
        ? resolveGithubToken(input.githubToken).pipe(
            Effect.flatMap((token) => resolveNewestRelease(source.repository, channel, token)),
          )
        : resolveMirrorFeedVersion(mirror, channel)
      ).pipe(Effect.flatMap(requireSafeVersion));
  const versionChannel = cliReleaseChannelOf(version);
  const base =
    mirror?.feedUrl ??
    (source.baseUrl?.trim() || `https://github.com/${source.repository}/releases/download`);
  // The CLI update reads this one variable, and a mirror from the policy overrides it there.
  const customBase =
    mirror !== undefined || base === `https://github.com/${DEFAULT_REPOSITORY}/releases/download`
      ? undefined
      : base;
  const environment = yield* HostProcess.Environment;
  const upstream = runUpstreamUpdate(version);
  const result = yield* customBase === undefined
    ? upstream
    : Effect.provideService(upstream, HostProcess.Environment, {
        ...environment,
        [CLI_RELEASE_BASE_URL_ENV]: customBase,
      });
  if (versionChannel === "preview") {
    yield* Console.log(
      "  Preview builds have no desktop AppImage, so the desktop app was not touched.",
    );
    return result;
  }
  yield* withUpdateLock(
    input.baseDir,
    updateFromRelease(receipt.value, versionChannel, base, version, input, deps),
  );
  return result;
});

export const forkUpdate =
  <I extends ForkUpdateInput, A, E, R>(runUpdate: (input: I) => Effect.Effect<A, E, R>) =>
  (input: I) =>
    runForkUpdate(input, (requestedVersion) =>
      runUpdate(requestedVersion === undefined ? input : { ...input, requestedVersion }),
    );
