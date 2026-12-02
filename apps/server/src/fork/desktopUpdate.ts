// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Digest is one-shot; the AppImage is hashed as a stream.
import * as NodeCrypto from "node:crypto";

import {
  CLI_RELEASE_CHECKSUMS_FILE,
  cliReleaseAssetUrl,
  newestCliReleaseVersion,
  parseChecksums,
  type CliReleaseChannel,
} from "@t3tools/shared/cliRelease";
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

export const FORK_INSTALL_RECEIPT_FILE = "fork-install-receipt.json";

const REPOSITORY_PATTERN = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
const INDEX_TIMEOUT = Duration.seconds(30);
const DOWNLOAD_STALL_TIMEOUT = Duration.minutes(1);
const INDEX_MAX_PAGES = 5;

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

const ReleaseIndex = Schema.Array(
  Schema.Struct({ tag_name: Schema.String, draft: Schema.optional(Schema.Boolean) }),
);
const decodeReleaseIndex = Schema.decodeUnknownEffect(Schema.fromJsonString(ReleaseIndex));

export interface ForkUpdateInput {
  readonly baseDir: string;
  readonly assumeYes: boolean;
  readonly githubToken?: string | undefined;
}

export interface ForkUpdateDeps {
  readonly isTty?: () => boolean;
  readonly isRunning?: (
    appImagePath: string,
  ) => Effect.Effect<boolean, never, FileSystem.FileSystem>;
  readonly confirm?: (message: string) => Effect.Effect<boolean>;
  readonly procDir?: string;
}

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

export const writeInstallReceipt = Effect.fn("fork.update.write_receipt")(function* (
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
  yield* fs.rename(temporary, receiptPath);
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

const failWith = (reason: string) => (cause: unknown) => new ForkUpdateError({ reason, cause });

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

export const isAppImageRunning = (procDir = "/proc") =>
  Effect.fn("fork.update.is_running")(function* (appImagePath: string) {
    const fs = yield* FileSystem.FileSystem;
    const entries = yield* fs.readDirectory(procDir).pipe(Effect.orElseSucceed(() => []));
    const needle = `APPIMAGE=${appImagePath}`;
    const pids = entries.filter((entry) => /^\d+$/.test(entry) && entry !== String(process.pid));
    const hits = yield* Effect.forEach(
      pids,
      (pid) =>
        fs.readFileString(`${procDir}/${pid}/environ`).pipe(
          Effect.map((environ) => environ.split("\0").includes(needle)),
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

type ApplyOutcome = "replaced" | "staged" | "declined";

const applyVerified = Effect.fn("fork.update.apply")(function* (
  target: string,
  temporary: string,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const pending = `${target}.pending`;
  const running = yield* (deps.isRunning ?? isAppImageRunning(deps.procDir))(target);
  if (running) {
    yield* Console.log(
      "  The Umcode desktop app is running from this AppImage. Replacing it and restarting the app stops running turns and delegates.",
    );
    if (!input.assumeYes) {
      if (!(deps.isTty ?? defaultIsTty)()) {
        yield* fs.rename(temporary, pending);
        yield* Console.log(
          `  Not a terminal, so the running app was left alone. The verified update is staged at ${pending}.\n  Close Umcode, then run: mv -f '${pending}' '${target}'\n  Or rerun with --yes to replace it now.`,
        );
        return "staged" as ApplyOutcome;
      }
      const confirmed = yield* (deps.confirm ?? defaultConfirm)(
        "Replace the running Umcode AppImage?",
      );
      if (!confirmed) {
        yield* fs.remove(temporary, { force: true });
        yield* Console.log("  Left the desktop app as is.");
        return "declined" as ApplyOutcome;
      }
    }
  }
  yield* fs.rename(temporary, target);
  yield* fs.remove(pending, { force: true });
  if (running) yield* Console.log("  Restart Umcode to switch to the new version.");
  return "replaced" as ApplyOutcome;
});

const commitUpdate = Effect.fn("fork.update.commit")(function* (
  receipt: InstallReceipt,
  temporary: string,
  version: string,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const outcome = yield* applyVerified(receipt.appImagePath, temporary, input, deps);
  if (outcome !== "replaced") return;
  const now = yield* DateTime.now;
  yield* writeInstallReceipt(input.baseDir, {
    ...receipt,
    installedVersion: version,
    updatedAt: DateTime.formatIso(now),
  });
  yield* Console.log(
    `  Updated the desktop app ${receipt.installedVersion} -> ${version} at ${receipt.appImagePath}`,
  );
});

const removeOnFailure = <A, E, R>(effect: Effect.Effect<A, E, R>, temporary: string) =>
  effect.pipe(
    Effect.onError(() =>
      FileSystem.FileSystem.pipe(
        Effect.flatMap((fs) => fs.remove(temporary, { force: true })),
        Effect.ignore,
      ),
    ),
  );

const updateFromRelease = Effect.fn("fork.update.from_release")(function* (
  receipt: InstallReceipt,
  source: ReleaseSource,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const httpClient = yield* HttpClient.HttpClient;
  const channel: CliReleaseChannel = source.channel;
  const version = yield* resolveNewestRelease(source.repository, channel, input.githubToken);
  if (!isNewer(version, receipt.installedVersion)) {
    yield* Console.log(`  The desktop app is already on ${receipt.installedVersion} (${channel}).`);
    return;
  }
  const base =
    source.baseUrl?.trim() || `https://github.com/${source.repository}/releases/download`;
  const checksums = parseChecksums(
    yield* fetchText(
      httpClient,
      cliReleaseAssetUrl(version, CLI_RELEASE_CHECKSUMS_FILE, base),
      {},
      CLI_RELEASE_CHECKSUMS_FILE,
    ),
  );
  const appImages = [...checksums].filter(([name]) => /^Umcode.*\.AppImage$/.test(name));
  if (appImages.length !== 1) {
    return yield* new ForkUpdateError({
      reason: `${CLI_RELEASE_CHECKSUMS_FILE} of ${version} lists ${appImages.length} Umcode AppImages, expected exactly one.`,
    });
  }
  const [fileName, expected] = appImages[0]!;
  yield* Console.log(`  Downloading ${fileName} (${version})...`);
  const temporary = `${receipt.appImagePath}.download-${process.pid}`;
  yield* removeOnFailure(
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
        fs.sink(temporary, { mode: 0o755 }),
      );
      if ((yield* sha256File(temporary)) !== expected) {
        return yield* new ForkUpdateError({
          reason: `${fileName} does not match its ${CLI_RELEASE_CHECKSUMS_FILE} checksum; refusing to install it.`,
        });
      }
      yield* fs.chmod(temporary, 0o755);
      yield* commitUpdate(receipt, temporary, version, input, deps);
    }),
    temporary,
  );
});

const findLocalAppImage = Effect.fn("fork.update.find_local_appimage")(function* (dir: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const entries = yield* fs
    .readDirectory(dir)
    .pipe(Effect.mapError(failWith(`Could not read the local build folder ${dir}.`)));
  const candidates = entries.filter((name) => /^Umcode.*\.AppImage$/.test(name));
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
  return { name: dated[0]!.name, entries };
});

const updateFromLocal = Effect.fn("fork.update.from_local")(function* (
  receipt: InstallReceipt,
  source: LocalSource,
  input: ForkUpdateInput,
  deps: ForkUpdateDeps,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { name, entries } = yield* findLocalAppImage(source.dir);
  const sourcePath = path.join(source.dir, name);
  const actual = yield* sha256File(sourcePath);
  if (entries.includes(CLI_RELEASE_CHECKSUMS_FILE)) {
    const text = yield* fs
      .readFileString(path.join(source.dir, CLI_RELEASE_CHECKSUMS_FILE))
      .pipe(
        Effect.mapError(failWith(`Could not read ${CLI_RELEASE_CHECKSUMS_FILE} in ${source.dir}.`)),
      );
    const expected = parseChecksums(text).get(name);
    if (expected === undefined) {
      return yield* new ForkUpdateError({
        reason: `${CLI_RELEASE_CHECKSUMS_FILE} in ${source.dir} does not list ${name}.`,
      });
    }
    if (expected !== actual) {
      return yield* new ForkUpdateError({
        reason: `${name} does not match its ${CLI_RELEASE_CHECKSUMS_FILE} checksum; refusing to install it.`,
      });
    }
  }
  const installed = yield* sha256File(receipt.appImagePath).pipe(Effect.option);
  if (Option.isSome(installed) && installed.value === actual) {
    yield* Console.log(`  The desktop app already matches ${name} in ${source.dir}.`);
    return;
  }
  const version = `local-${actual.slice(0, 12)}`;
  const temporary = `${receipt.appImagePath}.download-${process.pid}`;
  yield* removeOnFailure(
    Effect.gen(function* () {
      yield* fs.copyFile(sourcePath, temporary);
      yield* fs.chmod(temporary, 0o755);
      if ((yield* sha256File(temporary)) !== actual) {
        return yield* new ForkUpdateError({ reason: `${name} changed while it was being copied.` });
      }
      yield* commitUpdate(receipt, temporary, version, input, deps);
    }),
    temporary,
  );
});

export const runForkUpdate = Effect.fn("fork.update.run")(function* <A, E, R>(
  input: ForkUpdateInput,
  runUpstreamUpdate: Effect.Effect<A, E, R>,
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
  if (Option.isNone(receipt)) return yield* runUpstreamUpdate;
  const { source } = receipt.value;
  if (source.kind === "local") {
    yield* Console.log(`  Local build source ${source.dir}: skipping the release check.`);
    yield* updateFromLocal(receipt.value, source, input, deps);
    return undefined;
  }
  const result = yield* runUpstreamUpdate;
  yield* updateFromRelease(receipt.value, source, input, deps);
  return result;
});

export const forkUpdate =
  <I extends ForkUpdateInput, A, E, R>(runUpdate: (input: I) => Effect.Effect<A, E, R>) =>
  (input: I) =>
    runForkUpdate(input, runUpdate(input));
