// @effect-diagnostics extendsNativeError:off -- plain descriptor-walk code outside Effect.
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the walk needs raw O_NOFOLLOW/O_DIRECTORY descriptors, which Effect's FileSystem does not expose.
import * as NodeFS from "node:fs";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the workspace root is a plain host path.
import * as NodePath from "node:path";

export const NO_PROC_MESSAGE =
  "file uploads need Linux /proc; attach files from the CLI on this host";
const MAX_SEGMENTS = 32;
const MAX_SEGMENT_BYTES = 255;

const { O_RDONLY, O_DIRECTORY, O_NOFOLLOW, O_NONBLOCK } = NodeFS.constants;
const DIR_FLAGS = O_RDONLY | O_DIRECTORY | O_NOFOLLOW;
const FILE_FLAGS = O_RDONLY | O_NOFOLLOW | O_NONBLOCK;

export type OpenBeneathErrorCode =
  | "no_proc"
  | "invalid_path"
  | "not_found"
  | "symlink"
  | "not_regular"
  | "mount_crossing"
  | "empty"
  | "too_large"
  | "io";

export class OpenBeneathError extends Error {
  readonly _tag = "OpenBeneathError";
  readonly code: OpenBeneathErrorCode;
  readonly errno: string | undefined;

  constructor(code: OpenBeneathErrorCode, message: string, errno?: string) {
    super(message);
    this.code = code;
    this.errno = errno;
  }
}

export interface OpenBeneathResult {
  readonly bytes: Uint8Array;
  readonly name: string;
  readonly size: number;
}

export interface OpenBeneathOptions {
  readonly procFdRoot?: string;
  readonly readFdInfo?: (fd: number) => Promise<string | null>;
  readonly fstat?: (handle: NodeFS.promises.FileHandle) => Promise<NodeFS.Stats>;
  readonly onDirectoryOpened?: (segments: ReadonlyArray<string>) => Promise<void> | void;
}

const defaultReadFdInfo = async (fd: number): Promise<string | null> => {
  try {
    return await NodeFS.promises.readFile(`/proc/self/fdinfo/${fd}`, "utf8");
  } catch {
    return null;
  }
};

const parseMntId = (fdinfo: string | null): number | null => {
  const match = fdinfo === null ? null : /^mnt_id:\s*(\d+)\s*$/m.exec(fdinfo);
  return match ? Number(match[1]) : null;
};

const errnoOf = (error: unknown): string | undefined =>
  typeof error === "object" && error !== null && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined;

const isUnder = (path: string, root: string): boolean =>
  root === "/" ? path.startsWith("/") : path.startsWith(`${root}/`);

const normalizeBeneath = (
  realRoot: string,
  requestedPath: string,
  textualRoot: string = realRoot,
): ReadonlyArray<string> => {
  const invalid = (why: string) =>
    new OpenBeneathError("invalid_path", `${why}: ${JSON.stringify(requestedPath)}`);
  if (requestedPath === "") throw invalid("empty path");
  if (requestedPath.includes("\0")) throw invalid("path contains a NUL byte");
  let relative = requestedPath;
  if (requestedPath.startsWith("/")) {
    const root = [realRoot, textualRoot].find((candidate) => isUnder(requestedPath, candidate));
    if (root === undefined) throw invalid("absolute path is outside the workspace");
    relative = requestedPath.slice(root === "/" ? 1 : root.length + 1);
  }
  const segments = relative.split("/");
  if (segments.length > MAX_SEGMENTS) throw invalid(`more than ${MAX_SEGMENTS} path segments`);
  for (const segment of segments) {
    if (segment === "" || segment === "." || segment === "..")
      throw invalid("empty, '.' or '..' segment");
    if (Buffer.byteLength(segment, "utf8") > MAX_SEGMENT_BYTES) {
      throw invalid(`segment longer than ${MAX_SEGMENT_BYTES} bytes`);
    }
  }
  return segments;
};

const procIsAvailable = async (procFdRoot: string): Promise<boolean> => {
  try {
    return (await NodeFS.promises.stat(procFdRoot)).isDirectory();
  } catch {
    return false;
  }
};

const readCapped = async (
  handle: NodeFS.promises.FileHandle,
  maxBytes: number,
): Promise<Buffer> => {
  const buffer = Buffer.allocUnsafe(maxBytes + 1);
  let length = 0;
  while (length < buffer.length) {
    const { bytesRead } = await handle.read(buffer, length, buffer.length - length, null);
    if (bytesRead === 0) break;
    length += bytesRead;
  }
  return Buffer.from(buffer.subarray(0, length));
};

export const openBeneath = async (
  workspaceRoot: string,
  requestedPath: string,
  maxBytes: number = 10 * 1024 * 1024,
  options: OpenBeneathOptions = {},
): Promise<OpenBeneathResult> => {
  const procFdRoot = options.procFdRoot ?? "/proc/self/fd";
  const readFdInfo = options.readFdInfo ?? defaultReadFdInfo;
  const fstat = options.fstat ?? ((handle: NodeFS.promises.FileHandle) => handle.stat());
  if (!(await procIsAvailable(procFdRoot))) throw new OpenBeneathError("no_proc", NO_PROC_MESSAGE);

  let realRoot: string;
  try {
    realRoot = await NodeFS.promises.realpath(workspaceRoot);
  } catch (error) {
    throw new OpenBeneathError("not_found", "the workspace root does not exist", errnoOf(error));
  }
  const segments = normalizeBeneath(realRoot, requestedPath, NodePath.resolve(workspaceRoot));
  const directories = segments.slice(0, -1);
  const finalName = segments.at(-1) ?? "";
  const shown = JSON.stringify(requestedPath);

  const opened: Array<NodeFS.promises.FileHandle> = [];
  const openAt = async (parent: NodeFS.promises.FileHandle, name: string, flags: number) => {
    const handle = await NodeFS.promises.open(`${procFdRoot}/${parent.fd}/${name}`, flags);
    opened.push(handle);
    return handle;
  };
  try {
    const rootHandle = await NodeFS.promises.open(realRoot, O_RDONLY | O_DIRECTORY);
    opened.push(rootHandle);
    const rootDev = (await fstat(rootHandle)).dev;
    const rootMntId = parseMntId(await readFdInfo(rootHandle.fd));
    const assertSameMount = async (handle: NodeFS.promises.FileHandle, stats: NodeFS.Stats) => {
      if (stats.dev !== rootDev) {
        throw new OpenBeneathError("mount_crossing", `${shown} crosses a mount point`);
      }
      if (rootMntId !== null && parseMntId(await readFdInfo(handle.fd)) !== rootMntId) {
        throw new OpenBeneathError("mount_crossing", `${shown} crosses a mount point`);
      }
    };

    let dir = rootHandle;
    for (const [index, segment] of directories.entries()) {
      let next: NodeFS.promises.FileHandle;
      try {
        next = await openAt(dir, segment, DIR_FLAGS);
      } catch (error) {
        const errno = errnoOf(error);
        if (errno === "ENOENT")
          throw new OpenBeneathError("not_found", `${shown} does not exist`, errno);
        if (errno === "ENOTDIR" || errno === "ELOOP") {
          throw new OpenBeneathError(
            "symlink",
            `${shown} has a symlink or non-directory segment`,
            errno,
          );
        }
        throw new OpenBeneathError("io", `can't open ${shown}`, errno);
      }
      await assertSameMount(next, await fstat(next));
      await dir.close();
      opened.splice(opened.indexOf(dir), 1);
      dir = next;
      await options.onDirectoryOpened?.(directories.slice(0, index + 1));
    }

    let file: NodeFS.promises.FileHandle;
    try {
      file = await openAt(dir, finalName, FILE_FLAGS);
    } catch (error) {
      const errno = errnoOf(error);
      if (errno === "ENOENT")
        throw new OpenBeneathError("not_found", `${shown} does not exist`, errno);
      if (errno === "ELOOP") throw new OpenBeneathError("symlink", `${shown} is a symlink`, errno);
      if (errno === "ENXIO" || errno === "ENODEV") {
        throw new OpenBeneathError("not_regular", `${shown} is not a regular file`, errno);
      }
      throw new OpenBeneathError("io", `can't open ${shown}`, errno);
    }
    const stats = await fstat(file);
    if (!stats.isFile())
      throw new OpenBeneathError("not_regular", `${shown} is not a regular file`);
    await assertSameMount(file, stats);
    if (stats.size === 0) throw new OpenBeneathError("empty", `${shown} is empty`);
    if (stats.size > maxBytes)
      throw new OpenBeneathError("too_large", `${shown} is larger than ${maxBytes} bytes`);
    const bytes = await readCapped(file, maxBytes);
    if (bytes.length === 0) throw new OpenBeneathError("empty", `${shown} is empty`);
    if (bytes.length > maxBytes)
      throw new OpenBeneathError("too_large", `${shown} is larger than ${maxBytes} bytes`);
    return { bytes, name: finalName, size: bytes.length };
  } finally {
    await Promise.allSettled(opened.map((handle) => handle.close()));
  }
};
