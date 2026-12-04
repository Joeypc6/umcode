// @effect-diagnostics extendsNativeError:off globalTimers:off -- plain subprocess code outside Effect.
// @effect-diagnostics-next-line nodeBuiltinImport:off -- the nonce goes to ssh-keygen over a raw stdin pipe.
import * as NodeChildProcess from "node:child_process";

const SIGN_NAMESPACE = "sunny-auth";
const MAX_SIGNATURE_BYTES = 64 * 1024;

export class AChatSignError extends Error {
  readonly _tag = "AChatSignError";
}

export type SpawnSsh = (
  command: string,
  args: ReadonlyArray<string>,
  options: NodeChildProcess.SpawnOptions,
) => NodeChildProcess.ChildProcess;

export const sshSignArgs = (keyPath: string): ReadonlyArray<string> => [
  "-Y",
  "sign",
  "-n",
  SIGN_NAMESPACE,
  "-f",
  keyPath,
  "-q",
];

export interface SignNonceInput {
  readonly identity: string;
  readonly keyPath: string;
  readonly nonceBytes: Uint8Array;
  readonly timeoutMs?: number;
  readonly spawn?: SpawnSsh;
}

export const signNonce = ({
  identity,
  keyPath,
  nonceBytes,
  timeoutMs = 30_000,
  spawn = NodeChildProcess.spawn,
}: SignNonceInput): Promise<string> =>
  new Promise((resolve, reject) => {
    const failure = () => new AChatSignError(`ssh-keygen could not sign for ${identity}`);
    let settled = false;
    const finish = (result: { ok: true; armor: string } | { ok: false }) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (result.ok) resolve(result.armor);
      else reject(failure());
    };
    let child: NodeChildProcess.ChildProcess;
    try {
      child = spawn("ssh-keygen", sshSignArgs(keyPath), {
        shell: false,
        stdio: ["pipe", "pipe", "ignore"],
        windowsHide: true,
      });
    } catch {
      reject(failure());
      return;
    }
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      finish({ ok: false });
    }, timeoutMs);
    const chunks: Array<Buffer> = [];
    let size = 0;
    child.stdout?.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_SIGNATURE_BYTES) {
        child.kill("SIGKILL");
        finish({ ok: false });
        return;
      }
      chunks.push(chunk);
    });
    child.on("error", () => finish({ ok: false }));
    child.on("close", (code) => {
      const armor = Buffer.concat(chunks).toString("utf8");
      if (code === 0 && armor.startsWith("-----BEGIN SSH SIGNATURE-----"))
        finish({ ok: true, armor });
      else finish({ ok: false });
    });
    child.stdin?.on("error", () => finish({ ok: false }));
    child.stdin?.end(Buffer.from(nonceBytes));
  });
