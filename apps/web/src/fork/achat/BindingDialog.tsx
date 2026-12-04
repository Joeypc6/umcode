/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomSet, useAtomValue } from "@effect/atom-react";
import {
  AuthOrchestrationOperateScope,
  AuthRelayConfigureScope,
  type EnvironmentId,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { XIcon } from "lucide-react";
import { useState } from "react";

import { Button } from "~/components/ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "~/components/ui/dialog";
import { Input } from "~/components/ui/input";
import { Radio, RadioGroup } from "~/components/ui/radio-group";
import { Switch } from "~/components/ui/switch";
import { useEnvironmentScope } from "~/state/session";
import type { AChatBindingInfo } from "../orchestration/wire";
import { achatIdentitiesAtom, putAChatBindingAtom } from "./clientAtoms";
import { escapeBidiAndControls } from "./safeText";

const HOST_PATTERN = /^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$/;

/** An exact hostname only: the server refuses a port, userinfo or path anyway. */
const normalizeStorageHost = (input: string): string | null => {
  const host = input.trim().toLowerCase();
  return HOST_PATTERN.test(host) ? host : null;
};

interface DialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly environmentId: EnvironmentId;
  readonly threadId: string;
  /** Null while the root has no binding. */
  readonly binding: AChatBindingInfo | null;
  /** Called after a save or an unbind so the caller reads the binding again. */
  readonly onSaved: () => void;
}

export function BindingDialog({ open, onOpenChange, ...rest }: DialogProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-md">
        <BindingForm onClose={() => onOpenChange(false)} {...rest} />
      </DialogPopup>
    </Dialog>
  );
}

function BindingForm({
  environmentId,
  threadId,
  binding,
  onSaved,
  onClose,
}: Omit<DialogProps, "open" | "onOpenChange"> & { readonly onClose: () => void }) {
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canConfigure = useEnvironmentScope(environmentId, AuthRelayConfigureScope);
  const allowed = canOperate && canConfigure;
  const identitiesResult = Option.getOrUndefined(
    AsyncResult.value(useAtomValue(achatIdentitiesAtom)),
  );
  const save = useAtomSet(putAChatBindingAtom, { mode: "promiseExit" });
  const [openedRevision] = useState(binding?.revision ?? 0);
  const [identity, setIdentity] = useState<string | null>(binding?.identity ?? null);
  const [hosts, setHosts] = useState<ReadonlyArray<string>>(binding?.storageHosts ?? []);
  const [hostInput, setHostInput] = useState("");
  const [hostError, setHostError] = useState<string | null>(null);
  const [listener, setListener] = useState(binding?.listenerEnabled ?? false);
  const [message, setMessage] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const identities = identitiesResult?._tag === "Ok" ? identitiesResult.data.identities : [];

  const addHost = () => {
    const host = normalizeStorageHost(hostInput);
    if (host === null) return setHostError("Enter a bare hostname such as files.example.com.");
    setHostError(null);
    setHostInput("");
    setHosts((current) => (current.includes(host) ? current : [...current, host]));
  };

  const submit = async (next: {
    readonly identity: string | null;
    readonly listenerEnabled: boolean;
    readonly storageHosts: ReadonlyArray<string>;
  }) => {
    setBusy(true);
    setMessage(null);
    const exit = await save({
      threadId,
      request: { ...next, expectedRevision: openedRevision },
    });
    setBusy(false);
    if (exit._tag !== "Success") return setMessage("Could not reach the server.");
    const result = exit.value;
    switch (result._tag) {
      case "Done":
        onSaved();
        return onClose();
      case "Stale":
        return setMessage("The binding changed elsewhere. Close this dialog and open it again.");
      case "Conflict":
        return setMessage(`Conflict: ${result.message}`);
      case "InsufficientScope":
        return setMessage(
          "This session cannot change Agent Chat: it needs the administrative relay:configure scope.",
        );
      case "Failed":
        return setMessage(result.message);
    }
  };

  return (
    <>
      <DialogHeader>
        <DialogTitle>Agent Chat</DialogTitle>
        <DialogDescription>
          Bind this root to an agent-chat identity. The Chat tab then shows what that identity sees.
        </DialogDescription>
      </DialogHeader>
      <DialogPanel>
        <div className="flex flex-col gap-4 text-sm">
          {allowed ? null : (
            <p role="status" data-umcode-achat-denied className="text-destructive-foreground">
              Binding needs an administrative session with relay:configure and
              orchestration:operate.
            </p>
          )}
          <fieldset className="flex flex-col gap-2" disabled={!allowed || busy}>
            <legend className="mb-1 font-medium">Identity</legend>
            {identitiesResult === undefined ? (
              <p className="text-muted-foreground">Loading identities…</p>
            ) : identitiesResult._tag === "Forbidden" || identitiesResult._tag === "Failed" ? (
              <p role="status" className="text-destructive-foreground">
                {escapeBidiAndControls(identitiesResult.message)}
              </p>
            ) : identities.length === 0 ? (
              <p className="text-muted-foreground">
                No agent-chat identities were found on this host.
              </p>
            ) : (
              <RadioGroup
                aria-label="Identity"
                value={identity ?? ""}
                onValueChange={(value) => setIdentity(String(value))}
              >
                {identities.map((entry) => (
                  <label key={entry.identity} className="flex items-center gap-2">
                    <Radio value={entry.identity} aria-label={entry.identity} />
                    <span className="min-w-0 flex-1 truncate">
                      {escapeBidiAndControls(entry.identity)}
                    </span>
                    {entry.hasKeyConfig && entry.hasPublicKey ? null : (
                      <span className="text-xs text-warning-foreground">needs a key</span>
                    )}
                  </label>
                ))}
              </RadioGroup>
            )}
          </fieldset>

          <fieldset className="flex flex-col gap-2" disabled={!allowed || busy}>
            <legend className="mb-1 font-medium">Storage hosts</legend>
            <p className="text-muted-foreground">
              File uploads and downloads are off until you approve a host. Only exact HTTPS
              hostnames are accepted.
            </p>
            {hosts.length === 0 ? null : (
              <ul aria-label="Approved storage hosts" className="flex flex-col gap-1">
                {hosts.map((host) => (
                  <li key={host} className="flex items-center gap-2">
                    <span className="min-w-0 flex-1 truncate">{host}</span>
                    <Button
                      size="icon-xs"
                      variant="ghost"
                      aria-label={`Remove ${host}`}
                      onClick={() =>
                        setHosts((current) => current.filter((entry) => entry !== host))
                      }
                    >
                      <XIcon aria-hidden />
                    </Button>
                  </li>
                ))}
              </ul>
            )}
            <div className="flex gap-2">
              <Input
                aria-label="Storage host"
                placeholder="files.example.com"
                value={hostInput}
                onChange={(event) => setHostInput(event.target.value)}
                onKeyDown={(event) => {
                  if (event.key !== "Enter") return;
                  event.preventDefault();
                  addHost();
                }}
              />
              <Button size="sm" variant="outline" onClick={addHost}>
                Add host
              </Button>
            </div>
            {hostError === null ? null : (
              <p role="status" className="text-destructive-foreground">
                {hostError}
              </p>
            )}
          </fieldset>

          <div className="flex flex-col gap-1">
            <div className="flex items-center justify-between gap-2">
              <span className="font-medium">Built-in listener</span>
              <Switch
                size="sm"
                aria-label="Built-in listener"
                checked={listener}
                disabled={!allowed || busy}
                onCheckedChange={setListener}
              />
            </div>
            <p data-umcode-achat-warning className="text-muted-foreground">
              Off by default. External CLI or relay listeners are detected on a best-effort basis
              only. If one runs next to Umcode's built-in listener, a mention may be delivered
              twice.
            </p>
          </div>

          {message === null ? null : (
            <p role="alert" className="text-destructive-foreground">
              {escapeBidiAndControls(message)}
            </p>
          )}
        </div>
      </DialogPanel>
      <DialogFooter>
        {binding === null ? null : (
          <Button
            variant="destructive-outline"
            disabled={!allowed || busy}
            onClick={() =>
              void submit({ identity: null, listenerEnabled: false, storageHosts: [] })
            }
          >
            Unbind
          </Button>
        )}
        <Button
          disabled={!allowed || busy || identity === null}
          onClick={() => void submit({ identity, listenerEnabled: listener, storageHosts: hosts })}
        >
          Save
        </Button>
      </DialogFooter>
    </>
  );
}
