/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import type { EnvironmentId, ProviderInstanceId, ServerProvider } from "@t3tools/contracts";
import { PlusIcon } from "lucide-react";
import { useRef, useState } from "react";

import { ModelPickerContent } from "~/components/chat/ModelPickerContent";
import type { ModelEsque } from "~/components/chat/providerIconUtils";
import { Button } from "~/components/ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import {
  Select,
  SelectItem,
  SelectPopup,
  SelectTrigger,
  SelectValue,
} from "~/components/ui/select";
import { isProviderInstancePickerReady, type ProviderInstanceEntry } from "~/providerInstances";
import type { RoleChainEntry } from "../wire";
import { newEntry, reasoningDescriptor, withEffort } from "./rolesLogic";

const DEFAULT_EFFORT = "__default";

export function AddFallback({
  environmentId,
  providers,
  entries,
  modelOptions,
  label,
  onAdd,
}: {
  readonly environmentId: EnvironmentId;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly entries: ReadonlyArray<ProviderInstanceEntry>;
  readonly modelOptions: ReadonlyMap<ProviderInstanceId, ReadonlyArray<ModelEsque>>;
  readonly label: string;
  readonly onAdd: (entry: RoleChainEntry) => void;
}) {
  const [open, setOpen] = useState(false);
  const [picked, setPicked] = useState<{ instanceId: ProviderInstanceId; model: string } | null>(
    null,
  );
  const [effort, setEffort] = useState(DEFAULT_EFFORT);
  const searchInputRef = useRef<HTMLInputElement>(null);

  const pickedEntry = entries.find((entry) => entry.instanceId === picked?.instanceId);
  const provider = providers.find((candidate) => candidate.instanceId === picked?.instanceId);
  const descriptor = picked === null ? null : reasoningDescriptor(provider, picked.model);
  const active =
    picked?.instanceId ?? (entries.find(isProviderInstancePickerReady) ?? entries[0])?.instanceId;

  const close = (next: boolean) => {
    setOpen(next);
    if (!next) {
      setPicked(null);
      setEffort(DEFAULT_EFFORT);
    }
  };

  const add = () => {
    if (picked === null) return;
    const options =
      descriptor === null || effort === DEFAULT_EFFORT ? undefined : withEffort(descriptor, effort);
    onAdd(newEntry(picked.instanceId, picked.model, options));
    close(false);
  };

  return (
    <Popover open={open} onOpenChange={close}>
      <PopoverTrigger
        render={
          <Button
            size="compact"
            variant="outline"
            className="self-start"
            aria-label={`Add fallback to ${label}`}
          />
        }
      >
        <PlusIcon aria-hidden />
        Add fallback
      </PopoverTrigger>
      <PopoverPopup align="start" padding="none" initialFocus={searchInputRef}>
        <div className="flex max-h-(--available-height) w-80 max-w-full flex-col">
          <div className="flex h-72 min-h-0 flex-col">
            {active === undefined ? (
              <p className="p-3 text-muted-foreground text-sm">No provider instances available.</p>
            ) : (
              <ModelPickerContent
                environmentId={environmentId}
                activeInstanceId={active}
                model={picked?.model ?? ""}
                lockedProvider={null}
                instanceEntries={entries}
                modelOptionsByInstance={modelOptions}
                terminalOpen={false}
                searchInputRef={searchInputRef}
                onInstanceModelChange={(instanceId, model) => {
                  setPicked({ instanceId, model });
                  setEffort(DEFAULT_EFFORT);
                }}
              />
            )}
          </div>
          <div className="flex items-center gap-2 border-t p-2 text-xs">
            <span className="min-w-0 flex-1 truncate" data-umcode-picked>
              {picked === null
                ? "Pick a model"
                : `${pickedEntry?.displayName ?? picked.instanceId} · ${picked.model}`}
            </span>
            {descriptor === null ? null : (
              <Select
                value={effort}
                onValueChange={(value) => setEffort(value ?? DEFAULT_EFFORT)}
                items={[
                  { value: DEFAULT_EFFORT, label: "Default effort" },
                  ...descriptor.options.map((option) => ({
                    value: option.id,
                    label: option.label,
                  })),
                ]}
              >
                <SelectTrigger
                  size="compact"
                  aria-label="Reasoning effort"
                  className="w-32 min-w-0"
                >
                  <SelectValue />
                </SelectTrigger>
                <SelectPopup>
                  <SelectItem value={DEFAULT_EFFORT}>Default effort</SelectItem>
                  {descriptor.options.map((option) => (
                    <SelectItem key={option.id} value={option.id}>
                      {option.label}
                    </SelectItem>
                  ))}
                </SelectPopup>
              </Select>
            )}
            <Button size="compact" disabled={picked === null} onClick={add}>
              Add
            </Button>
          </div>
        </div>
      </PopoverPopup>
    </Popover>
  );
}
