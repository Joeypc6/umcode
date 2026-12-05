/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import type { EnvironmentId, ProviderInstanceId, ServerProvider } from "@t3tools/contracts";
import { PlusIcon } from "lucide-react";
import { useRef, useState } from "react";

import { ModelPickerContent } from "~/components/chat/ModelPickerContent";
import type { ModelEsque } from "~/components/chat/providerIconUtils";
import { Button } from "~/components/ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import { Radio, RadioGroup } from "~/components/ui/radio-group";
import { cn } from "~/lib/utils";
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
  hasModels,
  onAdd,
}: {
  readonly environmentId: EnvironmentId;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly entries: ReadonlyArray<ProviderInstanceEntry>;
  readonly modelOptions: ReadonlyMap<ProviderInstanceId, ReadonlyArray<ModelEsque>>;
  readonly label: string;
  readonly hasModels: boolean;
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

  const actionLabel = hasModels ? "Add fallback" : "Add model";

  return (
    <Popover open={open} onOpenChange={close}>
      <PopoverTrigger
        render={
          <Button
            size="compact"
            variant="outline"
            className="self-start"
            aria-label={`${actionLabel} to ${label}`}
          />
        }
      >
        <PlusIcon aria-hidden />
        {actionLabel}
      </PopoverTrigger>
      <PopoverPopup align="start" padding="none" initialFocus={searchInputRef}>
        <div className="flex max-h-(--available-height) w-[360px] max-w-[calc(100vw-2rem)] flex-col overflow-hidden">
          <div className="flex h-72 min-h-0 overflow-hidden">
            {active === undefined ? (
              <p className="p-3 text-muted-foreground text-sm">No provider instances available.</p>
            ) : (
              <ModelPickerContent
                docked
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
          <div className="flex shrink-0 flex-col gap-2 border-t p-2 text-xs">
            <span className="min-w-0 truncate" data-umcode-picked>
              {picked === null
                ? "Pick a model"
                : `${pickedEntry?.displayName ?? picked.instanceId} · ${picked.model}`}
            </span>
            <div className="flex items-center gap-2">
              {descriptor === null ? (
                <span className="flex-1" />
              ) : (
                <RadioGroup
                  aria-label="Reasoning effort"
                  value={effort}
                  onValueChange={(value) => setEffort(String(value))}
                  className="min-w-0 flex-1 flex-row flex-wrap"
                >
                  {[
                    { id: DEFAULT_EFFORT, label: "Default" },
                    ...descriptor.options.map(({ id, label }) => ({ id, label })),
                  ].map((option) => (
                    <label
                      key={option.id}
                      className={cn(
                        "flex items-center gap-1.5 rounded-md border px-2 py-0.5 text-xs",
                        effort === option.id
                          ? "border-primary bg-accent text-accent-foreground"
                          : "text-muted-foreground hover:bg-accent/50",
                      )}
                    >
                      <Radio value={option.id} />
                      {option.label}
                    </label>
                  ))}
                </RadioGroup>
              )}
              <Button size="compact" disabled={picked === null} onClick={add}>
                Add
              </Button>
            </div>
          </div>
        </div>
      </PopoverPopup>
    </Popover>
  );
}
