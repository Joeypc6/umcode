import type { TreeProgress } from "./wire";

export interface ProgressView {
  readonly done: number;
  readonly total: number;
  readonly percent: number;
  readonly label: string;
  readonly complete: boolean;
  readonly breakdown: string | null;
  readonly ariaLabel: string;
}

export function progressView(progress: TreeProgress | null | undefined): ProgressView | null {
  if (progress == null || progress.total <= 0) {
    return null;
  }

  const done = Math.max(0, progress.done);
  const total = progress.total;
  const percent = Math.min(100, Math.max(0, Math.round((done / total) * 100)));
  const label = `${done}/${total}`;
  const complete = done >= total;
  const breakdown =
    progress.childrenTotal > 0
      ? progress.ownTotal > 0
        ? `Own ${progress.ownDone}/${progress.ownTotal} · Subtree ${done}/${total}`
        : `Subtree ${done}/${total}`
      : null;
  const ariaLabel = `Todo progress: ${done} of ${total}`;

  return {
    done,
    total,
    percent,
    label,
    complete,
    breakdown,
    ariaLabel,
  };
}
