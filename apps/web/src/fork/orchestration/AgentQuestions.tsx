/* oxlint-disable t3code/no-untranslated-copy -- fork copy stays English; GT catalogs are upstream-owned */
import { useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { ChevronRightIcon } from "lucide-react";
import { useState } from "react";

import { Badge } from "~/components/ui/badge";
import { cn } from "~/lib/utils";
import { questionDetailAtomFamily, questionDetailKey } from "./clientAtoms";
import { formatRelativeTime } from "./deckState";
import type { QuestionView } from "./wire";

function QuestionDetailBody({
  rootThreadId,
  questionId,
}: {
  readonly rootThreadId: string;
  readonly questionId: string;
}) {
  const result = useAtomValue(
    questionDetailAtomFamily(questionDetailKey(rootThreadId, questionId)),
  );
  const fetched = Option.getOrUndefined(AsyncResult.value(result));
  if (fetched === undefined) {
    return <p className="text-muted-foreground text-xs">Loading question…</p>;
  }
  if (fetched._tag !== "Ok") {
    return (
      <p role="status" className="text-muted-foreground text-xs">
        {fetched._tag === "Failed"
          ? fetched.message
          : fetched._tag === "NotFound"
            ? "This question is gone."
            : "Question details are not available on this server."}
      </p>
    );
  }
  const { question } = fetched.data;
  return (
    <div className="flex flex-col gap-1.5 text-xs">
      <p className="whitespace-pre-wrap">{question.question}</p>
      {question.context === null ? null : (
        <p className="whitespace-pre-wrap text-muted-foreground">{question.context}</p>
      )}
      {question.options.length === 0 ? null : (
        <ul aria-label="Options" className="flex flex-col gap-0.5">
          {question.options.map((option) => (
            <li key={option.label} className="flex flex-col">
              <span className="font-medium">{option.label}</span>
              {option.detail === undefined ? null : (
                <span className="text-muted-foreground">{option.detail}</span>
              )}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}

function QuestionRow({
  question,
  rootThreadId,
  titleOf,
}: {
  readonly question: QuestionView;
  readonly rootThreadId: string;
  readonly titleOf: (threadId: string) => string;
}) {
  const [expanded, setExpanded] = useState(false);
  const route = `${titleOf(question.askerThreadId)} → ${titleOf(question.targetThreadId)}`;
  return (
    <li data-umcode-question={question.questionId} className="rounded-md border px-2 py-1 text-sm">
      <button
        type="button"
        aria-expanded={expanded}
        className="flex w-full min-w-0 items-start gap-1.5 text-left"
        onClick={() => setExpanded(!expanded)}
      >
        <ChevronRightIcon
          aria-hidden
          className={cn("mt-0.5 size-3 shrink-0 transition-transform", expanded && "rotate-90")}
        />
        <span className="flex min-w-0 flex-1 flex-col">
          <span className="truncate text-xs text-muted-foreground">{route}</span>
          <span className={cn("min-w-0", !expanded && "truncate")}>{question.preview}</span>
        </span>
        {question.escalatedAs === null ? null : (
          <Badge size="sm" variant="outline">
            escalated
          </Badge>
        )}
        <span className="shrink-0 font-mono text-2xs text-muted-foreground tabular-nums">
          {formatRelativeTime(question.createdAt) ?? "now"}
        </span>
      </button>
      {expanded ? (
        <div className="mt-1.5 border-t pt-1.5 pl-4.5">
          <QuestionDetailBody rootThreadId={rootThreadId} questionId={question.questionId} />
        </div>
      ) : null}
    </li>
  );
}

/** Open questions between agents, read-only; the full text is fetched only when a row opens. */
export function AgentQuestions({
  questions,
  rootThreadId,
  titleOf,
}: {
  readonly questions: ReadonlyArray<QuestionView>;
  readonly rootThreadId: string;
  readonly titleOf: (threadId: string) => string;
}) {
  const [open, setOpen] = useState(false);
  if (questions.length === 0) return null;
  return (
    <section className="flex flex-col gap-1.5" aria-label="Agent questions">
      <button
        type="button"
        aria-expanded={open}
        className="inline-flex items-center gap-1 self-start font-medium text-sm hover:text-foreground"
        onClick={() => setOpen(!open)}
      >
        <ChevronRightIcon
          aria-hidden
          className={cn("size-3.5 transition-transform", open && "rotate-90")}
        />
        Agent questions ({questions.length})
      </button>
      {open ? (
        <ul className="flex flex-col gap-1.5">
          {questions.map((question) => (
            <QuestionRow
              key={question.questionId}
              question={question}
              rootThreadId={rootThreadId}
              titleOf={titleOf}
            />
          ))}
        </ul>
      ) : null}
    </section>
  );
}
