export const NOTE_KEY = "umcode_orchestration";
export const NOTE_MAX_BYTES = 4000;

export const PHASE_TOOLS: ReadonlyArray<string> = [
  "delegate_task",
  "t3_fronts",
  "t3_orch_tree",
  "t3_thread_read",
  "task_cancel",
  "t3_workflow_script",
];

export const rootNote = (input: {
  readonly maxDepth: number;
  readonly maxActive: number;
}): string =>
  [
    "Umcode Orchestration Mode is on for this thread; the owner switched it on in the app. You coordinate.",
    `- Delegate with delegate_task; set role (implementation, design, review, research, test) so the tree shows what each child is for. A child may delegate further, up to depth ${input.maxDepth}; the tree runs at most ${input.maxActive} agents at once.`,
    "- Track parked or needs-owner work with t3_fronts. Never add running delegates, watched PRs or linked issues; they are tracked already.",
    "- Inspect any descendant with t3_orch_tree and t3_thread_read. Stop any descendant with task_cancel and its taskId from t3_orch_tree; cancelling a parent stops everything under it, including its scripts.",
    "- Before ending a turn with work open, make sure each line of work has a running delegate or a front.",
  ].join("\n");

export const memberNote = (input: {
  readonly depth: number;
  readonly maxDepth: number;
  readonly rootLink: string;
}): string =>
  [
    `You are depth ${input.depth} of ${input.maxDepth} in an Umcode orchestration tree rooted at ${input.rootLink}. ${
      input.depth < input.maxDepth
        ? "You may split your task with delegate_task when parts are independent; each child counts toward the tree's limit."
        : "You are at the depth limit: do the work yourself; delegation will be refused."
    }`,
    "End with a summary of what you did and what is still open.",
  ].join("\n");

const BRIEF_PREFIX = "\n\n[Umcode orchestration: you are depth ";

/** The one line `forkDelegate` appends to a child's brief; at most 120 characters. */
export const briefLine = (input: {
  readonly childDepth: number;
  readonly maxDepth: number;
}): string =>
  `${BRIEF_PREFIX}${input.childDepth} of ${input.maxDepth}. You ${
    input.childDepth < input.maxDepth ? "may" : "may not"
  } delegate sub-tasks.]`;

export const hasBriefLine = (task: string): boolean => task.includes(BRIEF_PREFIX);

/** Reserved from the contract's 120,000-character task limit for the brief line. */
export const BRIEF_LINE_BUDGET = 256;
const TASK_LIMIT = 120_000;
export const MEMBER_TASK_LIMIT = TASK_LIMIT - BRIEF_LINE_BUDGET;
