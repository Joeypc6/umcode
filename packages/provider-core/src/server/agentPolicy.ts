export type AgentPolicyKind = "root" | "lead" | "worker";

export interface AgentPolicy {
  readonly kind: AgentPolicyKind;
  readonly depth: number;
  readonly maxDepth: number;
  readonly scriptsForLeads: boolean;
  readonly nativeSubagents: false;
  readonly nativeTodos: boolean;
  readonly deepMember: boolean;
  readonly key: string;
}

export type AgentPolicyFields = Omit<AgentPolicy, "key" | "nativeSubagents" | "deepMember">;

export const makeAgentPolicy = (fields: AgentPolicyFields): AgentPolicy => {
  const deepMember = fields.depth >= 2;
  return {
    ...fields,
    nativeSubagents: false,
    deepMember,
    key: [
      fields.kind,
      `${fields.depth}/${fields.maxDepth}`,
      fields.scriptsForLeads ? "s1" : "s0",
      fields.nativeTodos ? "t1" : "t0",
      deepMember ? "d1" : "d0",
    ].join(":"),
  };
};
