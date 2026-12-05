#!/usr/bin/env node
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

export const TRACKING_ISSUE_TITLE = "[fork-nightly] Nightly failed";

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--fail") {
      args.mode = "fail";
    } else if (token === "--resolve") {
      args.mode = "resolve";
    } else if (token.startsWith("--")) {
      const key = token.slice(2);
      args[key] = argv[++i] ?? "";
    } else {
      throw new Error(`Unexpected argument: ${token}`);
    }
  }
  return args;
}

function githubHeaders(token) {
  return {
    Accept: "application/vnd.github+json",
    Authorization: `Bearer ${token}`,
    "Content-Type": "application/json",
    "User-Agent": "umcode-fork-nightly",
    "X-GitHub-Api-Version": "2022-11-28",
  };
}

async function githubRequest(fetchImpl, apiBase, token, urlPath, init = {}) {
  const response = await fetchImpl(`${apiBase}${urlPath}`, {
    ...init,
    headers: {
      ...githubHeaders(token),
      ...init.headers,
    },
  });
  const text = await response.text();
  if (!response.ok) {
    const error = new Error(
      `GitHub API ${init.method ?? "GET"} ${urlPath} failed (${response.status}): ${text}`,
    );
    error.status = response.status;
    throw error;
  }
  return text ? JSON.parse(text) : null;
}

export async function findOpenTrackingIssue(
  fetchImpl,
  apiBase,
  repo,
  token,
  issueTitle = TRACKING_ISSUE_TITLE,
) {
  const issues = await githubRequest(
    fetchImpl,
    apiBase,
    token,
    `/repos/${repo}/issues?state=open&per_page=100`,
  );
  return issues.find((issue) => !issue.pull_request && issue.title === issueTitle) ?? null;
}

export function formatFailureBody({
  stage,
  detail,
  runUrl,
  upstreamSha,
  timestamp,
  subject = "nightly",
}) {
  const lines = [
    `The Umcode fork ${subject} failed at **${stage || "unknown"}** on ${timestamp}.`,
    "",
    `- **Run:** ${runUrl || "unavailable"}`,
  ];
  if (upstreamSha) {
    lines.push(`- **Upstream commit:** \`${upstreamSha}\``);
  }
  if (detail) {
    lines.push("", "### Details", "", "```", detail.trim(), "```");
  }
  const footer =
    subject === "nightly"
      ? "No new release was published; the last good release remains active. This issue closes automatically on the next green nightly."
      : `This issue closes automatically on the next green ${subject} run.`;
  lines.push("", footer);
  return lines.join("\n");
}

export async function sendNtfyNotification(
  fetchImpl,
  { ntfyUrl, ntfyToken, title, message, clickUrl },
) {
  if (!ntfyUrl) return { sent: false };
  const headers = {
    Title: title,
    Priority: "high",
    Tags: "warning,rotating_light",
  };
  if (clickUrl) headers.Click = clickUrl;
  if (ntfyToken) headers.Authorization = `Bearer ${ntfyToken}`;

  const response = await fetchImpl(ntfyUrl, {
    method: "POST",
    headers,
    body: message,
  });
  if (!response.ok) {
    const text = await response.text();
    throw new Error(`ntfy POST failed (${response.status}): ${text}`);
  }
  return { sent: true };
}

export async function reportNightlyFailure(options, fetchImpl = fetch) {
  const apiBase = (options.apiBase || "https://api.github.com").replace(/\/$/, "");
  const timestamp = options.timestamp || new Date().toISOString();
  const issueTitle = options.issueTitle || TRACKING_ISSUE_TITLE;
  const subject = options.subject || "nightly";
  const body = formatFailureBody({
    stage: options.stage,
    detail: options.detail,
    runUrl: options.runUrl,
    upstreamSha: options.upstreamSha,
    timestamp,
    subject,
  });

  let issueNumber = null;
  let action = "skipped";

  if (options.repo && options.token) {
    try {
      const existing = await findOpenTrackingIssue(
        fetchImpl,
        apiBase,
        options.repo,
        options.token,
        issueTitle,
      );
      if (existing) {
        await githubRequest(
          fetchImpl,
          apiBase,
          options.token,
          `/repos/${options.repo}/issues/${existing.number}`,
          { method: "PATCH", body: JSON.stringify({ body }) },
        );
        await githubRequest(
          fetchImpl,
          apiBase,
          options.token,
          `/repos/${options.repo}/issues/${existing.number}/comments`,
          {
            method: "POST",
            body: JSON.stringify({
              body: `Still failing at **${options.stage || "unknown"}** (${timestamp}): ${options.runUrl || ""}`.trim(),
            }),
          },
        );
        issueNumber = existing.number;
        action = "updated";
      } else {
        const created = await githubRequest(
          fetchImpl,
          apiBase,
          options.token,
          `/repos/${options.repo}/issues`,
          {
            method: "POST",
            body: JSON.stringify({ title: issueTitle, body }),
          },
        );
        issueNumber = created.number;
        action = "created";
      }
    } catch (error) {
      if (error && error.status === 410) {
        action = "issues-disabled";
        console.warn(
          "nightly-notify WARN: repository issues are disabled; skipping tracking issue.",
        );
      } else {
        throw error;
      }
    }
  }

  const ntfyMessage = [
    `Umcode ${subject} failed at ${options.stage || "unknown"}.`,
    options.detail ? options.detail.trim().slice(0, 300) : "",
    options.runUrl || "",
  ]
    .filter(Boolean)
    .join("\n");

  const ntfyResult = await sendNtfyNotification(fetchImpl, {
    ntfyUrl: options.ntfyUrl,
    ntfyToken: options.ntfyToken,
    title: `Umcode ${subject} failed (${options.stage || "unknown"})`,
    message: ntfyMessage,
    clickUrl: options.runUrl,
  });

  return { action, issueNumber, ntfySent: ntfyResult.sent };
}

export async function resolveNightlyFailure(options, fetchImpl = fetch) {
  if (!options.repo || !options.token) return { closed: false, issueNumber: null };
  const apiBase = (options.apiBase || "https://api.github.com").replace(/\/$/, "");
  const issueTitle = options.issueTitle || TRACKING_ISSUE_TITLE;
  const subject = options.subject || "nightly";
  let existing = null;
  try {
    existing = await findOpenTrackingIssue(
      fetchImpl,
      apiBase,
      options.repo,
      options.token,
      issueTitle,
    );
  } catch (error) {
    if (error && error.status === 410) return { closed: false, issueNumber: null };
    throw error;
  }
  if (!existing) return { closed: false, issueNumber: null };

  const note = [
    `Resolved by a green ${subject} run.`,
    options.tag ? `- **Release:** \`${options.tag}\`` : "",
    options.runUrl ? `- **Run:** ${options.runUrl}` : "",
  ]
    .filter(Boolean)
    .join("\n");

  await githubRequest(
    fetchImpl,
    apiBase,
    options.token,
    `/repos/${options.repo}/issues/${existing.number}/comments`,
    { method: "POST", body: JSON.stringify({ body: note }) },
  );
  await githubRequest(
    fetchImpl,
    apiBase,
    options.token,
    `/repos/${options.repo}/issues/${existing.number}`,
    { method: "PATCH", body: JSON.stringify({ state: "closed" }) },
  );
  return { closed: true, issueNumber: existing.number };
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const common = {
    repo: args.repo || process.env.GITHUB_REPOSITORY || "",
    token: process.env.GITHUB_TOKEN || "",
    apiBase: process.env.GITHUB_API_URL || "https://api.github.com",
    runUrl: args["run-url"] || process.env.NIGHTLY_RUN_URL || "",
    ntfyUrl: process.env.NTFY_URL || "",
    ntfyToken: process.env.NTFY_TOKEN || "",
    issueTitle: args.title || process.env.NIGHTLY_ISSUE_TITLE || "",
    subject: args.subject || process.env.NIGHTLY_SUBJECT || "",
  };

  if (args.mode === "fail") {
    const result = await reportNightlyFailure({
      ...common,
      stage: args.stage || process.env.NIGHTLY_FAILURE_STAGE || "unknown",
      detail: args.detail || process.env.NIGHTLY_FAILURE_DETAIL || "",
      upstreamSha: args["upstream-sha"] || process.env.NIGHTLY_UPSTREAM_SHA || "",
    });
    console.log(
      `Nightly failure reported: issue=${result.action}${result.issueNumber ? ` (#${result.issueNumber})` : ""}, ntfy=${result.ntfySent ? "sent" : "skipped"}`,
    );
    return;
  }

  if (args.mode === "resolve") {
    const result = await resolveNightlyFailure({
      ...common,
      tag: args.tag || "",
    });
    console.log(
      result.closed
        ? `Closed tracking issue #${result.issueNumber}.`
        : "No open nightly tracking issue to close.",
    );
    return;
  }

  throw new Error("Specify --fail or --resolve.");
}

if (
  process.argv[1] &&
  NodePath.resolve(process.argv[1]) === NodeURL.fileURLToPath(import.meta.url)
) {
  main().catch((error) => {
    console.error(
      `nightly-notify ERROR: ${error instanceof Error ? error.message : String(error)}`,
    );
    process.exit(1);
  });
}
