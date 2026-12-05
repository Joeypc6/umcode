import * as NodeAssert from "node:assert/strict";
import * as NodeTest from "node:test";

const assert = NodeAssert.default ?? NodeAssert;
const test = NodeTest.test;

import {
  TRACKING_ISSUE_TITLE,
  reportNightlyFailure,
  resolveNightlyFailure,
} from "./nightly-notify.mjs";

function mockResponse(status, body) {
  return {
    ok: status >= 200 && status < 300,
    status,
    async text() {
      return typeof body === "string" ? body : JSON.stringify(body);
    },
  };
}

test("creates one tracking issue and sends ntfy when none is open", async () => {
  const calls = [];
  const fetchMock = async (url, init = {}) => {
    calls.push({ url, method: init.method ?? "GET", headers: init.headers ?? {}, body: init.body });
    if (url.includes("/issues?state=open")) return mockResponse(200, []);
    if (url.endsWith("/issues") && init.method === "POST") return mockResponse(201, { number: 42 });
    if (url === "https://ntfy.example/umcode") return mockResponse(200, "ok");
    throw new Error(`Unexpected call: ${init.method ?? "GET"} ${url}`);
  };

  const result = await reportNightlyFailure(
    {
      repo: "UMCEKO/umcode",
      token: "ghs_test",
      stage: "merge-conflict",
      detail: "AGENTS.md",
      runUrl: "https://github.com/UMCEKO/umcode/actions/runs/123",
      upstreamSha: "abcdef1234",
      ntfyUrl: "https://ntfy.example/umcode",
      ntfyToken: "secret-token",
      timestamp: "2026-12-02T02:17:00Z",
    },
    fetchMock,
  );

  assert.deepEqual(result, { action: "created", issueNumber: 42, ntfySent: true });
  assert.equal(calls.length, 3);
  const createdPayload = JSON.parse(calls[1].body);
  assert.equal(createdPayload.title, TRACKING_ISSUE_TITLE);
  assert.match(createdPayload.body, /merge-conflict/);
  assert.match(createdPayload.body, /AGENTS\.md/);
  assert.equal(calls[2].headers.Authorization, "Bearer secret-token");
});

test("updates existing tracking issue instead of opening a duplicate and skips unset ntfy", async () => {
  const calls = [];
  const fetchMock = async (url, init = {}) => {
    calls.push({ url, method: init.method ?? "GET", body: init.body });
    if (url.includes("/issues?state=open")) {
      return mockResponse(200, [{ number: 7, title: TRACKING_ISSUE_TITLE }]);
    }
    if (url.endsWith("/issues/7") && init.method === "PATCH")
      return mockResponse(200, { number: 7 });
    if (url.endsWith("/issues/7/comments") && init.method === "POST")
      return mockResponse(201, { id: 1 });
    throw new Error(`Unexpected call: ${init.method ?? "GET"} ${url}`);
  };

  const result = await reportNightlyFailure(
    {
      repo: "UMCEKO/umcode",
      token: "ghs_test",
      stage: "typecheck",
      runUrl: "https://github.com/UMCEKO/umcode/actions/runs/456",
      ntfyUrl: "",
    },
    fetchMock,
  );

  assert.deepEqual(result, { action: "updated", issueNumber: 7, ntfySent: false });
  assert.equal(calls.length, 3);
  assert.equal(calls[1].method, "PATCH");
  assert.equal(calls[2].method, "POST");
});

test("closes open tracking issue on resolve and no-ops when already clear", async () => {
  const closedCalls = [];
  const fetchOpen = async (url, init = {}) => {
    closedCalls.push({ url, method: init.method ?? "GET", body: init.body });
    if (url.includes("/issues?state=open")) {
      return mockResponse(200, [{ number: 9, title: TRACKING_ISSUE_TITLE }]);
    }
    if (url.endsWith("/issues/9/comments")) return mockResponse(201, { id: 2 });
    if (url.endsWith("/issues/9")) return mockResponse(200, { number: 9, state: "closed" });
    throw new Error(`Unexpected call: ${url}`);
  };

  const resolved = await resolveNightlyFailure(
    {
      repo: "UMCEKO/umcode",
      token: "ghs_test",
      tag: "v0.1.13-nightly.20261202.1",
      runUrl: "https://github.com/UMCEKO/umcode/actions/runs/789",
    },
    fetchOpen,
  );
  assert.deepEqual(resolved, { closed: true, issueNumber: 9 });
  assert.equal(JSON.parse(closedCalls[2].body).state, "closed");

  const noop = await resolveNightlyFailure({ repo: "UMCEKO/umcode", token: "ghs_test" }, async () =>
    mockResponse(200, []),
  );
  assert.deepEqual(noop, { closed: false, issueNumber: null });
});

test("skips tracking issue cleanly when repository issues are disabled (410) and still sends ntfy", async () => {
  const ntfyCalls = [];
  const fetchDisabled = async (url, init = {}) => {
    if (url.includes("/issues")) {
      return mockResponse(410, { message: "Issues has been disabled in this repository." });
    }
    if (url === "https://ntfy.example/umcode") {
      ntfyCalls.push({ url, method: init.method, body: init.body });
      return mockResponse(200, { ok: true });
    }
    throw new Error(`Unexpected call: ${url}`);
  };

  const failed = await reportNightlyFailure(
    {
      repo: "UMCEKO/umcode",
      token: "ghs_test",
      stage: "fork-tests",
      detail: "Playwright missing",
      runUrl: "https://github.com/UMCEKO/umcode/actions/runs/999",
      ntfyUrl: "https://ntfy.example/umcode",
    },
    fetchDisabled,
  );
  assert.deepEqual(failed, { action: "issues-disabled", issueNumber: null, ntfySent: true });
  assert.equal(ntfyCalls.length, 1);

  const resolved = await resolveNightlyFailure(
    { repo: "UMCEKO/umcode", token: "ghs_test" },
    fetchDisabled,
  );
  assert.deepEqual(resolved, { closed: false, issueNumber: null });
});

test("isolates tracking issues by custom issueTitle and subject", async () => {
  const customTitle = "[fork-sync-upstream] Upstream sync failed";
  const calls = [];
  const fetchMock = async (url, init = {}) => {
    calls.push({ url, method: init.method ?? "GET", body: init.body });
    if (url.includes("/issues?state=open")) {
      return mockResponse(200, [{ number: 5, title: TRACKING_ISSUE_TITLE }]);
    }
    if (url.endsWith("/issues") && init.method === "POST") return mockResponse(201, { number: 88 });
    throw new Error(`Unexpected call: ${init.method ?? "GET"} ${url}`);
  };

  const created = await reportNightlyFailure(
    {
      repo: "UMCEKO/umcode",
      token: "ghs_test",
      stage: "typecheck",
      issueTitle: customTitle,
      subject: "upstream sync",
      runUrl: "https://github.com/UMCEKO/umcode/actions/runs/555",
      ntfyUrl: "",
    },
    fetchMock,
  );
  assert.deepEqual(created, { action: "created", issueNumber: 88, ntfySent: false });
  const payload = JSON.parse(calls[1].body);
  assert.equal(payload.title, customTitle);
  assert.match(payload.body, /Umcode fork upstream sync failed/);
});
