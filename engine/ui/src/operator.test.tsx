import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import type { JobKind, JobStatus } from "@rocky-types/job_status";
import type { ReviewOutput } from "@rocky-types/review";
import type { ReviewQueueOutput } from "@rocky-types/review_queue";
import type { ProductStatusOutput } from "@rocky-types/product_status";
import type { ReviewStatusOutput } from "@rocky-types/review_status";
import { ApiError } from "./api";
import type { ProjectOutput } from "@rocky-types/project";
import { ProjectActions, planUnavailable } from "./estate/ProjectActions";
import {
  FORCE_STOP_LABEL,
  JobLine,
  APPROVE_NEEDS_PERSON,
  READ_ONLY_REASON,
  WriteAccessProvider,
  accessFromMeta,
  failureSummary,
  type CancelAnswer,
  type JobClient,
  type WriteAccess,
} from "./operator";
import { approverLine, productApproverLine } from "./approver";
import { PlanDetail, type PlanLoaders } from "./review/PlanDetail";

const PLAN = "a".repeat(64);
const OPERATOR: WriteAccess = { kind: "operator", scope: "full", canApprove: true };
const READ_ONLY: WriteAccess = { kind: "read_only", reason: READ_ONLY_REASON };

function job(kind: JobKind, state: JobStatus["state"], extra: Partial<JobStatus> = {}): JobStatus {
  return { job_id: "job_1", kind, state, submitted_at: "2026-10-08T00:00:00Z", ...extra };
}

/** A job client that records submissions and answers each status read in turn. */
/**
 * An answer that arrives in a later task, as an HTTP reply does. A fake that
 * answers in microtasks can end a job before React has run the effects of a
 * page that just loaded. `useJob` listens for the end in one of those effects,
 * so the page would never read again what the job changed.
 */
function reply<T>(value: T): Promise<T> {
  return new Promise((resolve) => setTimeout(() => resolve(value), 0));
}

function fakeJobs(statuses: JobStatus[] = [job("run", "succeeded")]) {
  const submitted: { kind: JobKind; body: Record<string, unknown> }[] = [];
  let read = 0;
  const client: JobClient = {
    submit: vi.fn(async (kind, body) => {
      submitted.push({ kind, body });
      return reply({ job_id: "job_1" });
    }),
    status: vi.fn(() => reply(statuses[Math.min(read++, statuses.length - 1)])),
    cancel: vi.fn(async (jobId: string) => ({ job_id: jobId, signal: "terminate" as const, terminates_delivered: 1 })),
  };
  return { client, submitted };
}

describe("accessFromMeta", () => {
  it("maps the engine's token_scope and can_approve to what the page may do", () => {
    expect(accessFromMeta({ token_scope: "full", can_approve: true })).toEqual(OPERATOR);
    // The shared token, or an older engine that does not say: no approving.
    const unnamed = { kind: "operator", scope: "full", canApprove: false };
    expect(accessFromMeta({ token_scope: "full", can_approve: false })).toEqual(unnamed);
    expect(accessFromMeta({ token_scope: "full" })).toEqual(unnamed);
    expect(accessFromMeta({ token_scope: "read_only", can_approve: false })).toEqual(READ_ONLY);
    // No token at all (a loopback server without --ui) accepts writes too.
    expect(accessFromMeta({ token_scope: null, can_approve: false })).toEqual({
      kind: "operator",
      scope: null,
      canApprove: false,
    });
  });
});

describe("Run and Plan on the estate", () => {
  it("are disabled with the reason on a read-only page, and submit nothing", () => {
    const { client, submitted } = fakeJobs();
    render(
      <WriteAccessProvider value={READ_ONLY}>
        <ProjectActions jobs={client} />
      </WriteAccessProvider>,
    );
    for (const name of ["Run", "Plan a change", "Test", "CI"]) {
      const button = screen.getByRole("button", { name });
      expect(button).toBeDisabled();
      // The reason is the tooltip; the banner says it once, so it is not
      // repeated under every button.
      expect(button).toHaveAttribute("title", READ_ONLY_REASON);
      fireEvent.click(button);
    }
    expect(screen.queryAllByText(READ_ONLY_REASON)).toEqual([]);
    expect(submitted).toEqual([]);
  });

  it("submit a run, follow the job to the end, and refresh what it changed", async () => {
    const { client, submitted } = fakeJobs([job("run", "running"), job("run", "succeeded")]);
    const onDone = vi.fn();
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} onDone={onDone} />
      </WriteAccessProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    await screen.findByText("Run the project: done.", {}, { timeout: 3000 });
    expect(submitted).toEqual([{ kind: "run", body: {} }]);
    expect(client.status).toHaveBeenCalledTimes(2);
    expect(onDone).toHaveBeenCalledTimes(1);
  });

  it("runs one model when given one", async () => {
    const { client, submitted } = fakeJobs();
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} model="orders" />
      </WriteAccessProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Run this model" }));
    await waitFor(() => expect(submitted).toEqual([{ kind: "run", body: { model: "orders" } }]));
  });

  it("submit test and ci jobs, and Test one model with its name", async () => {
    const { client, submitted } = fakeJobs([job("test", "succeeded")]);
    const { unmount } = render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} />
      </WriteAccessProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Test" }));
    await screen.findByText("Test the project: done.", {}, { timeout: 3000 });
    fireEvent.click(screen.getByRole("button", { name: "CI" }));
    await screen.findByText("CI: done.", {}, { timeout: 3000 });
    expect(submitted).toEqual([
      { kind: "test", body: {} },
      { kind: "ci", body: {} },
    ]);
    unmount();
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} model="orders" />
      </WriteAccessProvider>,
    );
    expect(screen.queryByRole("button", { name: "CI" })).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Test this model" }));
    await waitFor(() => expect(submitted.at(-1)).toEqual({ kind: "test", body: { model: "orders" } }));
  });

  it("says plainly when another change holds the project (409 mutation_in_progress)", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => {
        throw new ApiError(409, {
          code: "mutation_in_progress",
          message: "another run, apply or approve job is already in progress on this project",
        });
      }),
      status: vi.fn(),
      cancel: vi.fn(),
    };
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} />
      </WriteAccessProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(/already in progress/);
    expect(alert).toHaveTextContent(/Wait for it to finish/);
    expect(client.status).not.toHaveBeenCalled();
  });

  it("draw Plan a change disabled, with the reason, where rocky plan cannot help", () => {
    const project = (types: string[]) =>
      ({ pipelines: types.map((t, i) => ({ name: `p${i}`, pipeline_type: t })) }) as unknown as ProjectOutput;
    expect(planUnavailable(null)).toBeUndefined();
    expect(planUnavailable(project(["replication"]))).toBeUndefined();
    expect(planUnavailable(project(["transformation"]))).toMatch(/has none/);
    expect(planUnavailable(project(["replication", "transformation"]))).toMatch(/--pipeline/);

    const { client, submitted } = fakeJobs();
    const reason = planUnavailable(project(["transformation"]));
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} planDisabledReason={reason} />
      </WriteAccessProvider>,
    );
    const plan = screen.getByRole("button", { name: "Plan a change" });
    expect(plan).toBeDisabled();
    fireEvent.click(plan);
    expect(screen.getByText(reason ?? "")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Run" })).toBeEnabled();
    expect(submitted).toEqual([]);
  });

  it("shows a failed job's error", async () => {
    const { client } = fakeJobs([job("plan", "failed", { error: "config does not load" })]);
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} />
      </WriteAccessProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Plan a change" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("config does not load");
  });
});

const STATUS: ReviewStatusOutput = {
  version: "1.78.0",
  command: "review_status",
  plan_id: PLAN,
  kind: "run",
  reviewed: false,
};

const DIFF: ReviewOutput = {
  version: "1.78.0",
  command: "review",
  plan_id: PLAN,
  base_ref: "HEAD",
  approved: false,
  marker_written: false,
  breaking_changes: [],
  conditional_drops: [],
} as unknown as ReviewOutput;

const EMPTY_QUEUE = {
  version: "1.78.0",
  command: "review_queue",
  total: 0,
  ranking: "x",
  pending: [],
} as unknown as ReviewQueueOutput;

function planLoaders(status: () => Promise<ReviewStatusOutput>): PlanLoaders {
  return {
    status: vi.fn(status),
    diff: vi.fn(async () => DIFF),
    queue: vi.fn(async () => EMPTY_QUEUE),
    project: vi.fn(async () => { throw new Error("no project read in these tests"); }),
    product: vi.fn(async () => {
      throw new Error("no product read in these tests");
    }),
  };
}

describe("Approve change and Apply change on the change page", () => {
  it("approve over the HTTP API, then show who the marker names", async () => {
    let approved = false;
    const loaders = planLoaders(async () =>
      approved
        ? {
            ...STATUS,
            reviewed: true,
            reviewed_at: "2026-10-08T12:00:00Z",
            approver: { email: "ops@example.com", host: "box", source: "http_api" },
            approved_by: { id: "alice", source: "serve_token", verified: false },
            breaking_change_count: 0,
          }
        : STATUS,
    );
    const { client, submitted } = fakeJobs([job("approve", "succeeded")]);
    const onApproved = client.status as ReturnType<typeof vi.fn>;
    onApproved.mockImplementation(async () => {
      approved = true;
      return reply(job("approve", "succeeded"));
    });
    render(
      <WriteAccessProvider value={OPERATOR}>
        <PlanDetail planId={PLAN} loaders={loaders} jobs={client} />
      </WriteAccessProvider>,
    );
    const section = await screen.findByRole("region", { name: "Approval" });
    // Apply waits for the approval.
    expect(within(section).getByRole("button", { name: "Apply change" })).toBeDisabled();
    // The command stays visible as a secondary hint.
    expect(within(section).getByText(`rocky review ${PLAN} --approve`)).toBeTruthy();
    // The steps say where the plan stands, in words: approval is next.
    const steps = () =>
      within(within(section).getByRole("list", { name: "Steps" }))
        .getAllByRole("listitem")
        .map((item) => item.textContent);
    // A done step shows a check, so only the others carry their number.
    expect(steps()).toEqual(["Proposed: done", "2Approve: next", "3Apply: not yet"]);

    fireEvent.click(within(section).getByRole("button", { name: "Approve change" }));
    await screen.findByText(/approved over the HTTP API by alice \(the server checked their token\)/);
    // The person, and not the server's git user.
    expect(document.body.textContent).not.toContain("ops@example.com");
    expect(submitted).toEqual([{ kind: "approve", body: { plan_id: PLAN } }]);
    const text = document.body.textContent ?? "";
    expect(text).not.toMatch(/from the browser/i);
    expect(text).not.toMatch(/by a human/i);
    // Approve is done. Apply change is not known, never "next" or "done": the
    // status route records approval, not apply, so an applied plan would
    // look the same.
    expect(steps()).toEqual([
      "Proposed: done",
      "Approve: done",
      "3Apply: not knownThe change status does not record apply.",
    ]);
    // Now Apply is live, and posts the plan id and nothing else.
    const apply = screen.getByRole("button", { name: "Apply change" });
    expect(apply).toBeEnabled();
    fireEvent.click(apply);
    await waitFor(() =>
      expect(submitted.at(-1)).toEqual({ kind: "apply", body: { plan_id: PLAN } }),
    );
    // Only an apply this page saw succeed marks the last step done.
    await waitFor(() =>
      expect(steps()).toEqual(["Proposed: done", "Approve: done", "Apply: done"]),
    );
  });

  it("never marks Apply change done after an apply that failed", async () => {
    const loaders = planLoaders(async () => ({
      ...STATUS,
      reviewed: true,
      approver: { email: "ops@example.com", host: "box", source: "http_api" },
    }));
    const { client } = fakeJobs([job("apply", "failed", { error: "Error: plan_models_changed" })]);
    render(
      <WriteAccessProvider value={OPERATOR}>
        <PlanDetail planId={PLAN} loaders={loaders} jobs={client} />
      </WriteAccessProvider>,
    );
    const section = await screen.findByRole("region", { name: "Approval" });
    fireEvent.click(within(section).getByRole("button", { name: "Apply change" }));
    await within(section).findByRole("alert");
    const steps = within(within(section).getByRole("list", { name: "Steps" }))
      .getAllByRole("listitem")
      .map((item) => item.textContent);
    expect(steps).toEqual([
      "Proposed: done",
      "Approve: done",
      "3Apply: not knownThe change status does not record apply.",
    ]);
  });

  describe("a product-bound plan", () => {
    // Every place a digest could be read from carries a different value, so a
    // pre-fill from any of them shows up in the input.
    const FROM_PLAN = "sha256:from-the-plan";
    const FROM_PRODUCT = "sha256:from-the-product";
    const FROM_COMMITTED = "sha256:from-the-committed-manifest";
    const bound = (extra: Partial<ReviewStatusOutput> = {}): PlanLoaders => ({
      ...planLoaders(async () => ({
        ...STATUS,
        reviewed: true,
        product_id: "product:revenue_daily",
        spec_digest: FROM_PLAN,
        approver: { email: "dev@example.com", host: "box", source: "local" },
        ...extra,
      })),
      project: vi.fn(async () => { throw new Error("no project read in these tests"); }),
      product: vi.fn(
        async () =>
          ({
            version: "1.78.0",
            command: "product_status",
            name: "revenue_daily",
            spec_present: true,
            spec_digest: FROM_PRODUCT,
            committed_spec_digest: FROM_COMMITTED,
            output_model: "revenue_daily",
          }) as unknown as ProductStatusOutput,
      ),
    });
    const open = async (
      loaders: PlanLoaders,
      access: WriteAccess = OPERATOR,
      statuses?: JobStatus[],
      settleProduct = true,
    ) => {
      const { client, submitted } = fakeJobs(statuses);
      render(
        <WriteAccessProvider value={access}>
          <PlanDetail planId={PLAN} loaders={loaders} jobs={client} />
        </WriteAccessProvider>,
      );
      const section = await screen.findByRole("region", { name: "Approval" });
      // Let the product read settle, so a pre-fill from it would have landed.
      // (A plan with no product id has no product to read.)
      if (settleProduct) await waitFor(() => expect(loaders.product).toHaveBeenCalled());
      const input = within(section).getByLabelText("Spec digest you approved") as HTMLInputElement;
      return { section, input, submitted };
    };

    it("starts with an empty digest input, whatever the plan, the product or the status holds", async () => {
      const { section, input, submitted } = await open(bound());
      expect(input.value).toBe("");
      expect(input).toHaveAttribute("placeholder", "sha256:…");
      expect(within(section).getByRole("button", { name: "Apply change" })).toBeDisabled();
      expect(within(section).getByText("Type the spec digest you approved.")).toBeTruthy();
      // The terminal hint names a placeholder, never a digest.
      expect(section).toHaveTextContent("--expect-spec-digest <the spec digest you approved>");
      for (const digest of [FROM_PLAN, FROM_PRODUCT, FROM_COMMITTED]) {
        expect(section.textContent).not.toContain(digest);
      }
      expect(submitted).toEqual([]);
    });

    it("says where the approved digest lives, and not to copy the plan's own", async () => {
      const { section, input } = await open(bound());
      expect(input.value).toBe("");
      expect(section).toHaveTextContent("approval.spec_digest");
      expect(section).toHaveTextContent("approval:");
      expect(section).toHaveTextContent("rocky product status <name>");
      expect(section).toHaveTextContent(/Do not copy the change.s own digest from the spec card/);
      expect(section).toHaveTextContent("compare the change with itself");
    });

    it("sends exactly the typed digest as expect_spec_digest, after a confirm step", async () => {
      const { section, input, submitted } = await open(bound(), OPERATOR, [job("apply", "succeeded")]);
      fireEvent.change(input, { target: { value: "sha256:typed-by-hand" } });
      fireEvent.click(within(section).getByRole("button", { name: "Apply change" }));
      // The first press only asks, and the question repeats the typed digest.
      expect(submitted).toEqual([]);
      const question = within(section).getByRole("group");
      expect(question).toHaveTextContent("sha256:typed-by-hand");
      fireEvent.click(within(section).getByRole("button", { name: "Yes, apply" }));
      await within(section).findByText("Apply change: done.");
      expect(submitted).toEqual([
        { kind: "apply", body: { plan_id: PLAN, expect_spec_digest: "sha256:typed-by-hand" } },
      ]);
    });

    it("drops the spaces a paste adds and never sends a blank digest", async () => {
      const { section, input, submitted } = await open(bound());
      fireEvent.change(input, { target: { value: "   " } });
      expect(within(section).getByRole("button", { name: "Apply change" })).toBeDisabled();
      fireEvent.change(input, { target: { value: "  sha256:pasted " } });
      fireEvent.click(within(section).getByRole("button", { name: "Apply change" }));
      fireEvent.click(within(section).getByRole("button", { name: "Yes, apply" }));
      await waitFor(() => expect(submitted).toHaveLength(1));
      expect(submitted[0].body).toEqual({ plan_id: PLAN, expect_spec_digest: "sha256:pasted" });
    });

    it("treats a plan with only a spec digest as bound, and offers no bare Apply change", async () => {
      const loaders = bound({ product_id: undefined });
      const { section, input } = await open(loaders, OPERATOR, undefined, false);
      expect(input.value).toBe("");
      expect(within(section).getByRole("button", { name: "Apply change" })).toBeDisabled();
    });

    it("keeps Apply change off until the change is approved, even with a digest typed", async () => {
      const { section, input, submitted } = await open(bound({ reviewed: false, approver: undefined }));
      fireEvent.change(input, { target: { value: "sha256:typed" } });
      const apply = within(section).getByRole("button", { name: "Apply change" });
      expect(apply).toBeDisabled();
      fireEvent.click(apply);
      expect(within(section).getByText("Approve the change first.")).toBeTruthy();
      expect(submitted).toEqual([]);
    });

    it("draws Apply disabled on a read-only page", async () => {
      const { section, input, submitted } = await open(bound(), READ_ONLY);
      fireEvent.change(input, { target: { value: "sha256:typed" } });
      const apply = within(section).getByRole("button", { name: "Apply change" });
      expect(apply).toBeDisabled();
      expect(apply).toHaveAttribute("title", READ_ONLY_REASON);
      expect(submitted).toEqual([]);
    });

    it("shows a wrong digest as the cleaned failure only", async () => {
      const refusal = job("apply", "failed", {
        error: [
          '{"level":"INFO","fields":{"message":"opening /Users/ops/proj/.rocky/state.redb"}}',
          "Error: spec digest mismatch for plan 'x': the plan was authored against 'sha256:aaaa' but the applier expected 'sha256:bbbb'.",
        ].join("\n"),
      });
      const { section, input } = await open(bound(), OPERATOR, [refusal]);
      fireEvent.change(input, { target: { value: "sha256:bbbb" } });
      fireEvent.click(within(section).getByRole("button", { name: "Apply change" }));
      fireEvent.click(within(section).getByRole("button", { name: "Yes, apply" }));
      const alert = await within(section).findByRole("alert");
      expect(alert).toHaveTextContent("Apply change: failed. Error: spec digest mismatch for plan 'x'");
      // The engine's refusal line stays whole, with both digests it carries.
      expect(alert).toHaveTextContent(
        "Error: spec digest mismatch for plan 'x': the plan was authored against 'sha256:aaaa' but the applier expected 'sha256:bbbb'.",
      );
      expect(alert.textContent).not.toContain("/Users/ops");
      expect(alert.textContent).not.toContain("state.redb");
    });

    it("sends no digest for a plan that is not product-bound", async () => {
      const loaders = planLoaders(async () => ({ ...STATUS, reviewed: true }));
      const { client, submitted } = fakeJobs([job("apply", "succeeded")]);
      render(
        <WriteAccessProvider value={OPERATOR}>
          <PlanDetail planId={PLAN} loaders={loaders} jobs={client} />
        </WriteAccessProvider>,
      );
      const section = await screen.findByRole("region", { name: "Approval" });
      expect(within(section).queryByLabelText("Spec digest you approved")).toBeNull();
      fireEvent.click(within(section).getByRole("button", { name: "Apply change" }));
      await within(section).findByText("Apply change: done.");
      expect(submitted).toEqual([{ kind: "apply", body: { plan_id: PLAN } }]);
    });
  });

  it("draws Approve disabled with the reason on a read-only page", async () => {
    const loaders = planLoaders(async () => STATUS);
    const { client, submitted } = fakeJobs();
    render(
      <WriteAccessProvider value={READ_ONLY}>
        <PlanDetail planId={PLAN} loaders={loaders} jobs={client} />
      </WriteAccessProvider>,
    );
    const section = await screen.findByRole("region", { name: "Approval" });
    const approve = within(section).getByRole("button", { name: "Approve change" });
    expect(approve).toBeDisabled();
    fireEvent.click(approve);
    expect(approve).toHaveAttribute("title", READ_ONLY_REASON);
    expect(within(section).queryAllByText(READ_ONLY_REASON)).toEqual([]);
    expect(submitted).toEqual([]);
  });
});

describe("a session that names nobody", () => {
  it("cannot approve, says why, keeps the terminal command, and can still apply", async () => {
    const { client, submitted } = fakeJobs();
    const open = (reviewed: boolean) =>
      render(
        <WriteAccessProvider value={{ kind: "operator", scope: "full", canApprove: false }}>
          <PlanDetail planId={PLAN} loaders={planLoaders(async () => ({ ...STATUS, reviewed }))} jobs={client} />
        </WriteAccessProvider>,
      );
    const { unmount } = open(false);
    const section = await screen.findByRole("region", { name: "Approval" });
    const button = within(section).getByRole("button", { name: "Approve change" });
    expect(button).toBeDisabled();
    fireEvent.click(button);
    expect(submitted).toEqual([]);
    expect(within(section).getByText(APPROVE_NEEDS_PERSON)).toBeTruthy();
    expect(within(section).getByText(`rocky review ${PLAN} --approve`)).toBeTruthy();
    expect(section.textContent).not.toContain("name on your token");
    unmount();
    open(true);
    expect(await screen.findByRole("button", { name: "Apply change" })).toBeEnabled();
  });
});

describe("approverLine", () => {
  const server = { email: "ops@b.c", host: "h", source: "http_api" } as const;
  const terminal = { email: "dev@b.c", host: "h", source: "local" } as const;

  it("names the person on the row and how the name got there, never the git identity", () => {
    expect(approverLine(server, { id: "alice", source: "serve_token", verified: false })).toBe(
      "approved over the HTTP API by alice (the server checked their token)",
    );
    for (const source of ["flag", "env"] as const) {
      expect(approverLine(terminal, { id: "bob", source, verified: false })).toBe(
        "approved locally by bob (named by the caller, not checked)",
      );
    }
    expect(approverLine(terminal, { id: "mcp-approver", source: "mcp_profile", verified: false })).toBe(
      "approved locally by mcp-approver (an MCP server)",
    );
  });

  it("tells nobody named from unknown, and labels whose git identity it shows", () => {
    expect(approverLine(terminal, { id: "unnamed", source: "default", verified: false })).toBe(
      "approved locally; nobody named the approver. The terminal user's git identity: dev@b.c",
    );
    expect(approverLine(server, undefined)).toBe(
      "approved over the HTTP API; the approver is unknown. This server's git identity: ops@b.c",
    );
    expect(approverLine(null, null)).toBe("approved; the approver is unknown");
  });

  it("does the same for a data product", () => {
    expect(productApproverLine("ops@b.c (http_api)", { id: "carol", source: "serve_token" })).toBe(
      "approved by carol (the server checked their token)",
    );
    expect(productApproverLine("ops@b.c (http_api)", null)).toBe(
      "the record names no person; this server's git identity: ops@b.c",
    );
    expect(productApproverLine("dev@b.c", undefined)).toBe(
      "the record names no person; the terminal user's git identity: dev@b.c",
    );
  });
});

describe("a write button while its job runs", () => {
  it("is disabled and says running… until the job settles, and submits once", async () => {
    let finish: (value: JobStatus) => void = () => {};
    const submitted: Record<string, unknown>[] = [];
    let reads = 0;
    const client: JobClient = {
      submit: vi.fn(async (_kind, body) => {
        submitted.push(body);
        return { job_id: "job_1" };
      }),
      status: vi.fn(() => {
        reads += 1;
        if (reads === 1) return Promise.resolve(job("run", "running"));
        return new Promise<JobStatus>((resolve) => {
          finish = resolve;
        });
      }),
      cancel: vi.fn(),
    };
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={client} />
      </WriteAccessProvider>,
    );
    const run = screen.getByRole("button", { name: "Run" });
    // Two clicks before React re-renders: one job.
    fireEvent.click(run);
    fireEvent.click(run);
    const busy = await screen.findByRole("button", { name: "Run: running…" });
    expect(busy).toBeDisabled();
    fireEvent.click(busy);
    await waitFor(() => expect(reads).toBe(2), { timeout: 3000 });
    expect(screen.getByRole("button", { name: "Run: running…" })).toBeDisabled();
    expect(submitted).toEqual([{}]);

    finish(job("run", "succeeded"));
    const again = await screen.findByRole("button", { name: "Run" });
    expect(again).toBeEnabled();
    expect(submitted).toEqual([{}]);
  });
});

describe("a failed job, said concisely", () => {
  const STDERR = [
    '{"timestamp":"2026-10-08T10:00:00Z","level":"DEBUG","fields":{"sql":"SELECT secret FROM t"}}',
    "2026-10-08T10:00:00.1Z DEBUG rocky_core: reading /home/me/.cargo/registry/src/lib.rs",
    "DEBUG rocky_core: SELECT * FROM t",
    "Error: plan_models_changed: refusing to apply plan 'abc': models changed since this plan was made",
    "",
    "Caused by:",
    "    0: a model it runs was changed",
    '{"error_code":"TABLE_NOT_FOUND","message":"no such table"}',
    '{"level":"TRACE","message":"shutdown"}',
  ].join("\n");

  it("prefers the structured errors of the job's own output", () => {
    const failed = job("apply", "failed", {
      error: STDERR,
      result: {
        errors: [
          { asset_key: ["main", "dim_customer"], error: "model 'dim_customer' failed: boom" },
          { asset_key: [], error: "  " },
        ],
      },
    });
    expect(failureSummary(failed)).toBe("main.dim_customer: model 'dim_customer' failed: boom");
  });

  it("names the compile errors and failed tests of a test or ci job, never their text", () => {
    const failed = job("ci", "failed", {
      error: "Error: test failures detected",
      result: {
        diagnostics: [
          { severity: "Error", code: "E001", message: "SELECT x FROM /Users/me/secret.csv", model: "fct_orders" },
          { severity: "Warning", code: "W001", message: "a warning", model: "fct_orders" },
        ],
        failures: [
          { name: "dim_customers", error: "Binder Error at /Users/me/project/models/x.sql" },
          { name: "fct_orders", error: "boom" },
        ],
      },
    });
    const summary = failureSummary(failed);
    expect(summary).toBe("Compile error: fct_orders E001\nFailed tests: dim_customers, fct_orders");
    for (const leaked of ["/Users/me", "SELECT"]) {
      expect(summary).not.toContain(leaked);
    }
  });

  it("else shows the final Error: block, never a tracing line", () => {
    const summary = failureSummary(job("apply", "failed", { error: STDERR }));
    expect(summary.startsWith("Error: plan_models_changed")).toBe(true);
    expect(summary).toContain("Caused by:");
    // A warehouse error body is JSON too, but not a tracing event: kept.
    expect(summary).toContain("TABLE_NOT_FOUND");
    for (const leaked of ["SELECT", ".cargo/registry", "DEBUG", "TRACE"]) {
      expect(summary).not.toContain(leaked);
    }
    expect(failureSummary(job("apply", "failed", { error: null }))).toBe(
      "The job ended without a message.",
    );
    const long = failureSummary(job("apply", "failed", { error: `Error: ${"x".repeat(5000)}` }));
    expect(long.length).toBeLessThan(1_600);
  });

  it("renders only the concise failure on the page", () => {
    render(
      <JobLine label="Apply" view={{ kind: "done", job: job("apply", "failed", { error: STDERR }) }} />,
    );
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent(/Apply: failed\. Error: plan_models_changed/);
    expect(alert.textContent).not.toContain("SELECT");
    expect(alert.textContent).not.toContain(".cargo/registry");
  });
});

describe("Cancel on a running job", () => {
  /** A job that runs until cancelled, then reads `cancelled`. */
  function cancellableJobs() {
    let cancelled = false;
    let answerCancel: (value: CancelAnswer) => void = () => {};
    let terminates = 0;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", cancelled ? "cancelled" : "running")),
      cancel: vi.fn(
        () =>
          new Promise<CancelAnswer>((resolve) => {
            answerCancel = resolve;
          }),
      ),
    };
    return {
      client,
      answer: (signal: "terminate" | "kill") => {
        if (signal === "terminate") terminates += 1;
        answerCancel({ job_id: "job_1", signal, terminates_delivered: terminates });
      },
      settle: () => {
        cancelled = true;
      },
    };
  }

  it("shows Cancel in operator mode, sends it once, offers a forced stop, and ends cancelled", async () => {
    const jobs = cancellableJobs();
    render(
      <WriteAccessProvider value={OPERATOR}>
        <ProjectActions jobs={jobs.client} />
      </WriteAccessProvider>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Run" }));
    const cancel = await screen.findByRole("button", { name: "Cancel" });
    // Two clicks before the engine answers: one request (the busy guard).
    fireEvent.click(cancel);
    fireEvent.click(cancel);
    expect(jobs.client.cancel).toHaveBeenCalledTimes(1);
    expect(jobs.client.cancel).toHaveBeenCalledWith("job_1");
    expect(screen.getByRole("button", { name: "Cancel: stopping…" })).toBeDisabled();

    jobs.answer("terminate");
    const force = await screen.findByRole("button", { name: FORCE_STOP_LABEL });
    expect(force).toBeEnabled();
    expect(screen.getByText("Asked the job to stop, as Ctrl-C does.", { exact: false })).toBeInTheDocument();
    // While the forced stop is being sent, the button keeps its label.
    fireEvent.click(force);
    expect(jobs.client.cancel).toHaveBeenCalledTimes(2);
    expect(screen.getByRole("button", { name: `${FORCE_STOP_LABEL}: stopping…` })).toBeDisabled();

    // The forced stop is a second terminate; the hint says what follows it.
    jobs.answer("terminate");
    expect(await screen.findByText("Forced stop sent.", { exact: false })).toBeInTheDocument();
    expect(screen.getByText("the engine kills it", { exact: false })).toBeInTheDocument();
    expect(screen.queryByText("Asked the job to stop, as Ctrl-C does.", { exact: false })).toBeNull();
    expect(screen.getByText("Press again to kill it now.", { exact: false })).toBeInTheDocument();

    // After the kill was sent, the hint no longer offers a kill.
    fireEvent.click(screen.getByRole("button", { name: FORCE_STOP_LABEL }));
    jobs.answer("kill");
    expect(await screen.findByText("Kill sent.", { exact: false })).toBeInTheDocument();
    expect(screen.queryByText("Press again to kill it now.", { exact: false })).toBeNull();

    jobs.settle();
    expect(
      await screen.findByText("Run the project: cancelled.", {}, { timeout: 3000 }),
    ).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: FORCE_STOP_LABEL })).toBeNull();
  });

  it("is not shown on a read-only page", () => {
    const jobs = cancellableJobs();
    render(
      <WriteAccessProvider value={READ_ONLY}>
        <JobLine
          label="Run the project"
          view={{ kind: "running", jobId: "job_1" }}
          cancel={{ view: { kind: "idle" }, stopping: false, forced: false, request: () => void jobs.client.cancel("job_1") }}
        />
      </WriteAccessProvider>,
    );
    expect(screen.getByText(/running \(job/)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Cancel" })).toBeNull();
  });

  it("says why when the engine refuses the cancel", () => {
    render(
      <WriteAccessProvider value={OPERATOR}>
        <JobLine
          label="Run the project"
          view={{ kind: "running", jobId: "job_1" }}
          cancel={{
            view: {
              kind: "refused",
              error: new ApiError(409, { code: "job_not_running", message: "job 'job_1' is not running" }),
            },
            stopping: false,
            forced: false,
            request: () => {},
          }}
        />
      </WriteAccessProvider>,
    );
    expect(screen.getByRole("alert")).toHaveTextContent(/Cancel refused\. job_not_running/);
  });
});
