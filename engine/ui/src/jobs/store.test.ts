import { describe, expect, it, vi } from "vitest";
import type { JobKind, JobState, JobStatus } from "@rocky-types/job_status";
import { ApiError } from "../api";
import {
  JobStore,
  defaultJobClient,
  jobKey,
  listedJobKey,
  type CancelAnswer,
  type JobClient,
  type JobListClient,
} from "./store";

function job(kind: JobKind, state: JobState, id = "job_1"): JobStatus {
  return {
    job_id: id,
    kind,
    state,
    submitted_at: "2026-11-26T10:00:00Z",
    started_at: "2026-11-26T10:00:00Z",
    finished_at: state === "running" ? null : "2026-11-26T10:00:02Z",
    result: undefined,
    error: state === "failed" ? "Error: boom" : null,
  } satisfies JobStatus;
}

function until(check: () => boolean, ms = 2000): Promise<void> {
  return vi.waitFor(() => expect(check()).toBe(true), { timeout: ms, interval: 5 });
}

describe("JobStore", () => {
  it("starts one job per key while one is in flight, and keys apart by subject", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("apply", "running")),
      cancel: vi.fn(),
    };
    const store = new JobStore(5);
    const a = jobKey("apply", "plan_a");
    store.start(a, "apply", "Apply change", client, { plan_id: "plan_a" });
    store.start(a, "apply", "Apply change", client, { plan_id: "plan_a" });
    store.start(jobKey("apply", "plan_b"), "apply", "Apply change", client, { plan_id: "plan_b" });
    expect(client.submit).toHaveBeenCalledTimes(2);
    expect(store.get(a)?.body).toEqual({ plan_id: "plan_a" });
    store.dispose();
  });

  it("reads again after a network failure, and never calls it a failed job", async () => {
    let reads = 0;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => {
        reads += 1;
        if (reads <= 2) throw new TypeError("Failed to fetch");
        return job("run", "succeeded");
      }),
      cancel: vi.fn(),
    };
    const store = new JobStore(2);
    store.start("run", "run", "Run the project", client);
    await until(() => store.get("run")?.view.kind === "done");
    expect(reads).toBe(3);
    store.dispose();
  });

  it("marks a job lost, not failed, when the engine no longer knows it", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_9" })),
      status: vi.fn(async () => {
        throw new ApiError(404, { code: "job_not_found", message: "no such job" });
      }),
      cancel: vi.fn(),
    };
    const store = new JobStore(2);
    store.start("apply", "apply", "Apply change", client);
    await until(() => store.get("apply")?.view.kind === "lost");
    const view = store.get("apply")?.view;
    expect(view?.kind === "lost" && view.jobId).toBe("job_9");
    store.dispose();
  });

  it("calls a done listener once, and never after it left", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", "succeeded")),
      cancel: vi.fn(),
    };
    const store = new JobStore(2);
    const stayed = vi.fn();
    const left = vi.fn();
    store.onDone("run", stayed);
    store.onDone("run", left)();
    store.start("run", "run", "Run the project", client);
    await until(() => store.get("run")?.view.kind === "done");
    expect(stayed).toHaveBeenCalledTimes(1);
    expect(left).not.toHaveBeenCalled();
    store.dispose();
  });

  it("drops a late cancel answer once a newer job holds the slot", async () => {
    let answer: (value: CancelAnswer) => void = () => {};
    let n = 0;
    let asked = false;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: `job_${++n}` })),
      status: vi.fn(async (id: string) => job("run", id === "job_1" && asked ? "cancelled" : "running", id)),
      cancel: vi.fn(
        () =>
          new Promise<CancelAnswer>((resolve) => {
            answer = resolve;
          }),
      ),
    };
    const store = new JobStore(2);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "running");
    store.cancel("run");
    asked = true;
    await until(() => store.get("run")?.view.kind === "done");
    store.start("run", "run", "Run", client);
    await until(() => {
      const view = store.get("run")?.view;
      return view?.kind === "running" && view.jobId === "job_2";
    });
    answer({ job_id: "job_1", signal: "terminate", terminates_delivered: 1 });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(store.get("run")?.stopping).toBe(false);
    expect(store.get("run")?.cancel.kind).toBe("idle");
    store.dispose();
  });

  it("keeps a busy-project refusal as a card, and says any other refusal beside its button", async () => {
    const busy: JobClient = {
      submit: vi.fn(async () => {
        throw new ApiError(409, { code: "mutation_in_progress", message: "busy", running_job_id: "job_7" });
      }),
      status: vi.fn(),
      cancel: vi.fn(),
    };
    const bad: JobClient = {
      submit: vi.fn(async () => {
        throw new ApiError(400, { code: "bad_request", message: "no" });
      }),
      status: vi.fn(),
      cancel: vi.fn(),
    };
    const store = new JobStore(2);
    store.start("run", "run", "Run", busy);
    store.start("test", "test", "Test", bad);
    await until(() => store.get("run")?.view.kind === "refused" && store.get("test")?.view.kind === "refused");
    expect(store.get("run")?.closed).toBe(false);
    expect(store.get("test")?.closed).toBe(true);
    expect(busy.status).not.toHaveBeenCalled();
    store.dispose();
  });

  it("forgets an ended job once every page that showed it has left", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", "succeeded")),
      cancel: vi.fn(),
    };
    const store = new JobStore(2, 60_000);
    const first = store.attach("run");
    const second = store.attach("run");
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "done");
    first();
    await Promise.resolve();
    expect(store.get("run")?.forgotten).toBe(false);
    second();
    // Decided after the commit, so a page that remounts at once keeps it.
    expect(store.get("run")?.forgotten).toBe(false);
    await Promise.resolve();
    expect(store.get("run")?.forgotten).toBe(true);
    // The card keeps its own life.
    expect(store.get("run")?.closed).toBe(false);
    store.start("run", "run", "Run", client);
    expect(store.get("run")?.forgotten).toBe(false);
    store.dispose();
  });

  it("keeps an ended job when its page detaches and attaches again in one go", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", "succeeded")),
      cancel: vi.fn(),
    };
    const store = new JobStore(2, 60_000);
    const leave = store.attach("run");
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "done");
    // A keyed refresh (or StrictMode) unmounts and mounts in one commit.
    leave();
    const again = store.attach("run");
    await Promise.resolve();
    expect(store.get("run")?.forgotten).toBe(false);
    again();
    store.dispose();
  });

  it("keeps a plan while the apply it is shown under runs or has an unseen end", async () => {
    let applied = false;
    const client: JobClient = {
      submit: vi.fn(async (kind: JobKind) => ({ job_id: kind })),
      status: vi.fn(async (id: string) =>
        job(id as JobKind, id === "apply" && !applied ? "running" : "succeeded", id),
      ),
      cancel: vi.fn(),
    };
    const store = new JobStore(2, 60_000);
    const plan = "compact";
    const apply = jobKey("apply", "optimize-tables");
    const leavePlan = store.attach(plan, apply);
    const leaveApply = store.attach(apply);
    store.start(plan, "compact", "Plan", client);
    await until(() => store.get(plan)?.view.kind === "done");
    store.start(apply, "apply", "Apply", client);
    await until(() => store.get(apply)?.view.kind === "running");
    leavePlan();
    leaveApply();
    await Promise.resolve();
    expect(store.get(plan)?.forgotten).toBe(false);
    applied = true;
    await until(() => store.get(apply)?.view.kind === "done");
    expect(store.get(plan)?.forgotten).toBe(false);
    // Seen on a return visit, then left: both go.
    const backPlan = store.attach(plan, apply);
    const backApply = store.attach(apply);
    backPlan();
    backApply();
    await until(() => store.get(plan)?.forgotten === true && store.get(apply)?.forgotten === true);
    store.dispose();
  });

  it("keeps a job a page left while it ran, so the next visit shows how it ended", async () => {
    let end = false;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", end ? "succeeded" : "running")),
      cancel: vi.fn(),
    };
    const store = new JobStore(2, 60_000);
    const leave = store.attach("run");
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "running");
    leave();
    end = true;
    await until(() => store.get("run")?.view.kind === "done");
    expect(store.get("run")?.forgotten).toBe(false);
    store.dispose();
  });

  it("counts failed reads in a row, and starts again from zero after one that worked", async () => {
    let reads = 0;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => {
        reads += 1;
        if (reads <= 3) throw new TypeError("Failed to fetch");
        return job("run", "running");
      }),
      cancel: vi.fn(),
    };
    const store = new JobStore(1, 60_000);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.failedReads === 3);
    await until(() => store.get("run")?.failedReads === 0);
    expect(store.get("run")?.view.kind).toBe("running");
    store.dispose();
  });

  it("closes a succeeded card after its time, and keeps a failed one", async () => {
    const client: JobClient = {
      submit: vi.fn(async (kind: JobKind) => ({ job_id: kind })),
      status: vi.fn(async (id: string) => job(id as JobKind, id === "run" ? "succeeded" : "failed", id)),
      cancel: vi.fn(),
    };
    const store = new JobStore(2, 30);
    store.start("run", "run", "Run", client);
    store.start("apply", "apply", "Apply", client);
    await until(() => store.get("run")?.closed === true);
    expect(store.get("run")?.view.kind).toBe("done");
    expect(store.get("apply")?.view.kind).toBe("done");
    expect(store.get("apply")?.closed).toBe(false);
    store.dispose();
  });
});

describe("JobStore reads and cancels with deadlines and back-off", () => {
  it("doubles the wait between failed reads and caps it at 30 s", async () => {
    vi.useFakeTimers();
    try {
      const at: number[] = [];
      const client: JobClient = {
        submit: vi.fn(async () => ({ job_id: "job_1" })),
        status: vi.fn(async () => {
          at.push(Date.now());
          throw new TypeError("Failed to fetch");
        }),
        cancel: vi.fn(),
      };
      const store = new JobStore(1_000, 60_000);
      store.start("run", "run", "Run", client);
      await vi.advanceTimersByTimeAsync(0);
      await vi.advanceTimersByTimeAsync(200_000);
      const waits = at.slice(1).map((t, i) => t - at[i]);
      expect(waits.slice(0, 8)).toEqual([2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000, 30_000]);
      expect(store.get("run")?.failedReads).toBe(at.length);
      store.dispose();
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([401, 403, 404])("marks the job lost, outcome unknown, on a %i read", async (status) => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_5" })),
      status: vi.fn(async () => {
        throw new ApiError(status, { code: "nope", message: "no" });
      }),
      cancel: vi.fn(),
    };
    const store = new JobStore(2);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "lost");
    expect(client.status).toHaveBeenCalledTimes(1);
    store.dispose();
  });

  it("clears a refused cancel when the job ends", async () => {
    let end = false;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", end ? "succeeded" : "running")),
      cancel: vi.fn(async () => {
        throw new ApiError(409, { code: "job_not_running", message: "the job has ended" });
      }),
    };
    const store = new JobStore(2, 60_000);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "running");
    store.cancel("run");
    await until(() => store.get("run")?.cancel.kind === "refused");
    end = true;
    await until(() => store.get("run")?.view.kind === "done");
    expect(store.get("run")?.cancel.kind).toBe("idle");
    store.dispose();
  });
});

describe("defaultJobClient deadlines", () => {
  /** AbortSignal.timeout on the fake clock, so a test can pass the deadline. */
  function fakeTimeoutSignal() {
    return vi.spyOn(AbortSignal, "timeout").mockImplementation((ms: number) => {
      const controller = new AbortController();
      setTimeout(() => controller.abort(new DOMException("The operation timed out.", "TimeoutError")), ms);
      return controller.signal;
    });
  }

  /** A fetch that never answers, and rejects when its signal aborts. */
  function stalledFetch() {
    return vi.fn(
      (_input: RequestInfo | URL, init?: RequestInit) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => reject(init.signal?.reason));
        }),
    );
  }

  it("counts a stalled status read as a failed read, then reads again", async () => {
    vi.useFakeTimers();
    const timeout = fakeTimeoutSignal();
    const stalled = stalledFetch();
    vi.stubGlobal("fetch", stalled);
    try {
      const client: JobClient = {
        ...defaultJobClient,
        submit: vi.fn(async () => ({ job_id: "job_1" })),
      };
      const store = new JobStore(1_000, 60_000);
      store.start("run", "run", "Run", client);
      await vi.advanceTimersByTimeAsync(0);
      expect(stalled).toHaveBeenCalledTimes(1);
      expect(timeout).toHaveBeenCalledWith(15_000);
      expect(store.get("run")?.failedReads).toBe(0);
      await vi.advanceTimersByTimeAsync(14_999);
      expect(store.get("run")?.failedReads).toBe(0);
      await vi.advanceTimersByTimeAsync(1);
      expect(store.get("run")?.failedReads).toBe(1);
      expect(store.get("run")?.view.kind).toBe("running");
      // Backed off to 2 s, then read again.
      await vi.advanceTimersByTimeAsync(2_000);
      expect(stalled).toHaveBeenCalledTimes(2);
      store.dispose();
    } finally {
      vi.unstubAllGlobals();
      timeout.mockRestore();
      vi.useRealTimers();
    }
  });

  it("counts a stalled cancel as refused, and lets the button be pressed again", async () => {
    vi.useFakeTimers();
    const timeout = fakeTimeoutSignal();
    const calls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
        calls.push(String(input));
        if (!String(input).endsWith("/cancel")) {
          return Promise.resolve(new Response(JSON.stringify(job("run", "running")), { status: 200 }));
        }
        return stalledFetch()(input, init);
      }),
    );
    try {
      const client: JobClient = { ...defaultJobClient, submit: vi.fn(async () => ({ job_id: "job_1" })) };
      const store = new JobStore(1_000, 60_000);
      store.start("run", "run", "Run", client);
      await vi.advanceTimersByTimeAsync(0);
      store.cancel("run");
      expect(store.get("run")?.cancel.kind).toBe("sending");
      await vi.advanceTimersByTimeAsync(15_000);
      const cancel = store.get("run")?.cancel;
      expect(cancel?.kind).toBe("refused");
      expect(cancel?.kind === "refused" && cancel.error.message).toMatch(/did not answer/);
      expect(store.get("run")?.terminates).toBe(0);
      // A second press goes out again.
      store.cancel("run");
      expect(store.get("run")?.cancel.kind).toBe("sending");
      expect(calls.filter((url) => url.endsWith("/cancel"))).toHaveLength(2);
      store.dispose();
    } finally {
      vi.unstubAllGlobals();
      timeout.mockRestore();
      vi.useRealTimers();
    }
  });
});

describe("JobStore.adopt", () => {
  /** A listing client over `jobs`, whose status reads answer `status`. */
  function lister(jobs: JobStatus[], status: (id: string) => JobStatus): JobListClient {
    return {
      list: vi.fn(async () => ({ jobs, complete: true })),
      submit: vi.fn(),
      status: vi.fn(async (id: string) => status(id)),
      cancel: vi.fn(),
    };
  }

  it("follows each running job this engine runs, with its Cancel step, and reads the list once", async () => {
    const mine = { ...job("run", "running", "job_mine"), submitted_at: "2026-11-26T09:00:00Z", terminates_delivered: 1 };
    const scheduled = job("run", "running", "job_scheduled");
    const finished = { ...job("plan", "succeeded", "job_done"), terminates_delivered: undefined };
    const client = lister([mine, scheduled, finished], (id) => job("run", "running", id));
    const store = new JobStore(5, 60_000);
    expect(store.listRead()).toBe("unread");
    store.adopt(client);
    expect(store.listRead()).toBe("reading");
    await until(() => store.listRead() === "read");
    store.adopt(client);
    expect(client.list).toHaveBeenCalledTimes(1);

    const record = store.get(listedJobKey("job_mine"));
    expect(record?.view).toEqual({ kind: "running", jobId: "job_mine" });
    expect(record?.cancellable).toBe(true);
    expect(record?.terminates).toBe(1);
    expect(record?.stopping).toBe(true);
    expect(record?.label).toBe("Run");
    expect(record?.closed).toBe(false);
    expect(record?.submittedAt).toBe(Date.parse("2026-11-26T09:00:00Z"));
    // A scheduled run (no count: this process cannot cancel it) and a
    // finished job are not shown again.
    expect(store.all().map((r) => r.key)).toEqual([listedJobKey("job_mine")]);
    await until(() => (client.status as ReturnType<typeof vi.fn>).mock.calls.length > 0);
    store.dispose();
  });

  it("reads a partial or failed list again once a followed job ends, and not before", async () => {
    let state: JobState = "running";
    let complete = false;
    const client = lister([], () => job("run", state));
    client.list = vi.fn(async () => ({ jobs: [], complete }));
    client.submit = vi.fn(async () => ({ job_id: "job_1" }));
    const store = new JobStore(2, 60_000);
    store.adopt(client);
    await until(() => store.listRead() === "partial");
    store.start("run", "run", "Run", client);
    await until(() => (client.status as ReturnType<typeof vi.fn>).mock.calls.length >= 3);
    expect(client.list).toHaveBeenCalledTimes(1);
    complete = true;
    state = "succeeded";
    await until(() => store.listRead() === "read");
    expect(client.list).toHaveBeenCalledTimes(2);
    store.dispose();
  });

  it("does not read a complete list again when a followed job ends", async () => {
    const client = lister([], () => job("run", "succeeded"));
    client.submit = vi.fn(async () => ({ job_id: "job_1" }));
    const store = new JobStore(2, 60_000);
    store.adopt(client);
    await until(() => store.listRead() === "read");
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "done");
    expect(client.list).toHaveBeenCalledTimes(1);
    store.dispose();
  });

  it("keeps a failed list read failed, and never reads it again on its own", async () => {
    const client = lister([], (id) => job("run", "running", id));
    client.list = vi.fn(async () => {
      throw new TypeError("Failed to fetch");
    });
    const store = new JobStore(5, 60_000);
    store.adopt(client);
    await until(() => store.listRead() === "failed");
    store.adopt(client);
    expect(client.list).toHaveBeenCalledTimes(1);
    expect(store.all()).toEqual([]);
    store.dispose();
  });

  it("keeps one card when the list answers before the submit does", async () => {
    let answerSubmit: (value: { job_id: string }) => void = () => {};
    const started: JobClient = {
      submit: vi.fn(
        () =>
          new Promise<{ job_id: string }>((resolve) => {
            answerSubmit = resolve;
          }),
      ),
      status: vi.fn(async () => job("run", "running")),
      cancel: vi.fn(),
    };
    const store = new JobStore(5, 60_000);
    store.start("run", "run", "Run the project", started);
    store.adopt(lister([{ ...job("run", "running"), terminates_delivered: 0 }], () => job("run", "running")));
    await until(() => store.listRead() === "read");
    expect(store.get(listedJobKey("job_1"))).toBeDefined();
    answerSubmit({ job_id: "job_1" });
    await until(() => store.get("run")?.view.kind === "running");
    expect(store.all().map((r) => r.key)).toEqual(["run"]);
    store.dispose();
  });

  it("marks a list the engine answered from memory as partial", async () => {
    const client = lister([], (id) => job("run", "running", id));
    client.list = vi.fn(async () => ({ jobs: [], complete: false }));
    const store = new JobStore(5, 60_000);
    store.adopt(client);
    await until(() => store.listRead() === "partial");
    store.dispose();
  });

  it("does not follow a job twice when the tab already follows it", async () => {
    const started: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", "running")),
      cancel: vi.fn(),
    };
    const store = new JobStore(5, 60_000);
    store.start("run", "run", "Run the project", started);
    await until(() => store.get("run")?.view.kind === "running");
    store.adopt(lister([{ ...job("run", "running"), terminates_delivered: 0 }], () => job("run", "running")));
    await until(() => store.listRead() === "read");
    expect(store.all().map((r) => r.key)).toEqual(["run"]);
    store.dispose();
  });
});

describe("JobStore terminate count", () => {
  it("takes the count from the cancel answer, not from its own presses", async () => {
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => job("run", "running")),
      cancel: vi.fn(async () => ({ job_id: "job_1", signal: "terminate" as const, terminates_delivered: 2 })),
    };
    const store = new JobStore(5, 60_000);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "running");
    store.cancel("run");
    await until(() => store.get("run")?.cancel.kind === "sent");
    expect(store.get("run")?.terminates).toBe(2);
    store.dispose();
  });

  it("follows the count each status read carries, so a lost cancel answer is made up", async () => {
    let terminates: number | undefined;
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(async () => ({ ...job("run", "running"), terminates_delivered: terminates })),
      cancel: vi.fn(),
    };
    const store = new JobStore(2, 60_000);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "running");
    expect(store.get("run")?.stopping).toBe(false);
    terminates = 1;
    await until(() => store.get("run")?.terminates === 1);
    expect(store.get("run")?.stopping).toBe(true);
    terminates = 2;
    await until(() => store.get("run")?.terminates === 2);
    store.dispose();
  });

  it("never steps the count back when a read sent before a cancel lands after it", async () => {
    const held: Array<(value: JobStatus) => void> = [];
    const client: JobClient = {
      submit: vi.fn(async () => ({ job_id: "job_1" })),
      status: vi.fn(
        () =>
          new Promise<JobStatus>((resolve) => {
            held.push(resolve);
          }),
      ),
      cancel: vi.fn(async () => ({ job_id: "job_1", signal: "terminate" as const, terminates_delivered: 1 })),
    };
    const store = new JobStore(2, 60_000);
    store.start("run", "run", "Run", client);
    await until(() => store.get("run")?.view.kind === "running" && held.length === 1);
    // The read is in flight. The cancel goes out and its answer lands first.
    store.cancel("run");
    await until(() => store.get("run")?.cancel.kind === "sent");
    expect(store.get("run")?.terminates).toBe(1);
    // Now the older read answers, with the count from before the cancel.
    held[0]({ ...job("run", "running"), terminates_delivered: 0 });
    await until(() => held.length === 2);
    expect(store.get("run")?.terminates).toBe(1);
    expect(store.get("run")?.stopping).toBe(true);
    store.dispose();
  });
});
