import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type WorkspaceReservation,
  WorkspaceUnavailableError,
} from "@t3tools/contracts/workspaceAccess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { expect, it } from "@effect/vitest";

import { resumeWorkspaceForAction, runThreadWorkspaceCommand } from "./shellCommands.ts";

it.effect("uses the resumed generation and keeps its reservation through the command", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("conversation-a");
    const context = { threadId, generation: "c".repeat(32) };
    const reservation: WorkspaceReservation = {
      workspace: { state: "active", cwd: "/pool/new-a", context },
      reservationId: "handoff",
    };
    const entered = yield* Deferred.make<void>();
    const finish = yield* Deferred.make<void>();
    let completed = false;
    const pending = yield* runThreadWorkspaceCommand({
      target: { environmentId, input: { cwd: "/pool/recycled", relativePath: "file" } },
      source: { environmentId, threadId, root: "/pool/recycled" },
      availability: { state: "released", cwd: null },
      mode: "activate",
      prepare: () => Effect.succeed(reservation),
      run: (target) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(entered, undefined);
          yield* Deferred.await(finish);
          expect(target).toMatchObject({ workspace: context });
          const contents = new Map([
            ["/pool/recycled", "foreign B"],
            ["/pool/new-a", "retained A"],
          ]);
          return contents.get(target.input.cwd);
        }),
      complete: () =>
        Effect.sync(() => {
          completed = true;
        }),
    }).pipe(Effect.forkChild);
    yield* Deferred.await(entered);
    expect(completed).toBe(false);
    yield* Deferred.succeed(finish, undefined);
    expect(yield* Fiber.join(pending)).toBe("retained A");
    expect(completed).toBe(true);
  }),
);

it.effect("does not activate or replay a captured save after return", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("conversation-a");
    const unexpected = Effect.die(new Error("A queued save must not activate or write"));
    const error = yield* runThreadWorkspaceCommand({
      target: { environmentId, input: { cwd: "/pool/recycled", contents: "unsaved A" } },
      source: { environmentId, threadId, root: "/pool/recycled" },
      availability: { state: "released", cwd: null },
      mode: "captured",
      run: () => unexpected,
      prepare: () => unexpected,
      complete: () => unexpected,
    }).pipe(Effect.flip);
    expect(error).toBeInstanceOf(WorkspaceUnavailableError);
  }),
);

it.effect("does not move a command to another environment or activate native paths", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("native-thread");
    const context = { threadId, generation: null };
    const unexpected = Effect.die(new Error("No pooled activation expected"));
    const source = { environmentId, threadId, root: "/native" };
    const native = yield* runThreadWorkspaceCommand({
      target: { environmentId, input: { cwd: "/native" } },
      source,
      availability: { state: "native", cwd: "/native", context },
      mode: "activate",
      prepare: () => unexpected,
      complete: () => unexpected,
      run: Effect.succeed,
    });
    expect(native).toMatchObject({ input: { cwd: "/native" }, workspace: context });
    const foreign = yield* runThreadWorkspaceCommand({
      target: { environmentId: EnvironmentId.make("other"), input: { cwd: "/other" } },
      source,
      availability: { state: "released", cwd: null },
      mode: "activate",
      prepare: () => unexpected,
      complete: () => unexpected,
      run: Effect.succeed,
    });
    expect(foreign).toMatchObject({ input: { cwd: "/other" } });
  }),
);

it.effect("uses an active workspace without asking for activation authority", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("active-pooled");
    const context = { threadId, generation: "d".repeat(32) };
    const unexpected = Effect.die(new Error("An active workspace must not need prepare"));
    const result = yield* runThreadWorkspaceCommand({
      target: { environmentId, input: { cwd: "/pool/a" } },
      source: { environmentId, threadId, root: "/pool/a" },
      availability: { state: "active", cwd: "/pool/a", context },
      mode: "activate",
      prepare: () => unexpected,
      complete: () => unexpected,
      run: Effect.succeed,
    });
    expect(result).toMatchObject({ workspace: context });
  }),
);

it.effect("binds a closure-scoped action such as commit to the resumed workspace", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("stacked-action");
    const context = { threadId, generation: "e".repeat(32) };
    let prepared = 0;
    const result = yield* runThreadWorkspaceCommand({
      target: { actionId: "commit-1", action: "commit" },
      source: { environmentId, threadId, root: "/pool/old" },
      availability: { state: "released", cwd: null },
      mode: "activate",
      binding: {
        environmentId,
        cwd: "/pool/old",
        bind: (input, workspace) => ({ ...input, workspace }),
      },
      prepare: () =>
        Effect.sync(() => {
          prepared += 1;
          return {
            workspace: { state: "active" as const, cwd: "/pool/new", context },
            reservationId: null,
          };
        }),
      complete: () => Effect.void,
      run: Effect.succeed,
    });
    expect(prepared).toBe(1);
    expect(result).toMatchObject({
      actionId: "commit-1",
      workspace: { context, cwd: "/pool/new" },
    });
  }),
);

it("resumes only a returned workspace before an explicit navigation", async () => {
  const threadId = ThreadId.make("navigating");
  let prepared = 0;
  const completed: string[] = [];
  const options = {
    prepare: async () => {
      prepared += 1;
      return AsyncResult.success({
        workspace: {
          state: "active" as const,
          cwd: "/pool/new",
          context: { threadId, generation: "f".repeat(32) },
        },
        reservationId: "resume",
      });
    },
    complete: async (id: string) => {
      completed.push(id);
    },
    resolveAvailability: async () => ({ state: "released" as const, cwd: null }),
  };
  expect(
    await resumeWorkspaceForAction({
      ...options,
      availability: {
        state: "active",
        cwd: "/pool/a",
        context: { threadId, generation: "a".repeat(32) },
      },
    }),
  ).toBe(true);
  expect(prepared).toBe(0);
  expect(
    await resumeWorkspaceForAction({ ...options, availability: { state: "released", cwd: null } }),
  ).toBe(true);
  expect(prepared).toBe(1);
  expect(completed).toEqual(["resume"]);
  // Unknown availability is read first, so a released workspace still resumes.
  expect(await resumeWorkspaceForAction({ ...options, availability: null })).toBe(true);
  expect(prepared).toBe(2);
});
