import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { threadHasQueuedTurnStart } from "../orchestration-v2/ThreadSettlementService.ts";

export function worktreeThreadIdle(thread: OrchestrationV2ThreadShell, now: number): boolean {
  return (
    thread.worktreePath !== null &&
    thread.activeRunId === null &&
    (thread.status === "idle" ||
      thread.status === "completed" ||
      thread.status === "interrupted" ||
      thread.status === "failed" ||
      thread.status === "cancelled" ||
      thread.status === "rolled_back") &&
    (thread.pendingBackgroundTasks?.length ?? 0) === 0 &&
    thread.pendingRuntimeRequest === null &&
    !threadHasQueuedTurnStart(thread, now)
  );
}

/** PR metadata refreshes must not reset the inactivity clock. */
export function worktreeActivityAt(thread: OrchestrationV2ThreadShell): number {
  return Math.max(
    ...[
      thread.createdAt,
      thread.latestUserMessageAt,
      thread.latestRunRequestedAt,
      thread.latestRunStartedAt,
      thread.latestRunCompletedAt,
    ].flatMap((value) => (value == null ? [] : [DateTime.toEpochMillis(value)])),
  );
}

/**
 * Only a complete subagent or side chat chain within this worktree shares ownership.
 * When a parent thread has moved away and left multiple subagents or side chats from
 * the same root lineage behind, return a deterministic representative so cleanup can
 * still retire the abandoned checkout once every member is idle and expired.
 */
export function worktreeOwner<T extends Pick<OrchestrationV2ThreadShell, "id" | "lineage">>(
  threads: ReadonlyArray<T>,
) {
  if (threads.length === 1) return threads[0];
  const byId = new Map(threads.map((thread) => [thread.id, thread]));
  const tops = threads.filter((thread) => !byId.has(thread.lineage.parentThreadId!));
  if (tops.length === 0) return undefined;
  const rootThreadId = tops[0]!.lineage.rootThreadId;
  const owner =
    tops.length === 1
      ? tops[0]!
      : tops.every(
            (thread) =>
              thread.id !== rootThreadId &&
              thread.lineage.rootThreadId === rootThreadId &&
              (thread.lineage.relationshipToParent === "subagent" ||
                thread.lineage.sideChat === true),
          )
        ? tops.reduce((best, candidate) => (candidate.id < best.id ? candidate : best))
        : undefined;
  if (owner === undefined) return undefined;
  const topIds = new Set(tops.map((thread) => thread.id));
  for (const thread of threads) {
    let current = thread;
    const seen = new Set<string>();
    while (!topIds.has(current.id)) {
      if (
        seen.has(current.id) ||
        (current.lineage.relationshipToParent !== "subagent" &&
          current.lineage.sideChat !== true) ||
        current.lineage.rootThreadId !== rootThreadId
      )
        return undefined;
      seen.add(current.id);
      const parent = byId.get(current.lineage.parentThreadId!);
      if (parent === undefined) return undefined;
      current = parent;
    }
  }
  return owner;
}
