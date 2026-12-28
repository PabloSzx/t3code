import { useAtomValue } from "@effect/atom-react";
import type { TreehousePoolCapacity } from "@t3tools/contracts/git";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { T, Var, useGT } from "gt-react";
import { cn } from "~/lib/utils";
import type { SidebarProjectSnapshot } from "../../sidebarProjectGrouping";
import { serverEnvironment } from "../../state/server";
import { vcsEnvironment } from "../../state/vcs";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";

export function poolCapacityBadgeState(capacity: TreehousePoolCapacity | null): {
  readonly label: string;
  readonly attentionCount: number;
  readonly stranded: number;
  readonly quarantined: number;
  readonly tone: "muted" | "warning" | "destructive";
} {
  if (capacity === null) {
    return { label: "?/?", attentionCount: 0, stranded: 0, quarantined: 0, tone: "muted" };
  }
  const quarantined = capacity.quarantined ?? 0;
  const stranded = capacity.stranded ?? 0;
  const attentionCount = quarantined + stranded;
  const tone =
    attentionCount > 0 || (capacity.max_trees > 0 && capacity.leased >= capacity.max_trees)
      ? "destructive"
      : capacity.max_trees > 0 && capacity.leased / capacity.max_trees >= 0.85
        ? "warning"
        : "muted";
  return {
    label: `${capacity.leased}/${capacity.max_trees}${attentionCount > 0 ? ` (!${attentionCount})` : ""}`,
    attentionCount,
    stranded,
    quarantined,
    tone,
  };
}

type Project = Pick<SidebarProjectSnapshot, "environmentId" | "workspaceRoot" | "memberProjects">;

interface ProjectPoolCapacityBadgeProps {
  project: Project;
  className?: string | undefined;
}

export function ProjectPoolCapacityBadge({ project, className }: ProjectPoolCapacityBadgeProps) {
  const config = useAtomValue(serverEnvironment.configValueAtom(project.environmentId));
  if (
    config?.environment.capabilities.treehousePoolCapacity !== true ||
    !config.settings.treehouseWorktreesEnabled
  )
    return null;
  return <PoolCapacity project={project} className={className} />;
}

function PoolCapacity({ project, className }: ProjectPoolCapacityBadgeProps) {
  const gt = useGT();
  const result = useAtomValue(
    vcsEnvironment.poolCapacity({
      environmentId: project.environmentId,
      input: { cwd: project.workspaceRoot },
    }),
  );
  const capacity = AsyncResult.isSuccess(result) ? result.value : null;
  if (AsyncResult.isSuccess(result) && capacity === null) return null;
  const environment = project.memberProjects.find(
    (member) =>
      member.environmentId === project.environmentId &&
      member.workspaceRoot === project.workspaceRoot,
  )?.environmentLabel;
  const { label, attentionCount, stranded, quarantined, tone } = poolCapacityBadgeState(capacity);
  const attentionSummary =
    attentionCount > 0
      ? [
          stranded > 0
            ? gt`${{ stranded }} awaiting operator verification after interrupted cleanup.`
            : null,
          quarantined > 0 ? gt`${{ quarantined }} quarantined after incomplete acquisition.` : null,
        ]
          .filter(Boolean)
          .join(" ")
      : null;
  const baseDescription = capacity
    ? gt`${{ leased: capacity.leased }} of ${{ max: capacity.max_trees }} worktrees leased. ${{ unleased: capacity.unleased }} unleased checkouts, not verified idle. ${{ unallocated: capacity.unallocated }} slots not yet allocated.`
    : AsyncResult.isFailure(result)
      ? gt`Worktree capacity unavailable. Check the host's Treehouse CLI supports ${{ command: "capacity --json" }}.`
      : gt`Reading worktree capacity.`;
  const description = attentionSummary ? `${baseDescription} ${attentionSummary}` : baseDescription;
  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <span
            role="img"
            aria-label={description}
            className={cn(
              "shrink-0 text-3xs tabular-nums",
              tone === "destructive"
                ? "text-destructive font-medium"
                : tone === "warning"
                  ? "text-warning font-medium"
                  : "text-sidebar-muted-foreground",
              className,
            )}
          />
        }
      >
        {label}
      </TooltipTrigger>
      <TooltipPopup>
        <div className="flex max-w-72 flex-col gap-1">
          <span>{baseDescription}</span>
          {attentionSummary ? (
            <span className="text-xs text-destructive">{attentionSummary}</span>
          ) : null}
          <span className="text-xs opacity-75">
            {environment ? `${environment} · ` : ""}
            {project.workspaceRoot}
          </span>
          {capacity ? (
            <span className="text-xs opacity-75">
              <T>
                Pool: <Var>{capacity.pool}</Var>
              </T>
            </span>
          ) : null}
        </div>
      </TooltipPopup>
    </Tooltip>
  );
}
