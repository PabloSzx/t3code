import { useAtomValue } from "@effect/atom-react";
import { AsyncResult } from "effect/reactivity";
import { T, Var, useGT } from "gt-react";
import { cn } from "~/lib/utils";
import type { SidebarProjectSnapshot } from "../../sidebarProjectGrouping";
import { serverEnvironment } from "../../state/server";
import { vcsEnvironment } from "../../state/vcs";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";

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
  const description = capacity
    ? gt`${{ leased: capacity.leased }} of ${{ max: capacity.max_trees }} worktrees leased. ${{ unleased: capacity.unleased }} unleased checkouts, not verified idle. ${{ unallocated: capacity.unallocated }} slots not yet allocated.`
    : AsyncResult.isFailure(result)
      ? gt`Worktree capacity unavailable. Check the host's Treehouse CLI supports ${{ command: "capacity --json" }}.`
      : gt`Reading worktree capacity.`;
  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <span
            role="img"
            aria-label={description}
            className={cn(
              "shrink-0 text-3xs tabular-nums text-sidebar-muted-foreground",
              className,
            )}
          />
        }
      >
        {capacity ? `${capacity.leased}/${capacity.max_trees}` : "?/?"}
      </TooltipTrigger>
      <TooltipPopup>
        <div className="flex max-w-72 flex-col gap-1">
          <span>{description}</span>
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
