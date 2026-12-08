import { DEFAULT_UNIFIED_SETTINGS } from "@t3tools/contracts/settings";
import { useGT } from "gt-react";

import { AdvancedSettings } from "./AdvancedSettings";
import { BranchNamingSettings } from "./BranchNamingSettings";
import { WorktreeSubmodulesRow } from "./ProjectDefaultsSettings";
import { ScopedSwitch } from "./ScopedSwitch";
import { useSettingsScope } from "./SettingsScopeContext";
import {
  SettingResetButton,
  SettingsPageContainer,
  SettingsRow,
  SettingsSection,
} from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import { WorktreeCleanupSection, WorktreesDirectoryRow } from "./StorageSettings";
import { DraftInput } from "../ui/draft-input";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

function TreehouseRows() {
  const gt = useGT();
  const searchableSetting = useSearchableSetting();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const { connectedEnvironments } = useSettingsScope();
  const supportsTreehouse =
    connectedEnvironments.length > 0 &&
    connectedEnvironments.every(
      (target) => target.serverConfig?.environment.capabilities.treehouseWorktrees === true,
    );
  const mixedTreehouseBinaryPath = useScopedSettingsMixed(["treehouseBinaryPath"]);
  return (
    <>
      <SettingsRow
        serverScoped
        settingKeys={["treehouseWorktreesEnabled"]}
        {...searchableSetting("treehouse-worktrees")}
        description={gt`Use the host's installed Treehouse CLI for new worktrees. Off uses Git. Existing checkouts and leases stay unchanged. T3 neither installs Treehouse nor falls back to Git after allocation failures.`}
        status={
          !supportsTreehouse ? gt`Update selected environments to enable Treehouse.` : undefined
        }
        resetAction={
          supportsTreehouse && settings.treehouseWorktreesEnabled ? (
            <SettingResetButton
              ariaLabel={gt`Reset Treehouse worktrees to default`}
              onClick={() => updateSettings({ treehouseWorktreesEnabled: false })}
            />
          ) : null
        }
        control={
          <ScopedSwitch
            settingKeys={["treehouseWorktreesEnabled"]}
            checked={settings.treehouseWorktreesEnabled}
            disabled={!supportsTreehouse}
            onCheckedChange={(checked) =>
              updateSettings({ treehouseWorktreesEnabled: Boolean(checked) })
            }
            aria-label={gt`Use Treehouse for new worktrees`}
          />
        }
      />
      <SettingsRow
        serverScoped
        settingKeys={["treehouseBinaryPath"]}
        {...searchableSetting("treehouse-binary-path")}
        description={gt`Absolute executable path on the environment's host, not this client. Leave empty to find treehouse on the host PATH. Requires identified leases, conditional return, and version 4 pool snapshots.`}
        resetAction={
          supportsTreehouse && (mixedTreehouseBinaryPath || settings.treehouseBinaryPath !== "") ? (
            <SettingResetButton
              ariaLabel={gt`Reset Treehouse binary path to default`}
              onClick={() => updateSettings({ treehouseBinaryPath: "" })}
            />
          ) : null
        }
        control={
          <DraftInput
            size="sm"
            className="w-full sm:w-72"
            value={mixedTreehouseBinaryPath ? "" : settings.treehouseBinaryPath}
            onCommit={(next) => updateSettings({ treehouseBinaryPath: next })}
            placeholder={
              mixedTreehouseBinaryPath
                ? gt({ context: "values differ across targets" })`Mixed`
                : gt`Host PATH`
            }
            disabled={!supportsTreehouse}
            spellCheck={false}
            aria-label={gt`Treehouse binary path`}
          />
        }
      />
    </>
  );
}

function StartFromRemoteRow() {
  const gt = useGT();
  const searchableSetting = useSearchableSetting();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  return (
    <SettingsRow
      serverScoped
      settingKeys={["newWorktreesStartFromOrigin"]}
      {...searchableSetting("start-from-origin")}
      description={gt`Uses the latest commit of the base branch’s tracked remote branch, even if its name differs. Otherwise uses the same-named branch on origin. Uses your local branch if that remote branch is missing.`}
      resetAction={
        settings.newWorktreesStartFromOrigin !==
        DEFAULT_UNIFIED_SETTINGS.newWorktreesStartFromOrigin ? (
          <SettingResetButton
            ariaLabel={gt`Reset new worktrees start from remote to default`}
            onClick={() =>
              updateSettings({
                newWorktreesStartFromOrigin: DEFAULT_UNIFIED_SETTINGS.newWorktreesStartFromOrigin,
              })
            }
          />
        ) : null
      }
      control={
        <ScopedSwitch
          settingKeys={["newWorktreesStartFromOrigin"]}
          checked={settings.newWorktreesStartFromOrigin}
          onCheckedChange={(checked) =>
            updateSettings({ newWorktreesStartFromOrigin: Boolean(checked) })
          }
          aria-label={gt`Start new worktrees from remote by default`}
        />
      }
    />
  );
}

export function WorktreesSettingsPanel() {
  const gt = useGT();
  const searchableSetting = useSearchableSetting();
  const { scope } = useSettingsScope();
  const isProjectScope = scope.kind === "project" || scope.kind === "checkout";

  return (
    <SettingsPageContainer>
      <SettingsSection
        id="worktree-creation"
        title={gt({ context: "settings section about creating worktrees" })`Creation`}
      >
        {!isProjectScope && <WorktreesDirectoryRow />}
        {!isProjectScope && <TreehouseRows />}
        <StartFromRemoteRow />
        <AdvancedSettings targetIds={[searchableSetting("worktree-submodules").id]}>
          <WorktreeSubmodulesRow />
        </AdvancedSettings>
      </SettingsSection>
      <SettingsSection id="worktree-branches" title={gt`Branches`}>
        <BranchNamingSettings />
      </SettingsSection>
      <WorktreeCleanupSection />
    </SettingsPageContainer>
  );
}
