import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as GlobalFlag from "effect/cli/GlobalFlag";
import * as Digest from "effect/crypto/Digest";
import * as Hex from "effect/encoding/Hex";
import * as ServerConfig from "../config.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ServerOwnership from "../serverOwnership.ts";
import * as TreehouseLeases from "../workspace/treehouseLeases.ts";
import { projectLocationFlags, resolveCliAuthConfig } from "./config.ts";

const decodeStatus = Schema.decodeEffect(
  Schema.fromJsonString(
    Schema.Array(
      Schema.Struct({
        path: Schema.String,
        status: Schema.String,
        lease_id: Schema.optional(Schema.String),
        lease_holder: Schema.optional(Schema.String),
        leased_at: Schema.optional(Schema.NullOr(Schema.String)),
        processes: Schema.Array(Schema.Unknown),
      }),
    ),
  ),
);

export interface RepairTreehouseOptions {
  readonly path: string;
  readonly leaseId: string;
  readonly threadId: string;
  readonly branch: string;
  readonly head: string;
  readonly missingSha256: string;
}

export const repairTreehouse = Effect.fn("repairTreehouse")(function* (
  input: RepairTreehouseOptions,
) {
  const config = yield* ServerConfig.ServerConfig;
  const leases = yield* TreehouseLeases.TreehouseLeaseStore;
  const runner = yield* ProcessRunner.ProcessRunner;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const digest = yield* Digest.Digest;
  const env = yield* HostProcess.Environment;
  const refuse = (message: string) =>
    Effect.fail(
      new TreehouseLeases.TreehouseLeaseError({
        path: input.path,
        reason: "repair-blocked",
        detail: message,
      }),
    );
  if (
    (yield* HostProcess.isWindows) ||
    (yield* fs.realPath(input.path)) !== input.path ||
    [
      "GIT_DIR",
      "GIT_WORK_TREE",
      "GIT_COMMON_DIR",
      "GIT_INDEX_FILE",
      "GIT_OBJECT_DIRECTORY",
      "GIT_CONFIG_PARAMETERS",
    ].some((key) => env[key] !== undefined)
  )
    return yield* refuse("Use a canonical POSIX checkout with no Git overrides.");
  yield* ServerOwnership.acquireServerOwnership(config.serverRuntimeStatePath);
  const run = Effect.fn("repairTreehouse.run")(function* (command: ProcessRunner.ProcessRunInput) {
    const result = yield* runner.run({
      ...command,
      timeout: "5 minutes",
      maxOutputBytes: 64 * 1024 * 1024,
    });
    if (
      result.code !== 0 ||
      result.stdoutInvalidUtf8 ||
      result.stdoutTruncated ||
      result.stderr !== ""
    )
      return yield* refuse(
        `${command.command} could not complete cleanly. Inspect the checkout before retrying.`,
      );
    return result.stdout;
  });
  const git = (args: string[], stdin?: string) =>
    run({
      command: "git",
      cwd: input.path,
      env: { GIT_CONFIG_COUNT: "0" },
      stdin,
      args: [
        "--no-optional-locks",
        "--no-replace-objects",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.hooksPath=/dev/null",
        ...args,
      ],
    });
  return yield* leases.repairInterruptedCleanup({
    ...input,
    restore: Effect.fn("repairTreehouse.restore")(function* (record) {
      const { release, lease } = record;
      const inspect = Effect.fn("repairTreehouse.inspect")(function* () {
        const slots = yield* decodeStatus(
          yield* run({
            command: record.binary,
            cwd: release.projectPath,
            args: ["status", "--json"],
            stdin: "",
            env: { TREEHOUSE_NO_UPDATE_CHECK: "1" },
          }),
        );
        const matches = slots.filter((slot) => slot.path === input.path);
        const slot = matches[0];
        if (
          matches.length !== 1 ||
          !slot ||
          slot.status !== "leased" ||
          slot.processes.length !== 0 ||
          slot.lease_id !== input.leaseId ||
          slot.lease_holder !== lease.lease_holder ||
          slot.leased_at !== lease.leased_at
        )
          return yield* refuse("The allocator did not confirm an idle, matching lease.");
        const admin = (yield* git(["rev-parse", "--absolute-git-dir"])).trimEnd();
        if (
          release.branch !== input.branch ||
          release.headSha !== input.head ||
          (yield* git(["symbolic-ref", "HEAD"])) !== `refs/heads/${input.branch}\n` ||
          (yield* git(["rev-parse", "HEAD"])) !== `${input.head}\n` ||
          (yield* git(["rev-parse", "--show-toplevel"])) !== `${input.path}\n` ||
          (yield* git(["rev-parse", "--path-format=absolute", "--git-common-dir"])) !==
            `${release.repository}\n` ||
          path.dirname(admin) !== path.join(release.repository, "worktrees") ||
          (yield* fs.realPath(admin)) !== admin ||
          (yield* fs.readFileString(path.join(admin, "gitdir"))).trimEnd() !==
            path.join(input.path, ".git") ||
          (yield* fs.realPath(path.join(input.path, ".git"))) !== path.join(input.path, ".git")
        )
          return yield* refuse("The linked checkout, branch or HEAD changed.");
        const pending = [
          "index.lock",
          "HEAD.lock",
          "MERGE_HEAD",
          "CHERRY_PICK_HEAD",
          "REVERT_HEAD",
          "rebase-apply",
          "rebase-merge",
          "sequencer",
        ];
        if ((yield* fs.readDirectory(admin)).some((name) => pending.includes(name)))
          return yield* refuse("A Git operation is in progress.");
        yield* git(["diff-index", "--cached", "--quiet", "--ignore-submodules=none", "HEAD", "--"]);
        const tracked = yield* git(["ls-files", "-v", "--stage", "-z"]);
        if (
          tracked
            .split("\0")
            .some((entry) => entry !== "" && !/^H (100644|100755|120000) [a-f0-9]+ 0\t/.test(entry))
        )
          return yield* refuse("Cannot verify all index entries as ordinary tracked files.");
        const status = yield* git([
          "status",
          "--porcelain=v1",
          "-z",
          "--untracked-files=normal",
          "--ignore-submodules=none",
        ]);
        const missing: string[] = [];
        for (const entry of status.split("\0")) {
          if (!entry) continue;
          if (!entry.startsWith(" D "))
            return yield* refuse("Changes other than missing tracked files are present.");
          missing.push(entry.slice(3));
        }
        return missing;
      });
      const missing = yield* inspect();
      const list = missing.map((name) => `${name}\0`).join("");
      const hash = Hex.encode(yield* digest.digest(Digest.sha256, new TextEncoder().encode(list)));
      if (input.missingSha256 !== hash)
        return yield* refuse("The missing file list does not match the reviewed digest.");
      // No --force: checkout-index refuses existing files, even if one appeared after inspection.
      if (list) yield* git(["checkout-index", "-z", "--stdin"], list);
      if ((yield* inspect()).length !== 0) return yield* refuse("Restoration is incomplete.");
      return missing.length;
    }),
  });
}, Effect.scoped);

export const repairTreehouseCommand = Command.make("repair-treehouse", {
  ...projectLocationFlags,
  path: Flag.String("path"),
  leaseId: Flag.String("lease-id"),
  threadId: Flag.String("thread-id"),
  branch: Flag.String("branch"),
  head: Flag.String("head"),
  missingSha256: Flag.String("missing-sha256").pipe(
    Flag.withDescription("SHA-256 of reviewed git ls-files --deleted -z output."),
  ),
}).pipe(
  Command.withDescription(
    "With T3 stopped, restore only missing tracked files in an interrupted Treehouse checkout and protect it from expiry.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const config = yield* resolveCliAuthConfig(flags, yield* GlobalFlag.LogLevel, {
        prepareDirectories: false,
      });
      const count = yield* repairTreehouse(flags).pipe(
        Effect.provide(
          Layer.merge(TreehouseLeases.layer, ProcessRunner.layer).pipe(
            Layer.provideMerge(ServerConfig.layer(config)),
          ),
        ),
      );
      yield* Console.log(
        `Restored ${count} tracked files. This lease now requires explicit return.`,
      );
    }),
  ),
);
