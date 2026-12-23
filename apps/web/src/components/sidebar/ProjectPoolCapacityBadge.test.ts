import { describe, expect, it } from "vite-plus/test";
import { poolCapacityBadgeState } from "./ProjectPoolCapacityBadge";

describe("poolCapacityBadgeState", () => {
  it("reports attention count and destructive tone for stranded or quarantined leases", () => {
    expect(
      poolCapacityBadgeState({
        pool: "/home/.treehouse/code",
        max_trees: 80,
        total: 42,
        leased: 42,
        unleased: 0,
        unallocated: 38,
        quarantined: 2,
        stranded: 3,
      }),
    ).toEqual({
      label: "42/80 (!5)",
      attentionCount: 5,
      stranded: 3,
      quarantined: 2,
      tone: "destructive",
    });
  });

  it("uses warning tone when leased reaches 85% and destructive tone when full", () => {
    expect(
      poolCapacityBadgeState({
        pool: "/home/.treehouse/code",
        max_trees: 80,
        total: 68,
        leased: 68,
        unleased: 0,
        unallocated: 12,
      }),
    ).toMatchObject({ label: "68/80", attentionCount: 0, tone: "warning" });

    expect(
      poolCapacityBadgeState({
        pool: "/home/.treehouse/code",
        max_trees: 80,
        total: 80,
        leased: 80,
        unleased: 0,
        unallocated: 0,
      }),
    ).toMatchObject({ label: "80/80", attentionCount: 0, tone: "destructive" });
  });

  it("keeps muted tone and omits attention suffix for healthy headroom", () => {
    expect(
      poolCapacityBadgeState({
        pool: "/home/.treehouse/code",
        max_trees: 80,
        total: 12,
        leased: 12,
        unleased: 0,
        unallocated: 68,
        quarantined: 0,
      }),
    ).toEqual({
      label: "12/80",
      attentionCount: 0,
      stranded: 0,
      quarantined: 0,
      tone: "muted",
    });
  });
});
