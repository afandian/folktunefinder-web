import { deepStrictEqual as assertEquals } from "node:assert/strict";
import { test } from "node:test";
import { CorpusClusters } from "./cluster.ts";

// `entries` holds parent pointers, which aren't always the group's primary,
// so ask findPrimary() for the group of each doc.
function groupsOf(cluster: CorpusClusters, ids: number[]): number[] {
  return ids.map((id) => cluster.findPrimary(id));
}

test("add() leaves a doc paired with itself as a singleton group", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 5);
  assertEquals(cluster.findPrimary(5), 5);
  // No other doc was populated.
  assertEquals(cluster.entries.filter((entry) => entry !== -1).length, 1);
});

test("add() creates a new group for two unseen docs", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 10);
  assertEquals(cluster.findPrimary(5), 5);
  assertEquals(cluster.findPrimary(10), 5);
});

test("add() is order-independent for two unseen docs", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(10, 5);
  assertEquals(cluster.findPrimary(5), 5);
  assertEquals(cluster.findPrimary(10), 5);
});

test("add() attaches a new higher doc to an existing group", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 10);
  cluster.add(5, 20);
  assertEquals(groupsOf(cluster, [5, 10, 20]), [5, 5, 5]);
});

test("add() reassigns the whole group when a smaller doc joins", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 10);
  cluster.add(3, 10); // 3 is new, 10's group rep (5) is bigger than 3.
  assertEquals(groupsOf(cluster, [3, 5, 10]), [3, 3, 3]);
});

test("add() merges two distinct existing groups", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(1, 2); // group A: rep 1
  cluster.add(8, 9); // group B: rep 8
  cluster.add(2, 9); // merge A and B -> rep should be 1
  assertEquals(groupsOf(cluster, [1, 2, 8, 9]), [1, 1, 1, 1]);
});

test("add() is idempotent when docs are already in the same group", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(1, 2);
  cluster.add(2, 3);
  const before = cluster.entries.slice();
  cluster.add(1, 3);
  assertEquals(cluster.entries, before);
});

test("add() handles DocId 0 correctly (falsy but valid)", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(0, 5);
  assertEquals(cluster.findPrimary(0), 0);
  assertEquals(cluster.findPrimary(5), 0);

  cluster.add(0, 10);
  assertEquals(cluster.findPrimary(10), 0);
});

test("add() chains transitively across multiple merges", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(4, 7);
  cluster.add(7, 2);
  cluster.add(2, 9);
  assertEquals(groupsOf(cluster, [2, 4, 7, 9]), [2, 2, 2, 2]);
});
