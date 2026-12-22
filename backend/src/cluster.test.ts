import { assertEquals } from "jsr:@std/assert";
import { CorpusClusters } from "./cluster.ts";

function groupsOf(cluster: CorpusClusters, ids: number[]): number[] {
  return ids.map((id) => cluster.entries.get(id)).filter((id) => id !== undefined);
}

Deno.test("add() is a no-op for a doc paired with itself", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 5);
  assertEquals(cluster.entries.size, 0);
});

Deno.test("add() creates a new group for two unseen docs", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 10);
  assertEquals(cluster.entries.get(5), 5);
  assertEquals(cluster.entries.get(10), 5);
});

Deno.test("add() is order-independent for two unseen docs", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(10, 5);
  assertEquals(cluster.entries.get(5), 5);
  assertEquals(cluster.entries.get(10), 5);
});

Deno.test("add() attaches a new higher doc to an existing group", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 10);
  cluster.add(5, 20);
  assertEquals(groupsOf(cluster, [5, 10, 20]), [5, 5, 5]);
});

Deno.test("add() reassigns the whole group when a smaller doc joins", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(5, 10);
  cluster.add(3, 10); // 3 is new, 10's group rep (5) is bigger than 3.
  assertEquals(groupsOf(cluster, [3, 5, 10]), [3, 3, 3]);
});

Deno.test("add() merges two distinct existing groups", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(1, 2); // group A: rep 1
  cluster.add(8, 9); // group B: rep 8
  cluster.add(2, 9); // merge A and B -> rep should be 1
  assertEquals(groupsOf(cluster, [1, 2, 8, 9]), [1, 1, 1, 1]);
});

Deno.test("add() is idempotent when docs are already in the same group", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(1, 2);
  cluster.add(2, 3);
  const before = new Map(cluster.entries);
  cluster.add(1, 3);
  assertEquals(cluster.entries, before);
});

Deno.test("add() handles DocId 0 correctly (falsy but valid)", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(0, 5);
  assertEquals(cluster.entries.get(0), 0);
  assertEquals(cluster.entries.get(5), 0);

  cluster.add(0, 10);
  assertEquals(cluster.entries.get(10), 0);
});

Deno.test("add() chains transitively across multiple merges", () => {
  const cluster = new CorpusClusters(100);
  cluster.add(4, 7);
  cluster.add(7, 2);
  cluster.add(2, 9);
  assertEquals(groupsOf(cluster, [2, 4, 7, 9]), [2, 2, 2, 2]);
});
