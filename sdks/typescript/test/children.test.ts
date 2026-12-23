import assert from "node:assert/strict";
import { test } from "node:test";
import { createTestAbsurd, randomName } from "./setup.ts";
import { LostClaimError, type SpawnResult } from "../src/index.ts";

for (const state of ["completed", "failed", "cancelled"]) {
  test("child replay after cleanup: " + state, async (t) => {
    const {
      absurd: app,
      pool,
      queueName,
    } = await createTestAbsurd(randomName("child"));
    const links: SpawnResult[] = [];
    app.registerTask({ name: "child" }, async (_, ctx) => {
      if (state === "failed") throw new Error("child error");
      if (state === "cancelled") await ctx.receiveMessage("never");
      return { value: null };
    });
    app.registerTask({ name: "parent" }, async (_, ctx) => {
      const link = await ctx.spawnChild("one", "child", {}, { maxAttempts: 1 });
      links.push(link);
      const snapshot = await ctx.awaitChild(link.taskID);
      if (snapshot.state === "completed")
        assert.deepEqual(snapshot.result, { value: null });
      if (snapshot.state === "failed")
        assert.match(JSON.stringify(snapshot.failure), /child error/);
      return snapshot.state;
    });
    const { taskID } = await app.spawn("parent", {}, { maxAttempts: 1 });
    await app.workBatch("w", 60, 1);
    assert.equal((await app.fetchTaskResult(taskID))?.state, "sleeping");
    await app.workBatch("w", 60, 1);
    if (state === "cancelled") {
      assert.equal(
        (await app.fetchTaskResult(links[0].taskID))?.state,
        "sleeping",
      );
      await app.cancelTask(links[0].taskID);
    }
    const { rows } = await pool.query(
      "select absurd.cleanup_tasks($1,0) as removed",
      [queueName],
    );
    assert.equal(rows[0].removed, 1);
    const spy = t.mock.method(pool, "query");
    await app.workBatch("w", 60, 1);
    assert.equal(
      spy.mock.calls.some((c) =>
        /absurd\.(spawn_child|await_child)/.test(String(c.arguments[0])),
      ),
      false,
    );
    assert.deepEqual(links, [
      { ...links[0], created: true },
      { ...links[0], created: false },
    ]);
    assert.deepEqual(await app.fetchTaskResult(taskID), {
      state: "completed",
      result: state,
    });
  });
}

test("child mutations reject stale claims and other queues", async () => {
  const { absurd: app } = await createTestAbsurd(randomName("fence"));
  let checked = false;
  app.registerTask({ name: "parent" }, async (_, ctx) => {
    const foreign = { queue: "other", maxAttempts: 1 };
    await assert.rejects(
      ctx.spawnChild("wrong", "child", {}, foreign),
      /parent/,
    );
    const child = await ctx.spawnChild("one", "child", {});
    await app.cancelTask(ctx.taskID);
    await assert.rejects(ctx.spawnChild("two", "child", {}), LostClaimError);
    await assert.rejects(ctx.awaitChild(child.taskID), LostClaimError);
    checked = true;
  });
  await app.spawn("parent", {});
  await app.workBatch("w", 60, 1);
  assert.ok(checked);
});
