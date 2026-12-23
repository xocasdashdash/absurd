import assert from "node:assert/strict";
import { test } from "./testlib.ts";
import { createTestAbsurd, randomName } from "./setup.ts";

test("workflow identity, atomic send-or-start and inbox replay", async () => {
  const { absurd } = await createTestAbsurd(randomName("identity"));
  absurd.registerTask({ name: "subscription" }, async (_, ctx) => {
    const first = await ctx.receiveMessage("a");
    const second = await ctx.receiveMessage("b");
    return { workflow: ctx.workflowID, first, second };
  });
  assert.equal(await absurd.lookupWorkflow("customer"), null);
  const options = {
    workflowID: "customer",
    startMessage: { id: "m1", payload: null },
  };
  const first = await absurd.spawn("subscription", {}, options);
  assert.equal(first.created, true);
  await absurd.workBatch("worker", 60, 1);
  assert.equal((await absurd.lookupWorkflow("customer"))?.state, "sleeping");
  const duplicate = await absurd.spawn("subscription", {}, options);
  assert.equal(duplicate.created, false);
  assert.equal(duplicate.taskID, first.taskID);
  assert.deepEqual(await absurd.sendMessage(first.taskID, "m1", null), {
    sequence: 1,
    created: false,
  });
  assert.deepEqual(await absurd.sendWorkflowMessage("customer", "m2", 42), {
    sequence: 2,
    created: true,
  });
  await absurd.workBatch("worker", 60, 1);
  assert.deepEqual(await absurd.fetchTaskResult(first.taskID), {
    state: "completed",
    result: {
      workflow: "customer",
      first: { sequence: 1, id: "m1", payload: null },
      second: { sequence: 2, id: "m2", payload: 42 },
    },
  });
  await assert.rejects(
    absurd.spawn("subscription", {}, { startMessage: options.startMessage }),
    /requires workflowID/,
  );
  await assert.rejects(
    absurd.sendWorkflowMessage("customer", "m2", 43),
    /different payload/,
  );
});
