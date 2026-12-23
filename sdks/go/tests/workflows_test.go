package absurdtest

import (
	"context"
	"testing"
	"time"

	"github.com/xocasdashdash/absurd/sdks/go/absurd"
)

func TestWorkflowIdentity(t *testing.T) {
	ctx := context.Background()
	q := randomQueueName("go_ids")
	c := newTestClient(t, q)
	c.MustRegister(absurd.Task("subscription", func(ctx context.Context, _ map[string]any) (string, error) {
		for _, step := range []string{"a", "b"} {
			if _, err := absurd.ReceiveMessage(ctx, step); err != nil {
				return "", err
			}
		}
		return absurd.MustTaskContext(ctx).WorkflowID(), nil
	}))
	opts := absurd.SpawnOptions{WorkflowID: "acme", StartMessage: &absurd.WorkflowMessage{ID: "first", Payload: nil}}
	first, err := c.Spawn(ctx, "subscription", nil, opts)
	if err != nil || !first.Created {
		t.Fatalf("first: %+v %v", first, err)
	}
	if err = c.WorkBatch(ctx); err != nil {
		t.Fatal(err)
	}
	duplicate, err := c.Spawn(ctx, "subscription", nil, opts)
	if err != nil || duplicate.Created || duplicate.TaskID != first.TaskID {
		t.Fatalf("duplicate: %+v %v", duplicate, err)
	}
	found, err := c.LookupWorkflow(ctx, q, "acme")
	if err != nil || found.State != absurd.TaskSleeping || found.TaskID != first.TaskID {
		t.Fatalf("lookup: %+v %v", found, err)
	}
	receipt, err := c.SendWorkflowMessage(ctx, q, "acme", "second", true)
	if err != nil || receipt.Sequence != 2 {
		t.Fatalf("send: %+v %v", receipt, err)
	}
	if err = c.WorkBatch(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := c.AwaitTaskResult(ctx, q, first.TaskID, absurd.AwaitTaskResultOptions{Timeout: time.Second})
	if err != nil || string(result.Result) != `"acme"` {
		t.Fatalf("result: %+v %v", result, err)
	}
}
