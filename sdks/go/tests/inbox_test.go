package absurdtest

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/xocasdashdash/absurd/sdks/go/absurd"
)

func TestInboxReplayWithOneWorker(t *testing.T) {
	ctx := context.Background()
	queue := randomQueueName("go_inbox")
	c := newTestClient(t, queue)
	c.MustRegister(absurd.Task("recipient", func(ctx context.Context, _ map[string]any) (string, error) {
		first, err := absurd.ReceiveMessage(ctx, "first")
		if err != nil {
			return "", err
		}
		if first.ID != "one" || first.Sequence != 1 || string(first.Payload) != "null" {
			return "", fmt.Errorf("unexpected first message %+v", first)
		}
		second, err := absurd.ReceiveMessage(ctx, "second")
		if err != nil {
			return "", err
		}
		if second.ID != "two" || second.Sequence != 2 {
			return "", fmt.Errorf("unexpected second message %+v", second)
		}
		return string(second.Payload), nil
	}))
	task, err := c.Spawn(ctx, "recipient", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.WorkBatch(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		receipt, err := c.SendMessage(ctx, queue, task.TaskID, "one", nil)
		if err != nil || receipt.Sequence != 1 || receipt.Created != (i == 0) {
			t.Fatalf("send: %+v %v", receipt, err)
		}
	}
	if err = c.WorkBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = c.SendMessage(ctx, queue, task.TaskID, "two", json.RawMessage("9007199254740993")); err != nil {
		t.Fatal(err)
	}
	if err = c.WorkBatch(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := c.AwaitTaskResult(ctx, queue, task.TaskID, absurd.AwaitTaskResultOptions{Timeout: time.Second})
	if err != nil || string(result.Result) != `"9007199254740993"` {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}
