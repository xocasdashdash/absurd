package absurdtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/xocasdashdash/absurd/sdks/go/absurd"
)

func TestChildJoinsWithOneWorker(t *testing.T) {
	ctx := context.Background()
	queue := randomQueueName("go_child")
	c := newTestClient(t, queue)
	spawned := 0
	c.MustRegister(absurd.Task("child", func(context.Context, map[string]any) (int, error) {
		spawned++
		return 42, nil
	}))
	c.MustRegister(absurd.Task("parent", func(ctx context.Context, _ map[string]any) (int, error) {
		child, err := absurd.SpawnChild(ctx, "one", "child", nil)
		if err != nil {
			return 0, err
		}
		snapshot, err := absurd.AwaitChild(ctx, child.TaskID)
		if err != nil {
			return 0, err
		}
		if child.Created || snapshot.State != absurd.TaskCompleted {
			return 0, fmt.Errorf("unexpected replay: %+v %+v", child, snapshot)
		}
		var result int
		err = snapshot.DecodeResult(&result)
		return result, err
	}))
	parent, err := c.Spawn(ctx, "parent", nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := c.WorkBatch(ctx); err != nil {
			t.Fatal(err)
		}
	}
	result, err := c.AwaitTaskResult(ctx, queue, parent.TaskID, absurd.AwaitTaskResultOptions{Timeout: time.Second})
	if err != nil || string(result.Result) != "42" || spawned != 1 {
		t.Fatalf("result=%+v err=%v child executions=%d", result, err, spawned)
	}
}
