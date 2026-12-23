package absurd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// SpawnChild atomically spawns a same-queue child and records the relationship.
// Use one stable step name per logical child. Reusing the name returns the
// original spawn identity, including after child cleanup. A child cannot share
// an application idempotency key with another task.
func SpawnChild(ctx context.Context, stepName, taskName string, params any, options ...SpawnOptions) (SpawnResult, error) {
	parent, err := requireTaskContext(ctx)
	if err != nil {
		return SpawnResult{}, err
	}
	opts := first(options)
	if opts.IdempotencyKey != "" || opts.WorkflowID != "" || opts.StartMessage != nil {
		return SpawnResult{}, errors.New("absurd: child identity is scoped to the parent and step")
	}
	if opts.QueueName != "" && opts.QueueName != parent.queueName {
		return SpawnResult{}, fmt.Errorf("child must use parent queue %q", parent.queueName)
	}
	if existing, ok := parent.children[stepName]; ok {
		return existing, nil
	}
	opts.QueueName = parent.queueName
	return parent.client.spawn(ctx, parent.client.db, parent, stepName, taskName, params, opts)
}

// AwaitChild suspends the parent until its child's first terminal transition.
// A failed or cancelled child is a snapshot, not an SDK error. As with Sleep,
// return any error immediately so suspension reaches the worker.
func AwaitChild(ctx context.Context, childID string) (TaskResultSnapshot, error) {
	parent, err := requireTaskContext(ctx)
	if err != nil {
		return TaskResultSnapshot{}, err
	}
	raw, ok := parent.outcomes[childID]
	if !ok {
		var suspended bool
		var data []byte
		err = parent.client.db.QueryRowContext(ctx, `SELECT should_suspend, outcome
            FROM absurd.await_child($1,$2,$3,nullif($4,'')::uuid,$5)`,
			parent.queueName, parent.taskID, parent.claim.runID, parent.claim.token, childID).Scan(&suspended, &data)
		if err != nil {
			return TaskResultSnapshot{}, mapTaskStateError(err)
		}
		if suspended {
			return TaskResultSnapshot{}, errSuspend
		}
		raw = data
	}
	var snapshot TaskResultSnapshot
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return TaskResultSnapshot{}, fmt.Errorf("decode child outcome: %w", err)
	}
	switch snapshot.State {
	case TaskCompleted:
		snapshot.Failure = nil
	case TaskFailed:
		snapshot.Result = nil
	case TaskCancelled:
		snapshot.Result, snapshot.Failure = nil, nil
	default:
		return TaskResultSnapshot{}, fmt.Errorf("invalid child outcome %q", snapshot.State)
	}
	return snapshot, nil
}
