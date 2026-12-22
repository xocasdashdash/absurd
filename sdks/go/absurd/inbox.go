package absurd

import (
	"context"
	"encoding/json"
	"fmt"
)

// MessageReceipt identifies a durable send. Retrying the same ID with
// equivalent JSON returns the same sequence with Created set to false.
type MessageReceipt struct {
	Sequence int64 `json:"sequence"`
	Created  bool  `json:"created"`
}

// InboxMessage is the immutable envelope bound to one receive step.
type InboxMessage struct {
	ID       string          `json:"id"`
	Sequence int64           `json:"sequence"`
	Payload  json.RawMessage `json:"payload"`
}

// SendMessage appends to a task's FIFO inbox. Keep messageID stable across
// producer retries. New IDs are accepted only while the target is active.
func (c *Client) SendMessage(ctx context.Context, queueName, taskID, messageID string, payload any) (MessageReceipt, error) {
	queue, err := validateQueueName(queueName)
	if err != nil {
		return MessageReceipt{}, err
	}
	raw, err := marshalJSON(payload)
	if err != nil {
		return MessageReceipt{}, err
	}
	var receipt MessageReceipt
	err = c.db.QueryRowContext(ctx, `select seq, created from absurd.send_message($1,$2,$3,$4)`, queue, taskID, messageID, string(raw)).Scan(&receipt.Sequence, &receipt.Created)
	return receipt, err
}

// ReceiveMessage binds the next message to a stable, task-scoped step.
// Return errors immediately so an empty inbox suspends the current run.
// Replays of the same step always return the original envelope.
func ReceiveMessage(ctx context.Context, stepName string) (InboxMessage, error) {
	task, err := requireTaskContext(ctx)
	if err != nil {
		return InboxMessage{}, err
	}
	raw, ok := task.inbox[stepName]
	if !ok {
		var suspended bool
		var data []byte
		err = task.client.db.QueryRowContext(ctx, `select should_suspend, message
    from absurd.receive_message($1,$2,$3,nullif($4,'')::uuid,$5)`,
			task.queueName, task.taskID, task.claim.runID, task.claim.token, stepName).Scan(&suspended, &data)
		if err != nil {
			return InboxMessage{}, mapTaskStateError(err)
		}
		if suspended {
			return InboxMessage{}, errSuspend
		}
		raw = data
	}
	var message InboxMessage
	if err := json.Unmarshal(raw, &message); err != nil {
		return InboxMessage{}, fmt.Errorf("decode inbox envelope: %w", err)
	}
	return message, nil
}
