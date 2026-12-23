package absurd

import "context"

// WorkflowMessage appends to the named workflow in the same transaction
// as start, including when a previous start won the race.
type WorkflowMessage struct {
	ID      string
	Payload any
}

// WorkflowExecution is a snapshot of the task currently bound to an ID.
type WorkflowExecution struct {
	TaskID  string
	RunID   string
	Attempt int
	State   TaskResultState
}

// LookupWorkflow includes terminal tasks. Missing and cleaned tasks return sql.ErrNoRows.
func (c *Client) LookupWorkflow(ctx context.Context, queueName, workflowID string) (WorkflowExecution, error) {
	var result WorkflowExecution
	err := c.db.QueryRowContext(ctx, `select task_id,run_id,attempt,state from absurd.lookup_workflow($1,$2)`, queueName, workflowID).Scan(&result.TaskID, &result.RunID, &result.Attempt, &result.State)
	return result, err
}

// SendWorkflowMessage resolves a workflow and appends a deduplicated message
// in one database statement. A missing workflow is never started implicitly.
func (c *Client) SendWorkflowMessage(ctx context.Context, queueName, workflowID, messageID string, payload any) (MessageReceipt, error) {
	raw, err := marshalJSON(payload)
	if err != nil {
		return MessageReceipt{}, err
	}
	var receipt MessageReceipt
	err = c.db.QueryRowContext(ctx, `select seq,created from absurd.send_workflow_message($1,$2,$3,$4)`, queueName, workflowID, messageID, string(raw)).Scan(&receipt.Sequence, &receipt.Created)
	return receipt, err
}
