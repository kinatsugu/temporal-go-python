package order

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// TestReplayRecordedHistory は、本物のサーバーで記録した履歴を、今のコードでもう一度なぞります。
//
// Temporal はワーカーが再起動すると、履歴を最初から再生して「どこまで進んでいたか」を取り戻します。
// そのため、動いている途中のワークフローがあるときにコードの流れを変えると、再生が食い違って止まります。
// このテストは、その食い違い（非決定性エラー）をデプロイ前に見つけるためのものです。
//
// 履歴の作り方: temporal workflow show -w <ID> -o json > testdata/approved_order_history.json
func TestReplayRecordedHistory(t *testing.T) {
	r := worker.NewWorkflowReplayer()
	r.RegisterWorkflowWithOptions(OrderWorkflow, workflow.RegisterOptions{Name: WorkflowName})
	require.NoError(t, r.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/approved_order_history.json"))
}
