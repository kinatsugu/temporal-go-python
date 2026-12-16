package order

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// newEnv は、テスト用のワークフロー環境を作ります。
// タイマーは実時間を待たずに早送りされるので、「24時間待つ」もすぐ終わります。
func newEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, *Inventory) {
	t.Helper()
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	inv := NewInventory()
	env.RegisterWorkflowWithOptions(OrderWorkflow, workflow.RegisterOptions{Name: WorkflowName})
	env.RegisterActivity(&Activities{Inventory: inv})
	return env, inv
}

func smallOrder(id, card string) Order {
	return Order{ID: id, Items: []Item{{SKU: "BOOK-001", Qty: 1}}, Amount: 3000, Card: card}
}

func run(t *testing.T, env *testsuite.TestWorkflowEnvironment, o Order) Result {
	t.Helper()
	env.ExecuteWorkflow(WorkflowName, o)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var res Result
	require.NoError(t, env.GetWorkflowResult(&res))
	return res
}

func TestCompletesSmallOrder(t *testing.T) {
	env, inv := newEnv(t)
	res := run(t, env, smallOrder("o-1", "ok"))

	require.Equal(t, StatusCompleted, res.Status)
	require.Equal(t, "TRK-o-1", res.TrackingID)
	require.Equal(t, "go", res.ChargedBy)
	require.Equal(t, 1, res.PaymentAttempt)
	require.True(t, inv.IsReserved("o-1"))
}

func TestRetriesFlakyPayment(t *testing.T) {
	env, _ := newEnv(t)
	res := run(t, env, smallOrder("o-2", "flaky"))

	require.Equal(t, StatusCompleted, res.Status)
	require.Equal(t, 3, res.PaymentAttempt, "2回失敗して3回目で成功するはず")
}

func TestDeclinedPaymentReleasesInventory(t *testing.T) {
	env, inv := newEnv(t)
	res := run(t, env, smallOrder("o-3", "declined"))

	require.Equal(t, StatusCancelled, res.Status)
	require.Equal(t, "決済が断られました", res.Reason)
	require.False(t, inv.IsReserved("o-3"), "在庫は戻されているはず")
}

func TestInvalidOrderFailsWithoutRetry(t *testing.T) {
	env, _ := newEnv(t)
	o := smallOrder("o-4", "ok")
	o.Items[0].Qty = 0
	env.ExecuteWorkflow(WorkflowName, o)

	require.True(t, env.IsWorkflowCompleted())
	require.ErrorContains(t, env.GetWorkflowError(), ErrTypeInvalidOrder)
}

func bigOrder(id string) Order {
	o := smallOrder(id, "ok")
	o.Amount = 50000
	return o
}

func TestBigOrderWaitsForApproval(t *testing.T) {
	env, _ := newEnv(t)
	// 1時間後（テスト内の時計で）に、状態を確かめてから承認する。
	env.RegisterDelayedCallback(func() {
		v, err := env.QueryWorkflow(QueryStatus)
		require.NoError(t, err)
		var status string
		require.NoError(t, v.Get(&status))
		require.Equal(t, StatusWaitingApproval, status)

		env.SignalWorkflow(SignalApprove, Approval{Approved: true, By: "manager"})
	}, time.Hour)

	res := run(t, env, bigOrder("o-5"))
	require.Equal(t, StatusCompleted, res.Status)
}

func TestBigOrderRejected(t *testing.T) {
	env, inv := newEnv(t)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(SignalApprove, Approval{Approved: false, By: "manager"})
	}, time.Minute)

	res := run(t, env, bigOrder("o-6"))
	require.Equal(t, StatusCancelled, res.Status)
	require.Equal(t, "承認されませんでした: manager", res.Reason)
	require.False(t, inv.IsReserved("o-6"))
}

func TestBigOrderCancelledAfterApprovalTimeout(t *testing.T) {
	env, inv := newEnv(t)
	start := env.Now()

	res := run(t, env, bigOrder("o-7")) // 承認は来ない
	require.Equal(t, StatusCancelled, res.Status)
	require.Equal(t, "承認の期限が切れました", res.Reason)
	require.False(t, inv.IsReserved("o-7"))
	// テスト内の時計は24時間進んだが、実際にはすぐ終わっている。
	require.GreaterOrEqual(t, env.Now().Sub(start), 24*time.Hour)
}
