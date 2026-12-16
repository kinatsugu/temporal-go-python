# Temporal 早見表（Go / Python）

このリポジトリのコードから、同じことをする書き方を並べました。
Go は `go.temporal.io/sdk` v1.53、Python は `temporalio` 1.38 です。

## 定義と登録

| やりたいこと | Go | Python |
| --- | --- | --- |
| ワークフローを定義する | `func OrderWorkflow(ctx workflow.Context, o Order) (Result, error)` | `@workflow.defn` を付けたクラスに、`@workflow.run` の `async def run(self, order: Order) -> Result` |
| アクティビティを定義する | 構造体のメソッド `func (a *Activities) ChargePayment(ctx context.Context, o Order) (PaymentReceipt, error)` | `@activity.defn` を付けた `async def`（クラスのメソッドでもよい） |
| 登録名を言語間でそろえる | `RegisterWorkflowWithOptions(..., workflow.RegisterOptions{Name: "OrderWorkflow"})`。アクティビティはメソッド名がそのまま名前になる | `@workflow.defn(name="OrderWorkflow")`、`@activity.defn(name="ChargePayment")` |
| データの形をそろえる | 構造体に `json:"payment_task_queue"` タグ | `@dataclass` のフィールド名を `payment_task_queue` にする |
| ワーカーを起動する | `w := worker.New(c, "orders-go", worker.Options{})` → `w.Run(worker.InterruptCh())` | `Worker(client, task_queue="orders-py", workflows=[...], activities=[...])` → `await worker.run()` |
| サーバーにつなぐ | `client.Dial(client.Options{HostPort: "localhost:7233"})` | `await Client.connect("localhost:7233")` |

## ワークフローの中で

| やりたいこと | Go | Python |
| --- | --- | --- |
| アクティビティを呼ぶ | `workflow.ExecuteActivity(ctx, a.ChargePayment, o).Get(ctx, &receipt)` | `await workflow.execute_activity_method(OrderActivities.charge_payment, order, ...)` |
| タイムアウトとリトライ | `workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: ..., RetryPolicy: &temporal.RetryPolicy{...}})` | 呼ぶたびに `start_to_close_timeout=..., retry_policy=RetryPolicy(...)` |
| 別のタスクキューで動かす（言語をまたぐ） | `workflow.WithTaskQueue(ctx, "orders-py")` | `execute_activity_method(..., task_queue="orders-go")` |
| シグナルを受け取る | `workflow.GetSignalChannel(ctx, "approve").Receive(ctx, &approval)` | `@workflow.signal(name="approve")` を付けたメソッド |
| クエリに答える | `workflow.SetQueryHandler(ctx, "status", func() (string, error) {...})` | `@workflow.query(name="status")` を付けたメソッド |
| シグナルかタイマーの早い方を待つ | `workflow.NewSelector(ctx)` に `AddReceive` と `AddFuture(workflow.NewTimer(...))` → `Select` | `await workflow.wait_condition(lambda: ..., timeout=...)`。期限切れは `TimeoutError` |
| 失敗の種類を見分ける | `errors.As(err, &appErr)` して `appErr.Type()` | `except ActivityError as err:` して `err.cause.type` |
| 取り消されても後片付けを走らせる | `workflow.NewDisconnectedContext(ctx)` で作ったコンテキストでアクティビティを呼ぶ | `asyncio.CancelledError` を捕まえてから後片付けのアクティビティを呼ぶ |
| 現在時刻・待つ | `workflow.Now(ctx)`、`workflow.Sleep(ctx, d)` | `workflow.now()`、`await workflow.sleep(d)`（`asyncio.sleep` も可） |
| 並行に動かす | `workflow.Go(ctx, func(ctx workflow.Context) {...})` | `asyncio.gather(...)` など（サンドボックス内で決定的に動く） |
| ログ | `workflow.GetLogger(ctx)` | `workflow.logger` |
| 決定性を守る仕組み | 実行時には止めない。静的解析 `workflowcheck` を使う | サンドボックスが危ない呼び出しを止める。外のモジュールは `workflow.unsafe.imports_passed_through()` で読む |

## アクティビティの中で

| やりたいこと | Go | Python |
| --- | --- | --- |
| リトライさせる失敗 | ふつうの `error` を返す | ふつうの例外を投げる |
| リトライさせない失敗 | `temporal.NewNonRetryableApplicationError(msg, "PaymentDeclined", nil)` | `raise ApplicationError(msg, type="PaymentDeclined", non_retryable=True)` |
| 何回目の試行か | `activity.GetInfo(ctx).Attempt` | `activity.info().attempt` |
| ログ | `activity.GetLogger(ctx)` | `activity.logger` |

## 外から操作する

| やりたいこと | Go | Python | CLI |
| --- | --- | --- | --- |
| 開始する | `c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: ..., TaskQueue: ...}, "OrderWorkflow", in)` | `await client.start_workflow(OrderWorkflow.run, order, id=..., task_queue=...)` | `temporal workflow start` |
| 結果を待つ | `run.Get(ctx, &res)` | `await handle.result()` | `temporal workflow result -w <ID>` |
| シグナルを送る | `c.SignalWorkflow(ctx, id, "", "approve", Approval{...})` | `await handle.signal(OrderWorkflow.approve, Approval(...))` | `temporal workflow signal -w <ID> --name approve --input '{...}'` |
| クエリする | `c.QueryWorkflow(ctx, id, "", "status")` | `await handle.query(OrderWorkflow.status)` | `temporal workflow query -w <ID> --type status` |
| 履歴を保存する | | | `temporal workflow show -w <ID> -o json > history.json` |

## テスト

| やりたいこと | Go | Python |
| --- | --- | --- |
| テスト環境を作る | `var s testsuite.WorkflowTestSuite; env := s.NewTestWorkflowEnvironment()` | `await WorkflowEnvironment.start_time_skipping()` |
| 時間の早送り | 自動（タイマーはすぐ発火する） | 結果を待つ間は自動。`await env.sleep(timedelta(hours=1))` で明示的にも進められる |
| 途中でシグナルを送る | `env.RegisterDelayedCallback(func() { env.SignalWorkflow(...) }, time.Hour)` | `handle = await env.client.start_workflow(...)` → `await handle.signal(...)` |
| 途中でクエリする | コールバックの中で `env.QueryWorkflow("status")` | `await handle.query(OrderWorkflow.status)` |
| 結果を受け取る | `env.ExecuteWorkflow(...)` → `env.GetWorkflowResult(&res)` | `await env.client.execute_workflow(...)` |
| アクティビティを差し替える | `env.OnActivity(a.ChargePayment, ...).Return(...)` | 同じ `name=` の別の関数をワーカーに登録する |
| リプレイテスト | `worker.NewWorkflowReplayer()` → `ReplayWorkflowHistoryFromJSONFile(nil, path)` | `await Replayer(workflows=[...]).replay_workflow(WorkflowHistory.from_json(id, text))` |
