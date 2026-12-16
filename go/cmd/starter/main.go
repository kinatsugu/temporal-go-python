// starter は、注文ワークフローを1つ開始して、結果をJSONで表示します。
//
//	go run ./cmd/starter -id o-1 -amount 3000
//	go run ./cmd/starter -id o-2 -amount 3000 -card flaky
//	go run ./cmd/starter -id o-3 -amount 3000 -payment-queue orders-py  # 決済だけPythonに任せる
//	go run ./cmd/starter -id o-4 -amount 50000 -wait=false              # 承認待ちのまま終わる
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"

	"go.temporal.io/sdk/client"

	"github.com/kinatsugu/temporal-go-python/go/order"
)

func main() {
	id := flag.String("id", "order-1", "注文ID（ワークフローIDにも使う）")
	amount := flag.Int("amount", 3000, "金額（円）")
	card := flag.String("card", "ok", "ok / flaky / declined")
	approvalTimeout := flag.Int("approval-timeout", 0, "承認待ちの期限（秒）。0なら24時間")
	paymentQueue := flag.String("payment-queue", "", "決済だけ別のタスクキューで動かす（例: orders-py）")
	taskQueue := flag.String("task-queue", order.TaskQueueGo, "ワークフローを動かすタスクキュー")
	wait := flag.Bool("wait", true, "結果が出るまで待つ")
	flag.Parse()

	hostPort := os.Getenv("TEMPORAL_ADDRESS")
	if hostPort == "" {
		hostPort = client.DefaultHostPort
	}
	c, err := client.Dial(client.Options{HostPort: hostPort})
	if err != nil {
		log.Fatalln("Temporalに接続できません:", err)
	}
	defer c.Close()

	in := order.Order{
		ID:                     *id,
		Items:                  []order.Item{{SKU: "BOOK-001", Qty: 1}},
		Amount:                 *amount,
		Card:                   *card,
		ApprovalTimeoutSeconds: *approvalTimeout,
		PaymentTaskQueue:       *paymentQueue,
	}
	ctx := context.Background()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: *id, TaskQueue: *taskQueue}, order.WorkflowName, in)
	if err != nil {
		log.Fatalln("開始できません:", err)
	}
	fmt.Fprintf(os.Stderr, "started workflow_id=%s run_id=%s\n", run.GetID(), run.GetRunID())
	if !*wait {
		return
	}

	var res order.Result
	if err := run.Get(ctx, &res); err != nil {
		log.Fatalln("ワークフローが失敗しました:", err)
	}
	out, _ := json.Marshal(res)
	fmt.Println(string(out))
}
