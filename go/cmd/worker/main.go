// worker は、注文ワークフローとアクティビティを実行するGoのワーカーです。
//
//	go run ./cmd/worker                 # orders-go キューを受け持つ
//	go run ./cmd/worker -ship-delay 5s  # 発送を遅くして、途中で止めるデモに使う
package main

import (
	"flag"
	"log"
	"os"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kinatsugu/temporal-go-python/go/order"
)

func main() {
	taskQueue := flag.String("task-queue", order.TaskQueueGo, "受け持つタスクキュー")
	shipDelay := flag.Duration("ship-delay", 0, "発送にかかる時間のまね")
	flag.Parse()

	c, err := client.Dial(client.Options{HostPort: hostPort()})
	if err != nil {
		log.Fatalln("Temporalに接続できません:", err)
	}
	defer c.Close()

	w := worker.New(c, *taskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(order.OrderWorkflow, workflow.RegisterOptions{Name: order.WorkflowName})
	w.RegisterActivity(&order.Activities{Inventory: order.NewInventory(), ShipDelay: *shipDelay})

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("ワーカーが止まりました:", err)
	}
}

func hostPort() string {
	if v := os.Getenv("TEMPORAL_ADDRESS"); v != "" {
		return v
	}
	return client.DefaultHostPort
}
