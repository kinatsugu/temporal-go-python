// Package sfnorder は、go/order と同じ注文処理を AWS Step Functions で組み直したものです。
//
// 流れ（どの順番で何をするか）は order.asl.json に Amazon States Language で書きます。
// 各ステップは SQS に「仕事」を置いて、ワーカー（worker.go）が結果を返すまで待ちます
// （.waitForTaskToken という呼び方）。Temporal のアクティビティとワーカーの関係に近い形です。
//
// AWS の代わりに、手元で動く AWS Emulator を相手にテストします（sfnorder_test.go）。
package sfnorder

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/kinatsugu/temporal-go-python/go/order"
)

//go:embed order.asl.json
var definitionTemplate string

// Clients は使う AWS のクライアントをまとめたものです。
type Clients struct {
	SFN *sfn.Client
	SQS *sqs.Client
	IAM *iam.Client
}

// NewClients は aws.Config からクライアントを作ります。
// AWS_ENDPOINT_URL を設定しておけば、AWS の代わりにエミュレーターにつながります。
func NewClients(cfg aws.Config) Clients {
	return Clients{SFN: sfn.NewFromConfig(cfg), SQS: sqs.NewFromConfig(cfg), IAM: iam.NewFromConfig(cfg)}
}

// Stack は Deploy で作ったものの一覧です。
type Stack struct {
	StateMachineArn  string
	TaskQueueURL     string // ワーカーが仕事を受け取るキュー
	ApprovalQueueURL string // 承認の依頼が届くキュー（人の代わりにテストが読む）
}

// DeployOptions は Deploy の設定です。
type DeployOptions struct {
	Name string // 作るものの名前の頭に付ける
	// ワーカーが受け取ってから返事をしないまま、この時間がたつと、仕事がキューに戻って別のワーカーに渡る。
	VisibilityTimeout time.Duration
}

// Deploy は、キュー2つ・ステートマシンが使うIAMロール・ステートマシンを作ります。
func Deploy(ctx context.Context, c Clients, opt DeployOptions) (Stack, error) {
	vis := fmt.Sprint(int(opt.VisibilityTimeout.Seconds()))
	tasks, err := c.SQS.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName:  aws.String(opt.Name + "-tasks"),
		Attributes: map[string]string{string(sqstypes.QueueAttributeNameVisibilityTimeout): vis},
	})
	if err != nil {
		return Stack{}, fmt.Errorf("タスク用キューを作れません: %w", err)
	}
	approvals, err := c.SQS.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(opt.Name + "-approvals")})
	if err != nil {
		return Stack{}, fmt.Errorf("承認用キューを作れません: %w", err)
	}

	roleArn, err := createRole(ctx, c.IAM, opt.Name+"-sfn")
	if err != nil {
		return Stack{}, err
	}

	def := strings.NewReplacer(
		"${TaskQueueUrl}", *tasks.QueueUrl,
		"${ApprovalQueueUrl}", *approvals.QueueUrl,
	).Replace(definitionTemplate)
	sm, err := c.SFN.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{
		Name:       aws.String(opt.Name),
		Definition: aws.String(def),
		RoleArn:    aws.String(roleArn),
		Type:       sfntypes.StateMachineTypeStandard,
	})
	if err != nil {
		return Stack{}, fmt.Errorf("ステートマシンを作れません: %w", err)
	}
	return Stack{
		StateMachineArn:  *sm.StateMachineArn,
		TaskQueueURL:     *tasks.QueueUrl,
		ApprovalQueueURL: *approvals.QueueUrl,
	}, nil
}

// createRole は、Step Functions が引き受けられて、SQS に送ることだけを許すロールを作ります。
// 本物の AWS と同じく、エミュレーターもこの権限がないとタスクを失敗させます。
func createRole(ctx context.Context, c *iam.Client, name string) (string, error) {
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"states.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	role, err := c.CreateRole(ctx, &iam.CreateRoleInput{RoleName: aws.String(name), AssumeRolePolicyDocument: aws.String(trust)})
	if err != nil {
		return "", fmt.Errorf("IAMロールを作れません: %w", err)
	}
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:SendMessage","Resource":"*"}]}`
	if _, err := c.PutRolePolicy(ctx, &iam.PutRolePolicyInput{
		RoleName: aws.String(name), PolicyName: aws.String("send-to-sqs"), PolicyDocument: aws.String(policy),
	}); err != nil {
		return "", fmt.Errorf("IAMロールに権限を付けられません: %w", err)
	}
	return *role.Role.Arn, nil
}

// Start は注文の処理を始めて、実行のARNを返します。
// 承認の期限を指定しなかったときは、Temporal 版と同じ24時間にします。
func Start(ctx context.Context, c Clients, s Stack, o order.Order) (string, error) {
	if o.ApprovalTimeoutSeconds <= 0 {
		o.ApprovalTimeoutSeconds = order.DefaultApprovalTimeoutSeconds
	}
	in, err := json.Marshal(o)
	if err != nil {
		return "", err
	}
	out, err := c.SFN.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: aws.String(s.StateMachineArn),
		Name:            aws.String(o.ID),
		Input:           aws.String(string(in)),
	})
	if err != nil {
		return "", err
	}
	return *out.ExecutionArn, nil
}

// ErrExecutionFailed は、実行が結果を返さずに失敗したことを表します。
var ErrExecutionFailed = errors.New("実行が失敗しました")

// Wait は実行が終わるのを待って、結果を返します。
func Wait(ctx context.Context, c Clients, executionArn string) (order.Result, error) {
	for {
		d, err := c.SFN.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: aws.String(executionArn)})
		if err != nil {
			return order.Result{}, err
		}
		switch d.Status {
		case sfntypes.ExecutionStatusRunning, sfntypes.ExecutionStatusPendingRedrive:
			select {
			case <-ctx.Done():
				return order.Result{}, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		case sfntypes.ExecutionStatusSucceeded:
			var r order.Result
			err := json.Unmarshal([]byte(aws.ToString(d.Output)), &r)
			return r, err
		default:
			return order.Result{}, fmt.Errorf("%w: %s %s %s", ErrExecutionFailed, d.Status, aws.ToString(d.Error), aws.ToString(d.Cause))
		}
	}
}

// History は実行の履歴から、各イベントの種類を順に返します（テストで回数を数えるのに使う）。
func History(ctx context.Context, c Clients, executionArn string) ([]sfntypes.HistoryEvent, error) {
	var events []sfntypes.HistoryEvent
	p := sfn.NewGetExecutionHistoryPaginator(c.SFN, &sfn.GetExecutionHistoryInput{ExecutionArn: aws.String(executionArn)})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		events = append(events, page.Events...)
	}
	return events, nil
}
