# temporal-go-python

[Temporal](https://temporal.io/) を Go と Python の両方で動かして、「途中で落ちても続きから再開できる」が本当かを確かめたリポジトリです。
同じ注文処理を両方の言語で書き、さらに Go のワークフローから Python の処理を呼ぶ（逆も）ところまで試しました。

- Go SDK `go.temporal.io/sdk` v1.53.0（Go 1.26）
- Python SDK `temporalio` 1.38.0（Python 3.13、uv）
- Temporal CLI v1.10.4（開発用サーバー `temporal server start-dev`）
- Step Functions 版: AWS SDK for Go v2（sfn / sqs v1.55.1）、AWS Emulator（GitHub main `3490203`、2026-12-16）

Go と Python の書き方の対応は [docs/cheatsheet.md](docs/cheatsheet.md) にまとめました。

## Temporal とは

ふつうのプログラムは、途中でサーバーが落ちると「どこまで進んだか」が分からなくなります。
そのため、バッチや注文処理では「状態をDBに書く」「失敗したらリトライ用のキューに積む」「止まったジョブを見張る」といった仕組みを毎回自分で作ることになります。

Temporal はその仕組みを肩代わりしてくれるワークフローエンジンです。
プログラムの各ステップの結果をサーバーが履歴（ヒストリー）として全部記録します。
ワーカー（処理を動かすプロセス）が落ちても、別のワーカーが履歴を最初から読み直して「ここまで終わっていた」を取り戻し、続きから実行します。
ゲームでいえば、1手ごとに自動でセーブされているようなものです。

コードは2種類に分けて書きます。

| 種類 | 役割 | 決まりごと |
| --- | --- | --- |
| ワークフロー | 処理の順番と分岐を書く | 何度実行しても同じ結果になること（決定性）。現在時刻・乱数・通信は直接使わない |
| アクティビティ | DB・外部API など外とのやりとりを書く | 失敗してよい（Temporal がリトライする）。2回実行されても困らないように書く |

## 題材: 注文処理

```mermaid
flowchart LR
    A[在庫確保] --> B{1万円以上?}
    B -- はい --> C[承認待ち<br/>signal / 24時間で期限切れ]
    B -- いいえ --> D[決済]
    C -- 承認 --> D
    C -- 却下・期限切れ --> X[在庫を戻す<br/>CANCELLED]
    D -- 成功 --> E[発送] --> F[COMPLETED]
    D -- 断られた --> X
```

決済に失敗したら、先に済ませた在庫確保を取り消します。
このように「失敗したら、済んだ手順を逆向きに取り消す」書き方をサガと呼びます。

決済の振る舞いは入力の `card` で切り替えられます。

| `card` | 振る舞い |
| --- | --- |
| `ok` | 1回で成功 |
| `flaky` | 2回失敗して、3回目で成功（自動リトライの確認用） |
| `declined` | 必ず断られる。リトライしないエラーを返す |

## 確かめたこと

### 1. 処理の途中でワーカーを `kill -9` しても、続きから終わる

発送（`ShipOrder`）に5秒かかるようにしておき、発送中に Go のワーカーを `kill -9` で強制終了しました。
ワーカーを起動し直すと、ワークフローは最後まで進みました。
履歴を数えると、在庫確保と決済は1回ずつで、発送だけが2回目の試行で成功しています。

```text
== 4. 発送の途中でGoのワーカーを強制終了 → 再起動
  発送中にワーカーを kill -9 しました
  ok: status = COMPLETED
  ok: ReserveInventory の実行回数 = 1
  ok: ChargePayment の実行回数 = 1
  ok: ShipOrder の試行回数 = 2
```

ここから分かる注意点もあります。
落ちたときに実行中だったアクティビティは、もう一度実行されます（少なくとも1回は実行される、という保証です）。
そのため発送のような処理は注文IDをキーにして「2回目は何もしない」ように作っておく必要があります。

### 2. ワーカーが1台もいない間に承認を送っても、あとで続きから進む

高額の注文を承認待ちにしてから、ワーカーを止めました。
その状態で `temporal workflow signal` で承認を送り、ワーカーを起動し直すと、承認を受け取って最後まで進みました。
シグナルはサーバーの履歴に記録されるので、受け取る側が止まっていても失われません。

### 3. リトライは設定だけで済み、止めたいエラーは「種類」で止める

`flaky` のカードでは、決済が2回失敗して3回目に成功しました。
ワークフロー側に `try` やループは書いていません。リトライ回数や間隔はリトライポリシーで指定するだけです。

一方「カードが使えない」は何度やっても同じなので、リトライしないエラーにしました。
エラーには `PaymentDeclined` という種類（type）を付けています。
この種類は言語をまたいでもそのまま届くので、Go のワークフローが Python の決済の失敗を見分けて在庫を戻せます。

### 4. 言語をまたいで呼び合える

アクティビティの名前（`ChargePayment` など）と、JSON のフィールド名（`payment_task_queue` など）を両言語でそろえました。
すると、決済だけを別のタスクキュー（ワーカーの受付窓口）に回すことで、言語をまたいで呼び出せました。

```text
== 2. Goのワークフロー → Pythonの決済
  ok: status = COMPLETED
  ok: charged_by = python

== 3. Pythonのワークフロー → Goの決済（Goで断られると、Pythonで在庫を戻す）
  ok: status = COMPLETED
  ok: charged_by = go
  ok: status = CANCELLED
  ok: reason = 決済が断られました
```

### 5. 「24時間待つ」テストが一瞬で終わる

承認の期限切れ（24時間）を確かめるテストも、実際には待たずに終わります。
テスト用の環境は待っている間の時計を早送りしてくれるからです。

| | テスト数 | 実行時間 | テスト用サーバー |
| --- | --- | --- | --- |
| Go（`testsuite`） | 8 | 約0.07秒 | いらない（プロセスの中でまねする） |
| Python（`WorkflowEnvironment.start_time_skipping`） | 8 | 約0.5秒 | 専用のバイナリを使う（初回に自動でダウンロード） |

### 6. リプレイテストで「動いている途中のワークフローを壊す変更」を見つけられる

本物のサーバーで記録した履歴を `testdata/` に保存し、今のコードで再生するテストを置きました。
試しに「在庫確保」を「在庫を戻す」に書き換えると、Go も Python もテストが非決定性エラーで落ちました。
動いている途中のワークフローがある状態で処理の順番を変えると、再起動したときに履歴と食い違って止まってしまいます。
デプロイ前にこのテストで気付けます。

### 7. 履歴は言語をまたいで使い回せない

おまけで、Go で記録した履歴を Python のコードで再生し、その逆も試しました。

| 記録した言語 → 再生した言語 | 結果 |
| --- | --- |
| Go → Python | 通った |
| Python → Go | 非決定性エラーで落ちた |

アクティビティやタイマーに付けるIDの振り方が、言語によって違うのが原因でした。
アクティビティIDを見ると、Go は履歴のイベント番号（5, 17, 23）を、Python は通し番号（1, 2, 3）を使っています。
Go は再生のときにこのIDも照合するので、Python の履歴を受け付けません。
試しに Python の履歴のアクティビティIDだけを Go の振り方に書き換えると、今度はタイマーで同じエラーになりました。
つまり、1つのワークフローは最後まで同じ言語のワーカーで動かす必要があります。
言語をまたぐのは、この検証のようにアクティビティ単位にするのが安全です。

## Go と Python の違いで気付いたこと

### 決定性の守り方

Python はワークフローをサンドボックスの中で動かすので、`datetime.now()` などをうっかり使うとエラーで教えてくれます。
Go は実行時には止めてくれません。`workflow.Now` や `workflow.Go` を使うよう自分で気を付けます（静的解析ツール `workflowcheck` もあります）。

### 「シグナルかタイマーの早い方」を待つ書き方

Go は `Selector` にシグナルとタイマーを登録して `Select` します。
Python は `workflow.wait_condition(..., timeout=...)` の1行で書けます。

### 状態の持ち方

Go は関数のローカル変数に状態を持ち、クエリのハンドラーがそれを読みます。
Python はクラスのフィールドに持ち、シグナルやクエリをメソッドとして書きます。

### テストの重さ

Go のテスト環境はプロセスの中で完結するので、CI で何も用意しなくて済みます。
Python は時間を早送りするための専用サーバーを起動します。

## AWS のサービスとの使い分け

AWS にも途中から再開できるワークフローを作るサービスがあります。
代表は Step Functions です。2025年12月には Lambda の中で同じことができる Lambda durable functions も出ました。

### Temporal と Step Functions を比べる

| | Temporal | Step Functions（Standard） |
| --- | --- | --- |
| 流れの書き方 | Go や Python のふつうのコード | Amazon States Language（JSON / YAML）。画面で図を描いて作ることもできる |
| 動かす場所 | どこでも（AWS、ほかのクラウド、自社のサーバー） | AWS だけ |
| 運用 | Temporal のサーバーを自分で動かすか、Temporal Cloud を契約する | AWS が運用する。サーバーの面倒を見なくてよい |
| 料金 | 自前のサーバー代、または Temporal Cloud の利用料 | 状態が1つ進むごとの従量課金 |
| AWS のサービスとの連携 | アクティビティの中で SDK を使って自分で呼ぶ | 220以上のサービスを、コードを書かずに直接呼べる |
| 1回の実行の上限 | 履歴は 51,200 イベントか 50MB まで。1つのデータは 2MB まで | 履歴は 25,000 イベントまで。入出力は 256KiB まで。実行時間は1年まで |
| テスト | 時計を早送りするテストを手元で動かせる（この検証の5） | TestState API で状態ごとに試せる（AWS の API を呼ぶ）。2026年11月に出た AWS Emulator を使えば、手元でも実行できる（下の「同じ注文処理を Step Functions で組む」） |

### どれを選ぶか

AWS のサービスどうしをつなぐだけで、分岐も少ないなら Step Functions で十分です。
サーバーの運用がいらず、S3 や DynamoDB などをコードなしで呼べるのが強みです。

Temporal が向いているのは、次のような場面です。

- 分岐やループ、待ち時間が多い業務の流れを、ふつうのコードとして書いてテストしたい
- 「24時間待って期限切れ」のような時間の絡む処理を、ユニットテストで確かめたい
- AWS 以外のクラウドや自社のサーバーでも同じ仕組みを動かしたい
- 1回の実行で扱うイベントやデータが、Step Functions の上限を超えそう

その中間が Lambda durable functions です。
流れをコードで書けて、サーバーの運用は AWS に任せられます。
仕組みは Temporal と同じ「チェックポイントを記録して、最初から再生する」方式です。
そのため、この検証で分かった決定性の注意点（現在時刻や乱数を直接使わない、処理の順番を変えるとリプレイが食い違う）は、durable functions でもそのまま当てはまります。

### 同じ注文処理を Step Functions で組む

表で比べるだけでなく、同じ注文処理を Step Functions でも組んで、同じシナリオを確かめました（[go/sfnorder](go/sfnorder)）。
本物の AWS ではなく、AWS が2026年11月に公開した [AWS Emulator](https://github.com/aws/aws-emulator) を手元で動かして相手にしています。
エミュレーターは AWS の API をまねするプログラムで、AWS のアカウントがなくても SDK の呼び出しを受け付けます。

#### 組み方

流れは [order.asl.json](go/sfnorder/order.asl.json) に Amazon States Language で書きました。
Temporal ではワークフローを Go のコードで書きましたが、こちらは JSON で「状態」と「次に進む先」を並べます。

アクティビティに当たる処理は、Go のワーカーが受け持ちます。
ステートマシンは各ステップで SQS に「仕事」を置き、ワーカーが結果を返すまで待ちます（`.waitForTaskToken`）。
仕事にはトークンが付いていて、ワーカーはそのトークンを付けて `SendTaskSuccess` か `SendTaskFailure` を呼びます。
Temporal のワーカーがタスクキューから仕事を取りに行くのと、ほぼ同じ形です。

| Temporal 版 | Step Functions 版 |
| --- | --- |
| リトライポリシー | 状態ごとの `Retry` |
| リトライしないエラー（`NewNonRetryableApplicationError`） | `Retry` で `MaxAttempts: 0` にしたエラー名 |
| 失敗したら在庫を戻す（サガ） | `Catch` で取り消し用の状態へ進む |
| 承認のシグナルを24時間待つ | 承認用キューに依頼を置き、`TimeoutSecondsPath` まで待つ |
| `activity.GetInfo(ctx).Attempt` | `$$.State.RetryCount`（0から数える） |

#### 確かめたこと

テストは9本で、すべて通りました（約13秒）。

| シナリオ | 結果 |
| --- | --- |
| 少額の注文 | COMPLETED |
| `flaky` のカード | 決済が2回失敗し、3回目で成功。ワーカーには `try` もループもない |
| `declined` のカード | リトライせずに在庫を戻して CANCELLED |
| 数量が0の注文 | リトライせずに実行ごと失敗（FAILED） |
| 承認を却下 | 在庫を戻して CANCELLED |
| 承認の期限切れ（2秒にして確認） | 在庫を戻して CANCELLED |
| ワーカーを止めている間に承認 | 決済の仕事がキューで待ち、ワーカーを再開すると COMPLETED |
| 発送の仕事を受け取ったワーカーが、返事をせずに落ちる | SQS が仕事をもう一度届け、COMPLETED。発送は2回受け取った |
| 決済の結果を返したあと、メッセージを消す前に落ちる | 同じ仕事がもう一度届くが、トークンはもう使えないので2回目の結果は捨てられる |

最後の2つは、Temporal の「少なくとも1回は実行される」と同じ性質です。
Step Functions 版では、それを SQS が受け持ちます。
ワーカーが落ちて返事がないと、SQS は一定時間（可視性タイムアウト）のあとで同じ仕事を届け直します。
そのため、こちらでも決済や発送は注文IDをキーにして「2回目は何もしない」ように作る必要があります。

作ってみて分かったことは次のとおりです。

- **流れの書き方がまったく違う。**
  Temporal は `if` やループをそのまま書けます。
  Step Functions は分岐ごとに Choice の状態を、取り消しの理由ごとに Pass の状態を足すので、状態が13個になりました。
  一方で、どこでリトライして、どこで取り消すかが JSON に全部書いてあるので、流れを図として追いやすくなります。
- **24時間待つテストを早送りできない。**
  Temporal のテスト環境は時計を早送りできますが、エミュレーターは本当に待ちます。
  そこで期限を入力で渡せるようにして（`TimeoutSecondsPath`）、テストでは2秒にしました。
- **ワーカーは「トークンがもう使えない」エラーを無視する必要がある。**
  これを入れる前は、届け直された仕事の返事がエラーになってワーカーが止まりました。
- **権限まで確かめられる。**
  エミュレーターも、ステートマシンのIAMロールに `sqs:SendMessage` がないとタスクを失敗させました。
  そのため、テストではロールと権限も作っています（[sfnorder.go](go/sfnorder/sfnorder.go) の `createRole`）。

エミュレーターはまだ新しく、すべてが AWS と同じに動くわけではありません。
たとえば Step Functions から Lambda を呼ぶ形には、未解決の不具合がいくつか報告されています（[issues/](https://github.com/aws/aws-emulator/tree/main/issues/things-that-do-not-work)）。
今回は SQS とワーカーだけで組んだので、その影響は受けていません。

参考にした資料は次のとおりです。
[Step Functions のワークフローの種類](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html)、
[Step Functions のクォータ](https://docs.aws.amazon.com/step-functions/latest/dg/limits.html)、
[Step Functions のテスト](https://docs.aws.amazon.com/step-functions/latest/dg/test-and-debug.html)、
[Lambda durable functions](https://docs.aws.amazon.com/lambda/latest/dg/durable-functions.html)、
[Temporal の実行の上限](https://docs.temporal.io/workflow-execution/limits)、
[Temporal のデータサイズの上限](https://docs.temporal.io/troubleshooting/blob-size-limit-error)

## 動かし方

必要なもの: Go 1.26 以上、[uv](https://docs.astral.sh/uv/)、[Temporal CLI](https://docs.temporal.io/cli)

```sh
# 単体テスト（サーバー不要）
make test

# 開発用サーバーを起動（http://localhost:8233 で履歴を画面で見られる）
make dev-server

# 別のターミナルで、GoとPythonのワーカーを動かして5つのシナリオを確かめる
make e2e
```

Step Functions 版は、[AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started.html) を起動してから動かします。
Linux はパッケージ、Mac と Windows は Docker で動かせます。

```sh
# ターミナル1: エミュレーター（https://127.0.0.1:9297）
aws-emulator

# ターミナル2: Step Functions 版のテスト（scripts/aws-emulator-env.sh で接続先を切り替える）
make test-sfn
```

ふつうの `make test` では、エミュレーターがいないので Step Functions 版のテストは飛ばします。

ワーカーと注文の開始を手で試す場合は次のとおりです。

```sh
# ターミナル1, 2: ワーカー
cd go && go run ./cmd/worker
cd python && uv run python -m order_py.worker

# ターミナル3: 高額の注文を開始して、承認する
cd go && go run ./cmd/starter -id order-100 -amount 50000 -wait=false
temporal workflow query  -w order-100 --type status
temporal workflow signal -w order-100 --name approve --input '{"approved":true,"by":"manager"}'
temporal workflow result -w order-100
```

## ディレクトリ構成

```text
go/
  order/              ワークフロー・アクティビティ・テスト（testdata/ に記録した履歴）
  sfnorder/           同じ注文処理の Step Functions 版（流れ・ワーカー・AWS Emulator を相手にしたテスト）
  cmd/worker/         ワーカー（orders-go キュー）
  cmd/starter/        注文を開始するコマンド
python/
  src/order_py/       ワークフロー・アクティビティ・ワーカー・starter（orders-py キュー）
  tests/              テスト（testdata/ に記録した履歴）
scripts/e2e.sh        本物のサーバーで5つのシナリオを確かめるスクリプト
scripts/aws-emulator-env.sh  AWS SDK の接続先を AWS Emulator に切り替える環境変数
docs/cheatsheet.md    Go / Python の書き方早見表
```

## CI

GitHub Actions で次の3つを動かしています。

- `go`: gofmt、go vet、テスト（`-race` 付き）
- `python`: ruff、pytest
- `e2e`: 開発用サーバーを立てて `scripts/e2e.sh` を実行
- `sfn`: AWS Emulator を立てて、Step Functions 版のテスト（`make test-sfn`）を実行
