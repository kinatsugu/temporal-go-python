#!/usr/bin/env bash
# 本物のTemporalサーバーを相手に、GoとPythonのワーカーを動かして確かめるスクリプト。
#
# 先に別のターミナルで `temporal server start-dev` を起動しておく。
#   ./scripts/e2e.sh
#
# 確かめること
#   1. Goのワークフロー（決済もGo）
#   2. Goのワークフローから、Pythonの決済アクティビティを呼ぶ
#   3. Pythonのワークフローから、Goの決済アクティビティを呼ぶ
#   4. 発送の途中でワーカーを強制終了しても、再起動すれば続きから終わる
#   5. ワーカーが止まっている間に承認を送っても、再起動すれば続きから終わる
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/.bin"
LOG="$ROOT/.e2e-logs"
RUN="$(date +%s)" # ワークフローIDが前回とぶつからないようにする
mkdir -p "$BIN" "$LOG"

PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT

step() { printf '\n== %s\n' "$*"; }
expect() { # expect <説明> <実際> <期待>
  if [[ "$2" == "$3" ]]; then echo "  ok: $1 = $2"; else echo "  NG: $1 = $2（期待: $3）"; exit 1; fi
}

step "ビルドと準備"
(cd "$ROOT/go" && go build -o "$BIN/worker" ./cmd/worker && go build -o "$BIN/starter" ./cmd/starter)
(cd "$ROOT/python" && uv sync -q)

start_go_worker() { "$BIN/worker" "$@" >>"$LOG/go-worker.log" 2>&1 & GO_PID=$!; PIDS+=("$GO_PID"); }
start_py_worker() {
  (cd "$ROOT/python" && exec uv run -q python -m order_py.worker "$@") >>"$LOG/py-worker.log" 2>&1 &
  PY_PID=$!; PIDS+=("$PY_PID")
}
py_starter() { (cd "$ROOT/python" && uv run -q python -m order_py.starter "$@"); }
status_of() { temporal workflow query -w "$1" --type status -o json | jq -r '.queryResult[0]'; }
wait_status() { # wait_status <id> <状態>
  for _ in $(seq 1 50); do [[ "$(status_of "$1" 2>/dev/null)" == "$2" ]] && return 0; sleep 0.2; done
  echo "  NG: $1 が $2 になりません"; exit 1
}
count_scheduled() { # 履歴の中で、そのアクティビティが何回スケジュールされたか
  temporal workflow show -w "$1" -o json |
    jq --arg t "$2" '[.events[] | select(.activityTaskScheduledEventAttributes.activityType.name == $t)] | length'
}

start_go_worker
start_py_worker
sleep 2

step "1. Goのワークフロー（決済もGo）"
res=$("$BIN/starter" -id "go-only-$RUN" -card flaky)
expect status "$(jq -r .status <<<"$res")" COMPLETED
expect charged_by "$(jq -r .charged_by <<<"$res")" go
expect payment_attempt "$(jq -r .payment_attempt <<<"$res")" 3

step "2. Goのワークフロー → Pythonの決済"
res=$("$BIN/starter" -id "go-to-py-$RUN" -payment-queue orders-py)
expect status "$(jq -r .status <<<"$res")" COMPLETED
expect charged_by "$(jq -r .charged_by <<<"$res")" python

step "3. Pythonのワークフロー → Goの決済（Goで断られると、Pythonで在庫を戻す）"
res=$(py_starter --id "py-to-go-$RUN" --payment-queue orders-go)
expect status "$(jq -r .status <<<"$res")" COMPLETED
expect charged_by "$(jq -r .charged_by <<<"$res")" go
res=$(py_starter --id "py-to-go-declined-$RUN" --payment-queue orders-go --card declined)
expect status "$(jq -r .status <<<"$res")" CANCELLED
expect reason "$(jq -r .reason <<<"$res")" 決済が断られました

step "4. 発送の途中でGoのワーカーを強制終了 → 再起動"
kill "$GO_PID"; wait "$GO_PID" 2>/dev/null || true
start_go_worker -ship-delay 5s
id="crash-$RUN"
"$BIN/starter" -id "$id" -wait=false
wait_status "$id" SHIPPING
kill -9 "$GO_PID"; wait "$GO_PID" 2>/dev/null || true
echo "  発送中にワーカーを kill -9 しました"
start_go_worker # 発送の遅れなしで再起動
res=$(temporal workflow result -w "$id" -o json | jq -c .result)
expect status "$(jq -r .status <<<"$res")" COMPLETED
# 在庫確保と決済はやり直されず、発送だけがもう一度実行された
expect "ReserveInventory の実行回数" "$(count_scheduled "$id" ReserveInventory)" 1
expect "ChargePayment の実行回数" "$(count_scheduled "$id" ChargePayment)" 1
expect "ShipOrder の試行回数" "$(temporal workflow show -w "$id" -o json |
  jq '[.events[] | select(.activityTaskStartedEventAttributes)][-1].activityTaskStartedEventAttributes.attempt')" 2

step "5. ワーカーが止まっている間に承認 → 再起動"
id="approve-while-down-$RUN"
"$BIN/starter" -id "$id" -amount 50000 -wait=false
wait_status "$id" WAITING_APPROVAL
kill "$GO_PID"; wait "$GO_PID" 2>/dev/null || true
temporal workflow signal -w "$id" --name approve --input '{"approved":true,"by":"manager"}' >/dev/null
echo "  ワーカーなしで承認を送りました"
start_go_worker
res=$(temporal workflow result -w "$id" -o json | jq -c .result)
expect status "$(jq -r .status <<<"$res")" COMPLETED

printf '\nすべて成功しました\n'
