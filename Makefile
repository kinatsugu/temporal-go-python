.PHONY: test test-go test-py test-sfn lint e2e dev-server

test: test-go test-py

test-go:
	cd go && go test ./...

test-py:
	cd python && uv run pytest

lint:
	cd go && gofmt -l . && go vet ./...
	cd python && uv run ruff format --check . && uv run ruff check .

# 開発用のTemporalサーバー（http://localhost:8233 で画面も見られる）
dev-server:
	temporal server start-dev

# dev-server を起動した状態で実行する
e2e:
	./scripts/e2e.sh

# AWS Emulator を起動した状態で実行する（Step Functions 版の注文処理）
test-sfn:
	. ./scripts/aws-emulator-env.sh && cd go && go test -count=1 -v ./sfnorder/
