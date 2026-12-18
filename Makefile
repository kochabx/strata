.DEFAULT_GOAL := help

GO ?= go
MODULE := $(shell awk '/^module / {print $$2; exit}' go.mod)
APP := $(notdir $(MODULE))
BIN ?= bin/$(APP)
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT_ID ?= $(shell git rev-parse --short=8 HEAD 2>/dev/null || echo unknown)
LDFLAGS ?= -s -w -X $(MODULE)/internal/app.Version=$(VERSION) -X $(MODULE)/internal/app.Commit=$(COMMIT_ID)
ARGS ?=
BUF ?= $(GO) run github.com/bufbuild/buf/cmd/buf@v1.50.0
IMAGE ?= docker.io/$(patsubst github.com/%,%,$(MODULE))
TAG ?= latest

log_info = @printf '\033[36m==> %s\033[0m\n' '$(1)'
log_success = @printf '\033[32m✓ %s\033[0m\n' '$(1)'

.PHONY: help build run fmt test test-integration vet check tidy upgrade proto clean publish

help: ## 显示可用命令
	$(call log_info,$(APP) 开发命令)
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z-]+:.*?## / {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## 构建二进制
	$(call log_info,构建 $(BIN))
	@$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o '$(BIN)' .
	$(call log_success,完成)

run: ## 运行程序
	$(call log_info,运行 $(APP))
	@$(GO) run . $(ARGS)

fmt: ## 格式化 Go 代码
	$(call log_info,格式化 Go 代码)
	@$(GO) fmt ./...

test: ## 运行测试
	$(call log_info,运行测试)
	@$(GO) test ./...

test-integration: ## 启动隔离服务并运行集成测试（含 race）
	@GO=$(GO) ./scripts/run-integration-tests.sh

vet: ## 静态检查
	$(call log_info,静态检查)
	@$(GO) vet ./...

check: test vet ## 运行测试和静态检查
	$(call log_success,测试和静态检查通过)

tidy: ## 整理模块依赖
	$(call log_info,整理模块依赖)
	@$(GO) mod tidy

upgrade: ## 升级 Go 依赖并整理模块文件
	$(call log_info,升级 Go 依赖)
	@$(GO) get -u ./...
	@$(GO) mod tidy
	$(call log_success,依赖升级完成)

proto: ## 校验并生成内部 gRPC 代码（proto/ → internal/cluster/clusterpb）
	$(call log_info,生成 gRPC 代码)
	@cd proto && $(BUF) lint && $(BUF) generate
	$(call log_success,完成)

clean: ## 删除 bin 构建目录
	$(call log_info,清理构建目录)
	@rm -rf bin

publish: ## 构建并推送 TAG 和提交 ID 标签的镜像
	@test -n '$(COMMIT_ID)' || { printf '无法获取 Git 提交 ID\n' >&2; exit 1; }
	$(call log_info,构建镜像 $(IMAGE):$(TAG))
	@docker build -t '$(IMAGE):$(TAG)' -t '$(IMAGE):$(COMMIT_ID)' .
	$(call log_info,推送镜像 $(IMAGE):$(TAG))
	@docker push '$(IMAGE):$(TAG)'
	$(call log_info,推送镜像 $(IMAGE):$(COMMIT_ID))
	@docker push '$(IMAGE):$(COMMIT_ID)'
	$(call log_success,已发布 $(IMAGE):$(TAG) 和 $(IMAGE):$(COMMIT_ID))

