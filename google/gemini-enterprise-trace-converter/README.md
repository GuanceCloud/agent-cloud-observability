# Gemini Enterprise Trace 转换器

[English](./README.en.md)

将 Google Cloud 上 Gemini Enterprise 的调用链转换为 OTLP Trace，上报至 Agent 监测平台。

## 工作原理

整体链路为 `Cloud Logging Sink → Pub/Sub（OIDC 认证推送）→ Cloud Run → Agent 监测（OTLP）`。

1. Cloud Logging 将包含 Trace ID 的 `StreamAssist` 活动日志路由到同项目 Pub/Sub Topic，再由 OIDC 认证的 Push 订阅触发 Cloud Run 服务。
2. 转换器从 Cloud Trace 读取该次调用的原生 Span，并按 Trace ID 与 Span ID 关联 Cloud Logging 中的模型推理日志，组装为包含 Agent 根 Span、模型 Span、Token 用量以及源端可用问答与身份字段的 OTLP Trace，同时保留原生 Trace ID、Span ID 和耗时。
3. 转换器使用私有 Cloud Storage 存储桶保存投递回执与处理租约，确保去重与幂等。OTLP 写入成功并提交回执后返回 HTTP `204` 确认消息；当源数据尚未就绪或上游临时写入失败时返回 `503`，交由 Pub/Sub 自动退避重试。
4. 自活动日志接收起，转换器最多等待 3 分钟以补齐模型推理日志，超时仍未齐全时会标记 `gcp.enrichment.complete=false` 并上报已获取的 Span 与字段；原生链路最长等待 15 分钟。

## 接入准备

1. **开启 Gemini Enterprise 可观测性**：在目标应用或智能体的可观测性配置中开启 OpenTelemetry 链路追踪与日志采集，确认单次对话能够生成 `StreamAssist` 活动日志、Cloud Trace Span 和模型推理日志。如需在 Agent 监测平台中查看问答正文，再按需开启提示词输入与响应输出日志。身份字段以源端日志实际提供的内容为准。[Gemini Enterprise 可观测性配置](https://docs.cloud.google.com/gemini/enterprise/docs/manage-observability-settings)
2. **获取 Agent 监测接入参数**：在目标 Agent 监测平台的接入配置中选择 **Gemini Enterprise**，填写实例名称并获取 Endpoint、X-Token、Agent ID 和 Agent Name。将 X-Token 存入 Google Secret Manager，部署 Cloud Run 时按明确的数字版本引用该 Secret。[Cloud Run Secret 配置](https://docs.cloud.google.com/run/docs/configuring/services/secrets)
3. **准备 Google Cloud 资源与镜像**：在 Gemini Enterprise 所在的 Google Cloud 项目中启用 Cloud Run、Pub/Sub、Cloud Trace、Cloud Logging、Cloud Storage 和 Secret Manager API，准备好 Pub/Sub Topic、专用的私有 Cloud Storage 回执存储桶，以及相互独立的 Cloud Run 运行服务账号和 Pub/Sub 推送服务账号，并将构建好的镜像推送至 Cloud Run 有权拉取的镜像仓库。

### 权限清单

| 身份 | 授权范围与角色 |
| --- | --- |
| Cloud Run 运行服务账号 | 在源项目授予 `roles/cloudtrace.user`、`roles/logging.viewer` 和 `roles/serviceusage.serviceUsageConsumer`；在回执存储桶授予 `roles/storage.objectUser`；在 X-Token 对应的 Secret 上授予 `roles/secretmanager.secretAccessor`。 |
| Pub/Sub 推送服务账号 | 在目标 Cloud Run 服务上授予 `roles/run.invoker`。 |
| Pub/Sub 服务代理 | 需具备为推送服务账号签发 OIDC 令牌的权限；如尚未授权，在该推送服务账号上授予 `roles/iam.serviceAccountTokenCreator`。 |
| Logging Sink 的 `writerIdentity` | 在目标 Pub/Sub Topic 上授予 `roles/pubsub.publisher`。 |

Cloud Run 运行服务账号通过 Application Default Credentials（ADC）调用 Google API。执行创建 Push 订阅的操作账号需对推送服务账号拥有 `iam.serviceAccounts.actAs` 权限。[Cloud Run 服务身份](https://docs.cloud.google.com/run/docs/securing/service-identity) · [Pub/Sub 推送认证](https://docs.cloud.google.com/pubsub/docs/authenticate-push-subscriptions)

## 部署 Cloud Run

按实际环境准备 `cloud-run.env.yaml`，各项环境变量说明如下：

| 环境变量 | 注入方式 | 说明 |
| --- | --- | --- |
| `GCP_PROJECT` | 环境变量文件 | 目标 Google Cloud 项目 ID |
| `EXPECTED_SUBSCRIPTION` | 环境变量文件 | 同项目下将要创建的 Pub/Sub 订阅完整路径，用于校验推送来源 |
| `OTLP_TRACE_ENDPOINT` | 环境变量文件 | Agent 监测 Endpoint 对应的 HTTPS 地址，路径固定为 `/v1/write/otel-llm` |
| `AGENT_ID` | 环境变量文件 | Gemini Enterprise 接入配置中的 Agent ID |
| `AGENT_NAME` | 环境变量文件 | Gemini Enterprise 接入配置中的 Agent Name |
| `DEDUP_BUCKET` | 环境变量文件 | 私有 Cloud Storage 回执存储桶名称 |
| `OTLP_X_TOKEN` | `--set-secrets` | 通过 Secret Manager 数字版本注入的 X-Token |

`cloud-run.env.yaml` 示例：

```yaml
GCP_PROJECT: "your-project-id"
EXPECTED_SUBSCRIPTION: "projects/your-project-id/subscriptions/gemini-enterprise-trace-converter"
OTLP_TRACE_ENDPOINT: "https://ingest.example.com/v1/write/otel-llm"
AGENT_ID: "your-agent-id"
AGENT_NAME: "your-agent-name"
DEDUP_BUCKET: "your-receipt-bucket"
```

将以下命令中的项目、区域、服务账号、镜像地址和 Secret 引用替换为实际值后执行部署。服务采用内部入口、IAM 调用认证、单实例并发 4 和 50 秒超时，并保留默认 `run.app` 地址。[Cloud Run 部署](https://docs.cloud.google.com/sdk/gcloud/reference/run/deploy) · [内部入口](https://docs.cloud.google.com/run/docs/securing/ingress)

```bash
project_id="your-project-id"
region="your-region"
service_name="gemini-enterprise-trace-converter"
runtime_account="converter-run@$project_id.iam.gserviceaccount.com"
push_account="converter-push@$project_id.iam.gserviceaccount.com"
image="REGION-docker.pkg.dev/PROJECT_ID/REPOSITORY/gemini-enterprise-trace-converter:VERSION"
secret_name="your-agent-monitoring-secret"
secret_version="1"

gcloud run deploy "$service_name" \
  --project="$project_id" --region="$region" --image="$image" \
  --service-account="$runtime_account" --ingress=internal --no-allow-unauthenticated \
  --concurrency=4 --timeout=50s --env-vars-file=cloud-run.env.yaml \
  --set-secrets="OTLP_X_TOKEN=$secret_name:$secret_version"

gcloud run services add-iam-policy-binding "$service_name" \
  --project="$project_id" --region="$region" \
  --member="serviceAccount:$push_account" --role=roles/run.invoker
```

## 配置 Pub/Sub 与日志路由

在同一 Shell 会话中复用上述变量，为同项目的 Pub/Sub Topic 创建 OIDC 认证的 Push 订阅，并保持默认的 JSON 消息封装。订阅名需与 `EXPECTED_SUBSCRIPTION` 保持一致，推送端点填写默认 Cloud Run URL 下的 `/pubsub`，OIDC Audience 填写服务根 URL（不含 `/pubsub`）。以下示例配置了 60 秒确认期限（ACK deadline）以及 20 秒至 60 秒的指数退避重试。[Pub/Sub 订阅命令](https://docs.cloud.google.com/sdk/gcloud/reference/pubsub/subscriptions/create)

```bash
subscription_id="gemini-enterprise-trace-converter"
topic_id="your-pubsub-topic"
service_url="$(gcloud run services describe "$service_name" \
  --project="$project_id" --region="$region" --format="value(status.url)")"

gcloud pubsub subscriptions create "$subscription_id" \
  --project="$project_id" --topic="$topic_id" \
  --push-endpoint="$service_url/pubsub" \
  --push-auth-service-account="$push_account" --push-auth-token-audience="$service_url" \
  --ack-deadline=60 --min-retry-delay=20s --max-retry-delay=60s
```

在源项目创建项目级 Cloud Logging Sink，目的地指向上述 Pub/Sub Topic，并使用以下过滤条件。Sink 只需路由 `StreamAssist` 活动日志，模型推理日志由转换器按 Trace ID 直接从源项目 Cloud Logging 查询。请先确认 Push 订阅已就绪且 Sink 的 `writerIdentity` 已获得该 Topic 的 `roles/pubsub.publisher` 权限，再启用路由。[Cloud Logging 路由](https://docs.cloud.google.com/logging/docs/export/configure_export_v2)

```text
log_id("discoveryengine.googleapis.com/gemini_enterprise_user_activity")
AND jsonPayload.logMetadata.methodName = "StreamAssist"
AND trace:*
```

## 验证

### 端到端链路验收

在 Gemini Enterprise 发起一次新对话，从 Cloud Trace 获取对应的 Trace ID，然后按以下步骤核对：

1. 在 Cloud Run 日志中按该 Trace ID 检索 `gemini_am_delivery` 事件，确认 `outcome` 为 `delivered` 或 `delivered_partial`。
2. 在 Agent 监测平台中按同一 Trace ID 检索，核对 Agent 根 Span、模型 Span 与 Token 用量是否完整一致。

### 本地测试与镜像构建

在当前目录运行单元测试并构建面向 Cloud Run 的 `linux/amd64` 镜像：

```bash
PYTHONDONTWRITEBYTECODE=1 uv run --no-project --with-requirements requirements.txt python -m unittest discover -s tests -v
docker build --platform linux/amd64 -t gemini-enterprise-trace-converter:local .
```
