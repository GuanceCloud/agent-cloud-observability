# Gemini Enterprise Trace Converter

[中文](./README.md)

Converts Google Cloud Gemini Enterprise traces into OTLP traces and exports them to an Agent Monitoring platform.

## How It Works

The end-to-end pipeline is `Cloud Logging Sink → Pub/Sub (OIDC-authenticated Push) → Cloud Run → Agent Monitoring (OTLP)`.

1. Cloud Logging routes `StreamAssist` user activity logs containing a Trace ID to a Pub/Sub topic in the same project, and an OIDC-authenticated Push subscription triggers the Cloud Run service.
2. The converter reads native spans from Cloud Trace and correlates model inference logs from Cloud Logging by Trace ID and Span ID. It exports an OTLP trace containing the Agent root span, model spans, token usage, and any available Q&A and identity fields from the source records while preserving native Trace IDs, Span IDs, and durations.
3. The converter uses a private Cloud Storage bucket to store delivery receipts and processing leases for deduplication and idempotency. It returns HTTP `204` after the OTLP write succeeds and the receipt is committed; if source data is not ready yet or an upstream write temporarily fails, it returns `503` so Pub/Sub retries with backoff.
4. From the activity log receive time, the converter waits up to 3 minutes for model inference logs to become complete. If still incomplete after 3 minutes, it sets `gcp.enrichment.complete=false` and exports the available spans and fields. Native traces are waited on for up to 15 minutes.

## Prerequisites

1. **Enable Gemini Enterprise observability**: Enable OpenTelemetry trace and log instrumentation on the target application or agent, and confirm that a single conversation produces `StreamAssist` activity logs, Cloud Trace spans, and model inference logs. Enable prompt input and response output logging as needed if you want to inspect Q&A content in Agent Monitoring. Identity fields depend on what the source logs provide. [Manage Gemini Enterprise Observability Settings](https://docs.cloud.google.com/gemini/enterprise/docs/manage-observability-settings)
2. **Obtain Agent Monitoring ingestion settings**: In your target Agent Monitoring platform's onboarding settings, select **Gemini Enterprise**, enter an instance name, and obtain the Endpoint, X-Token, Agent ID, and Agent Name. Store the X-Token in Google Secret Manager and reference an explicit numeric secret version when deploying Cloud Run. [Configure Secrets in Cloud Run](https://docs.cloud.google.com/run/docs/configuring/services/secrets)
3. **Prepare Google Cloud resources and container image**: In the Google Cloud project hosting Gemini Enterprise, enable the Cloud Run, Pub/Sub, Cloud Trace, Cloud Logging, Cloud Storage, and Secret Manager APIs. Prepare a Pub/Sub topic, a dedicated private Cloud Storage receipt bucket, and separate service accounts for Cloud Run runtime and Pub/Sub push delivery. Push the built container image to a registry readable by Cloud Run.

### Permissions

| Identity | Scope and IAM Roles |
| --- | --- |
| Cloud Run runtime service account | Source project: `roles/cloudtrace.user`, `roles/logging.viewer`, and `roles/serviceusage.serviceUsageConsumer`. Receipt bucket: `roles/storage.objectUser`. X-Token secret: `roles/secretmanager.secretAccessor`. |
| Pub/Sub push service account | Target Cloud Run service: `roles/run.invoker`. |
| Pub/Sub service agent | Must be allowed to mint OIDC tokens for the push service account; grant `roles/iam.serviceAccountTokenCreator` on the push service account if not already authorized. |
| Logging Sink `writerIdentity` | Target Pub/Sub topic: `roles/pubsub.publisher`. |

The Cloud Run runtime service account accesses Google APIs via Application Default Credentials (ADC). The principal creating the Push subscription must have `iam.serviceAccounts.actAs` on the push service account. [Cloud Run Service Identity](https://docs.cloud.google.com/run/docs/securing/service-identity) · [Authenticate Pub/Sub Push Subscriptions](https://docs.cloud.google.com/pubsub/docs/authenticate-push-subscriptions)

## Deploy Cloud Run

Create `cloud-run.env.yaml` with values for your environment:

| Environment Variable | Injection Method | Description |
| --- | --- | --- |
| `GCP_PROJECT` | Env vars file | Target Google Cloud project ID |
| `EXPECTED_SUBSCRIPTION` | Env vars file | Full path of the Pub/Sub subscription in the same project used to validate push requests |
| `OTLP_TRACE_ENDPOINT` | Env vars file | HTTPS OTLP trace endpoint for Agent Monitoring, with the fixed path `/v1/write/otel-llm` |
| `AGENT_ID` | Env vars file | Agent ID from the Gemini Enterprise onboarding configuration |
| `AGENT_NAME` | Env vars file | Agent Name from the Gemini Enterprise onboarding configuration |
| `DEDUP_BUCKET` | Env vars file | Name of the private Cloud Storage receipt bucket |
| `OTLP_X_TOKEN` | `--set-secrets` | X-Token injected via an explicit numeric Secret Manager version |

Example `cloud-run.env.yaml`:

```yaml
GCP_PROJECT: "your-project-id"
EXPECTED_SUBSCRIPTION: "projects/your-project-id/subscriptions/gemini-enterprise-trace-converter"
OTLP_TRACE_ENDPOINT: "https://ingest.example.com/v1/write/otel-llm"
AGENT_ID: "your-agent-id"
AGENT_NAME: "your-agent-name"
DEDUP_BUCKET: "your-receipt-bucket"
```

Replace the project, region, service accounts, image reference, and secret version in the commands below and deploy. The service uses internal ingress, IAM authentication, concurrency of 4, a 50-second timeout, and retains the default `run.app` URL. [Cloud Run Deploy](https://docs.cloud.google.com/sdk/gcloud/reference/run/deploy) · [Cloud Run Ingress](https://docs.cloud.google.com/run/docs/securing/ingress)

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

## Configure Pub/Sub and Log Routing

In the same shell session (reusing the variables above), create an OIDC-authenticated Push subscription on the Pub/Sub topic using the default wrapped JSON message format. Ensure the subscription name matches `EXPECTED_SUBSCRIPTION`, set the push endpoint to `<Cloud Run URL>/pubsub`, and set the OIDC audience to the service root URL (without `/pubsub`). The example below configures a 60-second acknowledgment deadline and exponential retry backoff from 20s to 60s. [Pub/Sub Subscription Create](https://docs.cloud.google.com/sdk/gcloud/reference/pubsub/subscriptions/create)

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

Create a project-level Cloud Logging sink targeting the Pub/Sub topic above with the following inclusion filter. The sink only needs to route `StreamAssist` activity logs; the converter queries model inference logs directly from Cloud Logging in the source project by Trace ID. Enable the sink only after the Push subscription is ready and the sink's `writerIdentity` has `roles/pubsub.publisher` on the topic. [Configure Cloud Logging Sinks](https://docs.cloud.google.com/logging/docs/export/configure_export_v2)

```text
log_id("discoveryengine.googleapis.com/gemini_enterprise_user_activity")
AND jsonPayload.logMetadata.methodName = "StreamAssist"
AND trace:*
```

## Verification

### End-to-End Trace Validation

Start a new Gemini Enterprise conversation, retrieve its Trace ID from Cloud Trace, and verify:

1. Search Cloud Run logs by that Trace ID for the `gemini_am_delivery` event and confirm `outcome` is `delivered` or `delivered_partial`.
2. Search your Agent Monitoring platform by the same Trace ID and verify that the Agent root span, model spans, and token usage match.

### Local Tests and Image Build

Run the unit tests and build a `linux/amd64` container image for Cloud Run from this directory:

```bash
PYTHONDONTWRITEBYTECODE=1 uv run --no-project --with-requirements requirements.txt python -m unittest discover -s tests -v
docker build --platform linux/amd64 -t gemini-enterprise-trace-converter:local .
```
