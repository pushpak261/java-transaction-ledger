# PayStream operations walkthrough

This is a simulated payment system. All examples run on disposable local infrastructure with fictional accounts. Keep the API and dashboards private.

## 1. Run the payment demo with PostgreSQL and Kafka

Follow [the API setup](../spring-api/README.md#postgresql-and-kafka) to generate independent bearer tokens and launch the application. The default accounts are Alice (10,000 paise) and Bob (2,500 paise).

Run the same POST twice with the same key. Observe the same receipt, a single debit and eventually one activity row. Reusing the key with a changed amount is rejected.

```bash
for i in 1 2; do
  curl -fsS -H "Authorization: Bearer $PAYSTREAM_ALICE_TOKEN" \
    -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-retry' \
    -d '{"source":"alice","target":"bob","amountMinor":1250}' \
    http://localhost:8080/api/v1/transfers
done
curl -fsS -H "Authorization: Bearer $PAYSTREAM_ALICE_TOKEN" http://localhost:8080/api/v1/accounts/alice/balance
curl -fsS -H "Authorization: Bearer $PAYSTREAM_ALICE_TOKEN" http://localhost:8080/api/v1/accounts/alice/activity
```

## 2. Diagnose delivery failures

The outbox relay retries a broker outage and parks an event in DEAD after five failed attempts. The consumer independently retries processing twice and then publishes the original key and value with failure headers to `ledger.transfer-posted.v1.DLT`. The Kafka offset must not be acknowledged as recovered if publication fails.

From spring-api, inspect the DLT with the local Kafka tools:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic ledger.transfer-posted.v1.DLT \
  --from-beginning --property print.key=true --property print.headers=true --timeout-ms 5000
```

Investigate the cause. If the transfer exists and is committed, repair the projection problem and manually replay only that known receipt ID to the main topic (replace the placeholder with the actual UUID). Malformed or unknown receipt IDs must stay quarantined. Never resubmit a payment to repair a notification.

```bash
printf '%s:%s\n' "$TRANSFER_ID" "$TRANSFER_ID" | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic ledger.transfer-posted.v1 --property parse.key=true --property key.separator=:
```

The projection locks the receipt and deduplicates by primary key. A replay can update reporting but cannot debit funds. DLT is a diagnostic log, not a queue that is automatically drained; retention and a multi-partition production recovery workflow remain future work.

## 3. Observe the system (Linux Docker host)

From spring-api, with the generated auditor token and database password in your shell:

```bash
export GRAFANA_ADMIN_PASSWORD="$(openssl rand -hex 24)"
printf '%s' "$PAYSTREAM_AUDITOR_TOKEN" > observability/auditor.token
chmod 644 observability/auditor.token
docker compose -f compose.yaml -f observability/compose.yaml up -d --wait
export MANAGEMENT_OTLP_TRACING_EXPORT_ENABLED=true
export MANAGEMENT_TRACING_SAMPLING_PROBABILITY=1
mvn spring-boot:run -Dspring-boot.run.profiles=postgres,kafka
```

The local-only scraper needs read access to the token file; use an isolated demo machine and remove the file when finished. No credential is committed. Prometheus is at localhost:9090, Grafana at localhost:3000 (admin and the generated password), Jaeger at localhost:16686. Generate requests, open the PayStream dashboard and inspect request rates, heap, relay and backlog. Find the paystream service in Jaeger to inspect request and Kafka spans. The scheduled relay runs separately from the original HTTP request, so its trace is not necessarily a child of that request.

On the API endpoint, only the auditor can read metrics. Public health endpoints disclose status only. Trace export is disabled by default; this demo samples every request for inspection, not for production. To stop, terminate Maven and run `docker compose -f compose.yaml -f observability/compose.yaml down`, then remove observability/auditor.token. Do not pass -v if retaining data.

## 4. Reproduce measured performance

On a fresh or sufficiently funded simulated database, run the retry-path benchmark. It creates one one-paise transfer and submits 200 identical requests with four virtual users. It verifies receipt equality and uses a one-second p95 regression guardrail.

```bash
docker run --rm --network host --user "$(id -u):$(id -g)" \
  -e PAYSTREAM_ALICE_TOKEN -v "$PWD/performance:/scripts" grafana/k6:0.57.0 \
  run --summary-export=/scripts/summary.json /scripts/replay.js
```

Read http_reqs, http_req_duration and checks from summary.json. CI uploads the summary for each run. This is a small repeatable load test of the replay path, not a measurement of maximum payment throughput or a production SLA. Use a dedicated fresh database for further experiments and record runner, VUs, workload, duration and database settings.

## 5. Container and Kubernetes

The [Dockerfile](../spring-api/Dockerfile) builds Java 21 and runs the application as an unprivileged user. For a local kind cluster:

```bash
kind create cluster --name paystream
docker build -t paystream:local spring-api
kind load docker-image paystream:local --name paystream
kubectl create secret generic paystream-tokens --from-literal=PAYSTREAM_ALICE_TOKEN="$PAYSTREAM_ALICE_TOKEN"
kubectl apply -f deploy/k8s/paystream.yaml
kubectl rollout status deployment/paystream
kubectl port-forward service/paystream 8080:8080
```

This deployment uses one pod and disposable H2; it tests packaging, health probes, resource limits and service routing. It must not be horizontally scaled with H2. To connect an external PostgreSQL and Kafka deployment, set the postgres,kafka Spring profiles, JDBC and broker addresses, and database/token secrets. Multi-worker delivery is not supported by the relay. Keep the service private.

## 6. AWS infrastructure (optional, billable)

[Terraform](../infra/aws/) contains a VPC, EKS control plane, managed node group, ECR registry and IAM roles. The endpoint accepts a restricted administrator CIDR. This is a sandbox design with public worker subnets, not a private production network. The CI job validates configuration without AWS credentials; it does not create or plan live resources.

Before any deployment, review your AWS region, cost estimate, access policy, remote encrypted state and account limits. An authorized account owner can run terraform init then terraform plan with their admin_cidr. Review the plan before applying. EKS and EC2 incur charges even when the application is idle. This configuration does not provision RDS or MSK. Push a uniquely tagged image to ECR and set the Deployment image to that registry reference. Use a private service and port forwarding for the H2 demo. Tear down billable resources when finished, after preserving anything needed.
