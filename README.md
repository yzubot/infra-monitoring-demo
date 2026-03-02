# Infrastructure Monitoring Demo

> AWS-based multi-node data platform with real-time monitoring, anomaly detection, and chaos engineering demonstration.

## Architecture

```
                              AWS Cloud (ap-northeast-1)
┌─────────────────────────────────────────────────────────────────────────────┐
│                              VPC (10.0.0.0/16)                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                    Private Subnets (10.0.1-3.0/24)                  │    │
│  │                                                                     │    │
│  │  ┌──────────┐    ┌─────────────┐    ┌──────────┐    ┌───────────┐  │    │
│  │  │ Producer  │───▶│ Amazon MSK  │───▶│ Consumer │───▶│ Amazon    │  │    │
│  │  │ (ECS     │    │ (3 brokers, │    │ (ECS     │    │ OpenSearch│  │    │
│  │  │  Fargate)│    │  KRaft)     │    │  Fargate)│    │ (3 nodes) │  │    │
│  │  └──────────┘    └─────────────┘    └────┬─────┘    └───────────┘  │    │
│  │                                          │                          │    │
│  │                                          ▼                          │    │
│  │                                     ┌─────────┐                     │    │
│  │                                     │ Amazon  │                     │    │
│  │                                     │ RDS     │                     │    │
│  │                                     │ (PG 16) │                     │    │
│  │                                     └─────────┘                     │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                         Monitoring Layer                            │    │
│  │                                                                     │    │
│  │  ┌──────────────────────┐    ┌──────────────────────┐              │    │
│  │  │ Amazon Managed       │───▶│ Amazon Managed       │              │    │
│  │  │ Prometheus (AMP)     │    │ Grafana (AMG)        │              │    │
│  │  └──────────┬───────────┘    └──────────────────────┘              │    │
│  │             │                                                       │    │
│  │             ├── MSK built-in Prometheus metrics                     │    │
│  │             ├── OpenSearch CloudWatch metrics (via YACE exporter)   │    │
│  │             ├── RDS CloudWatch metrics (via YACE exporter)          │    │
│  │             ├── Consumer /metrics (scraped by ADOT → remote write)  │    │
│  │             └── ECS container metrics (via AWS Distro for OTel)    │    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
│  ┌───────────────────┐  ┌───────────────────┐  ┌───────────────────┐       │
│  │ CloudWatch Alarms │  │ SNS Notifications │  │ CloudWatch Logs   │       │
│  └───────────────────┘  └───────────────────┘  └───────────────────┘       │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐  │
│  │  Public Subnets (10.0.101-103.0/24)                                  │  │
│  │  ┌─────────────────┐                                                  │  │
│  │  │ NAT Gateway     │  AMG provides its own managed endpoint URL       │  │
│  │  │ (outbound)      │  (no ALB needed for Grafana)                     │  │
│  │  └─────────────────┘                                                  │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────┘
```

## AWS Services Mapping

| Component | Docker (Original) | AWS Service | Notes |
|-----------|-------------------|-------------|-------|
| Kafka (3 brokers) | `apache/kafka:3.9.0` | **Amazon MSK** (Serverless or Provisioned) | KRaft mode, 3 AZ deployment |
| Elasticsearch (3 nodes) | `elasticsearch:8.17.0` | **Amazon OpenSearch Service** | 3 data nodes across AZs |
| PostgreSQL | `postgres:16` | **Amazon RDS for PostgreSQL** | Multi-AZ for HA, db.t3.micro |
| Producer | Python container | **ECS Fargate** task | 0.25 vCPU, 512MB |
| Consumer | Python container | **ECS Fargate** task | 0.5 vCPU, 1GB |
| Prometheus | `prom/prometheus` | **Amazon Managed Prometheus (AMP)** | Fully managed, HA |
| Grafana | `grafana/grafana` | **Amazon Managed Grafana (AMG)** | SSO integration, auto-scaling |
| kafka-exporter | `danielqsj/kafka-exporter` | **MSK built-in metrics** → AMP | Open Monitoring (Prometheus) |
| es-exporter | ES exporter | **CloudWatch metrics** → AMP via YACE | Or OpenSearch built-in metrics |
| pg-exporter | PG exporter | **RDS CloudWatch metrics** → AMP via YACE | Enhanced Monitoring |
| node-exporter | `prom/node-exporter` | **AWS Distro for OpenTelemetry (ADOT)** | ECS sidecar container |
| cAdvisor | `gcr.io/cadvisor/cadvisor` | **ECS Container Insights** | Built-in with CloudWatch agent |

## Key Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Kafka | **Amazon MSK (Provisioned, KRaft)** | Managed KRaft support, built-in Prometheus metrics endpoint |
| Search/Analytics | **Amazon OpenSearch Service** | Drop-in ES replacement, managed cluster with AZ awareness |
| Database | **Amazon RDS PostgreSQL** | Managed backups, Multi-AZ failover, monitoring included |
| Compute | **ECS Fargate** | Serverless containers, no EC2 management, task-level scaling |
| Monitoring | **AMP + AMG** | Fully managed Prometheus + Grafana, native AWS integration |
| Metrics pipeline | **ADOT sidecar + Prometheus remote write** | ADOT scrapes consumer `/metrics` and remote writes to AMP |
| IaC | **Terraform** | Multi-resource orchestration, state management, reproducible |
| Networking | **VPC with public/private subnets** | MSK/OpenSearch/RDS in private, NAT GW in public |

## Infrastructure as Code (Terraform)

### Module Structure

```
terraform/
├── main.tf                  # Provider config, backend (S3 + DynamoDB)
├── variables.tf             # Input variables
├── outputs.tf               # Endpoint outputs
├── vpc.tf                   # VPC, subnets, NAT, route tables
├── msk.tf                   # MSK cluster (KRaft, 3 brokers)
├── opensearch.tf            # OpenSearch domain (3 nodes)
├── rds.tf                   # RDS PostgreSQL instance
├── ecs.tf                   # ECS cluster, task definitions, services
├── monitoring.tf            # AMP workspace, AMG workspace
├── security-groups.tf       # All SG rules
├── iam.tf                   # Task execution roles, service roles
└── terraform.tfvars         # Environment-specific values
```

### Key Resources

```hcl
# MSK Cluster — KRaft mode, 3 brokers across AZs
resource "aws_msk_cluster" "main" {
  cluster_name           = "infra-demo-kafka"
  kafka_version          = "3.7.x.kraft"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info { volume_size = 100 }
    }
  }

  open_monitoring {
    prometheus {
      jmx_exporter  { enabled_in_broker = true }
      node_exporter { enabled_in_broker = true }
    }
  }
}

# OpenSearch — 3 data nodes across AZs
resource "aws_opensearch_domain" "main" {
  domain_name    = "infra-demo-search"
  engine_version = "OpenSearch_2.13"

  cluster_config {
    instance_type          = "t3.medium.search"
    instance_count         = 3
    zone_awareness_enabled = true
    zone_awareness_config {
      availability_zone_count = 3
    }
  }

  ebs_options {
    ebs_enabled = true
    volume_size = 50
    volume_type = "gp3"
  }
}

# RDS PostgreSQL — Multi-AZ
resource "aws_db_instance" "main" {
  identifier     = "infra-demo-pg"
  engine         = "postgres"
  engine_version = "16"
  instance_class = "db.t3.micro"
  allocated_storage = 20
  multi_az       = true
  db_subnet_group_name = aws_db_subnet_group.main.name
  vpc_security_group_ids = [aws_security_group.rds.id]
}
```

## Implementation Phases

### Phase 1: Networking & Base Infrastructure
- VPC with 3 public + 3 private subnets across AZs
- NAT Gateway for outbound from private subnets
- Security groups for MSK, OpenSearch, RDS, ECS
- S3 backend for Terraform state + DynamoDB locking

### Phase 2: Data Layer
- **Amazon MSK** cluster (KRaft, 3 brokers, `kafka.t3.small`)
  - Open Monitoring enabled (Prometheus JMX + Node metrics)
  - Topic auto-creation or pre-create `orders` topic (3 partitions, RF=3)
- **Amazon OpenSearch Service** domain (3 `t3.medium.search` nodes)
  - Index template for `orders-*` with mapping
  - Fine-grained access control disabled (demo simplicity)
- **Amazon RDS PostgreSQL** (db.t3.micro, Multi-AZ)
  - Init schema: `pipeline_batches`, `pipeline_errors` tables
  - Enhanced Monitoring enabled

### Phase 3: Compute Layer (ECS Fargate)
- **ECS Cluster** with Fargate capacity provider
- **Producer Task**:
  - confluent-kafka → MSK bootstrap brokers
  - 10 events/sec, e-commerce order events
  - ECR image, CloudWatch Logs
- **Consumer Task**:
  - confluent-kafka + opensearch-py + psycopg2 + prometheus-client
  - Batch 50 → bulk index OpenSearch → PG metadata → manual commit
  - ADOT sidecar scrapes consumer `/metrics` endpoint and remote writes to AMP
  - ADOT also collects ECS container metrics

### Phase 4: Monitoring Stack
- **Amazon Managed Prometheus (AMP)**:
  - Workspace for all metrics ingestion
  - Sources: MSK Open Monitoring, ADOT (scrapes consumer `/metrics` + ECS container metrics)
  - CloudWatch metrics via YACE exporter (runs as ECS task)
  - Alert rules via AMP Rule Groups (same PromQL as self-hosted)
- **Amazon Managed Grafana (AMG)**:
  - AMP as default datasource
  - 4 dashboards (same panels as Docker version)
  - Built-in managed endpoint URL (no ALB needed)

### Phase 5: Observability Dashboards (4 dashboards in AMG)

#### 1. Pipeline Health (HOME)
- E2E throughput (events/sec from consumer metrics)
- Latency heatmap (P50/P95/P99 from `pipeline_e2e_latency_seconds`)
- Error rate by type
- Batch processing stats from PG

#### 2. Kafka Overview (MSK Metrics)
- Active broker count
- Under-replicated partitions (`kafka_server_ReplicaManager_UnderReplicatedPartitions`)
- Consumer group lag (`kafka_consumergroup_lag`)
- Bytes in/out per broker
- ISR shrink/expand rate

#### 3. OpenSearch Overview
- Cluster health status (green/yellow/red)
- Indexing rate (`IndexingRate`)
- JVM memory pressure per node
- Searchable documents count
- Shard status (active/unassigned)

#### 4. System Resources (ECS + Host)
- ECS task CPU/memory utilization (Container Insights)
- MSK broker disk usage
- OpenSearch storage utilization
- RDS CPU/connections/IOPS

### Phase 6: Chaos Engineering (3 Scenarios)

#### Scenario 1: MSK Broker Failure
```bash
# AWS doesn't allow direct broker stop, so we simulate via:
# Option A: Reboot broker via AWS CLI
aws kafka reboot-broker --cluster-arn $MSK_ARN --broker-ids 2

# Observe in Grafana (Kafka dashboard):
# - ISR shrink events
# - Under-replicated partitions spike
# - Consumer lag increase during leader election
# - Automatic recovery (MSK manages broker restart)
```

#### Scenario 2: OpenSearch Cluster Stress
```bash
# Managed OpenSearch doesn't allow direct node stop.
# Instead, simulate cluster stress via heavy bulk indexing to trigger circuit breakers.

# Option A: Scale down from 3 to 2 data nodes via Terraform/Console
aws opensearch update-domain-config \
  --domain-name infra-demo-search \
  --cluster-config InstanceCount=2

# Observe in Grafana (OpenSearch dashboard):
# - Cluster health: GREEN → YELLOW (unassigned replica shards)
# - Shard rebalancing activity across remaining nodes
# - JVM memory pressure increases
# - Indexing continues but with higher latency

# Option B: Inject bulk load to trigger circuit breakers
# Run a separate load generator pushing large bulk requests

# Recover (scale back to 3 nodes):
aws opensearch update-domain-config \
  --domain-name infra-demo-search \
  --cluster-config InstanceCount=3

# Verify: YELLOW → GREEN, shards rebalanced across 3 nodes
```

#### Scenario 3: Slow Consumer
```bash
# Step 1: Register a new task definition revision with SLOW_DELAY_MS
# (copy current task def, add environment variable, register as new revision)
aws ecs describe-task-definition --task-definition consumer \
  --query 'taskDefinition' > /tmp/taskdef.json
# Edit /tmp/taskdef.json to add {"name":"SLOW_DELAY_MS","value":"3000"} to environment
aws ecs register-task-definition --cli-input-json file:///tmp/taskdef-slow.json

# Step 2: Update service to use the slow revision
aws ecs update-service --cluster infra-demo \
  --service consumer \
  --task-definition consumer-slow:1 \
  --force-new-deployment

# Observe in Grafana (Pipeline Health dashboard):
# - Consumer lag grows linearly
# - E2E latency climbs
# - Throughput drops

# Recover: update service back to original task definition
aws ecs update-service --cluster infra-demo \
  --service consumer \
  --task-definition consumer:1 \
  --force-new-deployment
```

### Phase 7: Documentation & Demo
- `README.md`: Architecture, quick start, dashboard descriptions
- `docs/architecture.md`: Mermaid diagram, data flow, failure domains, AWS Well-Architected alignment
- `docs/runbook.md`: Per-scenario symptoms → diagnosis → resolution → PromQL queries
- `docs/cost-estimate.md`: Estimated monthly cost breakdown
- Screenshots in `docs/screenshots/`

## Project Structure

```
infra-monitoring-demo/
├── terraform/
│   ├── main.tf, variables.tf, outputs.tf
│   ├── vpc.tf, security-groups.tf, iam.tf
│   ├── msk.tf, opensearch.tf, rds.tf
│   ├── ecs.tf, monitoring.tf
│   └── terraform.tfvars
├── producer/
│   ├── Dockerfile
│   ├── producer.py
│   ├── event_schemas.py
│   └── requirements.txt
├── consumer/
│   ├── Dockerfile
│   ├── consumer.py
│   ├── es_indexer.py
│   ├── pg_tracker.py
│   └── requirements.txt
├── config/
│   ├── grafana/dashboards/
│   │   ├── pipeline-health.json
│   │   ├── kafka-overview.json
│   │   ├── opensearch-overview.json
│   │   └── system-resources.json
│   ├── opensearch/index-template.json
│   └── postgres/init.sql
├── scripts/
│   ├── deploy.sh              # Terraform apply + ECR push + ECS deploy
│   ├── health-check.sh        # Verify all AWS resources healthy
│   ├── teardown.sh            # Terraform destroy
│   └── chaos/
│       ├── reboot_broker.sh
│       ├── slow_consumer.sh
│       └── recover_all.sh
├── docs/
│   ├── architecture.md
│   ├── runbook.md
│   ├── cost-estimate.md
│   └── screenshots/
├── Makefile                   # make deploy/destroy/chaos-broker/etc.
└── README.md
```

## Estimated Monthly Cost (ap-northeast-1)

| Service | Spec | Est. Cost/month |
|---------|------|-----------------|
| MSK (3 × kafka.t3.small) | 3 brokers, 100GB EBS each | ~$200 |
| OpenSearch (3 × t3.medium.search) | 3 nodes, 50GB gp3 each | ~$180 |
| RDS PostgreSQL (db.t3.micro) | Multi-AZ, 20GB gp3 | ~$30 |
| ECS Fargate (2 tasks) | 0.75 vCPU total, 1.5GB total | ~$25 |
| AMP | Metrics ingestion + storage | ~$15 |
| AMG | 1 workspace | ~$9 |
| NAT Gateway | 1 AZ | ~$35 |
| CloudWatch | Logs + metrics | ~$10 |
| **Total** | | **~$504/month** |

> For demo purposes, use `terraform apply` → run demo → `terraform destroy` to minimize cost. A 4-hour demo session costs ~$2.80.

## Prerequisites

```bash
# AWS CLI configured
aws configure

# Terraform installed
terraform -version  # >= 1.7

# Docker for building images
docker --version

# Push images to ECR
aws ecr get-login-password | docker login --username AWS --password-stdin $ECR_URI
```

## Quick Start

```bash
git clone https://github.com/yzubot/infra-monitoring-demo.git
cd infra-monitoring-demo

# Deploy infrastructure
cd terraform && terraform init && terraform apply

# Build and push container images
make build-push

# Wait for services to be healthy (~5 min)
make health

# Open Grafana (URL from terraform output)
terraform output grafana_url
```

## License

MIT
