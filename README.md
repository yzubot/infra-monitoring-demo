# Infrastructure Monitoring Demo

> AWS-based Medallion Architecture data platform (Bronze → Silver → Gold) with comprehensive monitoring, anomaly detection, and chaos engineering demonstration.

## Architecture

```
                                    AWS Cloud (ap-northeast-1)
┌──────────────────────────────────────────────────────────────────────────────────────┐
│                                                                                      │
│  1. Ingestion Layer          2. Processing Layer           3. Serving & Analysis     │
│     (Bronze)                    (Silver)                      Layer (Gold)           │
│                                                                                      │
│  ┌──────────┐    ┌──────────────────────────────┐    ┌──────────┐    ┌──────────┐   │
│  │          │    │   Amazon EMR Cluster          │    │          │    │ Amazon   │   │
│  │ External │    │   (Spark ETL Engine)          │    │ Amazon   │    │ Redshift │   │
│  │ Raw Data │    │                               │    │ S3       │    │ (Data    │   │
│  │          │    │  Instance Fleet: Stable       │    │ (Silver  │───▶│ Warehouse│──▶│
│  └────┬─────┘    │  ┌────────┐  ┌────────────┐  │    │  Zone /  │    │ MPP)     │   │
│       │          │  │ Master │  │ Core Nodes │  │    │  Staging)│    └──────────┘   │
│       ▼          │  │(On-Dem)│  │ (On-Demand)│  │    └──────────┘     COPY cmd  ▲   │
│  ┌──────────┐    │  └────────┘  └────────────┘  │                               │   │
│  │ Amazon   │    │                               │    Tasks:                     │   │
│  │ S3       │───▶│  Instance Fleet: Flexible     │    · hash_generation     Data │   │
│  │ (Raw     │    │  ┌───────┐  ┌───────┐        │    · deduplication   Scientists│
│  │  Zone)   │    │  │ Task  │  │ Task  │ ···    │    · cleaning              │   │
│  └──────────┘    │  │ Node  │  │ Node  │        │                            │   │
│                  │  │(Spot) │  │(Spot) │        │    Advantages:              │   │
│  Data Format:    │  └───────┘  └───────┘        │    · Deep Spark Tuning     │   │
│  Parquet/JSON    │  Linear Scale for 3x Data    │    · Spot for Cost Reduction   │
│                  └──────────────────────────────┘                                │   │
│                                                                                      │
│  ┌──────────────────────────────────────────────────────────────────────────────┐    │
│  │                           Monitoring Layer                                   │    │
│  │                                                                              │    │
│  │  ┌─────────────────┐    ┌──────────────────┐    ┌──────────────────┐        │    │
│  │  │ CloudWatch      │───▶│ Amazon Managed   │───▶│ Amazon Managed   │        │    │
│  │  │ (Metrics + Logs │    │ Prometheus (AMP) │    │ Grafana (AMG)    │        │    │
│  │  │  + Alarms)      │    └──────────────────┘    └──────────────────┘        │    │
│  │  └─────────────────┘                                                         │    │
│  │       │                                                                      │    │
│  │       ├── S3 request metrics + bucket size                                   │    │
│  │       ├── EMR cluster metrics (YARN, HDFS, Spark jobs, node health)          │    │
│  │       ├── Redshift query performance, WLM, disk, connections                 │    │
│  │       └── SNS alerting for anomaly thresholds                                │    │
│  └──────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                      │
│  ┌──────────────┐                                                                    │
│  │ NAT Gateway  │  (outbound for private subnets)                                   │
│  └──────────────┘  AMG provides its own managed endpoint URL                        │
│                                                                                      │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

## Medallion Architecture Overview

| Layer | AWS Service | Data Format | Purpose |
|-------|-------------|-------------|---------|
| **Bronze (Raw)** | Amazon S3 | Parquet / JSON | Single source of truth, immutable, low-cost storage |
| **Silver (Processing)** | Amazon EMR (Spark) | Parquet (cleaned) | ETL: hash generation, deduplication, cleaning |
| **Gold (Serving)** | Amazon Redshift | Columnar (MPP) | Aggregated features, sub-second SQL queries for Data Scientists |

## Key Design Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Data Lake Storage | **Amazon S3** (Raw + Silver zones) | Immutable, scalable, low cost, Parquet/JSON support |
| ETL Engine | **Amazon EMR** (Spark) | Deep Spark tuning, Instance Fleets for cost optimization |
| Cost Optimization | **Spot Instances** for Task Nodes | Up to 70% savings, linear horizontal scaling for 3x data bursts |
| Cluster Stability | **On-Demand** for Master + Core | Ensures HDFS stability and cluster availability |
| Data Warehouse | **Amazon Redshift** | MPP architecture, columnar storage, sub-second query response |
| Data Load | **S3 → COPY command → Redshift** | Fastest bulk load method, parallel ingestion from S3 manifests |
| Monitoring | **CloudWatch + AMP + AMG** | Native AWS metrics + Prometheus/Grafana for unified dashboards |
| IaC | **Terraform** | Multi-resource orchestration, state management, reproducible |

## Infrastructure as Code (Terraform)

### Module Structure

```
terraform/
├── main.tf                  # Provider config, backend (S3 + DynamoDB)
├── variables.tf             # Input variables
├── outputs.tf               # Endpoint outputs
├── vpc.tf                   # VPC, subnets, NAT, route tables
├── s3.tf                    # S3 buckets (raw-zone, silver-zone, logs)
├── emr.tf                   # EMR cluster (Spark, Instance Fleets)
├── redshift.tf              # Redshift cluster
├── monitoring.tf            # AMP workspace, AMG workspace, CloudWatch
├── security-groups.tf       # All SG rules
├── iam.tf                   # EMR roles, Redshift roles, S3 access policies
└── terraform.tfvars         # Environment-specific values
```

### Key Resources

```hcl
# S3 Buckets — Bronze and Silver zones
resource "aws_s3_bucket" "raw_zone" {
  bucket = "infra-demo-raw-zone"
}

resource "aws_s3_bucket" "silver_zone" {
  bucket = "infra-demo-silver-zone"
}

# EMR Cluster — Spark ETL with Instance Fleets
resource "aws_emr_cluster" "main" {
  name          = "infra-demo-etl"
  release_label = "emr-7.5.0"
  applications  = ["Spark", "Hadoop"]
  service_role  = aws_iam_role.emr_service.arn

  ec2_attributes {
    instance_profile = aws_iam_instance_profile.emr_ec2.arn
    subnet_id        = aws_subnet.private[0].id
    key_name         = var.key_pair_name
  }

  # Master — On-Demand for stability
  master_instance_fleet {
    name                      = "master-fleet"
    target_on_demand_capacity = 1
    instance_type_configs {
      instance_type     = "m5.xlarge"
      weighted_capacity = 1
    }
  }

  # Core — On-Demand for HDFS stability
  core_instance_fleet {
    name                      = "core-fleet"
    target_on_demand_capacity = 2
    instance_type_configs {
      instance_type     = "m5.xlarge"
      weighted_capacity = 1
    }
  }

  configurations_json = jsonencode([
    {
      Classification = "spark-defaults"
      Properties = {
        "spark.dynamicAllocation.enabled" = "true"
        "spark.sql.adaptive.enabled"      = "true"
      }
    }
  ])
}

# Task Node Fleet — Spot Instances for flexible scaling
resource "aws_emr_instance_fleet" "task" {
  cluster_id                = aws_emr_cluster.main.id
  name                      = "task-fleet"
  target_spot_capacity      = 4
  target_on_demand_capacity = 0

  instance_type_configs {
    instance_type     = "m5.xlarge"
    weighted_capacity = 1
    bid_price_as_percentage_of_on_demand_price = 60
  }

  instance_type_configs {
    instance_type     = "m5.2xlarge"
    weighted_capacity = 2
    bid_price_as_percentage_of_on_demand_price = 60
  }

  launch_specifications {
    spot_specification {
      allocation_strategy       = "capacity-optimized"
      timeout_action            = "SWITCH_TO_ON_DEMAND"
      timeout_duration_minutes  = 10
    }
  }
}

# Redshift Cluster — MPP Data Warehouse
resource "aws_redshift_cluster" "main" {
  cluster_identifier = "infra-demo-dw"
  database_name      = "analytics"
  master_username    = "admin"
  master_password    = var.redshift_password
  node_type          = "dc2.large"
  number_of_nodes    = 2
  cluster_type       = "multi-node"

  vpc_security_group_ids = [aws_security_group.redshift.id]
  cluster_subnet_group_name = aws_redshift_subnet_group.main.name

  enhanced_vpc_routing = true
  encrypted            = true
  skip_final_snapshot  = true
}
```

## Implementation Phases

### Phase 1: Networking & Storage
- VPC with 3 public + 3 private subnets across AZs
- NAT Gateway for outbound from private subnets
- Security groups for EMR, Redshift, S3 VPC Endpoint
- S3 buckets: `raw-zone` (Bronze), `silver-zone` (Silver/Staging), `logs`
- S3 lifecycle policies for cost optimization (IA after 30 days, Glacier after 90)

### Phase 2: Processing Layer (EMR)
- **Amazon EMR Cluster** with Spark, release `emr-7.5.0`
  - Master Node: 1 × `m5.xlarge` (On-Demand) — cluster coordination
  - Core Nodes: 2 × `m5.xlarge` (On-Demand) — HDFS storage + compute
  - Task Nodes: 4 × `m5.xlarge` (Spot, 60% bid) — compute-only, flexible scaling
- **Spark ETL Jobs**:
  - `hash_generation` — generate deterministic row hashes for deduplication
  - `deduplication` — remove duplicate records based on hash
  - `cleaning` — schema validation, null handling, data type casting
- Output: cleaned Parquet files → S3 Silver Zone
- **Spark tuning**: dynamic allocation enabled, AQE (Adaptive Query Execution)

### Phase 3: Serving Layer (Redshift)
- **Amazon Redshift** cluster (2 × `dc2.large`, Multi-Node)
  - COPY command to load data from S3 Silver Zone
  - Distribution key on high-cardinality column (e.g., `user_id`)
  - Sort key on timestamp for time-series query performance
  - WLM (Workload Management) with separate queues for ETL loads vs analyst queries
- Schema: `pipeline_batches`, `aggregated_features`, `data_quality_metrics`
- Enhanced VPC routing for secure S3 access

### Phase 4: Monitoring Stack
- **CloudWatch Metrics** (native integration):
  - S3: `BucketSizeBytes`, `NumberOfObjects`, `AllRequests`, `4xxErrors`
  - EMR: `IsIdle`, `AppsRunning`, `AppsPending`, `HDFSUtilization`, `MemoryAvailableMB`, `YARNMemoryAvailablePercentage`, `CoreNodesRunning`, `TaskNodesRunning`
  - Redshift: `CPUUtilization`, `PercentageDiskSpaceUsed`, `ReadIOPS`, `WriteIOPS`, `DatabaseConnections`, `QueryDuration`, `WLMQueueLength`
- **CloudWatch Alarms** → SNS → email/Slack:
  - EMR: HDFS utilization > 80%, YARN memory < 20%, Spot interruption events
  - Redshift: disk > 75%, CPU > 90% for 5 min, long-running queries > 300s
  - S3: 4xx error rate spike, unusual PUT/GET patterns
- **Amazon Managed Prometheus (AMP)**:
  - CloudWatch metrics ingested via YACE exporter (ECS Fargate task)
  - Custom Spark job metrics via Spark Prometheus sink → ADOT → AMP
- **Amazon Managed Grafana (AMG)**:
  - AMP + CloudWatch as datasources
  - 4 dashboards auto-provisioned
  - Built-in managed endpoint URL (no ALB needed)

### Phase 5: Observability Dashboards (4 dashboards in AMG)

#### 1. Pipeline Health (HOME)
- ETL job status (running / succeeded / failed)
- S3 Raw Zone → Silver Zone throughput (objects/hour, bytes processed)
- Redshift COPY job duration and row counts
- Data quality metrics (deduplication rate, null rate, schema violations)
- End-to-end pipeline latency (ingestion → queryable)

#### 2. EMR Cluster Overview
- Cluster state and node counts (Master / Core / Task)
- YARN memory and vCore utilization
- HDFS utilization % and replication status
- Spark job duration, stages, task failures
- Spot Instance interruption events and fallback to On-Demand
- Instance Fleet capacity (target vs running)

#### 3. Redshift Overview
- CPU utilization and disk space % per node
- Query throughput (queries/min) and avg duration
- WLM queue depth and queue wait time
- COPY command performance (rows/sec, duration)
- Connection count (active vs max)
- Top slow queries table

#### 4. Cost & Resources
- EMR instance hours (On-Demand vs Spot breakdown)
- S3 storage growth over time (Raw vs Silver zones)
- Redshift compute utilization
- Estimated daily/monthly cost trend
- Spot savings vs On-Demand baseline

### Phase 6: Chaos Engineering (3 Scenarios)

#### Scenario 1: Spot Instance Interruption
```bash
# Simulate Spot interruption by terminating Task Nodes
aws ec2 terminate-instances --instance-ids $(
  aws emr list-instances --cluster-id $EMR_CLUSTER_ID \
    --instance-fleet-type TASK --instance-states RUNNING \
    --query 'Instances[0].Ec2InstanceId' --output text
)

# Observe in Grafana (EMR dashboard):
# - TaskNodesRunning drops
# - YARN available memory decreases
# - Running Spark jobs may see task retries
# - Instance Fleet auto-replenishes from Spot pool (or falls back to On-Demand)

# Recovery is automatic — EMR Instance Fleet manages replacement
# Verify: TaskNodesRunning returns to target capacity
```

#### Scenario 2: Redshift Disk Pressure
```bash
# Inject: Load large volume of data to push disk utilization high
# Run repeated COPY commands from a large S3 dataset

aws redshift-data execute-statement \
  --cluster-identifier infra-demo-dw \
  --database analytics \
  --sql "COPY large_table FROM 's3://infra-demo-silver-zone/stress-test/' IAM_ROLE '$REDSHIFT_ROLE' FORMAT AS PARQUET;"

# Observe in Grafana (Redshift dashboard):
# - PercentageDiskSpaceUsed climbs toward 75% alarm threshold
# - WriteIOPS spikes
# - Query latency increases for concurrent queries
# - CloudWatch Alarm fires → SNS notification

# Recover: VACUUM and DELETE old data
aws redshift-data execute-statement \
  --cluster-identifier infra-demo-dw \
  --database analytics \
  --sql "DELETE FROM large_table WHERE load_timestamp < DATEADD(hour, -1, GETDATE()); VACUUM large_table;"

# Verify: disk usage drops, alarm resolves
```

#### Scenario 3: EMR Core Node Failure
```bash
# Simulate by terminating one Core Node
aws ec2 terminate-instances --instance-ids $(
  aws emr list-instances --cluster-id $EMR_CLUSTER_ID \
    --instance-fleet-type CORE --instance-states RUNNING \
    --query 'Instances[0].Ec2InstanceId' --output text
)

# Observe in Grafana (EMR dashboard):
# - CoreNodesRunning drops from 2 to 1
# - HDFS under-replicated blocks appear
# - YARN capacity decreases
# - Running Spark jobs may fail stages (retry automatically)
# - EMR auto-replaces Core node (On-Demand, takes a few minutes)

# Recovery is automatic — EMR replaces the Core node
# Verify: CoreNodesRunning back to 2, HDFS replication restored
```

### Phase 7: Documentation & Demo
- `README.md`: Architecture, quick start, dashboard descriptions
- `docs/architecture.md`: Mermaid diagram, data flow, Bronze/Silver/Gold explanation
- `docs/runbook.md`: Per-scenario symptoms → diagnosis → resolution → CloudWatch queries
- `docs/cost-estimate.md`: Estimated monthly cost breakdown with Spot savings analysis
- Screenshots in `docs/screenshots/`

## Project Structure

```
infra-monitoring-demo/
├── terraform/
│   ├── main.tf, variables.tf, outputs.tf
│   ├── vpc.tf, security-groups.tf, iam.tf
│   ├── s3.tf, emr.tf, redshift.tf
│   ├── monitoring.tf
│   └── terraform.tfvars
├── spark-jobs/
│   ├── hash_generation.py       # PySpark: generate row hashes
│   ├── deduplication.py         # PySpark: remove duplicates by hash
│   ├── cleaning.py              # PySpark: schema validation + cleaning
│   └── requirements.txt
├── redshift/
│   ├── create_tables.sql        # DDL for analytics schema
│   ├── copy_commands.sql        # COPY templates for S3 → Redshift
│   └── wlm_config.json         # Workload Management queue config
├── config/
│   ├── grafana/dashboards/
│   │   ├── pipeline-health.json
│   │   ├── emr-overview.json
│   │   ├── redshift-overview.json
│   │   └── cost-resources.json
│   └── cloudwatch/
│       └── alarm_definitions.json
├── scripts/
│   ├── deploy.sh                # Terraform apply + submit Spark steps
│   ├── health-check.sh          # Verify all AWS resources healthy
│   ├── teardown.sh              # Terraform destroy
│   ├── submit_spark_job.sh      # EMR step submission helper
│   └── chaos/
│       ├── kill_spot_node.sh
│       ├── redshift_disk_pressure.sh
│       ├── kill_core_node.sh
│       └── recover_all.sh
├── sample-data/
│   ├── generate_sample.py       # Generate sample Parquet data for demo
│   └── upload_to_s3.sh          # Upload sample data to Raw Zone
├── docs/
│   ├── architecture.md
│   ├── runbook.md
│   ├── cost-estimate.md
│   └── screenshots/
├── Makefile                     # make deploy/destroy/chaos-spot/etc.
└── README.md
```

## Estimated Monthly Cost (ap-northeast-1)

| Service | Spec | Est. Cost/month |
|---------|------|-----------------|
| EMR Master (1 × m5.xlarge) | On-Demand (~$0.296/hr incl. EMR) | ~$216 |
| EMR Core (2 × m5.xlarge) | On-Demand (~$0.296/hr × 2) | ~$432 |
| EMR Task (4 × m5.xlarge) | Spot (~60% of On-Demand) | ~$519 |
| Redshift (2 × dc2.large) | Multi-Node ($0.314/hr × 2) | ~$458 |
| S3 (Raw + Silver zones) | ~500GB total, Standard | ~$12 |
| AMP | Metrics ingestion + storage | ~$15 |
| AMG | 1 editor workspace | ~$9 |
| NAT Gateway | 1 AZ | ~$35 |
| CloudWatch | Metrics + Alarms + Logs | ~$20 |
| **Total** | | **~$1,716/month** |

> Prices based on ap-northeast-1 (Tokyo) On-Demand rates. EMR pricing = EC2 cost + EMR surcharge.
> For demo purposes, use `terraform apply` → run demo → `terraform destroy` to minimize cost.
> A 4-hour demo session costs approximately **$9.40**.
> Spot Instances save ~$346/month compared to all On-Demand for Task nodes.

## Prerequisites

```bash
# AWS CLI configured
aws configure

# Terraform installed
terraform -version  # >= 1.7

# EC2 key pair for EMR SSH access (optional, for debugging)
aws ec2 create-key-pair --key-name infra-demo-key
```

## Quick Start

```bash
git clone https://github.com/yzubot/infra-monitoring-demo.git
cd infra-monitoring-demo

# Deploy infrastructure
cd terraform && terraform init && terraform apply

# Upload sample data to S3 Raw Zone
make upload-sample-data

# Submit Spark ETL jobs to EMR
make run-etl

# Load processed data into Redshift
make load-redshift

# Verify pipeline health
make health

# Open Grafana (URL from terraform output)
terraform output grafana_url
```

## License

MIT
