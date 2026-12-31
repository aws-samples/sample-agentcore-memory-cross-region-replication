<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# AgentCore Memory Cross-Region DR

Complete CDK deployment for AgentCore Memory disaster recovery with cross-region replication and Record ID mapping. The current prototype assumes uni-directional replication from primary(us-east-1) to secondary(us-west-2) region. 

## Architecture

```
us-east-1 (Primary)                              us-west-2 (Secondary)
═══════════════════                              ═══════════════════════

┌─────────────────┐                              ┌─────────────────┐
│  AgentCore      │                              │  AgentCore      │
│  Memory         │                              │  Memory         │
│  (Streaming ON) │                              │  (Streaming OFF)│
└────────┬────────┘                              └────────▲────────┘
         │ CDC Events                                     │
         ▼                                                │
┌─────────────────┐                                       │
│  Kinesis        │                                       │
│  Stream         │                                       │
└────────┬────────┘                                       │
         │ Event Source                                   │
         ▼                                                │
┌─────────────────┐      Cross-Region API Calls          │
│  Lambda         │──────────────────────────────────────┘
│  Consumer       │
└────────┬────────┘
         │
┌────────▼────────┐
│  DynamoDB       │
│  Mapping Table  │
│  (Global Table) │
└─────────────────┘
```

**Note:** Lambda event source mappings require the Kinesis stream and Lambda to be in the **same region**. The Lambda is deployed in us-east-1 alongside the Kinesis stream, and makes cross-region API calls to replicate data to us-west-2.

## Assumptions in the architecture
- Uni-directional replication - Project considers only a uni-directional record replication from primary (us-east-1) to secondary (us-west-2) region. So records created, updated or deleted during failover state in secondary region will not reflect in original primary memory. 
- Pre-existing records not mapped - Records created in primary BEFORE the replication infrastructure was deployed will not have mapping entries. UPDATE/DELETE for these records will fail during failover.
- Mapping table is source of truth - If a mapping entry is missing or corrupted, the corresponding record in secondary becomes orphaned and inaccessible via the normal DR client flow.
- Eventual consistency - Replication is asynchronous via Kinesis/Lambda. There is a delay (typically seconds) between primary write and secondary availability. 
- No conflict resolution -  If the same logical record is modified in both regions (shouldn't happen, but could via direct API access), there is no conflict detection or resolution mechanism.
- Namespace transformation is one-way - Source namespaces get replicated/ prefix in secondary. Applications must be aware of this when querying secondary directly.


## Components

| Component | Region | Description |
|-----------|--------|-------------|
| AgentCore Memory (Primary) | us-east-1 | Source memory with CDC streaming enabled |
| AgentCore Memory (Secondary) | us-west-2 | Target memory for replicated records |
| Kinesis Data Stream | us-east-1 | Receives CDC events from primary memory |
| Lambda Consumer | **us-east-1** | Processes CDC events, replicates to secondary via cross-region API |
| DynamoDB Config Table | Global | Tracks active region and memory IDs |
| DynamoDB Mapping Table | Global | Maps source→target Record IDs |
| SQS Dead Letter Queue | us-east-1 | Failed replication events |
| CloudWatch Alarms | us-east-1 | Lambda errors, DLQ depth |

## Deployment

### Prerequisites

- AWS CLI configured with appropriate credentials
- Node.js 18+ and npm
- Python 3.12+
- AWS CDK CLI (`npm install -g aws-cdk`)

### Install Dependencies

```bash
git clone https://github.com/aws-samples/sample-agentcore-memory-cross-region-replication.git
cd sample-agentcore-memory-cross-region-replication

# Create and activate virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### Run Unit Tests

```bash
# Run all tests
pytest

# Run with coverage report
pytest --cov=lambda --cov-report=term-missing
```

### Deploy

Run these commands from the `sample-agentcore-memory-cross-region-replication` directory with the virtual environment from [Install Dependencies](#install-dependencies) activated.

```bash
# Bootstrap CDK (if not already done)
cdk bootstrap aws://ACCOUNT_ID/us-east-1
cdk bootstrap aws://ACCOUNT_ID/us-west-2

# Deploy all stacks
cdk deploy --all

# Seed the DR config table (DynamoDB) with memory IDs from CloudFormation outputs
python scripts/dr_client.py init
```

### Stacks Deployed

1. **AgentCoreMemoryDR-Global** (us-east-1)
   - DynamoDB Config Table (Global)
   - DynamoDB Mapping Table (Global)

2. **AgentCoreMemoryDR-Primary** (us-east-1)
   - Kinesis Data Stream
   - IAM Streaming Role

3. **AgentCoreMemoryDR-PrimaryMemory** (us-east-1)
   - AgentCore Memory with streaming enabled

4. **AgentCoreMemoryDR-SecondaryMemory** (us-west-2)
   - AgentCore Memory (replication target)

5. **AgentCoreMemoryDR-Replication** (us-east-1)
   - Lambda Consumer (consumes from local Kinesis, pushes to remote Memory)
   - SQS Dead Letter Queue
   - CloudWatch Alarms

6. **AgentCoreMemoryDR-LatencyTestPrimary** (us-east-1)
   - Lambda function for in-region latency testing
   - Direct memory retrieval (no mapping layer)

7. **AgentCoreMemoryDR-LatencyTestSecondary** (us-west-2)
   - Lambda function for in-region latency testing
   - DynamoDB mapping lookup + memory retrieval

## Latency Testing

### Overview

The DR solution includes Lambda-based latency testing infrastructure that measures real-world performance. Lambda functions are deployed **in each region alongside the Memory resources** to eliminate network latency from test machines and provide accurate in-region measurements.

### Why Lambda-Based Testing?

Lambda-based testing represents what an application actually experiences when running in the same region as the Memory.

### Test Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        Lambda-Based Latency Testing                          │
└─────────────────────────────────────────────────────────────────────────────┘

us-east-1 (Primary)                              us-west-2 (Secondary)
═══════════════════                              ═══════════════════════

┌─────────────────┐                              ┌─────────────────┐
│  Latency Test   │                              │  Latency Test   │
│  Lambda         │                              │  Lambda         │
└────────┬────────┘                              └────────┬────────┘
         │                                                │
         │ Direct API Call                                │ 1. DynamoDB Lookup
         │                                                │ 2. Memory API Call
         ▼                                                ▼
┌─────────────────┐                              ┌─────────────────┐
│  AgentCore      │                              │  DynamoDB       │
│  Memory         │                              │  Mapping Table  │──┐
│  (Primary)      │                              └─────────────────┘  │
└─────────────────┘                              ┌─────────────────┐  │
                                                 │  AgentCore      │◄─┘
                                                 │  Memory         │
                                                 │  (Secondary)    │
                                                 └─────────────────┘
```

### Running Latency Tests

```bash
# Activate virtual environment
source .venv/bin/activate

# test for production planning
python scripts/lambda_latency_analysis.py --records 10 --iterations 5 --warmup 2

# Save results to JSON file
python scripts/lambda_latency_analysis.py --records 5 --iterations 3 --output latency_results.json
```

### Benchmark Results

**Test Configuration:** 5 records, 3 iterations each, 1 warmup run. See [docs/latency-comparison.md](docs/latency-comparison.md) for the full analysis. Please note that these results are only indicative. Actual numbers may vary based on the regions selected, Lambda configuration, and other factors.

| Metric | Primary (us-east-1) | Secondary (us-west-2) |
|--------|---------------------|----------------------|
| **Average** | 160.35 ms | 98.47 ms |
| **Median** | 161.9 ms | 89.4 ms |
| **P95** | 207.79 ms | 127.33 ms |
| **P99** | 251.22 ms | 157.61 ms |
| **Min** | 111.2 ms | 81.9 ms |
| **Max** | 262.1 ms | 165.2 ms |

**Secondary Region Breakdown:**
| Component | Average | P95 | P99 | % of Total |
|-----------|---------|-----|-----|------------|
| DynamoDB Mapping Lookup | 5.0 ms | 6.21 ms | 6.57 ms | 5.1% |
| Memory Retrieval | 93.4 ms | 122.4 ms | 151.81 ms | 94.9% |

### Key Findings

1. **Minimal Mapping Layer Overhead**: DynamoDB lookup adds only ~5ms (5.1% of total latency) to secondary region access.

2. **Regional Performance Variation**: AgentCore Memory performance varies by region. In our tests, us-west-2 showed lower latency than us-east-1.

3. **DR Failover Impact**: During failover to secondary region, applications can expect similar or better latency performance, with the mapping layer adding negligible overhead.

## Long-Term Memory Strategies

The DR setup supports AgentCore Memory's built-in long-term memory strategies for automatic extraction and consolidation of knowledge from conversations.

### Configured Strategies

| Strategy | Name | Namespace Template | Description |
|----------|------|-------------------|-------------|
| **User Preference** | UserPreferenceExtractor | `/users/{actorId}/preferences/` | Extracts and stores user preferences from conversations |
| **Semantic** | SemanticFactExtractor | `/actors/{actorId}/facts/` | Extracts semantic facts and knowledge from conversations |

### Strategy Replication

Strategy-based records are replicated the same way as regular records, with namespace transformation:
- Source: `/users/user123/preferences/theme` → Target: `replicated/users/user123/preferences/theme`
- Source: `/actors/agent1/facts/project` → Target: `replicated/actors/agent1/facts/project`

The mapping table tracks additional metadata for strategy records:
- `is_strategy_record`: Boolean flag indicating strategy-based record
- `memory_strategy_id`: The strategy ID that generated the record

### Testing Strategies

```bash
# Test replication of both strategies (records are split evenly: 5 User Preference + 5 Semantic)
python scripts/replication_test.py --count 10 --actor-id testuser123

# Seed strategy-based records via dr_client
python scripts/dr_client.py seed --strategy user_preference --actor-id myuser --count 3
python scripts/dr_client.py seed --strategy semantic --actor-id myagent --count 3
```

## Testing

Day-to-day DR operations are done via the unified `dr_client.py` script, which handles status, initialization, CRUD operations, failover, and seeding. End-to-end replication and latency tests have their own scripts (see [Testing Strategies](#testing-strategies) and [Latency Testing](#latency-testing)).

### DR Client Commands

```bash
# Show current DR status
python scripts/dr_client.py status

# Initialize config from CloudFormation outputs
python scripts/dr_client.py init

# Seed sample records (creates in primary, waits for replication)
python scripts/dr_client.py seed --count 3
python scripts/dr_client.py seed --count 5 --namespace my-test-namespace

# Seed strategy-based records
python scripts/dr_client.py seed --strategy user_preference --actor-id user123 --count 5
python scripts/dr_client.py seed --strategy semantic --actor-id agent007 --count 5

# List records in active region
python scripts/dr_client.py list --namespace <namespace_prefix>

# Get a specific record (auto-translates ID during failover)
python scripts/dr_client.py get --record-id <record_id>

# Create a record (always in primary)
python scripts/dr_client.py create --namespace test/demo --content "Test content"

# Update a record (routes to active region with ID translation)
python scripts/dr_client.py update --record-id <record_id> --content "Updated content"

# Delete a record (routes to active region with ID translation)
python scripts/dr_client.py delete --record-id <record_id>

# Failover to secondary region
python scripts/dr_client.py failover --region us-west-2

# Failback to primary region
python scripts/dr_client.py failover --region us-east-1
```

### DR Scenarios

The DR client automatically handles record ID translation during failover:

1. **Primary active (us-east-1)**: Uses source record IDs directly for all operations
2. **Secondary active (us-west-2)**: Translates source→target record IDs via mapping table

### Write Operations During Failover

| Operation | Primary Active | Secondary Active (Failover) |
|-----------|---------------|----------------------------|
| **CREATE** | Creates in us-east-1 | Creates in us-east-1 (replicates via CDC) |
| **READ/GET** | Reads from us-east-1 | Translates ID, reads from us-west-2 |
| **UPDATE** | Updates in us-east-1 | Translates ID, updates directly in us-west-2 |
| **DELETE** | Deletes from us-east-1 | Translates ID, deletes directly from us-west-2 |

**Key behavior during failover:**
- **READ/UPDATE/DELETE**: Use the mapping table to translate source record ID → target record ID, then operate directly on the secondary region
- **CREATE**: Always goes to primary to ensure proper CDC event generation and replication flow

This design ensures:
1. Applications can continue operating during primary region outage
2. Updates and deletes work correctly with translated record IDs
3. New records are created through the normal replication flow when primary is available

### Client Request Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         DR Client Request Flow                               │
└─────────────────────────────────────────────────────────────────────────────┘

                              ┌─────────────┐
                              │  DR Client  │
                              │  (Request)  │
                              └──────┬──────┘
                                     │
                                     ▼
                    ┌────────────────────────────────┐
                    │  Step 1: Check Config Table    │
                    │  (DynamoDB Global Table)       │
                    │                                │
                    │  GET: PK = "ACTIVE_REGION"     │
                    │  Returns: { region: "..." }    │
                    └────────────────┬───────────────┘
                                     │
                         ┌───────────┴───────────┐
                         │                       │
                         ▼                       ▼
              ┌──────────────────┐    ┌──────────────────┐
              │ Active Region =  │    │ Active Region =  │
              │   us-east-1      │    │   us-west-2      │
              │   (PRIMARY)      │    │   (SECONDARY)    │
              └────────┬─────────┘    └────────┬─────────┘
                       │                       │
                       │                       ▼
                       │         ┌─────────────────────────────┐
                       │         │  Step 2: Lookup Mapping     │
                       │         │  (DynamoDB Mapping Table)   │
                       │         │                             │
                       │         │  GET: source_record_id      │
                       │         │       target_region         │
                       │         │                             │
                       │         │  Returns: target_record_id  │
                       │         └──────────────┬──────────────┘
                       │                        │
                       ▼                        ▼
              ┌──────────────────┐    ┌──────────────────┐
              │  Use Original    │    │  Use Translated  │
              │  Record ID       │    │  Record ID       │
              │                  │    │                  │
              │  mem-abc123...   │    │  mem-xyz789...   │
              └────────┬─────────┘    └────────┬─────────┘
                       │                       │
                       ▼                       ▼
              ┌──────────────────┐    ┌──────────────────┐
              │  Query Primary   │    │  Query Secondary │
              │  Memory          │    │  Memory          │
              │  (us-east-1)     │    │  (us-west-2)     │
              └──────────────────┘    └──────────────────┘


Example: GET Record "mem-abc123" during Failover
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  1. Client checks Config Table
     → Active Region = us-west-2 (SECONDARY)

  2. Client looks up Mapping Table
     → source_record_id: mem-abc123
     → target_record_id: mem-xyz789

  3. Client queries Secondary Memory with translated ID
     → GET mem-xyz789 from us-west-2

  4. Returns record to user (transparent translation)
```

## Use Cases

### Use Case 1: BatchDeleteMemoryRecords

When a record is deleted in primary:
1. Kinesis receives DELETE event with source Record ID
2. Lambda looks up mapping to find target Record ID
3. Lambda calls BatchDeleteMemoryRecords on secondary
4. Lambda deletes the mapping entry

### Use Case 2: BatchUpdateMemoryRecords

When a record is updated in primary:
1. Kinesis receives UPDATE event with source Record ID
2. Lambda looks up mapping to find target Record ID
3. Lambda calls BatchUpdateMemoryRecords on secondary with target ID

### Use Case 3: Memory Consolidation

When AgentCore consolidates memories in primary:
1. Kinesis receives UPDATE event (consolidation appears as update)
2. Lambda looks up mapping to find target Record ID
3. Lambda applies consolidation to correct record in secondary

## Cleanup

```bash
# Destroy all stacks
cdk destroy --all

# This will delete:
# - Both AgentCore Memories
# - Kinesis Stream
# - Lambda Consumer
# - DynamoDB Tables
# - Latency test Lambdas
# - IAM Roles
# - CloudWatch Alarms and Log Groups
# - SQS Queue
```

## Project Structure

```
sample-agentcore-memory-cross-region-replication/
│
├── 📄 Root Files
│   ├── app.py                       # CDK application entry point - defines and synthesizes all stacks
│   ├── cdk.json                     # CDK toolkit configuration (app command, context, feature flags)
│   ├── requirements.txt             # Python dependencies for CDK, Lambda, and scripts
│   ├── pytest.ini                   # Pytest configuration (test discovery and output options)
│   ├── ruff.toml                    # Ruff linter/formatter configuration for Python code
│   ├── dr_config.example.json       # Reference of the values a deployment produces (not read by any script;
│   │                                # `dr_client.py init` stores the real values in the DynamoDB config table)
│   ├── .gitignore                   # Excludes local config, CDK output, virtualenv and caches
│   ├── README.md                    # This documentation file
│   ├── LICENSE                      # License for the code
│   ├── NOTICE                       # Copyright notice
│   ├── CONTRIBUTING.md              # How to contribute
│   └── CODE_OF_CONDUCT.md           # Code of conduct
│
├── 📂 lambda/                       # Lambda Function Source Code
│   ├── handler.py                   # Replication Lambda - processes Kinesis CDC events, replicates
│   │                                # records to secondary region, manages DynamoDB mappings
│   ├── memory_cr_handler.py         # CloudFormation Custom Resource handler - creates/updates/deletes
│   │                                # AgentCore Memory instances with streaming configuration
│   ├── latency_test_primary.py      # Primary region latency test Lambda - direct memory retrieval
│   │                                # without mapping layer, measures baseline in-region latency
│   └── latency_test_secondary.py    # Secondary region latency test Lambda - DynamoDB mapping lookup
│                                    # + memory retrieval, measures DR failover latency
│
├── 📂 stacks/                       # CDK Stack Definitions
│   ├── __init__.py                  # Package initializer
│   ├── global_stack.py              # DynamoDB Global Tables stack - Config table (active region,
│   │                                # memory IDs) and Mapping table (source→target record mappings)
│   ├── regional_stack.py            # Regional infrastructure stack - Kinesis Data Stream for CDC
│   │                                # events, IAM role for streaming
│   ├── memory_stack.py              # AgentCore Memory stack - Custom Resource for creating Memory
│   │                                # instances with proper streaming and strategy configuration
│   ├── replication_stack.py         # Replication stack - Lambda consumer with Kinesis event source,
│   │                                # SQS Dead Letter Queue, CloudWatch alarms for monitoring
│   └── latency_test_stack.py        # Latency test infrastructure - Lambda functions in each region
│                                    # for production-accurate latency measurement
│
├── 📂 scripts/                      # CLI Tools and Testing Scripts
│   ├── dr_client.py                 # Unified DR management CLI - status, init, CRUD operations,
│   │                                # failover/failback, seeding test data, strategy-based records
│   ├── replication_test.py          # End-to-end replication test - creates records in primary,
│   │                                # verifies replication to secondary, validates mapping entries
│   ├── latency_analysis.py          # Local latency analysis - measures retrieval latency from
│   │                                # developer machine (includes network latency to AWS)
│   └── lambda_latency_analysis.py   # Lambda-based latency analysis - invokes test Lambdas for
│                                    # production-accurate in-region latency measurement
│
├── 📂 tests/                        # Unit Tests
│   ├── __init__.py                  # Package initializer
│   ├── conftest.py                  # Adds lambda/ to the import path for tests
│   ├── test_handler.py              # Unit tests for replication Lambda handler (CREATE/UPDATE/DELETE)
│   └── test_memory_cr_handler.py    # Unit tests for Memory Custom Resource handler
│
├── 📂 docs/                         # Documentation
│   ├── MAPPING_LAYER_PLAN.md        # Detailed design document for the record ID mapping architecture
│   ├── latency-comparison.md        # Detailed latency analysis comparing primary vs secondary region
│   │                                # retrieval, Lambda vs local testing methodology and results
│   └── cost-estimate.md             # Cost estimation for the DR solution components
│
└── 📂 cdk.out/                      # CDK synthesis output (created by `cdk synth`/`cdk deploy`, git-ignored)
    ├── *.template.json              # CloudFormation templates for each stack
    ├── *.assets.json                # Asset manifests for Lambda code bundles
    └── asset.*/                     # Lambda deployment packages
```

### Key Files by Purpose

| Category | File | Purpose |
|----------|------|---------|
| **Entry Point** | `app.py` | Defines all CDK stacks and their dependencies |
| **Replication** | `lambda/handler.py` | Core replication logic - Kinesis→Secondary Memory |
| **Memory Management** | `lambda/memory_cr_handler.py` | Creates AgentCore Memory via CloudFormation |
| **Latency Testing** | `scripts/lambda_latency_analysis.py` | Production-accurate latency measurement |
| **DR Operations** | `scripts/dr_client.py` | All DR management operations (failover, CRUD, UPDATE, DELETE, etc.) |
| **Testing** | `scripts/replication_test.py` | End-to-end replication verification (CREATE only) |
| **Documentation** | `docs/latency-comparison.md` | Comprehensive latency analysis and methodology |

### Scripts Capabilities Matrix

| Script | CREATE | UPDATE | DELETE | Failover | Latency Test |
|--------|--------|--------|--------|----------|--------------|
| `dr_client.py` | ✅ | ✅ | ✅ | ✅ | ❌ |
| `replication_test.py` | ✅ | ❌ | ❌ | ❌ | ❌ |
| `latency_analysis.py` | ❌ | ❌ | ❌ | ❌ | ✅ (local) |
| `lambda_latency_analysis.py` | ❌ | ❌ | ❌ | ❌ | ✅ (Lambda) |

> **Note:** `dr_client.py` is the only script that supports UPDATE and DELETE operations. During failover (secondary active), these operations translate the source record ID to target record ID via the mapping table and operate directly on the secondary region.

## Troubleshooting

### Records not replicating

1. Check Lambda logs in CloudWatch:
   ```bash
   aws logs tail /aws/lambda/agentcore-replication-consumer-primary --region us-east-1 --follow
   ```

2. Check DLQ for failed events:
   ```bash
   aws sqs receive-message --queue-url <DLQ_URL> --region us-east-1
   ```

3. Verify Kinesis stream has events:
   ```bash
   aws kinesis describe-stream --stream-name agentcore-memory-dr-stream-primary --region us-east-1
   ```

### Mapping not found for UPDATE/DELETE

If Lambda reports "mapping_not_found":
- The record may have been created before the mapping layer was deployed
- Recreate the record to generate a fresh mapping

### Memory creation fails

Check Custom Resource Lambda logs:
```bash
aws logs tail /aws/lambda/agentcore-memory-cr-handler-primary --region us-east-1
```

### Latency test Lambda errors

Check the latency test Lambda logs:
```bash
# Primary region Lambda
aws logs tail /aws/lambda/agentcore-latency-test-primary --region us-east-1 --follow

# Secondary region Lambda  
aws logs tail /aws/lambda/agentcore-latency-test-secondary --region us-west-2 --follow
```

Common issues:
- **Timeout**: Lambda has 5-minute timeout; reduce iterations if testing many records
- **Memory ID not found**: Run `python scripts/dr_client.py status` and check that the memory IDs in the `AgentCoreMemoryDRConfig` table (`MEMORY_ID_PRIMARY`, `MEMORY_ID_SECONDARY`) match the deployed memories. Re-run `python scripts/dr_client.py init` after a redeploy.
- **Permission denied**: Check that the Lambda role `agentcore-latency-test-role-<primary|secondary>` has `bedrock-agentcore:GetMemory`, `GetMemoryRecord` and `ListMemoryRecords` on the memory, and (secondary only) `dynamodb:GetItem` on the mapping table