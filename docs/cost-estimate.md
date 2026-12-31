<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# AgentCore Memory Cross-Region DR - Cost Estimate

This document provides a detailed cost estimate for running the AgentCore Memory Cross-Region Disaster Recovery (DR) prototype replicating from `us-east-1` (primary) to `us-west-2` (secondary).

> **Note:** Pricing is based on AWS public pricing as of September 2026. Actual costs may vary based on usage patterns, data sizes, and AWS pricing changes.

---

## Architecture Overview

The DR replication flow involves:

1. **Primary AgentCore Memory** (us-east-1) - Source memory store with streaming enabled
2. **Amazon Kinesis Data Streams** - Event stream for memory record changes
3. **AWS Lambda** - Consumer function that replicates records cross-region
4. **Secondary AgentCore Memory** (us-west-2) - Target memory store for DR
5. **Amazon DynamoDB Global Tables** - Record ID mapping and DR configuration

### Key Operational Assumptions

- **Normal operation**: All reads/writes go to primary region (us-east-1)
- **Failover scenario**: Reads switch to secondary region (us-west-2); writes still go to primary for replication
- **Retrievals happen from ONE region only** at any given time (either primary OR secondary during failover)

### Long-Term Memory Strategies

The DR setup includes two built-in long-term memory strategies that automatically extract and consolidate knowledge:

| Strategy | Name | Namespace Template | Purpose |
|----------|------|-------------------|---------|
| User Preference | UserPreferenceExtractor | `/users/{actorId}/preferences/` | Extracts user preferences |
| Semantic | SemanticFactExtractor | `/actors/{actorId}/facts/` | Extracts semantic facts |

**Cost Impact:** Strategy-based records are billed the same as regular long-term memory records. The estimates below already account for all record types.

---

## 1. AgentCore Memory Pricing

Based on [Amazon Bedrock AgentCore Pricing](https://aws.amazon.com/bedrock/agentcore/pricing/):

| Component | Unit Price | Description |
|-----------|------------|-------------|
| Short-term Memory (Events) | $0.25 / 1,000 events | Raw events created |
| Long-term Memory Storage | $0.75 / 1,000 records/month | Stored memory records |
| Long-term Memory Retrieval | $0.50 / 1,000 retrievals | Memory record retrieval calls |

### Workload Assumptions

Based on the "Personalized Coding Assistant Agent Implementation" example from AWS:

| Metric | Monthly Volume |
|--------|----------------|
| Short-term memory events | 100,000 |
| Long-term memory records stored | 10,000 |
| Long-term memory retrievals | 100,000 |

### Primary Region (us-east-1)

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Short-term memory events | 100,000 events × $0.25/1,000 | $25.00 |
| Long-term memory storage | 10,000 records × $0.75/1,000 | $7.50 |
| Long-term memory retrieval | 100,000 retrievals × $0.50/1,000 | $50.00 |
| **Subtotal Primary** | | **$82.50/month** |

### Secondary Region (us-west-2)

The secondary region receives replicated records and stores them for DR purposes. During **normal operation**, retrievals happen from the primary region only.

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Short-term memory events (replicated) | 100,000 events × $0.25/1,000 | $25.00 |
| Long-term memory storage | 10,000 records × $0.75/1,000 | $7.50 |
| Long-term memory retrieval | $0 (no retrievals during normal operation) | $0.00 |
| **Subtotal Secondary** | | **$32.50/month** |

### Total AgentCore Memory Cost

| Region | Monthly Cost | Notes |
|--------|--------------|-------|
| Primary (us-east-1) | $82.50 | Events + Storage + Retrievals |
| Secondary (us-west-2) | $32.50 | Events + Storage only (DR standby) |
| **Total Memory** | **$115.00/month** | |

> **During Failover**: If a failover occurs, retrieval costs ($50.00) shift from primary to secondary. The total Memory cost remains approximately the same.

---

## 2. Amazon Kinesis Data Streams Pricing

Based on [Amazon Kinesis Data Streams Pricing](https://aws.amazon.com/kinesis/data-streams/pricing/):

| Component | Unit Price (us-east-1) | Description |
|-----------|------------------------|-------------|
| Shard Hour | $0.015/shard/hour | Provisioned capacity |
| PUT Payload Units | $0.014/million units | Data ingestion (25KB per unit) |
| Extended Retention (>24hr) | $0.020/shard/hour | Optional extended retention |

### Assumptions

- **1 shard** (sufficient for 100,000 events/month = ~3,333 events/day = ~2.3 events/minute)
- **Average record size**: 2KB (JSON payload with content and metadata)
- **Retention**: 24 hours (default, sufficient for DR replication)

### Calculation (Provisioned Mode)

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Shard Hours | 1 shard × 24 hours × 31 days × $0.015 | $11.16 |
| PUT Payload Units | 100,000 records × 1 unit (2KB < 25KB) × $0.014/million | $0.0014 |
| **Total Kinesis (Provisioned)** | | **$11.16/month** |

### Kinesis On-Demand Alternative

For variable or low-throughput workloads, On-Demand mode offers pay-per-use pricing:

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Write units | 100,000 records × 1 unit × $0.04/million | $0.004 |
| Read units | 100,000 records × 1 unit × $0.04/million | $0.004 |
| **Total Kinesis (On-Demand)** | | **~$0.01/month** |

> **Recommendation**: For this workload (100K events/month), **On-Demand mode** is significantly more cost-effective than provisioned shards.

---

## 3. AWS Lambda Pricing

Based on [AWS Lambda Pricing](https://aws.amazon.com/lambda/pricing/):

| Component | Unit Price | Description |
|-----------|------------|-------------|
| Requests | $0.20/million requests | Per invocation |
| Duration | $0.0000166667/GB-second | Compute time |

### Assumptions

- **Memory**: 256 MB (as configured in `replication_stack.py`)
- **Average duration**: 500ms per record batch
- **Batch size**: 10 records per invocation
- **Total invocations**: 10,000 (for 100,000 records at batch size 10)

### Calculation

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Requests | 10,000 invocations × $0.20/million | $0.002 |
| Duration | 10,000 invocations × 0.5s × 0.25GB × $0.0000166667 | $0.021 |
| **Total Lambda** | | **~$0.03/month** |

> **Note:** Lambda includes 1 million free requests and 400,000 GB-seconds per month in the AWS Free Tier.

---

## 4. Amazon DynamoDB Global Tables Pricing

Based on [Amazon DynamoDB Pricing](https://aws.amazon.com/dynamodb/pricing/):

> **Note:** AWS reduced DynamoDB on-demand pricing by 50% and Global Tables replicated write pricing by up to 67% effective November 1, 2024. Replicated writes are now priced the same as single-region writes.

### On-Demand Pricing (us-east-1)

| Component | Unit Price | Description |
|-----------|------------|-------------|
| Write Request Units (WRU) | $0.625/million | Per write request (1KB per WRU) |
| Read Request Units (RRU) | $0.125/million | Per strongly consistent read (4KB per RRU) |
| Storage | $0.25/GB/month | Data storage per region |
| Global Tables Replicated Writes | $0.625/million rWRU | Same as single-region writes (after Nov 2024 price cut) |

*Source: [DynamoDB On-Demand Pricing](https://aws.amazon.com/dynamodb/pricing/on-demand/) - Prices verified for us-east-1*

### Tables

1. **AgentCoreMemoryRecordMapping** - Maps primary record IDs to secondary record IDs (1 entry per long-term record)
2. **AgentCoreMemoryDRConfig** - Stores DR configuration (active region, memory IDs)

### Assumptions

For every long-term memory record created in primary, there is a corresponding mapping entry in the DynamoDB Global Table:

| Item | Volume | Size |
|------|--------|------|
| Mapping entries | 10,000 items | ~200 bytes/item |
| Config entries | 5 items | ~100 bytes/item |
| **Total storage** | 10,005 items | ~2 MB |

### Write Operations (PutItem)

Every time a long-term record is created in the primary region, a mapping entry is written to DynamoDB:

| Operation | Calculation | Monthly Cost |
|-----------|-------------|--------------|
| PutItem (us-east-1) | 10,000 writes × $0.625/million | $0.00625 |
| Replicated writes (us-west-2) | 10,000 rWRU × $0.625/million | $0.00625 |
| **Total Write Cost** | | **$0.0125/month** |

### Read Operations (GetItem) - Optional

During record retrieval, the DR client may perform GetItem calls to translate record IDs (especially during failover). This is a separate, optional cost based on usage patterns:

| Scenario | GetItem Calls | Calculation | Monthly Cost |
|----------|---------------|-------------|--------------|
| Normal operation (no failover) | 0 | No lookups needed | $0.00 |
| During failover (100K retrievals) | 100,000 | 100,000 × $0.125/million | $0.0125 |

### Storage Cost

| Region | Calculation | Monthly Cost |
|--------|-------------|--------------|
| us-east-1 | 0.002 GB × $0.25 | $0.0005 |
| us-west-2 (replica) | 0.002 GB × $0.25 | $0.0005 |
| **Total Storage** | | **$0.001/month** |

### DynamoDB Cost Summary

| Scenario | Writes | Reads | Storage | **Total** |
|----------|--------|-------|---------|-----------|
| Normal operation (no failover) | $0.0125 | $0.00 | $0.001 | **$0.01/month** |
| With failover (100K GetItem) | $0.0125 | $0.0125 | $0.001 | **$0.03/month** |

---

## 5. Data Transfer Pricing

Based on [AWS Data Transfer Pricing](https://aws.amazon.com/ec2/pricing/on-demand/#Data_Transfer):

| Component | Unit Price | Description |
|-----------|------------|-------------|
| Cross-region transfer | $0.02/GB | us-east-1 to us-west-2 |

### Assumptions

- **Average record size**: 2KB
- **Total data transferred**: 100,000 records × 2KB = 200MB

### Calculation

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Cross-region data transfer | 0.2 GB × $0.02 | $0.004 |
| **Total Data Transfer** | | **~$0.01/month** |

---

## 6. CloudWatch Logs & Alarms

Based on [Amazon CloudWatch Pricing](https://aws.amazon.com/cloudwatch/pricing/):

| Component | Unit Price | Description |
|-----------|------------|-------------|
| Log Ingestion | $0.50/GB | Log data ingested |
| Log Storage | $0.03/GB/month | Archived log data |
| Alarms | $0.10/alarm/month | Standard alarms |

### Assumptions

- **Log volume**: ~1KB per Lambda invocation
- **Alarms**: 2 (Lambda errors, DLQ depth)
- **Log retention**: 1 week

### Calculation

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Log Ingestion | 10,000 invocations × 1KB = 0.01 GB × $0.50 | $0.005 |
| Log Storage | 0.01 GB × $0.03 | $0.0003 |
| Alarms | 2 alarms × $0.10 | $0.20 |
| **Total CloudWatch** | | **$0.21/month** |

---

## 7. SQS Dead Letter Queue

Based on [Amazon SQS Pricing](https://aws.amazon.com/sqs/pricing/):

| Component | Unit Price | Description |
|-----------|------------|-------------|
| Requests | $0.40/million requests | Standard queue operations |

### Calculation

Under normal operation (no failures), DLQ usage is minimal:

| Item | Calculation | Monthly Cost |
|------|-------------|--------------|
| Queue operations | ~100 requests × $0.40/million | ~$0.00 |
| **Total SQS** | | **~$0.01/month** |

---

## Total Cost Summary

### Monthly Cost Breakdown

| Service | Cost (Normal Operation) | Cost (With Failover) |
|---------|-------------------------|----------------------|
| AgentCore Memory (Primary) | $82.50 | $82.50 |
| AgentCore Memory (Secondary) | $32.50 | $82.50* |
| Kinesis Data Streams (On-Demand) | $0.01 | $0.01 |
| AWS Lambda | $0.03 | $0.03 |
| DynamoDB Global Tables | $0.01 | $0.03 |
| Data Transfer | $0.01 | $0.01 |
| CloudWatch | $0.21 | $0.21 |
| SQS DLQ | $0.01 | $0.01 |
| **Monthly Total** | **$115.28** | **$165.30** |
| **Annual Total** | **$1,383.36** | **$1,983.60** |

*\*During failover, retrieval costs shift from primary to secondary ($50 retrieval cost moves to secondary region)*

### Cost Breakdown by Category (Normal Operation)

```
AgentCore Memory:  $115.00  (99.8% of total)
├── Primary:        $82.50  (Events + Storage + Retrievals)
└── Secondary:      $32.50  (Events + Storage, no retrievals)

Infrastructure:      $0.28  (0.2% of total)
├── Kinesis:         $0.01  (On-Demand)
├── Lambda:          $0.03
├── DynamoDB:        $0.01  (Writes + Storage only, no GetItem during normal ops)
├── Data Transfer:   $0.01
├── CloudWatch:      $0.21
└── SQS:             $0.01
```

### DynamoDB Cost Detail

| Operation | When It Occurs | Monthly Volume | Monthly Cost |
|-----------|----------------|----------------|--------------|
| **PutItem** (write mapping entry) | Every long-term record created | 10,000 writes | $0.00625 |
| **Replicated writes** (to us-west-2) | Automatic via Global Tables | 10,000 rWRU | $0.00625 |
| **Storage** (both regions) | Always | 2 MB × 2 regions | $0.001 |
| **GetItem** (lookup mapping) | Only during failover | 0-100,000 | $0.00-$0.0125 |

---

## Comparison with Single-Region Deployment

| Deployment | Monthly Cost | Notes |
|------------|--------------|-------|
| Single Region (no DR) | $82.50 | Primary Memory only |
| Cross-Region DR (normal ops) | $115.28 | Primary + Secondary Memory + Replication |
| Cross-Region DR (during failover) | $115.28* | Retrieval costs shift to secondary |
| **DR Premium** | **$32.78 (40%)** | Additional cost for DR capability |

*\*Total stays the same during failover - retrieval costs simply move from primary to secondary region*

The cross-region DR solution adds approximately **40%** to the Memory costs, primarily due to:
- Duplicate storage in the secondary region ($7.50)
- Replicated short-term events in secondary ($25.00)
- Minimal infrastructure costs ($0.28)

---

## Scaling Considerations

### Cost at Different Scales

Assuming the same ratio: 10x events per record stored, 10x retrievals per record stored.

| Scale | Short-term Events | Records Stored | Retrievals | Memory Cost | Infra Cost | **Total/Month** |
|-------|-------------------|----------------|------------|-------------|------------|-----------------|
| Small | 100,000 | 10,000 | 100,000 | $115.00 | $0.28 | **$115.28** |
| Medium | 500,000 | 50,000 | 500,000 | $575.00 | $1.00 | **$576.00** |
| Large | 1,000,000 | 100,000 | 1,000,000 | $1,150.00 | $2.00 | **$1,152.00** |
| Enterprise | 10,000,000 | 1,000,000 | 10,000,000 | $11,500.00 | $15.00 | **$11,515.00** |

### Memory Cost Breakdown by Scale

| Scale | Primary Memory | Secondary Memory | Total Memory |
|-------|----------------|------------------|--------------|
| Small | $82.50 | $32.50 | $115.00 |
| Medium | $412.50 | $162.50 | $575.00 |
| Large | $825.00 | $325.00 | $1,150.00 |
| Enterprise | $8,250.00 | $3,250.00 | $11,500.00 |

### DynamoDB Cost at Scale

| Scale | Records (Mapping Entries) | PutItem + Replication | Storage | GetItem (Failover) | **Total DynamoDB** |
|-------|---------------------------|----------------------|---------|-------------------|-------------------|
| Small | 10,000 | $0.0125 | $0.001 | $0.0125* | **$0.01-$0.03** |
| Medium | 50,000 | $0.0625 | $0.003 | $0.0625* | **$0.07-$0.13** |
| Large | 100,000 | $0.125 | $0.005 | $0.125* | **$0.13-$0.26** |
| Enterprise | 1,000,000 | $1.25 | $0.05 | $1.25* | **$1.30-$2.55** |

*\*GetItem costs only apply during failover scenarios*

### Recommendations for Cost Optimization

1. **Use Kinesis On-Demand** - Saves $11/month compared to provisioned shards for this workload

2. **Optimize retrieval calls** - Retrievals are the largest single cost ($50/month). Consider:
   - Caching frequently accessed records in your application
   - Batching retrieval requests where possible

3. **Right-size event generation** - Short-term events cost $0.25/1,000. Consolidate events where appropriate

4. **Monitor usage patterns** - Set up AWS Cost Explorer alerts to track Memory costs by region

5. **Consider retrieval patterns during DR** - Secondary region has no retrieval costs during normal operation. After failover, retrieval costs shift to secondary (total remains the same)

---

## Reference: AWS Pricing Example

The following example from AWS documentation validates our pricing calculations:

> **Example: Personalized Coding Assistant Agent Implementation**
> 
> With 100,000 monthly short-term memory events, 10,000 stored long-term memory records, and 20,000 monthly memory record retrieval calls:
> - Short-term memory: 100,000 events × $0.25/1,000 = $25
> - Long-term memory storage: 10,000 memories × $0.75/1,000 = $7.50
> - Long-term memory retrieval: 20,000 retrievals × $0.50/1,000 = $10
> - **Monthly total: $42.50**

*Content was rephrased for compliance with licensing restrictions. Source: [AWS Bedrock AgentCore Pricing](https://aws.amazon.com/bedrock/agentcore/pricing/)*

Our estimate uses the same event and storage volumes but with **5x more retrievals** (100,000 vs 20,000), which accounts for the higher retrieval cost ($50 vs $10).

---

## Additional Costs Not Included

The following costs are **not included** in this estimate:

1. **Bedrock model inference** - If using built-in memory strategies that invoke LLMs
2. **VPC endpoints** - If using PrivateLink for enhanced security
3. **AWS Support** - Business or Enterprise support plans
4. **Development/testing** - Costs incurred during development and testing phases

---

## Cost Calculator Reference

For custom estimates, use the [AWS Pricing Calculator](https://calculator.aws/#/):

1. Add **Amazon Kinesis Data Streams** with your expected throughput
2. Add **AWS Lambda** with memory and invocation estimates
3. Add **Amazon DynamoDB** with Global Tables enabled
4. Add **Amazon CloudWatch** for logs and alarms

---

*Last Updated: September 2026*
