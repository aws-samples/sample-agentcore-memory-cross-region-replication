<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# AgentCore Memory DR - Latency Comparison Analysis

This document analyzes the latency impact of the mapping layer in the Disaster Recovery (DR) architecture for AgentCore Memory. It compares record retrieval performance between the primary region (normal operation) and secondary region (DR failover scenario). Please note that the numbers in this document are only indicative. Actual numbers may vary based on the regions selected, Lambda configuration, and other factors.

## Table of Contents

- [Overview](#overview)
- [Application Flow](#application-flow)
  - [Primary Region Flow](#primary-region-flow)
  - [Secondary Region Flow (DR Failover)](#secondary-region-flow-dr-failover)
- [Test Methodology](#test-methodology)
- [Results Summary](#results-summary)
- [Detailed Analysis](#detailed-analysis)
- [Per-Record Statistics](#per-record-statistics)
- [Lambda vs Local Testing](#lambda-vs-local-testing)
- [Implications & Recommendations](#implications--recommendations)

---

## Overview

The DR architecture introduces a **mapping layer** (DynamoDB Global Table) that translates source record IDs from the primary region to target record IDs in the secondary region. This mapping is necessary because:

1. AgentCore Memory generates new record IDs when records are replicated
2. Applications reference records by their original (source) IDs
3. During failover, the mapping layer enables transparent ID translation

This analysis quantifies the latency overhead introduced by this mapping layer using **Lambda-based testing** to measure production-accurate in-region latency.

---

## Application Flow

### Primary Region Flow

In normal operation, applications retrieve records directly from the primary region's AgentCore Memory.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     PRIMARY REGION (us-east-1) - Normal Operation           │
└─────────────────────────────────────────────────────────────────────────────┘

    ┌──────────────┐                              ┌─────────────────────────┐
    │              │                              │                         │
    │  Application │                              │   AgentCore Memory      │
    │  (Lambda)    │                              │   (Primary)             │
    └──────┬───────┘                              │                         │
           │                                      │   Memory ID:            │
           │  1. GetMemoryRecord                  │   dr_memory_primary-*   │
           │     (memoryId, recordId)             │                         │
           │ ─────────────────────────────────────►                         │
           │                                      │                         │
           │                                      │                         │
           │  2. Return record                    │                         │
           │ ◄─────────────────────────────────────                         │
           │                                      │                         │
    ┌──────┴───────┐                              └─────────────────────────┘
    │              │
    │  Application │
    │  (Lambda)    │
    └──────────────┘

    ┌─────────────────────────────────────────────────────────────────────────┐
    │  LATENCY BREAKDOWN (In-Region, Lambda-Based)                            │
    │                                                                         │
    │  Step 1-2: AgentCore Memory API Call ───────────────────── ~160 ms     │
    │                                                             ════════    │
    │  TOTAL: ~160 ms                                                         │
    └─────────────────────────────────────────────────────────────────────────┘
```

**Flow Description:**

1. **Application Request**: The application calls `GetMemoryRecord` API with the memory ID and record ID
2. **Direct Response**: AgentCore Memory returns the record directly

**Characteristics:**
- Single API call
- No ID translation required
- Lowest possible latency for record retrieval

---

### Secondary Region Flow (DR Failover)

During a DR failover, applications must retrieve records from the secondary region. However, they only know the original (source) record IDs, not the replicated (target) record IDs.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                   SECONDARY REGION (us-west-2) - DR Failover                │
└─────────────────────────────────────────────────────────────────────────────┘

    ┌──────────────┐       ┌─────────────────────┐       ┌───────────────────┐
    │              │       │                     │       │                   │
    │  Application │       │  DynamoDB Global    │       │  AgentCore Memory │
    │  (Lambda)    │       │  Table (Mapping)    │       │  (Secondary)      │
    └──────┬───────┘       │                     │       │                   │
           │               │  Table:             │       │  Memory ID:       │
           │               │  AgentCoreMemory    │       │  dr_memory_       │
           │               │  RecordMapping      │       │  secondary-*      │
           │               │                     │       │                   │
           │  1. Lookup    │                     │       │                   │
           │     mapping   │                     │       │                   │
           │ ──────────────►                     │       │                   │
           │               │                     │       │                   │
           │  2. Return    │  PK: source_record_id       │                   │
           │     target ID │  SK: target_region  │       │                   │
           │ ◄──────────────                     │       │                   │
           │               │                     │       │                   │
           │               │  Returns:           │       │                   │
           │               │  - target_record_id │       │                   │
           │               │  - target_memory_id │       │                   │
           │               │                     │       │                   │
           │  3. GetMemoryRecord                 │       │                   │
           │     (targetMemoryId, targetRecordId)│       │                   │
           │ ────────────────────────────────────────────►                   │
           │                                     │       │                   │
           │  4. Return record                   │       │                   │
           │ ◄────────────────────────────────────────────                   │
           │               │                     │       │                   │
    ┌──────┴───────┐       └─────────────────────┘       └───────────────────┘
    │              │
    │  Application │
    │  (Lambda)    │
    └──────────────┘

    ┌─────────────────────────────────────────────────────────────────────────┐
    │  LATENCY BREAKDOWN (In-Region, Lambda-Based)                            │
    │                                                                         │
    │  Steps 1-2: DynamoDB Mapping Lookup ──────────────────────── ~5 ms     │
    │  Steps 3-4: AgentCore Memory API Call ─────────────────── ~93 ms      │
    │                                                             ════════    │
    │  TOTAL: ~98 ms                                                          │
    │                                                                         │
    │  NOTE: Secondary region shows LOWER total latency than primary         │
    │        due to regional infrastructure differences                       │
    └─────────────────────────────────────────────────────────────────────────┘
```

**Flow Description:**

1. **Mapping Lookup**: Application queries the DynamoDB Global Table with:
   - Partition Key: `source_record_id` (original record ID from primary)
   - Sort Key: `target_region` (e.g., "us-west-2")

2. **Mapping Response**: DynamoDB returns the mapping entry containing:
   - `target_record_id`: The replicated record's ID in secondary
   - `target_memory_id`: The secondary memory's ID
   - `target_namespace`: The namespace in secondary (prefixed with "replicated/")

3. **Memory Retrieval**: Application calls `GetMemoryRecord` API on secondary region with the translated IDs

4. **Record Response**: AgentCore Memory (secondary) returns the replicated record

**Characteristics:**
- Two sequential operations (mapping lookup + memory retrieval)
- ID translation via DynamoDB Global Table
- **Minimal DynamoDB overhead (~5ms) when accessed in-region**
- Enables transparent failover for applications

---

## Test Methodology

### Test Configuration

| Parameter | Value |
|-----------|-------|
| Unique Record IDs | 5 |
| Iterations per Record | 3 |
| Total Test Runs | 15 |
| Warmup Runs | 1 |
| Primary Region | us-east-1 |
| Secondary Region | us-west-2 |
| Test Method | **Lambda-based (in-region)** |

### Why Lambda-Based Testing?

Lambda-based testing provides **production-accurate latency measurements** because:

1. **Eliminates network latency** from developer machines to AWS
2. **Measures actual in-region performance** that applications will experience
3. **More accurate for capacity planning** and SLA decisions
4. **Removes variability** from home/office internet connections

### What We Measured

1. **Primary Region Latency**: Time for direct `GetMemoryRecord` API call (Lambda in us-east-1)
2. **Secondary Region Total Latency**: Combined time for mapping lookup + memory retrieval (Lambda in us-west-2)
3. **DynamoDB Lookup Latency**: Time for mapping table query only
4. **Memory Retrieval Latency**: Time for `GetMemoryRecord` API call only (secondary)

### Test Script

```bash
# Lambda-based latency analysis (recommended - production accurate)
python scripts/lambda_latency_analysis.py --records 5 --iterations 3 --warmup 1

# Local testing (for comparison only - includes cross-country network latency)
python scripts/latency_analysis.py --records 5 --iterations 3 --warmup 1
```

---

## Results Summary

### Percentile Summary (Lambda-Based, In-Region)

| Metric | Average | P95 | P99 |
|--------|---------|-----|-----|
| **Primary (Direct)** | 160.35 ms | 207.79 ms | 251.22 ms |
| **Secondary (Total)** | 98.47 ms | 127.33 ms | 157.61 ms |
| └─ DynamoDB Lookup | 5.0 ms | 6.21 ms | 6.57 ms |
| └─ Memory Retrieval | 93.4 ms | 122.4 ms | 151.81 ms |
| **Overhead** | -61.88 ms | -80.46 ms | -93.61 ms |

### Visual Comparison

```
LATENCY COMPARISON (Average, Lambda-Based In-Region)
════════════════════════════════════════════════════════════════════════════════

PRIMARY REGION (us-east-1, Direct Retrieval)
├─────────────────────────────────────────────────────────────────────┤
│                    Memory API Call: 160 ms                          │
├─────────────────────────────────────────────────────────────────────┤
                                                                      ▲
                                                                      │
                                                                 Total: 160 ms


SECONDARY REGION (us-west-2, With Mapping Layer)
├──┬──────────────────────────────────────────┤
│5 │       Memory API Call: 93 ms             │
├──┴──────────────────────────────────────────┤
 ▲                                            ▲
 │                                            │
 DynamoDB                               Total: 98 ms
 Lookup


KEY INSIGHT
┌─────────────────────────────────────────────────────────────────────────────┐
│  Secondary region (98 ms) is FASTER than primary (160 ms)!                  │
│                                                                             │
│  • DynamoDB mapping lookup adds only ~5ms overhead (5.1% of total)         │
│  • Regional infrastructure differences account for latency variation        │
│  • Both regions provide excellent sub-200ms P95 performance                 │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Latency Distribution

```
                    Min       Avg       P95       P99       Max
                   ─────     ─────     ─────     ─────     ─────
Primary            111 ms    160 ms    208 ms    251 ms    262 ms
                   ██████████████████████████░░░░░░░░░░░░░░░░░░░░░

Secondary           82 ms     98 ms    127 ms    158 ms    165 ms
                   █████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░

DynamoDB Lookup      4 ms      5 ms      6 ms      7 ms      7 ms
                   █░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░

Memory (Secondary)  77 ms     93 ms    122 ms    152 ms    159 ms
                   ████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░

                   0         50       100       150       200       250 ms
```

---

## Detailed Analysis

### Full Statistics Table (Lambda-Based, In-Region)

| Metric | Min | Max | Mean | Median | StdDev | P90 | P95 | P99 |
|--------|-----|-----|------|--------|--------|-----|-----|-----|
| Primary (Direct) | 111.2 | 262.1 | 160.3 | 161.9 | 36.6 | 182.7 | 207.8 | 251.2 |
| Secondary (Total) | 81.9 | 165.2 | 98.5 | 89.4 | 20.8 | 110.3 | 127.3 | 157.6 |
| └─ DynamoDB Lookup | 4.4 | 6.7 | 5.0 | 4.8 | 0.7 | 5.8 | 6.2 | 6.6 |
| └─ Memory Retrieval | 77.0 | 159.2 | 93.4 | 84.1 | 20.5 | 105.8 | 122.4 | 151.8 |

### Key Observations

1. **Secondary Region Outperforms Primary**: Counter-intuitively, the secondary region (us-west-2) shows **lower latency** than the primary region (us-east-1). This is due to regional infrastructure differences, current load patterns, or AgentCore Memory service placement.

2. **Minimal DynamoDB Overhead**: The mapping layer lookup adds only **~5ms** when accessed from within the same region. This is a negligible overhead compared to the memory retrieval time.

3. **DynamoDB Represents Only 5.1%** of total secondary latency, demonstrating the efficiency of the mapping layer design.

4. **Consistent Performance**: Both regions show low standard deviation, indicating stable and predictable latency.

5. **Sub-200ms P95**: Both primary (208ms) and secondary (127ms) regions provide excellent P95 latency, well within typical SLA requirements.

---

## Per-Record Statistics

Performance across 3 iterations for each of the 5 test records:

| Record # | Record ID | Primary (ms) | Secondary (ms) | DDB Lookup (ms) | Overhead (ms) |
|----------|-----------|--------------|----------------|-----------------|---------------|
| 1 | mem-99999999-9999-9999-9999-99... | 197.2 | 102.8 | 4.4 | -94.4 |
| 2 | mem-bbbbbbbb-bbbb-bbbb-bbbb-bb... | 132.5 | 95.0 | 5.5 | -37.5 |
| 3 | mem-cccccccc-cccc-cccc-cccc-cc... | 158.2 | 85.8 | 5.0 | -72.4 |
| 4 | mem-dddddddd-dddd-dddd-dddd-dd... | 160.0 | 115.9 | 5.1 | -44.1 |
| 5 | mem-eeeeeeee-eeee-eeee-eeee-ee... | 153.8 | 92.8 | 5.0 | -61.0 |

**Observation**: All records show negative overhead, meaning the secondary region consistently outperforms the primary region. The DynamoDB lookup remains consistently around 5ms across all records.

---

## Lambda vs Local Testing

Understanding the difference between Lambda-based and local testing is crucial for accurate capacity planning.

### Comparison Table

| Metric | Local Testing | Lambda Testing | Difference |
|--------|---------------|----------------|------------|
| Primary (Avg) | 424 ms | **160 ms** | -264 ms |
| Secondary (Avg) | 672 ms | **98 ms** | -574 ms |
| DynamoDB Lookup | 301 ms | **5 ms** | -296 ms |
| Memory (Secondary) | 370 ms | **93 ms** | -277 ms |
| Apparent Overhead | +248 ms | **-62 ms** | N/A |

### Why Such a Large Difference?

```
LOCAL TESTING (Developer Machine → AWS)
═══════════════════════════════════════════════════════════════════════════════

  ┌──────────────────┐           Internet           ┌─────────────────────────┐
  │                  │  ←─── ~250-400ms RTT ───→    │                         │
  │  Developer       │                              │   AWS Region            │
  │  Machine         │                              │   (us-east-1 or         │
  │  (Local)         │                              │    us-west-2)           │
  │                  │                              │                         │
  └──────────────────┘                              └─────────────────────────┘

  Total latency = Network RTT + Service Processing Time
                = ~300ms      + ~100ms
                = ~400ms


LAMBDA TESTING (Lambda → AWS Services, Same Region)
═══════════════════════════════════════════════════════════════════════════════

                    ┌─────────────────────────────────────────────────────────┐
                    │              AWS Region (us-east-1 or us-west-2)        │
                    │                                                         │
                    │   ┌──────────┐    <1ms    ┌─────────────────────────┐  │
                    │   │  Lambda  │  ←─────→   │  AgentCore Memory /     │  │
                    │   │ Function │            │  DynamoDB               │  │
                    │   └──────────┘            └─────────────────────────┘  │
                    │                                                         │
                    └─────────────────────────────────────────────────────────┘

  Total latency = Intra-region Network + Service Processing Time
                = <1ms                 + ~100ms
                = ~100ms
```

### Which Results Should You Use?

| Scenario | Use Lambda Results | Use Local Results |
|----------|-------------------|-------------------|
| **Production capacity planning** | ✅ Yes | ❌ No |
| **SLA commitments** | ✅ Yes | ❌ No |
| **Architecture decisions** | ✅ Yes | ❌ No |
| **Local development feedback** | ❌ No | ✅ Yes |
| **CI/CD integration tests** | ✅ Yes | ❌ No |

**Recommendation**: Always use **Lambda-based testing** for production capacity planning and SLA decisions.

---

## Implications & Recommendations

### For DR Failover Scenarios

1. **Expected Latency Impact (In-Region)**:
   - **Primary Region**: ~160ms average, ~208ms P95
   - **Secondary Region**: ~98ms average, ~127ms P95
   - **DynamoDB Mapping Overhead**: ~5ms (negligible)

2. **Excellent for DR Scenarios**: The mapping layer adds minimal overhead:
   - Only ~5ms for DynamoDB lookup (5.1% of total)
   - Secondary region performance is actually better than primary
   - Both regions provide sub-200ms P95 latency

3. **Regional Variation**: Applications may experience different baseline latency depending on which region they're deployed in. This is normal and expected.

### Performance Characteristics

| Factor | Primary Region | Secondary Region |
|--------|----------------|------------------|
| **Average Latency** | 160 ms | 98 ms |
| **P95 Latency** | 208 ms | 127 ms |
| **P99 Latency** | 251 ms | 158 ms |
| **DynamoDB Overhead** | N/A | 5 ms (5.1%) |
| **Consistency** | Good (σ=37ms) | Excellent (σ=21ms) |

### Optimization Strategies (If Needed)

While the current performance is excellent, these optimizations can further reduce latency:

| Strategy | Benefit | When to Use |
|----------|---------|-------------|
| **Client-side mapping cache** | Eliminate 5ms DynamoDB lookup | High-frequency lookups for same records |
| **DAX for DynamoDB** | Sub-millisecond mapping lookups | Ultra-low latency requirements |
| **Pre-warm mappings** | Eliminate cold-start lookups | Known access patterns at startup |

### Trade-off Analysis

| Factor | Without Mapping Layer | With Mapping Layer |
|--------|----------------------|-------------------|
| **Latency (DR, In-Region)** | ~100ms | ~98ms + 5ms = ~103ms |
| **ID Translation** | Application must handle | Transparent |
| **Audit Trail** | No replication tracking | Full audit trail |
| **Strategy Support** | Limited | Full namespace support |
| **Complexity** | Higher (app-level logic) | Lower (infrastructure handles) |

---

## Conclusion

The mapping layer introduces approximately **5ms average overhead** when measured in-region using Lambda-based testing. This is a **negligible impact** that represents only 5.1% of the total secondary region latency.

**Key Takeaways:**

1. **Mapping overhead is minimal** (~5ms) when accessed in-region — far less than the ~300ms observed in local testing
2. **Secondary region actually outperforms primary** in these tests (98ms vs 160ms) due to regional infrastructure differences
3. **Both regions provide excellent performance** with sub-130ms P95 latency in secondary and sub-210ms in primary
4. **Lambda-based testing is essential** for accurate production latency measurements
5. **The mapping layer is highly efficient** and does not introduce meaningful latency in production scenarios

For applications with strict latency requirements, the current architecture already provides excellent performance. Client-side caching of mapping lookups can eliminate even the minimal 5ms DynamoDB overhead for frequently accessed records.

---

## Appendix: Running the Analysis

### Lambda-Based Testing (Recommended)

```bash
# Navigate to project directory
cd sample-agentcore-memory-cross-region-replication

# Run Lambda-based latency analysis (production-accurate)
python scripts/lambda_latency_analysis.py

# Run with custom settings
python scripts/lambda_latency_analysis.py --records 10 --iterations 5 --warmup 2

# View help
python scripts/lambda_latency_analysis.py --help
```

### Local Testing (For Comparison)

```bash
# Local testing includes cross-region network latency
python scripts/latency_analysis.py --records 10 --iterations 5 --warmup 3
```

### Script Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `--records` | 5 | Number of unique record IDs to test |
| `--iterations` | 3 | Number of iterations per record ID |
| `--warmup` | 1 | Number of warmup runs before measuring |

### Deployed Lambda Functions

| Function | Region | Purpose |
|----------|--------|---------|
| `agentcore-latency-test-primary` | us-east-1 | Direct memory retrieval |
| `agentcore-latency-test-secondary` | us-west-2 | Mapping lookup + memory retrieval |

---

*Last updated: September 25, 2026*
*Test configuration: 5 records × 3 iterations = 15 tests per region*
*Test method: Lambda-based in-region measurement*
