#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Latency Analysis Script for AgentCore Memory DR

Measures and compares retrieval latency between:
1. Primary region (us-east-1): Direct memory record retrieval
2. Secondary region (us-west-2): Mapping table lookup + memory record retrieval

This script runs multiple iterations per record ID to get statistically
significant results with P95 and P99 calculations.

Usage:
    python scripts/latency_analysis.py
    python scripts/latency_analysis.py --records 10 --iterations 5
    python scripts/latency_analysis.py --warmup 3
"""

import argparse
import boto3
import statistics
import sys
import time
from datetime import datetime
from tabulate import tabulate

# =============================================================================
# Configuration
# =============================================================================

PRIMARY_REGION = "us-east-1"
SECONDARY_REGION = "us-west-2"

CONFIG_TABLE_NAME = "AgentCoreMemoryDRConfig"
MAPPING_TABLE_NAME = "AgentCoreMemoryRecordMapping"


# =============================================================================
# Helper Functions
# =============================================================================

def get_memory_ids():
    """Get memory IDs from the config table."""
    dynamodb = boto3.resource("dynamodb", region_name=PRIMARY_REGION)
    table = dynamodb.Table(CONFIG_TABLE_NAME)
    
    memory_ids = {}
    
    for pk, key in [("MEMORY_ID_PRIMARY", "primary"), ("MEMORY_ID_SECONDARY", "secondary")]:
        try:
            response = table.get_item(Key={"PK": pk})
            if "Item" in response:
                memory_ids[key] = response["Item"].get("memory_id")
        except Exception as e:
            print(f"Error getting {pk}: {e}")
    
    return memory_ids


def get_sample_mappings(limit=10):
    """Get sample record mappings from the mapping table."""
    dynamodb = boto3.resource("dynamodb", region_name=PRIMARY_REGION)
    table = dynamodb.Table(MAPPING_TABLE_NAME)
    
    response = table.scan(Limit=limit)
    
    mappings = []
    for item in response.get("Items", []):
        mappings.append({
            "source_record_id": item.get("source_record_id"),
            "target_record_id": item.get("target_record_id"),
            "source_namespace": item.get("source_namespace"),
            "target_namespace": item.get("target_namespace"),
        })
    
    return mappings


def measure_primary_retrieval(client, memory_id, record_id):
    """
    Measure latency for direct retrieval from primary region.
    
    Returns: (latency_ms, success, record_data)
    """
    start_time = time.perf_counter()
    
    try:
        response = client.get_memory_record(
            memoryId=memory_id,
            memoryRecordId=record_id
        )
        end_time = time.perf_counter()
        latency_ms = (end_time - start_time) * 1000
        
        return latency_ms, True, response.get("memoryRecord")
    except Exception as e:
        end_time = time.perf_counter()
        latency_ms = (end_time - start_time) * 1000
        return latency_ms, False, str(e)


def measure_secondary_retrieval_with_mapping(
    dynamodb_table, 
    memory_client, 
    memory_id, 
    source_record_id,
    target_region
):
    """
    Measure latency for retrieval from secondary region with mapping lookup.
    
    This simulates what happens during a DR failover:
    1. Look up the target record ID from the mapping table
    2. Retrieve the record from secondary memory
    
    Returns: (total_latency_ms, mapping_latency_ms, retrieval_latency_ms, success, record_data)
    """
    total_start = time.perf_counter()
    
    # Step 1: Mapping table lookup
    mapping_start = time.perf_counter()
    try:
        response = dynamodb_table.get_item(
            Key={
                "source_record_id": source_record_id,
                "target_region": target_region
            }
        )
        mapping_end = time.perf_counter()
        mapping_latency_ms = (mapping_end - mapping_start) * 1000
        
        if "Item" not in response:
            total_end = time.perf_counter()
            total_latency_ms = (total_end - total_start) * 1000
            return total_latency_ms, mapping_latency_ms, 0, False, "Mapping not found"
        
        target_record_id = response["Item"].get("target_record_id")
        
    except Exception as e:
        mapping_end = time.perf_counter()
        mapping_latency_ms = (mapping_end - mapping_start) * 1000
        total_end = time.perf_counter()
        total_latency_ms = (total_end - total_start) * 1000
        return total_latency_ms, mapping_latency_ms, 0, False, f"Mapping error: {e}"
    
    # Step 2: Memory record retrieval
    retrieval_start = time.perf_counter()
    try:
        response = memory_client.get_memory_record(
            memoryId=memory_id,
            memoryRecordId=target_record_id
        )
        retrieval_end = time.perf_counter()
        retrieval_latency_ms = (retrieval_end - retrieval_start) * 1000
        
        total_end = time.perf_counter()
        total_latency_ms = (total_end - total_start) * 1000
        
        return total_latency_ms, mapping_latency_ms, retrieval_latency_ms, True, response.get("memoryRecord")
        
    except Exception as e:
        retrieval_end = time.perf_counter()
        retrieval_latency_ms = (retrieval_end - retrieval_start) * 1000
        total_end = time.perf_counter()
        total_latency_ms = (total_end - total_start) * 1000
        return total_latency_ms, mapping_latency_ms, retrieval_latency_ms, False, f"Retrieval error: {e}"


def percentile(data, p):
    """Calculate the p-th percentile of a list of values."""
    if not data:
        return 0
    sorted_data = sorted(data)
    k = (len(sorted_data) - 1) * (p / 100)
    f = int(k)
    c = f + 1 if f + 1 < len(sorted_data) else f
    if f == c:
        return sorted_data[int(k)]
    return sorted_data[f] * (c - k) + sorted_data[c] * (k - f)


def print_header(text):
    """Print a formatted header."""
    print(f"\n{'='*90}")
    print(f" {text}")
    print(f"{'='*90}")


def print_subheader(text):
    """Print a formatted subheader."""
    print(f"\n{'-'*90}")
    print(f" {text}")
    print(f"{'-'*90}")


# =============================================================================
# Main Analysis Function
# =============================================================================

def run_latency_analysis(num_records=10, iterations_per_record=5, warmup_runs=2):
    """
    Run latency analysis comparing primary vs secondary (with mapping) retrieval.
    
    Args:
        num_records: Number of unique record IDs to test
        iterations_per_record: Number of iterations per record ID
        warmup_runs: Number of warmup runs before measuring (to avoid cold start effects)
    """
    
    total_tests = num_records * iterations_per_record
    
    print_header("AgentCore Memory DR - Latency Analysis")
    print(f"\n  Configuration:")
    print(f"    Unique record IDs:    {num_records}")
    print(f"    Iterations per record: {iterations_per_record}")
    print(f"    Total test runs:      {total_tests}")
    print(f"    Warmup runs:          {warmup_runs}")
    print(f"    Primary region:       {PRIMARY_REGION}")
    print(f"    Secondary region:     {SECONDARY_REGION}")
    
    # Get memory IDs
    print(f"\n  Loading configuration...")
    memory_ids = get_memory_ids()
    
    if not memory_ids.get("primary") or not memory_ids.get("secondary"):
        print("\n  ✗ Error: Memory IDs not found in config table.")
        return 1
    
    print(f"    Primary Memory ID:    {memory_ids['primary']}")
    print(f"    Secondary Memory ID:  {memory_ids['secondary']}")
    
    # Get sample mappings
    print(f"\n  Loading sample record mappings...")
    mappings = get_sample_mappings(limit=num_records + warmup_runs)
    
    if len(mappings) < num_records:
        print(f"\n  ⚠ Warning: Only {len(mappings)} mappings available, reducing record count.")
        num_records = len(mappings)
        total_tests = num_records * iterations_per_record
    
    print(f"    Found {len(mappings)} mappings, using {num_records} for testing")
    
    # Initialize clients
    primary_client = boto3.client("bedrock-agentcore", region_name=PRIMARY_REGION)
    secondary_client = boto3.client("bedrock-agentcore", region_name=SECONDARY_REGION)
    
    dynamodb = boto3.resource("dynamodb", region_name=PRIMARY_REGION)
    mapping_table = dynamodb.Table(MAPPING_TABLE_NAME)
    
    # ==========================================================================
    # Warmup runs (to avoid cold start effects)
    # ==========================================================================
    
    if warmup_runs > 0:
        print_subheader(f"Warmup Phase ({warmup_runs} runs)")
        
        for i in range(min(warmup_runs, len(mappings))):
            mapping = mappings[i]
            
            # Warmup primary
            measure_primary_retrieval(
                primary_client, 
                memory_ids["primary"], 
                mapping["source_record_id"]
            )
            
            # Warmup secondary with mapping
            measure_secondary_retrieval_with_mapping(
                mapping_table,
                secondary_client,
                memory_ids["secondary"],
                mapping["source_record_id"],
                SECONDARY_REGION
            )
            
            print(f"    Warmup {i+1}/{warmup_runs} complete")
    
    # ==========================================================================
    # Actual measurements - Run iterations per record
    # ==========================================================================
    
    print_subheader(f"Running {total_tests} Latency Tests ({num_records} records × {iterations_per_record} iterations)")
    
    # Store all results
    all_results = []
    
    # Store per-record aggregated results
    per_record_results = {}
    
    test_num = 0
    for record_idx in range(num_records):
        mapping = mappings[record_idx]
        record_id = mapping["source_record_id"]
        
        # Initialize per-record storage
        per_record_results[record_id] = {
            "primary_latencies": [],
            "secondary_totals": [],
            "mapping_latencies": [],
            "secondary_retrievals": [],
        }
        
        print(f"\n  Record {record_idx + 1}/{num_records}: {record_id[:35]}...")
        
        for iteration in range(iterations_per_record):
            test_num += 1
            
            # Measure primary retrieval (direct)
            primary_latency, primary_success, _ = measure_primary_retrieval(
                primary_client,
                memory_ids["primary"],
                record_id
            )
            
            # Small delay to avoid any rate limiting
            time.sleep(0.05)
            
            # Measure secondary retrieval (with mapping lookup)
            total_sec_latency, mapping_latency, retrieval_sec_latency, sec_success, _ = measure_secondary_retrieval_with_mapping(
                mapping_table,
                secondary_client,
                memory_ids["secondary"],
                record_id,
                SECONDARY_REGION
            )
            
            # Calculate overhead
            mapping_overhead = total_sec_latency - primary_latency
            mapping_overhead_pct = (mapping_overhead / primary_latency * 100) if primary_latency > 0 else 0
            
            result = {
                "test_num": test_num,
                "record_idx": record_idx + 1,
                "iteration": iteration + 1,
                "source_record_id": record_id,
                "primary_latency_ms": primary_latency,
                "primary_success": primary_success,
                "secondary_total_ms": total_sec_latency,
                "mapping_lookup_ms": mapping_latency,
                "secondary_retrieval_ms": retrieval_sec_latency,
                "secondary_success": sec_success,
                "mapping_overhead_ms": mapping_overhead,
                "mapping_overhead_pct": mapping_overhead_pct,
            }
            
            all_results.append(result)
            
            # Store for per-record stats
            if primary_success and sec_success:
                per_record_results[record_id]["primary_latencies"].append(primary_latency)
                per_record_results[record_id]["secondary_totals"].append(total_sec_latency)
                per_record_results[record_id]["mapping_latencies"].append(mapping_latency)
                per_record_results[record_id]["secondary_retrievals"].append(retrieval_sec_latency)
            
            status_p = "✓" if primary_success else "✗"
            status_s = "✓" if sec_success else "✗"
            
            print(f"    [{iteration+1}] Pri: {primary_latency:6.1f}ms {status_p} | "
                  f"Sec: {total_sec_latency:6.1f}ms {status_s} "
                  f"(ddb: {mapping_latency:5.1f}ms, mem: {retrieval_sec_latency:5.1f}ms) | "
                  f"Δ: {mapping_overhead:+6.1f}ms")
            
            # Small delay between tests
            time.sleep(0.05)
    
    # ==========================================================================
    # Statistical Analysis
    # ==========================================================================
    
    print_header("Statistical Analysis")
    
    # Filter successful results
    successful_results = [r for r in all_results if r["primary_success"] and r["secondary_success"]]
    
    if not successful_results:
        print("\n  ✗ No successful test runs to analyze.")
        return 1
    
    # Extract all metrics
    all_primary_latencies = [r["primary_latency_ms"] for r in successful_results]
    all_secondary_totals = [r["secondary_total_ms"] for r in successful_results]
    all_mapping_latencies = [r["mapping_lookup_ms"] for r in successful_results]
    all_secondary_retrievals = [r["secondary_retrieval_ms"] for r in successful_results]
    all_overheads = [r["mapping_overhead_ms"] for r in successful_results]
    
    # Calculate comprehensive statistics
    def calc_stats(data, name):
        return {
            "name": name,
            "count": len(data),
            "min": min(data),
            "max": max(data),
            "mean": statistics.mean(data),
            "median": statistics.median(data),
            "stdev": statistics.stdev(data) if len(data) > 1 else 0,
            "p50": percentile(data, 50),
            "p90": percentile(data, 90),
            "p95": percentile(data, 95),
            "p99": percentile(data, 99),
        }
    
    stats = [
        calc_stats(all_primary_latencies, "Primary (Direct)"),
        calc_stats(all_secondary_totals, "Secondary (Total)"),
        calc_stats(all_mapping_latencies, "  └─ DynamoDB Lookup"),
        calc_stats(all_secondary_retrievals, "  └─ Memory Retrieval"),
        calc_stats(all_overheads, "Mapping Overhead"),
    ]
    
    # Print comprehensive statistics table
    print(f"\n  LATENCY STATISTICS ({len(successful_results)} successful tests)")
    print(f"  All values in milliseconds\n")
    
    stats_table = []
    for s in stats:
        stats_table.append([
            s["name"],
            f"{s['min']:.1f}",
            f"{s['max']:.1f}",
            f"{s['mean']:.1f}",
            f"{s['median']:.1f}",
            f"{s['stdev']:.1f}",
            f"{s['p90']:.1f}",
            f"{s['p95']:.1f}",
            f"{s['p99']:.1f}",
        ])
    
    print(tabulate(
        stats_table,
        headers=["Metric", "Min", "Max", "Mean", "Median", "StdDev", "P90", "P95", "P99"],
        tablefmt="simple",
        numalign="right",
        stralign="left"
    ))
    
    # ==========================================================================
    # Per-Record Statistics
    # ==========================================================================
    
    print_subheader("Per-Record Statistics (across iterations)")
    
    per_record_table = []
    for record_idx, (record_id, data) in enumerate(per_record_results.items(), 1):
        if data["primary_latencies"]:
            per_record_table.append([
                record_idx,
                record_id[:30] + "...",
                len(data["primary_latencies"]),
                f"{statistics.mean(data['primary_latencies']):.1f}",
                f"{statistics.mean(data['secondary_totals']):.1f}",
                f"{statistics.mean(data['mapping_latencies']):.1f}",
                f"{statistics.mean(data['secondary_totals']) - statistics.mean(data['primary_latencies']):+.1f}",
            ])
    
    print(tabulate(
        per_record_table,
        headers=["#", "Record ID", "Runs", "Avg Primary", "Avg Secondary", "Avg DDB", "Avg Overhead"],
        tablefmt="simple",
        numalign="right"
    ))
    
    # ==========================================================================
    # Summary with P95/P99
    # ==========================================================================
    
    print_subheader("Summary")
    
    avg_primary = statistics.mean(all_primary_latencies)
    avg_secondary = statistics.mean(all_secondary_totals)
    avg_mapping = statistics.mean(all_mapping_latencies)
    avg_overhead = statistics.mean(all_overheads)
    
    p95_primary = percentile(all_primary_latencies, 95)
    p99_primary = percentile(all_primary_latencies, 99)
    p95_secondary = percentile(all_secondary_totals, 95)
    p99_secondary = percentile(all_secondary_totals, 99)
    p95_mapping = percentile(all_mapping_latencies, 95)
    p99_mapping = percentile(all_mapping_latencies, 99)
    p95_overhead = percentile(all_overheads, 95)
    p99_overhead = percentile(all_overheads, 99)
    
    print(f"""
  Test Configuration:
    • Unique records tested:  {num_records}
    • Iterations per record:  {iterations_per_record}
    • Total successful tests: {len(successful_results)}

  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │  PRIMARY REGION ({PRIMARY_REGION}) - Direct Retrieval                            │
  │                                                                                   │
  │    Average Latency:    {avg_primary:7.2f} ms                                              │
  │    P95 Latency:        {p95_primary:7.2f} ms                                              │
  │    P99 Latency:        {p99_primary:7.2f} ms                                              │
  └───────────────────────────────────────────────────────────────────────────────────┘

  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │  SECONDARY REGION ({SECONDARY_REGION}) - With Mapping Layer                          │
  │                                                                                   │
  │    Average Total:      {avg_secondary:7.2f} ms                                              │
  │    P95 Total:          {p95_secondary:7.2f} ms                                              │
  │    P99 Total:          {p99_secondary:7.2f} ms                                              │
  │                                                                                   │
  │    Breakdown:                                                                     │
  │    ├─ DynamoDB Lookup: Avg {avg_mapping:6.1f}ms | P95 {p95_mapping:6.1f}ms | P99 {p99_mapping:6.1f}ms          │
  │    └─ Memory Retrieval: Avg {statistics.mean(all_secondary_retrievals):6.1f}ms | P95 {percentile(all_secondary_retrievals, 95):6.1f}ms | P99 {percentile(all_secondary_retrievals, 99):6.1f}ms          │
  └───────────────────────────────────────────────────────────────────────────────────┘

  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │  MAPPING LAYER OVERHEAD (Secondary - Primary)                                    │
  │                                                                                   │
  │    Average Overhead:   {avg_overhead:+7.2f} ms  ({(avg_overhead / avg_primary * 100):+.1f}% increase)                     │
  │    P95 Overhead:       {p95_overhead:+7.2f} ms                                              │
  │    P99 Overhead:       {p99_overhead:+7.2f} ms                                              │
  │                                                                                   │
  │    DynamoDB % of Secondary: {(avg_mapping / avg_secondary * 100):5.1f}%                                       │
  └───────────────────────────────────────────────────────────────────────────────────┘
""")
    
    # ==========================================================================
    # Final P95/P99 Summary Table
    # ==========================================================================
    
    print_subheader("Final Percentile Summary")
    
    percentile_table = [
        ["Primary (Direct)", f"{p95_primary:.2f}", f"{p99_primary:.2f}"],
        ["Secondary (Total)", f"{p95_secondary:.2f}", f"{p99_secondary:.2f}"],
        ["  └─ DynamoDB Lookup", f"{p95_mapping:.2f}", f"{p99_mapping:.2f}"],
        ["  └─ Memory Retrieval", f"{percentile(all_secondary_retrievals, 95):.2f}", f"{percentile(all_secondary_retrievals, 99):.2f}"],
        ["Mapping Overhead", f"{p95_overhead:+.2f}", f"{p99_overhead:+.2f}"],
    ]
    
    print(tabulate(
        percentile_table,
        headers=["Metric", "P95 (ms)", "P99 (ms)"],
        tablefmt="simple",
        numalign="right",
        stralign="left"
    ))
    
    # ==========================================================================
    # Conclusions
    # ==========================================================================
    
    print_header("Conclusions")
    
    print(f"""
  1. BASELINE (Primary Region - Direct Retrieval):
     • Average: {avg_primary:.2f}ms | P95: {p95_primary:.2f}ms | P99: {p99_primary:.2f}ms
     • This represents optimal retrieval without the mapping layer.

  2. DR SCENARIO (Secondary Region - With Mapping Layer):
     • Average: {avg_secondary:.2f}ms | P95: {p95_secondary:.2f}ms | P99: {p99_secondary:.2f}ms
     • Additional overhead from mapping layer lookup.

  3. MAPPING LAYER IMPACT:
     • Average overhead: {avg_overhead:.2f}ms ({(avg_overhead / avg_primary * 100):.1f}% increase)
     • P95 overhead: {p95_overhead:.2f}ms
     • P99 overhead: {p99_overhead:.2f}ms
     • DynamoDB lookup represents {(avg_mapping / avg_secondary * 100):.1f}% of secondary latency

  4. RECOMMENDATIONS:
     • During DR failover, expect ~{avg_overhead:.0f}ms additional latency per record retrieval
     • For latency-critical apps, consider caching mapping lookups
     • The overhead is {"acceptable" if avg_overhead < 50 else "noticeable but manageable" if avg_overhead < 100 else "significant"} for most DR scenarios
""")
    
    return 0


# =============================================================================
# Entry Point
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Analyze latency impact of mapping layer in DR scenario"
    )
    parser.add_argument(
        "--records", "-r",
        type=int,
        default=10,
        help="Number of unique record IDs to test (default: 10)"
    )
    parser.add_argument(
        "--iterations", "-i",
        type=int,
        default=5,
        help="Number of iterations per record ID (default: 5)"
    )
    parser.add_argument(
        "--warmup", "-w",
        type=int,
        default=2,
        help="Number of warmup runs before measuring (default: 2)"
    )
    
    args = parser.parse_args()
    
    
    return run_latency_analysis(
        num_records=args.records,
        iterations_per_record=args.iterations,
        warmup_runs=args.warmup
    )


if __name__ == "__main__":
    sys.exit(main())
