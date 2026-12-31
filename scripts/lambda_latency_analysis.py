#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Lambda-Based Latency Analysis Script for AgentCore Memory DR

This script invokes Lambda functions deployed in each region to measure
latency from within the same region as the Memory resources.

Benefits over local testing:
- Eliminates network latency from developer machine
- More accurate representation of production latency
- Tests run co-located with Memory and DynamoDB resources

Architecture:
    Local Machine
         │
         ├── Invoke Lambda (us-east-1) ──────► Primary Memory (direct)
         │                                     └── Returns latency results
         │
         └── Invoke Lambda (us-west-2) ──────► DynamoDB Mapping Table
                                               └── Secondary Memory
                                                   └── Returns latency results

Usage:
    python scripts/lambda_latency_analysis.py
    python scripts/lambda_latency_analysis.py --records 10 --iterations 5
    python scripts/lambda_latency_analysis.py --output results.json
"""

import argparse
import boto3
import json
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

PRIMARY_LAMBDA_NAME = "agentcore-latency-test-primary"
SECONDARY_LAMBDA_NAME = "agentcore-latency-test-secondary"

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


def get_sample_record_ids(limit=10):
    """Get sample source record IDs from the mapping table."""
    dynamodb = boto3.resource("dynamodb", region_name=PRIMARY_REGION)
    table = dynamodb.Table(MAPPING_TABLE_NAME)
    
    response = table.scan(Limit=limit)
    
    record_ids = []
    for item in response.get("Items", []):
        record_ids.append(item.get("source_record_id"))
    
    return record_ids


def invoke_lambda(function_name, region, payload):
    """
    Invoke a Lambda function and return the response.
    
    Returns: (response_payload, invoke_latency_ms, success)
    """
    client = boto3.client("lambda", region_name=region)
    
    start_time = time.perf_counter()
    
    try:
        response = client.invoke(
            FunctionName=function_name,
            InvocationType="RequestResponse",
            Payload=json.dumps(payload)
        )
        
        end_time = time.perf_counter()
        invoke_latency_ms = (end_time - start_time) * 1000
        
        # Read response payload
        response_payload = json.loads(response["Payload"].read().decode("utf-8"))
        
        return response_payload, invoke_latency_ms, True
        
    except Exception as e:
        end_time = time.perf_counter()
        invoke_latency_ms = (end_time - start_time) * 1000
        return {"error": str(e)}, invoke_latency_ms, False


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


def format_stats_row(name, stats):
    """Format a statistics row for table display."""
    return [
        name,
        f"{stats.get('min_ms', 0):.1f}",
        f"{stats.get('max_ms', 0):.1f}",
        f"{stats.get('mean_ms', 0):.1f}",
        f"{stats.get('median_ms', 0):.1f}",
        f"{stats.get('stdev_ms', 0):.1f}",
        f"{stats.get('p90_ms', 0):.1f}",
        f"{stats.get('p95_ms', 0):.1f}",
        f"{stats.get('p99_ms', 0):.1f}",
    ]


# =============================================================================
# Main Analysis Function
# =============================================================================

def run_lambda_latency_analysis(num_records=10, iterations=5, warmup=2, output_file=None):
    """
    Run latency analysis using Lambda functions in each region.
    """
    
    print_header("AgentCore Memory DR - Lambda-Based Latency Analysis")
    print(f"\n  Configuration:")
    print(f"    Records to test:       {num_records}")
    print(f"    Iterations per record: {iterations}")
    print(f"    Warmup runs:           {warmup}")
    print(f"    Primary region:        {PRIMARY_REGION}")
    print(f"    Secondary region:      {SECONDARY_REGION}")
    
    # =========================================================================
    # Get Memory IDs and Sample Records
    # =========================================================================
    
    print(f"\n  Loading configuration...")
    memory_ids = get_memory_ids()
    
    if not memory_ids.get("primary") or not memory_ids.get("secondary"):
        print("\n  ✗ Error: Memory IDs not found in config table.")
        print("    Run dr_client.py init to initialize the configuration.")
        return 1
    
    print(f"    Primary Memory ID:   {memory_ids['primary']}")
    print(f"    Secondary Memory ID: {memory_ids['secondary']}")
    
    print(f"\n  Loading sample record IDs...")
    record_ids = get_sample_record_ids(limit=num_records)
    
    if len(record_ids) < num_records:
        print(f"\n  ⚠ Warning: Only {len(record_ids)} records available.")
        num_records = len(record_ids)
    
    print(f"    Found {len(record_ids)} record IDs")
    
    # =========================================================================
    # Invoke Primary Region Lambda
    # =========================================================================
    
    print_subheader(f"Invoking Primary Region Lambda ({PRIMARY_REGION})")
    print(f"\n  Function: {PRIMARY_LAMBDA_NAME}")
    print(f"  Testing direct memory retrieval...")
    
    primary_payload = {
        "memory_id": memory_ids["primary"],
        "record_ids": record_ids,
        "iterations": iterations,
        "warmup": warmup
    }
    
    primary_response, primary_invoke_ms, primary_success = invoke_lambda(
        PRIMARY_LAMBDA_NAME, PRIMARY_REGION, primary_payload
    )
    
    if not primary_success or "error" in primary_response:
        print(f"\n  ✗ Error invoking primary Lambda: {primary_response.get('error', 'Unknown error')}")
        return 1
    
    print(f"\n  ✓ Lambda invocation complete ({primary_invoke_ms:.0f}ms round-trip)")
    print(f"    Successful tests: {primary_response['summary']['successful_tests']}/{primary_response['summary']['total_tests']}")
    
    # =========================================================================
    # Invoke Secondary Region Lambda
    # =========================================================================
    
    print_subheader(f"Invoking Secondary Region Lambda ({SECONDARY_REGION})")
    print(f"\n  Function: {SECONDARY_LAMBDA_NAME}")
    print(f"  Testing mapping lookup + memory retrieval...")
    
    secondary_payload = {
        "memory_id": memory_ids["secondary"],
        "source_record_ids": record_ids,
        "mapping_table_name": MAPPING_TABLE_NAME,
        "target_region": SECONDARY_REGION,
        "iterations": iterations,
        "warmup": warmup
    }
    
    secondary_response, secondary_invoke_ms, secondary_success = invoke_lambda(
        SECONDARY_LAMBDA_NAME, SECONDARY_REGION, secondary_payload
    )
    
    if not secondary_success or "error" in secondary_response:
        print(f"\n  ✗ Error invoking secondary Lambda: {secondary_response.get('error', 'Unknown error')}")
        return 1
    
    print(f"\n  ✓ Lambda invocation complete ({secondary_invoke_ms:.0f}ms round-trip)")
    print(f"    Successful tests: {secondary_response['summary']['successful_tests']}/{secondary_response['summary']['total_tests']}")
    
    # =========================================================================
    # Analysis and Comparison
    # =========================================================================
    
    print_header("Latency Analysis Results")
    
    # Extract statistics
    primary_stats = primary_response.get("statistics", {})
    secondary_total_stats = secondary_response.get("statistics", {}).get("total", {})
    secondary_mapping_stats = secondary_response.get("statistics", {}).get("mapping_lookup", {})
    secondary_retrieval_stats = secondary_response.get("statistics", {}).get("memory_retrieval", {})
    
    # Calculate overhead
    primary_mean = primary_stats.get("mean_ms", 0)
    secondary_mean = secondary_total_stats.get("mean_ms", 0)
    overhead_mean = secondary_mean - primary_mean
    overhead_pct = (overhead_mean / primary_mean * 100) if primary_mean > 0 else 0
    
    primary_p95 = primary_stats.get("p95_ms", 0)
    secondary_p95 = secondary_total_stats.get("p95_ms", 0)
    overhead_p95 = secondary_p95 - primary_p95
    
    primary_p99 = primary_stats.get("p99_ms", 0)
    secondary_p99 = secondary_total_stats.get("p99_ms", 0)
    overhead_p99 = secondary_p99 - primary_p99
    
    # =========================================================================
    # Comprehensive Statistics Table
    # =========================================================================
    
    print(f"\n  LATENCY STATISTICS (In-Region Measurements)")
    print(f"  All values in milliseconds\n")
    
    stats_table = [
        format_stats_row("Primary (Direct)", primary_stats),
        format_stats_row("Secondary (Total)", secondary_total_stats),
        format_stats_row("  └─ DynamoDB Lookup", secondary_mapping_stats),
        format_stats_row("  └─ Memory Retrieval", secondary_retrieval_stats),
    ]
    
    print(tabulate(
        stats_table,
        headers=["Metric", "Min", "Max", "Mean", "Median", "StdDev", "P90", "P95", "P99"],
        tablefmt="simple",
        numalign="right",
        stralign="left"
    ))
    
    # =========================================================================
    # Per-Record Comparison
    # =========================================================================
    
    print_subheader("Per-Record Latency Comparison")
    
    primary_per_record = primary_response.get("per_record_statistics", {})
    secondary_per_record = secondary_response.get("per_record_statistics", {})
    
    per_record_table = []
    for idx, record_id in enumerate(record_ids, 1):
        p_stats = primary_per_record.get(record_id, {})
        s_stats = secondary_per_record.get(record_id, {})
        
        p_mean = p_stats.get("mean_ms", 0)
        s_mean = s_stats.get("mean_total_ms", 0)
        overhead = s_mean - p_mean
        
        per_record_table.append([
            idx,
            record_id[:30] + "..." if len(record_id) > 30 else record_id,
            f"{p_mean:.1f}",
            f"{s_mean:.1f}",
            f"{s_stats.get('mean_mapping_ms', 0):.1f}",
            f"{overhead:+.1f}",
        ])
    
    print(tabulate(
        per_record_table,
        headers=["#", "Record ID", "Primary (ms)", "Secondary (ms)", "DDB Lookup (ms)", "Overhead (ms)"],
        tablefmt="simple",
        numalign="right"
    ))
    
    # =========================================================================
    # Summary Boxes
    # =========================================================================
    
    print_subheader("Summary")
    
    mapping_pct = secondary_response.get("summary", {}).get("mapping_percentage_of_total", 0)
    
    print(f"""
  Test Configuration:
    • Records tested:         {num_records}
    • Iterations per record:  {iterations}
    • Total tests per region: {num_records * iterations}

  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │  PRIMARY REGION ({PRIMARY_REGION}) - Direct Retrieval                            │
  │  Lambda Function: {PRIMARY_LAMBDA_NAME:<50} │
  │                                                                                   │
  │    Average Latency:    {primary_mean:7.2f} ms                                              │
  │    P95 Latency:        {primary_p95:7.2f} ms                                              │
  │    P99 Latency:        {primary_p99:7.2f} ms                                              │
  └───────────────────────────────────────────────────────────────────────────────────┘

  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │  SECONDARY REGION ({SECONDARY_REGION}) - With Mapping Layer                          │
  │  Lambda Function: {SECONDARY_LAMBDA_NAME:<50} │
  │                                                                                   │
  │    Average Total:      {secondary_mean:7.2f} ms                                              │
  │    P95 Total:          {secondary_p95:7.2f} ms                                              │
  │    P99 Total:          {secondary_p99:7.2f} ms                                              │
  │                                                                                   │
  │    Breakdown:                                                                     │
  │    ├─ DynamoDB Lookup: Avg {secondary_mapping_stats.get('mean_ms', 0):6.1f}ms | P95 {secondary_mapping_stats.get('p95_ms', 0):6.1f}ms | P99 {secondary_mapping_stats.get('p99_ms', 0):6.1f}ms          │
  │    └─ Memory Retrieval: Avg {secondary_retrieval_stats.get('mean_ms', 0):6.1f}ms | P95 {secondary_retrieval_stats.get('p95_ms', 0):6.1f}ms | P99 {secondary_retrieval_stats.get('p99_ms', 0):6.1f}ms          │
  └───────────────────────────────────────────────────────────────────────────────────┘

  ┌───────────────────────────────────────────────────────────────────────────────────┐
  │  MAPPING LAYER OVERHEAD (Secondary - Primary)                                    │
  │                                                                                   │
  │    Average Overhead:   {overhead_mean:+7.2f} ms  ({overhead_pct:+.1f}% increase)                     │
  │    P95 Overhead:       {overhead_p95:+7.2f} ms                                              │
  │    P99 Overhead:       {overhead_p99:+7.2f} ms                                              │
  │                                                                                   │
  │    DynamoDB % of Secondary: {mapping_pct:5.1f}%                                       │
  └───────────────────────────────────────────────────────────────────────────────────┘
""")
    
    # =========================================================================
    # Final Percentile Summary Table
    # =========================================================================
    
    print_subheader("Final Percentile Summary (In-Region)")
    
    percentile_table = [
        ["Primary (Direct)", f"{primary_p95:.2f}", f"{primary_p99:.2f}"],
        ["Secondary (Total)", f"{secondary_p95:.2f}", f"{secondary_p99:.2f}"],
        ["  └─ DynamoDB Lookup", f"{secondary_mapping_stats.get('p95_ms', 0):.2f}", f"{secondary_mapping_stats.get('p99_ms', 0):.2f}"],
        ["  └─ Memory Retrieval", f"{secondary_retrieval_stats.get('p95_ms', 0):.2f}", f"{secondary_retrieval_stats.get('p99_ms', 0):.2f}"],
        ["Mapping Overhead", f"{overhead_p95:+.2f}", f"{overhead_p99:+.2f}"],
    ]
    
    print(tabulate(
        percentile_table,
        headers=["Metric", "P95 (ms)", "P99 (ms)"],
        tablefmt="simple",
        numalign="right",
        stralign="left"
    ))
    
    # =========================================================================
    # Key Insights
    # =========================================================================
    
    print_header("Key Insights - Lambda vs Local Testing")
    
    print(f"""
  1. IN-REGION LATENCY (Lambda-based):
     • Primary: {primary_mean:.2f}ms avg | {primary_p95:.2f}ms P95 | {primary_p99:.2f}ms P99
     • Secondary: {secondary_mean:.2f}ms avg | {secondary_p95:.2f}ms P95 | {secondary_p99:.2f}ms P99
     • Overhead: {overhead_mean:+.2f}ms ({overhead_pct:+.1f}%)

  2. WHY LAMBDA TESTING MATTERS:
     • Eliminates network latency from your local machine to AWS
     • Represents actual production latency (application runs in same region as memory)
     • More accurate for capacity planning and SLA decisions

  3. DR FAILOVER IMPACT:
     • During failover, expect ~{overhead_mean:.0f}ms additional latency per record retrieval
     • DynamoDB lookup accounts for {mapping_pct:.1f}% of secondary latency
     • Memory retrieval latency is similar between regions

  4. OPTIMIZATION OPPORTUNITIES:
     • Cache mapping lookups to reduce DynamoDB overhead
     • Consider DAX for single-digit millisecond DynamoDB reads
     • Pre-warm Lambda functions if cold starts are a concern
""")
    
    # =========================================================================
    # Save Results to File
    # =========================================================================
    
    if output_file:
        results = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "configuration": {
                "num_records": num_records,
                "iterations": iterations,
                "warmup": warmup,
                "primary_region": PRIMARY_REGION,
                "secondary_region": SECONDARY_REGION,
            },
            "memory_ids": memory_ids,
            "primary_response": primary_response,
            "secondary_response": secondary_response,
            "comparison": {
                "overhead_mean_ms": round(overhead_mean, 2),
                "overhead_pct": round(overhead_pct, 1),
                "overhead_p95_ms": round(overhead_p95, 2),
                "overhead_p99_ms": round(overhead_p99, 2),
                "mapping_pct_of_secondary": mapping_pct,
            }
        }
        
        with open(output_file, "w") as f:
            json.dump(results, f, indent=2)
        
        print(f"\n  Results saved to: {output_file}")
    
    return 0


# =============================================================================
# Entry Point
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Lambda-based latency analysis for AgentCore Memory DR"
    )
    parser.add_argument(
        "--records", "-r",
        type=int,
        default=10,
        help="Number of records to test (default: 10)"
    )
    parser.add_argument(
        "--iterations", "-i",
        type=int,
        default=5,
        help="Iterations per record (default: 5)"
    )
    parser.add_argument(
        "--warmup", "-w",
        type=int,
        default=2,
        help="Warmup runs before measuring (default: 2)"
    )
    parser.add_argument(
        "--output", "-o",
        type=str,
        default=None,
        help="Output file for JSON results (optional)"
    )
    
    args = parser.parse_args()
    
    
    return run_lambda_latency_analysis(
        num_records=args.records,
        iterations=args.iterations,
        warmup=args.warmup,
        output_file=args.output
    )


if __name__ == "__main__":
    sys.exit(main())
