# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Primary Region Latency Test Lambda

This Lambda function runs in the primary region (us-east-1) alongside the primary
AgentCore Memory. It measures direct retrieval latency without any mapping layer.

In a normal operating scenario, the application runs in the same region as the
primary memory, so this represents the baseline latency.

Why Lambda-Based Testing?
    Running latency tests from a Lambda function co-located with the AgentCore Memory
    eliminates the network latency from a local machine to AWS. This gives accurate
    measurements of what an application would experience in production.

Flow:
    Lambda (us-east-1) -> AgentCore Memory (us-east-1)
    Direct retrieval - no mapping lookup required

Event Input:
{
    "memory_id": "...",           # Required: Memory ID to query
    "record_ids": ["id1", "id2"], # Required: List of record IDs to retrieve
    "iterations": 5,              # Optional: Iterations per record (default: 5)
    "warmup": 2                   # Optional: Warmup runs (default: 2)
}

Response:
{
    "region": "us-east-1",
    "test_type": "primary_direct",
    "total_tests": 50,
    "successful_tests": 50,
    "results": [...],
    "statistics": {...}
}

Benchmark Results (Lambda-based, In-Region):
============================================
Test Configuration: 5 records, 3 iterations each, 1 warmup run
Date: September 2026

Primary Region (us-east-1) - Direct Retrieval:
    Average Latency:     152.87 ms
    Median Latency:      158.6 ms
    P95 Latency:         218.75 ms
    P99 Latency:         277.73 ms
    Min:                 81.1 ms
    Max:                 292.5 ms
    StdDev:              51 ms

Comparison with Secondary Region (us-west-2):
    Secondary Average:   102.06 ms (with mapping layer)
    DynamoDB Lookup:     4.2 ms (4.1% of secondary total)
    Memory Retrieval:    97.8 ms

Key Findings:
    - DynamoDB mapping layer adds minimal overhead (~4.2ms)
    - In-region latency is significantly lower than cross-region tests from local machine
    - Regional variation in AgentCore Memory performance observed
    - DR failover impact on latency is minimal
"""

import boto3
import json
import os
import statistics
import time
from datetime import datetime


def percentile(data, p):
    """Calculate the p-th percentile of a list of values using linear interpolation."""
    if not data:
        return 0
    sorted_data = sorted(data)
    k = (len(sorted_data) - 1) * (p / 100)
    f = int(k)
    c = f + 1 if f + 1 < len(sorted_data) else f
    if f == c:
        return sorted_data[int(k)]
    return sorted_data[f] * (c - k) + sorted_data[c] * (k - f)


def measure_retrieval(client, memory_id, record_id):
    """
    Measure latency for direct retrieval from memory.
    
    Returns: (latency_ms, success, error_message)
    """
    start_time = time.perf_counter()
    
    try:
        response = client.get_memory_record(
            memoryId=memory_id,
            memoryRecordId=record_id
        )
        end_time = time.perf_counter()
        latency_ms = (end_time - start_time) * 1000
        
        return latency_ms, True, None
    except Exception as e:
        end_time = time.perf_counter()
        latency_ms = (end_time - start_time) * 1000
        return latency_ms, False, str(e)


def calculate_statistics(latencies):
    """Calculate comprehensive statistics for a list of latencies."""
    if not latencies:
        return {}
    
    return {
        "count": len(latencies),
        "min_ms": round(min(latencies), 2),
        "max_ms": round(max(latencies), 2),
        "mean_ms": round(statistics.mean(latencies), 2),
        "median_ms": round(statistics.median(latencies), 2),
        "stdev_ms": round(statistics.stdev(latencies), 2) if len(latencies) > 1 else 0,
        "p50_ms": round(percentile(latencies, 50), 2),
        "p90_ms": round(percentile(latencies, 90), 2),
        "p95_ms": round(percentile(latencies, 95), 2),
        "p99_ms": round(percentile(latencies, 99), 2),
    }


def handler(event, context):
    """
    Lambda handler for primary region latency testing.
    
    Performs direct retrieval from AgentCore Memory in the same region
    and collects latency measurements.
    """
    
    # Parse input
    memory_id = event.get("memory_id")
    record_ids = event.get("record_ids", [])
    iterations = event.get("iterations", 5)
    warmup = event.get("warmup", 2)
    
    # Validation
    if not memory_id:
        return {
            "statusCode": 400,
            "error": "memory_id is required"
        }
    
    if not record_ids:
        return {
            "statusCode": 400,
            "error": "record_ids list is required"
        }
    
    # Get region from Lambda environment
    region = os.environ.get("AWS_REGION", "us-east-1")
    
    # Initialize client
    client = boto3.client("bedrock-agentcore", region_name=region)
    
    # Track execution metadata
    execution_start = datetime.utcnow().isoformat() + "Z"
    
    # ==========================================================================
    # Warmup Phase
    # ==========================================================================
    warmup_results = []
    if warmup > 0:
        for i in range(min(warmup, len(record_ids))):
            record_id = record_ids[i]
            latency_ms, success, _ = measure_retrieval(client, memory_id, record_id)
            warmup_results.append({
                "record_id": record_id,
                "latency_ms": round(latency_ms, 2),
                "success": success
            })
            time.sleep(0.02)  # Small delay between warmup calls
    
    # ==========================================================================
    # Actual Measurements
    # ==========================================================================
    all_results = []
    all_latencies = []
    per_record_latencies = {}
    
    test_num = 0
    for record_idx, record_id in enumerate(record_ids):
        per_record_latencies[record_id] = []
        
        for iteration in range(iterations):
            test_num += 1
            
            latency_ms, success, error = measure_retrieval(client, memory_id, record_id)
            
            result = {
                "test_num": test_num,
                "record_idx": record_idx + 1,
                "iteration": iteration + 1,
                "record_id": record_id,
                "latency_ms": round(latency_ms, 2),
                "success": success,
                "error": error
            }
            
            all_results.append(result)
            
            if success:
                all_latencies.append(latency_ms)
                per_record_latencies[record_id].append(latency_ms)
            
            # Small delay between tests
            time.sleep(0.02)
    
    execution_end = datetime.utcnow().isoformat() + "Z"
    
    # ==========================================================================
    # Calculate Statistics
    # ==========================================================================
    overall_stats = calculate_statistics(all_latencies)
    
    # Per-record statistics
    per_record_stats = {}
    for record_id, latencies in per_record_latencies.items():
        if latencies:
            per_record_stats[record_id] = {
                "count": len(latencies),
                "mean_ms": round(statistics.mean(latencies), 2),
                "min_ms": round(min(latencies), 2),
                "max_ms": round(max(latencies), 2),
            }
    
    # ==========================================================================
    # Build Response
    # ==========================================================================
    response = {
        "statusCode": 200,
        "region": region,
        "test_type": "primary_direct",
        "memory_id": memory_id,
        "configuration": {
            "record_count": len(record_ids),
            "iterations_per_record": iterations,
            "warmup_runs": warmup
        },
        "execution": {
            "start_time": execution_start,
            "end_time": execution_end,
            "lambda_function": context.function_name if context else "local",
            "lambda_memory_mb": context.memory_limit_in_mb if context else None,
        },
        "summary": {
            "total_tests": len(all_results),
            "successful_tests": len(all_latencies),
            "failed_tests": len(all_results) - len(all_latencies),
        },
        "statistics": overall_stats,
        "per_record_statistics": per_record_stats,
        "warmup_results": warmup_results,
        "results": all_results,
    }
    
    return response


# For local testing
if __name__ == "__main__":
    # Mock event for local testing
    test_event = {
        "memory_id": "test-memory-id",
        "record_ids": ["record-1", "record-2"],
        "iterations": 2,
        "warmup": 1
    }
    
    result = handler(test_event, None)
    print(json.dumps(result, indent=2))
