# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Secondary Region Latency Test Lambda

This Lambda function runs in the secondary region (us-west-2) alongside the secondary
AgentCore Memory. It simulates the DR failover scenario where:

1. Application receives a request with the PRIMARY record ID
2. Application must look up the SECONDARY record ID from the mapping table
3. Application retrieves the record from secondary memory

This represents the real-world DR scenario where the application fails over to the
secondary region but still needs to handle requests using primary record IDs.

Flow:
    Lambda (us-west-2) -> DynamoDB Mapping Table (Global Table replica in us-west-2)
                       -> AgentCore Memory (us-west-2)

Event Input:
{
    "memory_id": "...",                   # Required: Secondary Memory ID
    "source_record_ids": ["id1", "id2"],  # Required: PRIMARY record IDs to look up
    "mapping_table_name": "...",          # Required: DynamoDB mapping table name
    "target_region": "us-west-2",         # Optional: Target region (default: us-west-2)
    "iterations": 5,                       # Optional: Iterations per record (default: 5)
    "warmup": 2                            # Optional: Warmup runs (default: 2)
}

Response:
{
    "region": "us-west-2",
    "test_type": "secondary_with_mapping",
    "total_tests": 50,
    "successful_tests": 50,
    "results": [...],
    "statistics": {
        "total": {...},
        "mapping_lookup": {...},
        "memory_retrieval": {...}
    }
}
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


def measure_mapping_lookup(table, source_record_id, target_region):
    """
    Measure latency for mapping table lookup.
    
    Returns: (latency_ms, success, target_record_id, error_message)
    """
    start_time = time.perf_counter()
    
    try:
        response = table.get_item(
            Key={
                "source_record_id": source_record_id,
                "target_region": target_region
            }
        )
        end_time = time.perf_counter()
        latency_ms = (end_time - start_time) * 1000
        
        if "Item" not in response:
            return latency_ms, False, None, "Mapping not found"
        
        target_record_id = response["Item"].get("target_record_id")
        return latency_ms, True, target_record_id, None
        
    except Exception as e:
        end_time = time.perf_counter()
        latency_ms = (end_time - start_time) * 1000
        return latency_ms, False, None, str(e)


def measure_memory_retrieval(client, memory_id, record_id):
    """
    Measure latency for memory record retrieval.
    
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


def measure_full_retrieval(table, client, memory_id, source_record_id, target_region):
    """
    Measure full retrieval latency: mapping lookup + memory retrieval.
    
    This simulates the complete DR failover scenario.
    
    Returns: {
        "total_ms": ...,
        "mapping_ms": ...,
        "retrieval_ms": ...,
        "success": ...,
        "error": ...
    }
    """
    total_start = time.perf_counter()
    
    # Step 1: Mapping lookup
    mapping_ms, mapping_success, target_record_id, mapping_error = measure_mapping_lookup(
        table, source_record_id, target_region
    )
    
    if not mapping_success:
        total_end = time.perf_counter()
        return {
            "total_ms": (total_end - total_start) * 1000,
            "mapping_ms": mapping_ms,
            "retrieval_ms": 0,
            "success": False,
            "error": mapping_error,
            "target_record_id": None
        }
    
    # Step 2: Memory retrieval
    retrieval_ms, retrieval_success, retrieval_error = measure_memory_retrieval(
        client, memory_id, target_record_id
    )
    
    total_end = time.perf_counter()
    total_ms = (total_end - total_start) * 1000
    
    return {
        "total_ms": total_ms,
        "mapping_ms": mapping_ms,
        "retrieval_ms": retrieval_ms,
        "success": retrieval_success,
        "error": retrieval_error,
        "target_record_id": target_record_id
    }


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
    Lambda handler for secondary region latency testing with mapping layer.
    
    Simulates DR failover scenario:
    1. Look up target record ID from mapping table
    2. Retrieve record from secondary memory
    """
    
    # Parse input
    memory_id = event.get("memory_id")
    source_record_ids = event.get("source_record_ids", [])
    mapping_table_name = event.get("mapping_table_name")
    target_region = event.get("target_region", "us-west-2")
    iterations = event.get("iterations", 5)
    warmup = event.get("warmup", 2)
    
    # Validation
    if not memory_id:
        return {
            "statusCode": 400,
            "error": "memory_id is required"
        }
    
    if not source_record_ids:
        return {
            "statusCode": 400,
            "error": "source_record_ids list is required"
        }
    
    if not mapping_table_name:
        return {
            "statusCode": 400,
            "error": "mapping_table_name is required"
        }
    
    # Get region from Lambda environment
    region = os.environ.get("AWS_REGION", "us-west-2")
    
    # Initialize clients - both in the same region as the Lambda
    client = boto3.client("bedrock-agentcore", region_name=region)
    dynamodb = boto3.resource("dynamodb", region_name=region)
    mapping_table = dynamodb.Table(mapping_table_name)
    
    # Track execution metadata
    execution_start = datetime.utcnow().isoformat() + "Z"
    
    # ==========================================================================
    # Warmup Phase
    # ==========================================================================
    warmup_results = []
    if warmup > 0:
        for i in range(min(warmup, len(source_record_ids))):
            source_record_id = source_record_ids[i]
            result = measure_full_retrieval(
                mapping_table, client, memory_id, source_record_id, target_region
            )
            warmup_results.append({
                "source_record_id": source_record_id,
                "total_ms": round(result["total_ms"], 2),
                "mapping_ms": round(result["mapping_ms"], 2),
                "retrieval_ms": round(result["retrieval_ms"], 2),
                "success": result["success"]
            })
            time.sleep(0.02)  # Small delay between warmup calls
    
    # ==========================================================================
    # Actual Measurements
    # ==========================================================================
    all_results = []
    all_total_latencies = []
    all_mapping_latencies = []
    all_retrieval_latencies = []
    per_record_data = {}
    
    test_num = 0
    for record_idx, source_record_id in enumerate(source_record_ids):
        per_record_data[source_record_id] = {
            "totals": [],
            "mappings": [],
            "retrievals": []
        }
        
        for iteration in range(iterations):
            test_num += 1
            
            result = measure_full_retrieval(
                mapping_table, client, memory_id, source_record_id, target_region
            )
            
            test_result = {
                "test_num": test_num,
                "record_idx": record_idx + 1,
                "iteration": iteration + 1,
                "source_record_id": source_record_id,
                "target_record_id": result["target_record_id"],
                "total_ms": round(result["total_ms"], 2),
                "mapping_ms": round(result["mapping_ms"], 2),
                "retrieval_ms": round(result["retrieval_ms"], 2),
                "success": result["success"],
                "error": result["error"]
            }
            
            all_results.append(test_result)
            
            if result["success"]:
                all_total_latencies.append(result["total_ms"])
                all_mapping_latencies.append(result["mapping_ms"])
                all_retrieval_latencies.append(result["retrieval_ms"])
                per_record_data[source_record_id]["totals"].append(result["total_ms"])
                per_record_data[source_record_id]["mappings"].append(result["mapping_ms"])
                per_record_data[source_record_id]["retrievals"].append(result["retrieval_ms"])
            
            # Small delay between tests
            time.sleep(0.02)
    
    execution_end = datetime.utcnow().isoformat() + "Z"
    
    # ==========================================================================
    # Calculate Statistics
    # ==========================================================================
    total_stats = calculate_statistics(all_total_latencies)
    mapping_stats = calculate_statistics(all_mapping_latencies)
    retrieval_stats = calculate_statistics(all_retrieval_latencies)
    
    # Per-record statistics
    per_record_stats = {}
    for source_record_id, data in per_record_data.items():
        if data["totals"]:
            per_record_stats[source_record_id] = {
                "count": len(data["totals"]),
                "mean_total_ms": round(statistics.mean(data["totals"]), 2),
                "mean_mapping_ms": round(statistics.mean(data["mappings"]), 2),
                "mean_retrieval_ms": round(statistics.mean(data["retrievals"]), 2),
            }
    
    # Calculate mapping overhead percentage
    mapping_pct = 0
    if total_stats.get("mean_ms", 0) > 0:
        mapping_pct = round(
            (mapping_stats.get("mean_ms", 0) / total_stats.get("mean_ms", 0)) * 100, 
            1
        )
    
    # ==========================================================================
    # Build Response
    # ==========================================================================
    response = {
        "statusCode": 200,
        "region": region,
        "test_type": "secondary_with_mapping",
        "memory_id": memory_id,
        "mapping_table_name": mapping_table_name,
        "target_region": target_region,
        "configuration": {
            "record_count": len(source_record_ids),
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
            "successful_tests": len(all_total_latencies),
            "failed_tests": len(all_results) - len(all_total_latencies),
            "mapping_percentage_of_total": mapping_pct,
        },
        "statistics": {
            "total": total_stats,
            "mapping_lookup": mapping_stats,
            "memory_retrieval": retrieval_stats,
        },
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
        "source_record_ids": ["source-record-1", "source-record-2"],
        "mapping_table_name": "AgentCoreMemoryRecordMapping",
        "target_region": "us-west-2",
        "iterations": 2,
        "warmup": 1
    }
    
    result = handler(test_event, None)
    print(json.dumps(result, indent=2))
