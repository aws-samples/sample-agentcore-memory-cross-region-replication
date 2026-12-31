#!/usr/bin/env python3
# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Replication Test Script for AgentCore Memory DR

Seeds 10 strategy-based records in primary region (us-east-1) and confirms their
replication to secondary region (us-west-2):
- 5 records using User Preference strategy (/users/{actorId}/preferences/)
- 5 records using Semantic strategy (/actors/{actorId}/facts/)

Prints each replicated record and its mapping table entry.

Usage:
    python scripts/replication_test.py
    python scripts/replication_test.py --actor-id user123
    python scripts/replication_test.py --actor-id user123 --count 10
"""

import argparse
import boto3
import sys
import time
import uuid
from datetime import datetime, timezone
from tabulate import tabulate

# =============================================================================
# Configuration
# =============================================================================

PRIMARY_REGION = "us-east-1"
SECONDARY_REGION = "us-west-2"

CONFIG_TABLE_NAME = "AgentCoreMemoryDRConfig"
MAPPING_TABLE_NAME = "AgentCoreMemoryRecordMapping"

# Memory strategy namespace templates
STRATEGY_NAMESPACES = {
    "user_preference": "/users/{actor_id}/preferences/",
    "semantic": "/actors/{actor_id}/facts/",
}

# Memory strategy name prefixes (the actual IDs have a suffix added by the API)
STRATEGY_NAME_PREFIXES = {
    "user_preference": "UserPreferenceExtractor",
    "semantic": "SemanticFactExtractor",
}

# Sample data for User Preference Strategy (subjective choices - prefers, likes, enjoys, appreciates)
SAMPLE_EVENTS_USER_PREFERENCE = [
    {"suffix": "communication", "content": "Prefers Slack over email. Async communication during focus hours (9am-12pm)."},
    {"suffix": "meeting_style", "content": "Prefers video calls with camera on. Standing meetings limited to 15 minutes."},
    {"suffix": "work_hours", "content": "Works 8am-5pm PST. Available for urgent calls until 7pm."},
    {"suffix": "tools", "content": "Uses VS Code with Vim keybindings. Prefers dark mode themes."},
    {"suffix": "feedback", "content": "Prefers direct, specific feedback. Weekly 1:1 check-ins appreciated."},
    {"suffix": "learning", "content": "Interested in ML/AI and distributed systems. Prefers hands-on workshops."},
    {"suffix": "collaboration", "content": "Prefers pair programming for complex tasks. Code reviews within 24 hours."},
    {"suffix": "documentation", "content": "Prefers concise documentation with examples. Uses Notion for personal notes."},
    {"suffix": "notifications", "content": "DND mode 9am-12pm. Urgent notifications via phone only."},
    {"suffix": "travel", "content": "Prefers aisle seats on flights. Hilton hotels for business travel."},
]

# Sample data for Semantic Strategy (objective facts - dates, numbers, names, verifiable information)
SAMPLE_EVENTS_SEMANTIC = [
    {"suffix": "project_alpha", "content": "Project Alpha deadline is Q4 2026. Tech stack: Python, FastAPI, PostgreSQL."},
    {"suffix": "team_structure", "content": "Team consists of 5 engineers, 1 PM, 1 designer. Reports to VP of Engineering."},
    {"suffix": "api_endpoints", "content": "Main API endpoint: api.example.com/v2. Rate limit: 1000 requests/minute."},
    {"suffix": "deployment", "content": "Deploys to us-east-1 and us-west-2. Blue-green deployment strategy."},
    {"suffix": "dependencies", "content": "Depends on Auth Service v2.3 and Notification Service v1.8."},
    {"suffix": "database", "content": "Primary database: PostgreSQL 15. Read replicas in 3 regions."},
    {"suffix": "monitoring", "content": "Uses Datadog for monitoring. PagerDuty for on-call alerts."},
    {"suffix": "security", "content": "SOC2 compliant. Annual penetration testing required."},
    {"suffix": "budget", "content": "Q3 infrastructure budget: $50,000. Cloud costs: $35,000/month."},
    {"suffix": "roadmap", "content": "Q4 goals: Launch v2 API, migrate to Kubernetes, achieve 99.99% uptime."},
]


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


def get_strategy_namespace(strategy_type, actor_id):
    """Generate a namespace for a memory strategy."""
    template = STRATEGY_NAMESPACES.get(strategy_type)
    if not template:
        return None
    return template.format(actor_id=actor_id)


def get_strategy_id_from_memory(memory_id, strategy_type, region):
    """Get the full strategy ID from the memory configuration.
    
    The API appends a suffix to strategy names, so we need to look up the
    actual strategyId from the memory.
    """
    client = boto3.client("bedrock-agentcore-control", region_name=region)
    
    try:
        response = client.get_memory(memoryId=memory_id)
        strategies = response.get("memory", {}).get("strategies", [])
        
        # Find strategy matching the name prefix
        name_prefix = STRATEGY_NAME_PREFIXES.get(strategy_type)
        if not name_prefix:
            return None
        
        for strategy in strategies:
            if strategy.get("name") == name_prefix:
                return strategy.get("strategyId")
        
        return None
    except Exception as e:
        print(f"  ⚠ Warning: Could not fetch strategy ID: {e}")
        return None


def create_record(client, memory_id, namespace, content, memory_strategy_id=None):
    """Create a single record in AgentCore Memory."""
    request_id = str(uuid.uuid4())
    
    record_params = {
        "requestIdentifier": request_id,
        "content": {"text": content},
        "namespaces": [namespace],
        "timestamp": datetime.now(timezone.utc),
    }
    
    # Add memoryStrategyId if provided (for strategy-based records)
    if memory_strategy_id:
        record_params["memoryStrategyId"] = memory_strategy_id
    
    response = client.batch_create_memory_records(
        memoryId=memory_id,
        records=[record_params]
    )
    
    created = response.get("successfulRecords", [])
    if created:
        return created[0].get("memoryRecordId"), None
    
    failed = response.get("failedRecords", [])
    if failed:
        return None, failed[0].get("errorMessage")
    
    return None, "Unknown error"


def get_record(client, memory_id, record_id):
    """Get a record from AgentCore Memory."""
    try:
        response = client.get_memory_record(
            memoryId=memory_id,
            memoryRecordId=record_id
        )
        return response.get("memoryRecord")
    except Exception as e:
        return None


def get_mapping_entry(record_id):
    """Get the mapping entry for a source record ID."""
    dynamodb = boto3.resource("dynamodb", region_name=PRIMARY_REGION)
    table = dynamodb.Table(MAPPING_TABLE_NAME)
    
    try:
        response = table.get_item(
            Key={
                "source_record_id": record_id,
                "target_region": SECONDARY_REGION
            }
        )
        return response.get("Item")
    except Exception as e:
        return None


def print_header(text):
    """Print a formatted header."""
    print(f"\n{'='*70}")
    print(f" {text}")
    print(f"{'='*70}")


def print_subheader(text):
    """Print a formatted subheader."""
    print(f"\n{'-'*70}")
    print(f" {text}")
    print(f"{'-'*70}")


# =============================================================================
# Main Test Function
# =============================================================================

def run_replication_test(count=10, actor_id=None):
    """Run the replication test with both strategy types.
    
    Args:
        count: Total number of records to create (split evenly between strategies)
        actor_id: Actor ID for strategy-based namespaces
    """
    
    # Default actor ID if not provided
    if not actor_id:
        actor_id = f"test-user-{int(time.time())}"
    
    # Split count between two strategies (5 each by default)
    records_per_strategy = count // 2
    
    print_header("AgentCore Memory DR - Strategy Replication Test")
    print(f"\n  Test Configuration:")
    print(f"    Total records:        {count}")
    print(f"    User Preference:      {records_per_strategy} records")
    print(f"    Semantic:             {records_per_strategy} records")
    print(f"    Actor ID:             {actor_id}")
    print(f"    Primary region:       {PRIMARY_REGION}")
    print(f"    Secondary region:     {SECONDARY_REGION}")
    
    # Get memory IDs
    print(f"\n  Loading configuration...")
    memory_ids = get_memory_ids()
    
    if not memory_ids.get("primary") or not memory_ids.get("secondary"):
        print("\n  ✗ Error: Memory IDs not found in config table.")
        print("    Run: python scripts/dr_client.py init")
        return 1
    
    print(f"    Primary Memory ID:    {memory_ids['primary']}")
    print(f"    Secondary Memory ID:  {memory_ids['secondary']}")
    
    # Look up strategy IDs
    print(f"\n  Looking up strategy IDs...")
    strategy_ids = {}
    
    for strategy_type in ["user_preference", "semantic"]:
        strategy_id = get_strategy_id_from_memory(
            memory_ids["primary"], 
            strategy_type, 
            PRIMARY_REGION
        )
        if not strategy_id:
            print(f"\n  ✗ Error: Strategy '{strategy_type}' not found on memory.")
            print(f"    Make sure the memory has the {STRATEGY_NAME_PREFIXES[strategy_type]} strategy configured.")
            return 1
        strategy_ids[strategy_type] = strategy_id
        print(f"    {STRATEGY_NAME_PREFIXES[strategy_type]}: {strategy_id}")
    
    # Initialize clients
    primary_client = boto3.client("bedrock-agentcore", region_name=PRIMARY_REGION)
    secondary_client = boto3.client("bedrock-agentcore", region_name=SECONDARY_REGION)
    
    # ==========================================================================
    # Step 1: Create records in primary (both strategies)
    # ==========================================================================
    
    print_subheader(f"Step 1: Creating {count} strategy-based records in {PRIMARY_REGION}")
    
    created_records = []
    record_index = 0
    
    # Create User Preference records
    print(f"\n  Creating {records_per_strategy} User Preference records...")
    namespace_base = get_strategy_namespace("user_preference", actor_id)
    
    for i in range(records_per_strategy):
        record_index += 1
        event = SAMPLE_EVENTS_USER_PREFERENCE[i % len(SAMPLE_EVENTS_USER_PREFERENCE)]
        namespace = f"{namespace_base}{event['suffix']}"
        content = f"{event['content']} [Record #{record_index}, Created: {datetime.now(timezone.utc).isoformat()}]"
        
        record_id, error = create_record(
            primary_client, 
            memory_ids["primary"], 
            namespace, 
            content,
            memory_strategy_id=strategy_ids["user_preference"]
        )
        
        if record_id:
            created_records.append({
                "index": record_index,
                "record_id": record_id,
                "namespace": namespace,
                "suffix": event["suffix"],
                "strategy": "user_preference",
                "content_preview": event["content"][:50] + "...",
            })
            print(f"  ✓ [{record_index:2d}] Created (user_pref): {record_id[:40]}...")
        else:
            print(f"  ✗ [{record_index:2d}] Failed: {error}")
    
    # Create Semantic records
    print(f"\n  Creating {records_per_strategy} Semantic records...")
    namespace_base = get_strategy_namespace("semantic", actor_id)
    
    for i in range(records_per_strategy):
        record_index += 1
        event = SAMPLE_EVENTS_SEMANTIC[i % len(SAMPLE_EVENTS_SEMANTIC)]
        namespace = f"{namespace_base}{event['suffix']}"
        content = f"{event['content']} [Record #{record_index}, Created: {datetime.now(timezone.utc).isoformat()}]"
        
        record_id, error = create_record(
            primary_client, 
            memory_ids["primary"], 
            namespace, 
            content,
            memory_strategy_id=strategy_ids["semantic"]
        )
        
        if record_id:
            created_records.append({
                "index": record_index,
                "record_id": record_id,
                "namespace": namespace,
                "suffix": event["suffix"],
                "strategy": "semantic",
                "content_preview": event["content"][:50] + "...",
            })
            print(f"  ✓ [{record_index:2d}] Created (semantic):  {record_id[:40]}...")
        else:
            print(f"  ✗ [{record_index:2d}] Failed: {error}")
    
    print(f"\n  Created {len(created_records)}/{count} records")
    
    if not created_records:
        print("\n  ✗ No records created. Exiting.")
        return 1
    
    # ==========================================================================
    # Step 2: Wait for replication
    # ==========================================================================
    
    print_subheader(f"Step 2: Waiting for replication to {SECONDARY_REGION}")
    
    replicated_records = []
    timeout_seconds = 120
    poll_interval = 3
    max_attempts = timeout_seconds // poll_interval
    
    print(f"\n  Polling mapping table (timeout: {timeout_seconds}s)...")
    
    for attempt in range(max_attempts):
        pending = [r for r in created_records if r["record_id"] not in [x["source_id"] for x in replicated_records]]
        
        if not pending:
            break
        
        for record in pending:
            mapping = get_mapping_entry(record["record_id"])
            
            if mapping:
                target_id = mapping.get("target_record_id")
                replicated_records.append({
                    "index": record["index"],
                    "source_id": record["record_id"],
                    "target_id": target_id,
                    "namespace": record["namespace"],
                    "suffix": record["suffix"],
                    "strategy": record["strategy"],
                    "replicated_at": mapping.get("replicated_at", "N/A"),
                })
                strategy_label = "user_pref" if record["strategy"] == "user_preference" else "semantic"
                print(f"  ✓ [{record['index']:2d}] Replicated ({strategy_label}): {record['record_id'][:25]}... → {target_id[:25]}...")
        
        if len(replicated_records) < len(created_records):
            remaining = len(created_records) - len(replicated_records)
            elapsed = (attempt + 1) * poll_interval
            print(f"       Waiting... ({remaining} pending, {elapsed}s elapsed)")
            time.sleep(poll_interval)
    
    print(f"\n  Replicated {len(replicated_records)}/{len(created_records)} records")
    
    # ==========================================================================
    # Step 3: Verify records in secondary
    # ==========================================================================
    
    print_subheader(f"Step 3: Verifying records in {SECONDARY_REGION}")
    
    verified_records = []
    
    for record in replicated_records:
        secondary_record = get_record(
            secondary_client, 
            memory_ids["secondary"], 
            record["target_id"]
        )
        
        if secondary_record:
            namespaces = secondary_record.get("namespaces", [])
            content = secondary_record.get("content", {}).get("text", "")
            verified_records.append({
                **record,
                "secondary_namespace": namespaces[0] if namespaces else "N/A",
                "content_preview": content[:60] + "..." if len(content) > 60 else content,
                "verified": True,
            })
            strategy_label = "user_pref" if record["strategy"] == "user_preference" else "semantic"
            print(f"  ✓ [{record['index']:2d}] Verified ({strategy_label}): {record['target_id'][:40]}...")
        else:
            verified_records.append({
                **record,
                "secondary_namespace": "NOT FOUND",
                "content_preview": "NOT FOUND",
                "verified": False,
            })
            print(f"  ✗ [{record['index']:2d}] Not found in secondary: {record['target_id'][:40]}...")
    
    verified_count = sum(1 for r in verified_records if r.get("verified"))
    print(f"\n  Verified {verified_count}/{len(replicated_records)} records")
    
    # ==========================================================================
    # Step 4: Print detailed results
    # ==========================================================================
    
    print_header("Replication Results")
    
    # Summary table
    print("\n  SUMMARY TABLE:")
    summary_data = []
    for r in verified_records:
        strategy_label = "UserPref" if r["strategy"] == "user_preference" else "Semantic"
        summary_data.append([
            r["index"],
            strategy_label,
            r["suffix"],
            r["source_id"][:30] + "...",
            r["target_id"][:30] + "...",
            "✓" if r.get("verified") else "✗"
        ])
    
    print(tabulate(
        summary_data,
        headers=["#", "Strategy", "Type", "Source ID", "Target ID", "OK"],
        tablefmt="simple",
        numalign="center"
    ))
    
    # Detailed mapping entries
    print_subheader("Detailed Mapping Entries")
    
    for r in verified_records:
        strategy_label = "User Preference" if r["strategy"] == "user_preference" else "Semantic"
        print(f"\n  Record #{r['index']} ({strategy_label} - {r['suffix']}):")
        print(f"    Source Record ID:     {r['source_id']}")
        print(f"    Target Record ID:     {r['target_id']}")
        print(f"    Source Namespace:     {r['namespace']}")
        print(f"    Target Namespace:     {r.get('secondary_namespace', 'N/A')}")
        print(f"    Replicated At:        {r.get('replicated_at', 'N/A')}")
        print(f"    Content Preview:      {r.get('content_preview', 'N/A')}")
        print(f"    Verified:             {'Yes' if r.get('verified') else 'No'}")
    
    # ==========================================================================
    # Final Summary
    # ==========================================================================
    
    print_header("Test Summary")
    
    user_pref_count = sum(1 for r in verified_records if r["strategy"] == "user_preference" and r.get("verified"))
    semantic_count = sum(1 for r in verified_records if r["strategy"] == "semantic" and r.get("verified"))
    
    print(f"""
  Actor ID:             {actor_id}
  
  User Preference:      {user_pref_count}/{records_per_strategy} verified
    Namespace:          /users/{actor_id}/preferences/
    Strategy ID:        {strategy_ids['user_preference']}
  
  Semantic:             {semantic_count}/{records_per_strategy} verified
    Namespace:          /actors/{actor_id}/facts/
    Strategy ID:        {strategy_ids['semantic']}
  
  Total Verified:       {verified_count}/{len(created_records)}
  
  Primary Memory:       {memory_ids['primary']}
  Secondary Memory:     {memory_ids['secondary']}
""")
    
    if verified_count == len(created_records):
        print("  ✓ REPLICATION TEST PASSED")
        print(f"\n  All {verified_count} strategy-based records successfully replicated and verified!")
        return 0
    else:
        print("  ✗ REPLICATION TEST FAILED")
        failed_count = len(created_records) - verified_count
        print(f"\n  {failed_count} records failed to replicate or verify.")
        return 1


# =============================================================================
# Entry Point
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Test AgentCore Memory strategy-based replication from primary to secondary region"
    )
    parser.add_argument(
        "--count", "-c", 
        type=int, 
        default=10, 
        help="Total records to create, split evenly between strategies (default: 10 = 5 per strategy)"
    )
    parser.add_argument(
        "--actor-id", "-a",
        type=str,
        help="Actor ID for strategy-based namespaces (default: auto-generated)"
    )
    
    args = parser.parse_args()
    
    # Ensure even count for equal split
    if args.count % 2 != 0:
        print(f"Note: Adjusting count from {args.count} to {args.count + 1} for even split between strategies")
        args.count += 1
    
    
    return run_replication_test(
        count=args.count, 
        actor_id=args.actor_id
    )


if __name__ == "__main__":
    sys.exit(main())
