# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

#!/usr/bin/env python3
"""
DR-Aware Client for AgentCore Memory

A unified client for testing and operating the AgentCore Memory DR setup.
Handles all DR scenarios:
1. Record retrieval from primary (us-east-1) when active
2. Record retrieval from secondary (us-west-2) with mapping table lookup
3. Failover/failback between regions
4. Update/delete operations (primary when active; secondary with ID translation during failover)

Usage:
    # Show current DR status
    python scripts/dr_client.py status
    
    # List records in active region
    python scripts/dr_client.py list --namespace "dr-test-1789995233"
    
    # Get a record (auto-translates ID during failover)
    python scripts/dr_client.py get --record-id "mem-abc123"
    
    # Create a record (always goes to primary)
    python scripts/dr_client.py create --namespace "test/demo" --content "Hello world"
    
    # Update a record (active region; ID translated during failover)
    python scripts/dr_client.py update --record-id "mem-abc123" --content "Updated content"
    
    # Delete a record (active region; ID translated during failover)
    python scripts/dr_client.py delete --record-id "mem-abc123"
    
    # Failover to secondary region
    python scripts/dr_client.py failover --region us-west-2
    
    # Failback to primary region
    python scripts/dr_client.py failover --region us-east-1
    
    # Seed initial config (run after CDK deployment)
    python scripts/dr_client.py init

Key behaviors:
- Reads ACTIVE_REGION from DynamoDB config table
- Routes reads to active region with automatic namespace translation
- Translates record IDs via mapping table during failover
- Routes creates to primary for the replication flow
- Routes updates/deletes to the active region (secondary during failover)
"""

import argparse
import boto3
import json
import sys
import time
import uuid
from datetime import datetime, timezone

# =============================================================================
# Configuration
# =============================================================================

PRIMARY_REGION = "us-east-1"
SECONDARY_REGION = "us-west-2"
VALID_REGIONS = {PRIMARY_REGION, SECONDARY_REGION}

# DynamoDB tables
CONFIG_TABLE_NAME = "AgentCoreMemoryDRConfig"
MAPPING_TABLE_NAME = "AgentCoreMemoryRecordMapping"

# Namespace prefix for replicated records
REPLICATED_PREFIX = "replicated/"

# Memory strategy namespace templates
STRATEGY_NAMESPACES = {
    "user_preference": "/users/{actor_id}/preferences/",
    "semantic": "/actors/{actor_id}/facts/",
}

# CloudFormation stack names
STACKS = {
    "primary_memory": "AgentCoreMemoryDR-PrimaryMemory",
    "secondary_memory": "AgentCoreMemoryDR-SecondaryMemory",
}


# =============================================================================
# DRMemoryClient Class
# =============================================================================

class DRMemoryClient:
    """DR-aware client for AgentCore Memory."""
    
    def __init__(self):
        self._clients = {}
        self._config_cache = None
    
    # -------------------------------------------------------------------------
    # Configuration Management
    # -------------------------------------------------------------------------
    
    def _get_dynamodb_table(self, table_name, region=PRIMARY_REGION):
        """Get a DynamoDB table resource."""
        dynamodb = boto3.resource("dynamodb", region_name=region)
        return dynamodb.Table(table_name)
    
    def _get_agentcore_client(self, region):
        """Get or create a boto3 AgentCore client."""
        if region not in self._clients:
            self._clients[region] = boto3.client("bedrock-agentcore", region_name=region)
        return self._clients[region]
    
    def get_config(self, force_refresh=False):
        """Get DR configuration from DynamoDB."""
        if self._config_cache and not force_refresh:
            return self._config_cache
        
        table = self._get_dynamodb_table(CONFIG_TABLE_NAME)
        config = {}
        
        for pk in ["ACTIVE_REGION", "MEMORY_ID_PRIMARY", "MEMORY_ID_SECONDARY"]:
            try:
                response = table.get_item(Key={"PK": pk})
                if "Item" in response:
                    item = response["Item"]
                    if pk == "ACTIVE_REGION":
                        config["active_region"] = item.get("region")
                        config["updated_at"] = item.get("updated_at")
                        config["updated_by"] = item.get("updated_by")
                    elif pk == "MEMORY_ID_PRIMARY":
                        config["primary_memory_id"] = item.get("memory_id")
                    elif pk == "MEMORY_ID_SECONDARY":
                        config["secondary_memory_id"] = item.get("memory_id")
            except Exception as e:
                print(f"Warning: Could not read {pk}: {e}")
        
        self._config_cache = config
        return config
    
    @property
    def active_region(self):
        """Get the currently active region."""
        return self.get_config().get("active_region") or PRIMARY_REGION
    
    @property
    def is_secondary_active(self):
        """Check if secondary region is active (failover state)."""
        return self.active_region == SECONDARY_REGION
    
    @property
    def active_memory_id(self):
        """Get memory ID for the active region."""
        config = self.get_config()
        if self.is_secondary_active:
            return config.get("secondary_memory_id")
        return config.get("primary_memory_id")
    
    @property
    def primary_memory_id(self):
        """Get primary region memory ID."""
        return self.get_config().get("primary_memory_id")
    
    # -------------------------------------------------------------------------
    # Record ID Translation (via Mapping Table)
    # -------------------------------------------------------------------------
    
    def translate_record_id(self, source_record_id):
        """Translate primary record ID to secondary record ID.
        
        Used during failover when client has a primary record ID but needs
        to fetch from secondary.
        """
        if not self.is_secondary_active:
            return source_record_id, False
        
        table = self._get_dynamodb_table(MAPPING_TABLE_NAME)
        
        try:
            response = table.get_item(
                Key={
                    "source_record_id": source_record_id,
                    "target_region": SECONDARY_REGION
                }
            )
            
            if "Item" in response:
                target_id = response["Item"].get("target_record_id")
                if target_id:
                    return target_id, True
        except Exception as e:
            print(f"Warning: Mapping lookup failed: {e}")
        
        return source_record_id, False
    
    def reverse_translate_record_id(self, target_record_id):
        """Translate secondary record ID back to primary record ID.
        
        Used when client has a secondary record ID but needs to update/delete
        in primary.
        """
        table = self._get_dynamodb_table(MAPPING_TABLE_NAME)
        
        try:
            # Scan for reverse lookup (consider GSI for production)
            response = table.scan(
                FilterExpression="target_record_id = :tid AND target_region = :tr",
                ExpressionAttributeValues={
                    ":tid": target_record_id,
                    ":tr": SECONDARY_REGION
                },
                Limit=1
            )
            
            items = response.get("Items", [])
            if items:
                return items[0].get("source_record_id"), True
        except Exception as e:
            print(f"Warning: Reverse mapping lookup failed: {e}")
        
        return target_record_id, False
    
    # -------------------------------------------------------------------------
    # Memory Operations
    # -------------------------------------------------------------------------
    
    def get_strategy_namespace(self, strategy_type, actor_id):
        """Generate a namespace for a memory strategy.
        
        Args:
            strategy_type: "user_preference" or "semantic"
            actor_id: The actor ID to use in the namespace
            
        Returns:
            Formatted namespace string like "/users/actor123/preferences/"
        """
        template = STRATEGY_NAMESPACES.get(strategy_type)
        if not template:
            raise ValueError(f"Unknown strategy type: {strategy_type}. Use 'user_preference' or 'semantic'")
        return template.format(actor_id=actor_id)
    
    def get_strategy_id_from_memory(self, strategy_type):
        """Get the full strategy ID from the primary memory configuration.
        
        The API appends a suffix to strategy names, so we need to look up the
        actual strategyId from the memory.
        
        Args:
            strategy_type: "user_preference" or "semantic"
            
        Returns:
            Full strategy ID like "UserPreferenceExtractor-a1B2c3D4e5" or None
        """
        name_prefixes = {
            "user_preference": "UserPreferenceExtractor",
            "semantic": "SemanticFactExtractor",
        }
        
        name_prefix = name_prefixes.get(strategy_type)
        if not name_prefix:
            return None
        
        try:
            control_client = boto3.client("bedrock-agentcore-control", region_name=PRIMARY_REGION)
            response = control_client.get_memory(memoryId=self.primary_memory_id)
            strategies = response.get("memory", {}).get("strategies", [])
            
            for strategy in strategies:
                if strategy.get("name") == name_prefix:
                    return strategy.get("strategyId")
            
            return None
        except Exception as e:
            print(f"  ⚠ Warning: Could not fetch strategy ID: {e}")
            return None
    
    def list_records(self, namespace, max_results=50):
        """List records from the active region."""
        region = self.active_region
        memory_id = self.active_memory_id
        client = self._get_agentcore_client(region)
        
        # Translate namespace for secondary
        query_namespace = namespace
        if self.is_secondary_active and not namespace.startswith(REPLICATED_PREFIX):
            query_namespace = f"{REPLICATED_PREFIX}{namespace}"
        
        response = client.list_memory_records(
            memoryId=memory_id,
            namespacePath=query_namespace,
            maxResults=max_results
        )
        
        return response.get("memoryRecordSummaries", []), query_namespace
    
    def get_record(self, record_id):
        """Get a record from the active region.
        
        Automatically translates record ID during failover.
        """
        region = self.active_region
        memory_id = self.active_memory_id
        client = self._get_agentcore_client(region)
        
        # Translate record ID if secondary is active
        query_id, was_translated = self.translate_record_id(record_id)
        
        try:
            response = client.get_memory_record(
                memoryId=memory_id,
                memoryRecordId=query_id
            )
            return response.get("memoryRecord"), query_id, was_translated
        except Exception as e:
            if "not found" in str(e).lower() or "ResourceNotFoundException" in str(type(e)):
                return None, query_id, was_translated
            raise
    
    def create_record(self, namespace, content, memory_strategy_id=None):
        """Create a record in primary region.
        
        Args:
            namespace: The namespace for the record (can be a strategy namespace)
            content: The text content of the record
            memory_strategy_id: Optional memory strategy ID (e.g., "UserPreferenceExtractor-a1B2c3D4e5")
                               Use get_strategy_id_from_memory() to fetch the actual ID.
        """
        client = self._get_agentcore_client(PRIMARY_REGION)
        memory_id = self.primary_memory_id
        request_id = str(uuid.uuid4())
        
        record_params = {
            "requestIdentifier": request_id,
            "content": {"text": content},
            "namespaces": [namespace],
            "timestamp": datetime.now(timezone.utc),
        }
        
        # Add memoryStrategyId if provided (required for strategy-based records)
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
    
    def update_record(self, record_id, content):
        """Update a record in the active region.
        
        During normal operation (primary active):
            - Updates the record directly in primary using the provided ID
        
        During failover (secondary active):
            - Translates source record ID → target record ID via mapping table
            - Updates the record in secondary region using the target ID
        """
        if self.is_secondary_active:
            # Failover mode: translate and update in secondary
            target_id, was_translated = self.translate_record_id(record_id)
            if not was_translated:
                return False, f"Mapping not found for record {record_id}", record_id, False
            
            client = self._get_agentcore_client(SECONDARY_REGION)
            config = self.get_config()
            memory_id = config.get("secondary_memory_id")
            
            response = client.batch_update_memory_records(
                memoryId=memory_id,
                records=[{
                    "memoryRecordId": target_id,
                    "content": {"text": content},
                    "timestamp": datetime.now(timezone.utc),
                }]
            )
            
            failed = response.get("failedRecords", [])
            if failed:
                return False, failed[0].get("errorMessage"), target_id, True
            
            return True, None, target_id, True
        else:
            # Normal mode: update directly in primary
            client = self._get_agentcore_client(PRIMARY_REGION)
            memory_id = self.primary_memory_id
            
            response = client.batch_update_memory_records(
                memoryId=memory_id,
                records=[{
                    "memoryRecordId": record_id,
                    "content": {"text": content},
                    "timestamp": datetime.now(timezone.utc),
                }]
            )
            
            failed = response.get("failedRecords", [])
            if failed:
                return False, failed[0].get("errorMessage"), record_id, False
            
            return True, None, record_id, False
    
    def delete_record(self, record_id):
        """Delete a record from the active region.
        
        During normal operation (primary active):
            - Deletes the record directly from primary using the provided ID
        
        During failover (secondary active):
            - Translates source record ID → target record ID via mapping table
            - Deletes the record from secondary region using the target ID
        """
        if self.is_secondary_active:
            # Failover mode: translate and delete from secondary
            target_id, was_translated = self.translate_record_id(record_id)
            if not was_translated:
                return False, f"Mapping not found for record {record_id}", record_id, False
            
            client = self._get_agentcore_client(SECONDARY_REGION)
            config = self.get_config()
            memory_id = config.get("secondary_memory_id")
            
            response = client.batch_delete_memory_records(
                memoryId=memory_id,
                records=[{"memoryRecordId": target_id}]
            )
            
            failed = response.get("failedRecords", [])
            if failed:
                return False, failed[0].get("errorMessage"), target_id, True
            
            return True, None, target_id, True
        else:
            # Normal mode: delete directly from primary
            client = self._get_agentcore_client(PRIMARY_REGION)
            memory_id = self.primary_memory_id
            
            response = client.batch_delete_memory_records(
                memoryId=memory_id,
                records=[{"memoryRecordId": record_id}]
            )
            
            failed = response.get("failedRecords", [])
            if failed:
                return False, failed[0].get("errorMessage"), record_id, False
            
            return True, None, record_id, False
    
    # -------------------------------------------------------------------------
    # Failover Operations
    # -------------------------------------------------------------------------
    
    def set_active_region(self, target_region, operator=None):
        """Set the active region in the config table."""
        if target_region not in VALID_REGIONS:
            return False, f"Invalid region: {target_region}"
        
        config = self.get_config(force_refresh=True)
        current_region = config.get("active_region")
        
        if current_region == target_region:
            return True, f"Region {target_region} is already active"
        
        table = self._get_dynamodb_table(CONFIG_TABLE_NAME)
        timestamp = datetime.now(timezone.utc).isoformat()
        
        action = "FAILOVER" if target_region == SECONDARY_REGION else "FAILBACK"
        updated_by = operator or f"dr_client.py ({action.lower()})"
        
        try:
            table.put_item(
                Item={
                    "PK": "ACTIVE_REGION",
                    "region": target_region,
                    "previous_region": current_region or "none",
                    "updated_at": timestamp,
                    "updated_by": updated_by,
                    "action": action,
                }
            )
            
            # Clear cache
            self._config_cache = None
            
            return True, f"{action} complete: {current_region} → {target_region}"
        except Exception as e:
            return False, f"Failed to update config: {e}"
    
    # -------------------------------------------------------------------------
    # Initialization
    # -------------------------------------------------------------------------
    
    def init_config(self):
        """Initialize the config table with memory IDs from CloudFormation."""
        
        # Get memory IDs from CloudFormation
        memory_ids = {}
        
        cfn_primary = boto3.client("cloudformation", region_name=PRIMARY_REGION)
        try:
            response = cfn_primary.describe_stacks(StackName=STACKS["primary_memory"])
            for output in response["Stacks"][0].get("Outputs", []):
                if output["OutputKey"] == "MemoryId":
                    memory_ids["primary"] = output["OutputValue"]
        except Exception as e:
            return False, f"Could not get primary memory ID: {e}"
        
        cfn_secondary = boto3.client("cloudformation", region_name=SECONDARY_REGION)
        try:
            response = cfn_secondary.describe_stacks(StackName=STACKS["secondary_memory"])
            for output in response["Stacks"][0].get("Outputs", []):
                if output["OutputKey"] == "MemoryId":
                    memory_ids["secondary"] = output["OutputValue"]
        except Exception as e:
            return False, f"Could not get secondary memory ID: {e}"
        
        if not memory_ids.get("primary") or not memory_ids.get("secondary"):
            return False, "Missing memory IDs from CloudFormation"
        
        # Seed config table
        table = self._get_dynamodb_table(CONFIG_TABLE_NAME)
        timestamp = datetime.now(timezone.utc).isoformat()
        
        items = [
            {
                "PK": "ACTIVE_REGION",
                "region": PRIMARY_REGION,
                "updated_at": timestamp,
                "updated_by": "dr_client.py (init)",
            },
            {
                "PK": "MEMORY_ID_PRIMARY",
                "memory_id": memory_ids["primary"],
                "region": PRIMARY_REGION,
            },
            {
                "PK": "MEMORY_ID_SECONDARY",
                "memory_id": memory_ids["secondary"],
                "region": SECONDARY_REGION,
            },
        ]
        
        for item in items:
            table.put_item(Item=item)
        
        self._config_cache = None
        return True, memory_ids


# =============================================================================
# CLI Commands
# =============================================================================

def cmd_status(client, args):
    """Show current DR status."""
    config = client.get_config(force_refresh=True)
    
    print("\n" + "=" * 60)
    print("AgentCore Memory DR - Status")
    print("=" * 60)
    
    active = config.get("active_region")
    if active == SECONDARY_REGION:
        print(f"\n  ⚠ FAILOVER ACTIVE")
        print(f"\n  Active Region:    {active} (SECONDARY)")
    else:
        print(f"\n  Active Region:    {active or 'NOT SET'} (PRIMARY)")
    
    print(f"\n  Primary Memory:   {config.get('primary_memory_id', 'NOT SET')}")
    print(f"  Secondary Memory: {config.get('secondary_memory_id', 'NOT SET')}")
    
    if config.get("updated_at"):
        print(f"\n  Last Updated:     {config['updated_at']}")
        print(f"  Updated By:       {config.get('updated_by', 'unknown')}")
    
    if not config.get("primary_memory_id"):
        print(f"\n  ⚠ Config not initialized. Run: python scripts/dr_client.py init")
    
    print()
    return 0


def cmd_init(client, args):
    """Initialize config table from CloudFormation."""
    print("\nInitializing DR config from CloudFormation...")
    
    success, result = client.init_config()
    
    if success:
        print(f"\n✓ Config initialized successfully!")
        print(f"  Primary Memory:   {result['primary']}")
        print(f"  Secondary Memory: {result['secondary']}")
        print(f"  Active Region:    {PRIMARY_REGION}")
        return 0
    else:
        print(f"\n✗ Initialization failed: {result}")
        return 1


def cmd_list(client, args):
    """List records in active region."""
    if not args.namespace:
        print("Error: --namespace is required")
        return 1
    
    print(f"\nListing records from {client.active_region}...")
    
    records, query_ns = client.list_records(args.namespace)
    
    if query_ns != args.namespace:
        print(f"  Namespace translated: {args.namespace} → {query_ns}")
    
    print(f"\nFound {len(records)} records:\n")
    
    for i, record in enumerate(records, 1):
        record_id = record.get("memoryRecordId", "N/A")
        namespaces = record.get("namespaces", [])
        ns = namespaces[0] if namespaces else "default"
        print(f"  {i}. {record_id}")
        print(f"     Namespace: {ns}")
    
    return 0


def cmd_get(client, args):
    """Get a specific record."""
    if not args.record_id:
        print("Error: --record-id is required")
        return 1
    
    print(f"\nGetting record from {client.active_region}...")
    print(f"  Input Record ID: {args.record_id}")
    
    record, query_id, was_translated = client.get_record(args.record_id)
    
    if was_translated:
        print(f"  Translated via mapping: {args.record_id[:25]}... → {query_id[:25]}...")
    
    if record:
        print(f"\n✓ Found record:")
        print(f"  ID: {record.get('memoryRecordId', 'N/A')}")
        namespaces = record.get("namespaces", [])
        print(f"  Namespace: {namespaces[0] if namespaces else 'default'}")
        content = record.get("content", {}).get("text", "")
        print(f"  Content: {content[:100]}{'...' if len(content) > 100 else ''}")
        return 0
    else:
        print("\n✗ Record not found")
        return 1


def cmd_create(client, args):
    """Create a new record."""
    if not args.namespace or not args.content:
        print("Error: --namespace and --content are required")
        return 1
    
    print(f"\nCreating record in {PRIMARY_REGION} (primary)...")
    print(f"  Namespace: {args.namespace}")
    print(f"  Content: {args.content[:50]}...")
    
    if client.is_secondary_active:
        print(f"  Note: Secondary is active, but writes go to primary for replication")
    
    record_id, error = client.create_record(args.namespace, args.content)
    
    if record_id:
        print(f"\n✓ Created: {record_id}")
        return 0
    else:
        print(f"\n✗ Failed: {error}")
        return 1


def cmd_update(client, args):
    """Update an existing record."""
    if not args.record_id or not args.content:
        print("Error: --record-id and --content are required")
        return 1
    
    active_region = client.active_region
    print(f"\nUpdating record in {active_region} ({('secondary' if client.is_secondary_active else 'primary')})...")
    print(f"  Source Record ID: {args.record_id}")
    print(f"  New Content: {args.content[:50]}...")
    
    if client.is_secondary_active:
        print(f"  Mapping lookup: Translating source → target record ID...")
    
    success, error, used_id, was_translated = client.update_record(args.record_id, args.content)
    
    if client.is_secondary_active:
        if was_translated:
            print(f"  ✓ Translated: {args.record_id[:20]}... → {used_id[:20]}...")
        else:
            print(f"  ✗ Translation failed")
    
    if success:
        print(f"\n✓ Updated successfully in {active_region}")
        return 0
    else:
        print(f"\n✗ Failed: {error}")
        return 1


def cmd_delete(client, args):
    """Delete a record."""
    if not args.record_id:
        print("Error: --record-id is required")
        return 1
    
    active_region = client.active_region
    print(f"\nDeleting record from {active_region} ({('secondary' if client.is_secondary_active else 'primary')})...")
    print(f"  Source Record ID: {args.record_id}")
    
    if client.is_secondary_active:
        print(f"  Mapping lookup: Translating source → target record ID...")
    
    success, error, used_id, was_translated = client.delete_record(args.record_id)
    
    if client.is_secondary_active:
        if was_translated:
            print(f"  ✓ Translated: {args.record_id[:20]}... → {used_id[:20]}...")
        else:
            print(f"  ✗ Translation failed")
    
    if success:
        print(f"\n✓ Deleted successfully from {active_region}")
        return 0
    else:
        print(f"\n✗ Failed: {error}")
        return 1


def cmd_seed(client, args):
    """Seed sample records in primary and wait for replication."""
    
    count = args.count or 3
    namespace_prefix = args.namespace or f"dr-test-{int(time.time())}"
    actor_id = args.actor_id or f"actor-{int(time.time())}"
    strategy_type = args.strategy  # None, "user_preference", or "semantic"
    
    # Sample data for testing - Regular mode (general business context)
    sample_data = [
        {"suffix": "laptop_preferences", "content": "User prefers Dell XPS 15 with 32GB RAM for development work. Budget approval up to $2500."},
        {"suffix": "software_licenses", "content": "Requires JetBrains Ultimate license, Figma Pro, and GitHub Copilot subscription."},
        {"suffix": "office_setup", "content": "Preferred standing desk (Uplift V2), ergonomic chair (Herman Miller Aeron), dual 27-inch monitors."},
        {"suffix": "travel_preferences", "content": "Prefers morning flights, window seat, Marriott hotels. Corporate card limit: $500/night."},
        {"suffix": "team_equipment", "content": "Team budget for Q3: $15,000 for equipment. Approved vendors: Dell, Apple, Lenovo."},
        {"suffix": "meeting_room", "content": "Conference room A3 has capacity for 12. Equipped with Zoom Room and whiteboard."},
        {"suffix": "expense_policy", "content": "Meals under $75 auto-approved. Team dinners require manager pre-approval."},
        {"suffix": "remote_work", "content": "Remote work allowed 3 days per week. Must be in office Tuesdays and Thursdays."},
        {"suffix": "parking", "content": "Parking garage B, level 2, spot 247 assigned. Badge access required after 6pm."},
        {"suffix": "benefits", "content": "Health insurance through Aetna. 401k match up to 6%. 20 PTO days annually."},
        {"suffix": "training_budget", "content": "Annual training budget is $3000. Conferences require 30-day advance approval."},
        {"suffix": "security_badge", "content": "Badge ID: EMP-78234. Access to floors 3-5 and server room with escort."},
        {"suffix": "phone_extension", "content": "Desk phone extension 4892. Voicemail PIN last updated March 2026."},
        {"suffix": "emergency_contact", "content": "Emergency contact: Sarah Johnson, spouse, 555-0147."},
        {"suffix": "hardware_refresh", "content": "Laptop refresh due Q2 2027. Current model: MacBook Pro M2, 2024."},
        {"suffix": "vpn_access", "content": "VPN profile: corporate-prod. Two-factor via Duo Mobile required."},
        {"suffix": "printer_setup", "content": "Default printer: HP-Floor3-East. Color printing requires cost center code."},
        {"suffix": "software_versions", "content": "Running macOS Sonoma 14.3, Docker Desktop 4.25, Node.js 20 LTS."},
        {"suffix": "desk_location", "content": "Assigned desk: Building A, Floor 3, Pod 7, Desk 12. Near emergency exit."},
        {"suffix": "wifi_networks", "content": "Corporate WiFi: CorpSecure (802.1x). Guest network: CorpGuest (password rotates weekly)."},
        {"suffix": "it_support", "content": "IT helpdesk ticket system: ServiceNow. Priority 1 issues call extension 1111."},
        {"suffix": "code_review", "content": "Code reviews require 2 approvals. Security-sensitive changes need AppSec sign-off."},
        {"suffix": "oncall_schedule", "content": "On-call rotation every 6 weeks. Pager number: 555-PAGE. Escalation after 15 min."},
        {"suffix": "lunch_options", "content": "Cafeteria open 11am-2pm. Subsidized meals $8 max. Vegan options available daily."},
        {"suffix": "gym_access", "content": "Building gym open 6am-9pm. Towel service included. Showers on floor 1."},
    ]
    
    # Strategy-specific sample data
    # USER PREFERENCE: Subjective choices, personal likes/dislikes, how someone WANTS things
    if strategy_type == "user_preference":
        sample_data = [
            {"suffix": "communication", "content": "Prefers Slack over email. Async communication during focus hours (9am-12pm)."},
            {"suffix": "meeting_style", "content": "Prefers video calls with camera on. Standing meetings limited to 15 minutes."},
            {"suffix": "work_hours", "content": "Likes to start early at 7am. Prefers to leave by 4pm to avoid traffic."},
            {"suffix": "tools", "content": "Uses VS Code with Vim keybindings. Prefers dark mode themes in all applications."},
            {"suffix": "feedback", "content": "Prefers direct, specific feedback. Appreciates written feedback over verbal."},
            {"suffix": "code_style", "content": "Prefers functional programming patterns. Dislikes deeply nested callbacks."},
            {"suffix": "documentation", "content": "Likes inline code comments. Prefers README files over wiki documentation."},
            {"suffix": "review_style", "content": "Prefers small PRs under 200 lines. Likes detailed commit messages."},
            {"suffix": "debugging", "content": "Prefers console.log debugging over debugger breakpoints. Likes verbose logging."},
            {"suffix": "testing", "content": "Prefers integration tests over unit tests. Likes TDD for complex logic."},
            {"suffix": "meetings", "content": "Dislikes meetings before 10am. Prefers 25-minute meetings over 30-minute ones."},
            {"suffix": "notifications", "content": "Prefers to batch notifications. Dislikes real-time pings during focus time."},
            {"suffix": "workspace", "content": "Prefers quiet environment. Likes to work with noise-canceling headphones."},
            {"suffix": "temperature", "content": "Prefers cooler office temperature around 68°F. Dislikes direct AC airflow."},
            {"suffix": "desk_setup", "content": "Likes standing desk at 42 inches. Prefers vertical monitor orientation for code."},
            {"suffix": "keyboard", "content": "Prefers mechanical keyboards with brown switches. Dislikes laptop keyboards."},
            {"suffix": "learning", "content": "Prefers learning through hands-on projects. Dislikes long video tutorials."},
            {"suffix": "pair_programming", "content": "Enjoys pair programming for complex problems. Prefers driver role initially."},
            {"suffix": "breaks", "content": "Likes short 5-minute breaks every hour. Prefers walking meetings when possible."},
            {"suffix": "lunch", "content": "Prefers eating lunch at desk while reading. Dislikes long group lunches."},
            {"suffix": "music", "content": "Likes lo-fi beats while coding. Prefers silence during code reviews."},
            {"suffix": "browser", "content": "Prefers Chrome for development. Likes having separate profiles for work/personal."},
            {"suffix": "terminal", "content": "Prefers iTerm2 with Oh My Zsh. Likes the Dracula color theme."},
            {"suffix": "git_workflow", "content": "Prefers rebasing over merging. Likes squashing commits before PR."},
            {"suffix": "deployment", "content": "Prefers deploying early in the week. Dislikes Friday deployments."},
        ]
    # SEMANTIC: Objective facts, verifiable information, context about the world
    elif strategy_type == "semantic":
        sample_data = [
            {"suffix": "project_alpha", "content": "Project Alpha deadline is Q4 2026. Tech stack: Python, FastAPI, PostgreSQL."},
            {"suffix": "team_structure", "content": "Team consists of 5 engineers, 1 PM, 1 designer. Reports to VP of Engineering."},
            {"suffix": "api_endpoints", "content": "Main API endpoint: api.example.com/v2. Rate limit: 1000 requests/minute."},
            {"suffix": "deployment", "content": "Production deploys to us-east-1 and us-west-2. Uses blue-green deployment."},
            {"suffix": "dependencies", "content": "System depends on Auth Service v2.3 and Notification Service v1.8."},
            {"suffix": "database_schema", "content": "Users table has 2.3M rows. Primary key is UUID. Indexed on email and created_at."},
            {"suffix": "api_versioning", "content": "API v1 deprecated January 2026. v2 is current. v3 planned for Q1 2027."},
            {"suffix": "sla_targets", "content": "Service SLA is 99.9% uptime. P99 latency target is 200ms."},
            {"suffix": "incident_history", "content": "Last major incident was Sept 15, 2026. Root cause: database connection pool exhaustion."},
            {"suffix": "team_members", "content": "Team lead is Alex Chen. Backend: Maria, James. Frontend: Li, Ahmed. QA: Priya."},
            {"suffix": "sprint_schedule", "content": "Sprints are 2 weeks. Sprint planning Monday 10am. Retro every other Friday."},
            {"suffix": "repo_structure", "content": "Monorepo with 3 services: api-gateway, user-service, payment-service."},
            {"suffix": "ci_pipeline", "content": "CI runs on GitHub Actions. Average build time is 8 minutes. Deploy takes 12 minutes."},
            {"suffix": "monitoring", "content": "Metrics in Datadog. Logs in CloudWatch. Traces in X-Ray. Alerts via PagerDuty."},
            {"suffix": "cloud_costs", "content": "Monthly AWS spend is $47,000. Largest cost: RDS at $12,000. EC2 at $9,500."},
            {"suffix": "security_audit", "content": "Last security audit was June 2026. 3 medium findings, all remediated by August."},
            {"suffix": "compliance", "content": "System is SOC2 Type II certified. GDPR compliant. Annual audit in March."},
            {"suffix": "backup_policy", "content": "Database backed up hourly. 30-day retention. Cross-region replication enabled."},
            {"suffix": "oncall_rotation", "content": "On-call rotation has 6 engineers. Each shift is 1 week. Handoff is Monday 9am."},
            {"suffix": "feature_flags", "content": "Feature flags managed in LaunchDarkly. 47 active flags. 12 flags ready for cleanup."},
            {"suffix": "customer_count", "content": "Platform has 45,000 active users. 2,300 enterprise accounts. DAU is 12,000."},
            {"suffix": "release_schedule", "content": "Major releases quarterly. Patch releases bi-weekly. Hotfixes as needed."},
            {"suffix": "test_coverage", "content": "Code coverage is 78%. Unit tests: 1,247. Integration tests: 89. E2E tests: 34."},
            {"suffix": "tech_debt", "content": "Tech debt backlog has 23 items. Estimated effort: 47 story points. Prioritized quarterly."},
            {"suffix": "vendor_contracts", "content": "AWS contract renews December 2026. Datadog contract is $2,400/month until 2027."},
        ]
    
    print(f"\n{'='*60}")
    print("AgentCore Memory DR - Seed Events")
    print(f"{'='*60}")
    print(f"\n  Namespace Prefix: {namespace_prefix}")
    print(f"  Record Count:     {count}")
    print(f"  Target Region:    {PRIMARY_REGION} (primary)")
    
    # Fetch the actual strategy ID if using a strategy
    memory_strategy_id = None
    if strategy_type:
        print(f"  Strategy Type:    {strategy_type}")
        print(f"  Actor ID:         {actor_id}")
        print(f"\n  Fetching strategy ID from memory...")
        memory_strategy_id = client.get_strategy_id_from_memory(strategy_type)
        if memory_strategy_id:
            print(f"  ✓ Found Strategy ID: {memory_strategy_id}")
        else:
            print(f"  ✗ Could not find strategy ID for {strategy_type}")
            print(f"    Make sure the memory has the {strategy_type} strategy configured.")
            return 1
    
    # Create records
    print(f"\nCreating {count} records in {PRIMARY_REGION}...")
    print("-" * 60)
    
    created_records = []
    
    for i in range(count):
        data = sample_data[i % len(sample_data)]
        
        # Determine namespace based on strategy type
        if strategy_type:
            namespace = client.get_strategy_namespace(strategy_type, actor_id)
        else:
            namespace = f"{namespace_prefix}/{data['suffix']}"
        
        content = f"{data['content']} [Record #{i+1}, Created: {datetime.now(timezone.utc).isoformat()}]"
        
        # Use memory_strategy_id for strategy-based records
        record_id, error = client.create_record(namespace, content, memory_strategy_id=memory_strategy_id)
        
        if record_id:
            created_records.append({
                "record_id": record_id,
                "namespace": namespace,
                "strategy_type": strategy_type,
            })
            print(f"  ✓ Created: {record_id[:40]}... ({data['suffix']})")
        else:
            print(f"  ✗ Failed: {error}")
    
    if not created_records:
        print("\n✗ No records created")
        return 1
    
    # Wait for replication
    print(f"\nWaiting for replication to {SECONDARY_REGION} (timeout: 60s)...")
    print("-" * 60)
    
    mapping_table = client._get_dynamodb_table(MAPPING_TABLE_NAME)
    replicated = set()
    
    for attempt in range(30):  # 30 * 2s = 60s timeout
        for record in created_records:
            if record["record_id"] in replicated:
                continue
            
            try:
                response = mapping_table.get_item(
                    Key={
                        "source_record_id": record["record_id"],
                        "target_region": SECONDARY_REGION
                    }
                )
                
                if "Item" in response:
                    target_id = response["Item"].get("target_record_id", "N/A")
                    print(f"  ✓ Replicated: {record['record_id'][:25]}... → {target_id[:25]}...")
                    replicated.add(record["record_id"])
            except Exception as e:
                # Mapping not yet available - will retry on next iteration
                if attempt == 29:  # Last attempt - log the error
                    print(f"  ⚠ Mapping lookup failed for {record['record_id'][:25]}...: {e}")
        
        if len(replicated) == len(created_records):
            print(f"\n✓ All {len(replicated)} records replicated successfully!")
            break
        
        time.sleep(2)
    else:
        print(f"\n⚠ Timeout: {len(replicated)}/{len(created_records)} records replicated")
    
    # Summary
    print(f"\n{'='*60}")
    print("Summary")
    print(f"{'='*60}")
    print(f"  Namespace Prefix: {namespace_prefix}")
    print(f"  Records Created:  {len(created_records)}")
    print(f"  Records Replicated: {len(replicated)}")
    print(f"\nTo test DR scenarios, use:")
    print(f"  python scripts/dr_client.py list --namespace {namespace_prefix}")
    print(f"  python scripts/dr_client.py get --record-id {created_records[0]['record_id']}")
    
    return 0


def cmd_failover(client, args):
    """Failover to a different region."""
    if not args.region:
        print("Error: --region is required (us-east-1 or us-west-2)")
        return 1
    
    if args.region not in VALID_REGIONS:
        print(f"Error: Invalid region. Use {PRIMARY_REGION} or {SECONDARY_REGION}")
        return 1
    
    config = client.get_config(force_refresh=True)
    current = config.get("active_region", PRIMARY_REGION)
    
    if args.region == SECONDARY_REGION:
        action = "FAILOVER"
        action_desc = f"Failing over: {PRIMARY_REGION} → {SECONDARY_REGION}"
    else:
        action = "FAILBACK"
        action_desc = f"Failing back: {SECONDARY_REGION} → {PRIMARY_REGION}"
    
    print(f"\n{'='*60}")
    print(f"AgentCore Memory DR - {action}")
    print(f"{'='*60}")
    print(f"\n  {action_desc}")
    print(f"  Current Active: {current}")
    print(f"  Target Active:  {args.region}")
    
    success, message = client.set_active_region(args.region, args.operator)
    
    if success:
        print(f"\n✓ {message}")
        
        # Verify replication
        print(f"\nVerifying Global Table replication...")
        time.sleep(1)
        
        dynamodb_secondary = boto3.resource("dynamodb", region_name=SECONDARY_REGION)
        table_secondary = dynamodb_secondary.Table(CONFIG_TABLE_NAME)
        response = table_secondary.get_item(Key={"PK": "ACTIVE_REGION"})
        
        if "Item" in response and response["Item"].get("region") == args.region:
            print(f"  ✓ Verified: {SECONDARY_REGION} replica shows {args.region}")
        else:
            print(f"  ⚠ Replication may be delayed")
        
        return 0
    else:
        print(f"\n✗ {message}")
        return 1


# =============================================================================
# Main Entry Point
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="DR-aware client for AgentCore Memory",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Commands:
  status    Show current DR status
  init      Initialize config from CloudFormation
  seed      Seed sample records and wait for replication
  list      List records in active region
  get       Get a specific record (auto-translates ID during failover)
  create    Create a record (always in primary)
  update    Update a record (active region; ID translated during failover)
  delete    Delete a record (active region; ID translated during failover)
  failover  Switch active region

Examples:
  python scripts/dr_client.py status
  python scripts/dr_client.py seed --count 3
  python scripts/dr_client.py seed --count 5 --strategy user_preference --actor-id user123
  python scripts/dr_client.py seed --count 5 --strategy semantic --actor-id user123
  python scripts/dr_client.py list --namespace dr-test-1789995233
  python scripts/dr_client.py get --record-id mem-abc123
  python scripts/dr_client.py failover --region us-west-2
  python scripts/dr_client.py failover --region us-east-1
        """
    )
    
    parser.add_argument("command", nargs="?", default="status",
                        choices=["status", "init", "seed", "list", "get", "create", "update", "delete", "failover"],
                        help="Command to execute")
    parser.add_argument("--namespace", "-n", type=str, help="Namespace for list/create/seed")
    parser.add_argument("--record-id", "-r", type=str, help="Record ID for get/update/delete")
    parser.add_argument("--content", "-c", type=str, help="Content for create/update")
    parser.add_argument("--count", type=int, default=3, help="Number of records to seed (default: 3)")
    parser.add_argument("--region", type=str, help="Target region for failover")
    parser.add_argument("--operator", "-o", type=str, help="Operator ID for audit trail")
    parser.add_argument("--strategy", "-s", type=str, choices=["user_preference", "semantic"],
                        help="Memory strategy type for seeding (user_preference or semantic)")
    parser.add_argument("--actor-id", "-a", type=str, help="Actor ID for strategy-based records")
    
    args = parser.parse_args()
    
    client = DRMemoryClient()
    
    commands = {
        "status": cmd_status,
        "init": cmd_init,
        "seed": cmd_seed,
        "list": cmd_list,
        "get": cmd_get,
        "create": cmd_create,
        "update": cmd_update,
        "delete": cmd_delete,
        "failover": cmd_failover,
    }
    
    return commands[args.command](client, args)


if __name__ == "__main__":
    sys.exit(main())
