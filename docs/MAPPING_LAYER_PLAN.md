<!-- Copyright (c) 2026 Amazon.com and Affiliates. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# AgentCore Memory DR - Record ID Mapping Layer

## Overview

This document describes the DynamoDB-based mapping layer that tracks the relationship between source (primary region) and target (secondary region) memory record IDs in the AgentCore Memory cross-region DR solution.

**Status: Implemented ✅**

## Problem Statement

When memory records are replicated from us-east-1 (primary) to us-west-2 (secondary) using `BatchCreateMemoryRecords`, AgentCore generates **new record IDs** in the target region. This creates a fundamental challenge:

```
Source (us-east-1)                    Target (us-west-2)
══════════════════                    ═══════════════════
mem-11111111-1111-...      →    ?     mem-22222222-2222-...
mem-a1b2c3d4-...           →    ?     mem-x9y8z7w6-...
```

Without a mapping between source and target record IDs, subsequent UPDATE and DELETE operations cannot be replicated correctly.

---

## Long-Term Memory Strategies

The DR setup supports AgentCore Memory's built-in long-term memory strategies:

### Configured Strategies

| Strategy Type | Name | Namespace Template | Description |
|---------------|------|-------------------|-------------|
| **User Preference** | UserPreferenceExtractor | `/users/{actorId}/preferences/` | Extracts user preferences from conversations |
| **Semantic** | SemanticFactExtractor | `/actors/{actorId}/facts/` | Extracts semantic facts and knowledge |

### Strategy Namespace Handling

Strategy-based records use special namespace patterns that are detected and handled during replication:

```
Strategy Namespace Patterns:
├── /users/{actorId}/preferences/...  → User Preference Strategy
└── /actors/{actorId}/facts/...       → Semantic Strategy

Replication Transformation:
├── /users/user123/preferences/theme  →  replicated/users/user123/preferences/theme
└── /actors/agent1/facts/project      →  replicated/actors/agent1/facts/project
```

### Strategy Record Tracking

The mapping table tracks additional metadata for strategy-based records:
- `is_strategy_record`: Boolean flag indicating the record originated from a memory strategy
- `memory_strategy_id`: The full strategy ID (e.g., `UserPreferenceExtractor-a1B2c3D4e5`)

---

## Use Cases

### Use Case 1: BatchDeleteMemoryRecords

When a user deletes a memory record in the primary region, the CDC event contains the **primary region's record ID**. To replicate the deletion in the secondary region, we need the corresponding secondary region's record ID.

```
Primary Region                           Secondary Region
──────────────                           ────────────────
BatchDeleteMemoryRecords(
  recordIds=["mem-5f1db..."]  ←── Primary ID
)
        │
        ▼
Kinesis CDC Event:
{
  eventType: "DELETE",
  recordId: "mem-5f1db..."    ←── This ID doesn't exist in us-west-2
}
        │
        └─────────────────────►  Lambda must:
                                 1. Lookup mapping: mem-5f1db... → mem-cb588...
                                 2. Call BatchDeleteMemoryRecords(
                                      recordIds=["mem-cb588..."]
                                    )
```

### Use Case 2: BatchUpdateMemoryRecords

When a user updates a memory record in the primary region, the CDC event contains the **primary region's record ID**. To replicate the update in the secondary region, we need the corresponding secondary region's record ID.

```
Primary Region                           Secondary Region
──────────────                           ────────────────
BatchUpdateMemoryRecords(
  recordId: "mem-5f1db...",
  content: "Updated content"
)
        │
        ▼
Kinesis CDC Event:
{
  eventType: "UPDATE",
  recordId: "mem-5f1db...",   ←── Primary ID
  content: "Updated content"
}
        │
        └─────────────────────►  Lambda must:
                                 1. Lookup mapping: mem-5f1db... → mem-cb588...
                                 2. Call BatchUpdateMemoryRecords(
                                      recordId: "mem-cb588...",
                                      content: "Updated content"
                                    )
```

### Use Case 3: Memory Consolidation by AgentCore

AgentCore automatically consolidates memories over time (merging related memories, summarizing, etc.). When consolidation updates an existing memory, Kinesis emits an UPDATE event with the **primary region's record ID**. The mapping is required to apply the consolidation to the correct record in the secondary region.

```
Primary Region                           Secondary Region
──────────────                           ────────────────
AgentCore Consolidation
(automatic process)
        │
        ▼
Kinesis CDC Event:
{
  eventType: "UPDATE",
  recordId: "mem-5f1db...",   ←── Primary ID
  content: "Consolidated memory"
}
        │
        └─────────────────────►  Lambda must:
                                 1. Lookup mapping: mem-5f1db... → mem-cb588...
                                 2. Call BatchUpdateMemoryRecords(
                                      recordId: "mem-cb588...",
                                      content: "Consolidated memory"
                                    )
```

---

## Architecture

```
us-east-1 (Primary)                           us-west-2 (Secondary)
═══════════════════                           ═══════════════════════

┌─────────────────┐
│  AgentCore      │
│  Memory         │
│  (Streaming ON) │
└────────┬────────┘
         │ CDC Events
         ▼
┌─────────────────┐
│  Kinesis        │
│  Stream         │
└────────┬────────┘
         │
         └──────────────────────────►┌───────────────────┐
                                     │  Lambda Consumer  │
                                     └─────────┬─────────┘
                                               │
                          ┌────────────────────┼────────────────────┐
                          │                    │                    │
                          ▼                    ▼                    │
               ┌───────────────────┐  ┌─────────────────┐          │
               │  AgentCore        │  │  DynamoDB       │          │
               │  Memory           │  │  Mapping Table  │◄─────────┘
               │  (Secondary)      │  │  (Global Table) │   Write mapping
               └───────────────────┘  └─────────────────┘   after CREATE
                                              │
                                              │ Lookup mapping
                                              │ for UPDATE/DELETE
                                              ▼
```

**Lambda Event Processing:**
- **CREATE**: Replicates record to secondary, writes source→target mapping to DynamoDB
- **UPDATE**: Looks up mapping, updates target record with translated ID
- **DELETE**: Looks up mapping, deletes target record and removes mapping entry

---

## Client Request Flow (Failover Handling)

The DR client automatically handles record ID translation by first checking the active region, then using the mapping table when the secondary region is active.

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


Write Operations Behavior
━━━━━━━━━━━━━━━━━━━━━━━━━

  The DR client routes operations based on active region:

  ┌───────────────┬─────────────────────────┬─────────────────────────────────┐
  │   Operation   │   Primary Active        │   Secondary Active (Failover)   │
  ├───────────────┼─────────────────────────┼─────────────────────────────────┤
  │   CREATE      │ Creates in us-east-1    │ Creates in us-east-1            │
  │               │                         │ (replicates via CDC)            │
  ├───────────────┼─────────────────────────┼─────────────────────────────────┤
  │   READ/GET    │ Reads from us-east-1    │ Translates ID → reads from      │
  │               │                         │ us-west-2                       │
  ├───────────────┼─────────────────────────┼─────────────────────────────────┤
  │   UPDATE      │ Updates in us-east-1    │ Translates ID → updates         │
  │               │                         │ directly in us-west-2           │
  ├───────────────┼─────────────────────────┼─────────────────────────────────┤
  │   DELETE      │ Deletes from us-east-1  │ Translates ID → deletes         │
  │               │                         │ directly from us-west-2         │
  └───────────────┴─────────────────────────┴─────────────────────────────────┘


Example: UPDATE Record "mem-abc123" during Failover
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  1. Client checks Config Table
     → Active Region = us-west-2 (SECONDARY)

  2. Client looks up Mapping Table (forward translation)
     → source_record_id: mem-abc123
     → target_record_id: mem-xyz789

  3. Client updates record in Secondary Memory
     → UPDATE mem-xyz789 in us-west-2 with new content

  4. Returns success to user


  This ensures applications can continue operating during failover:
  - Updates go directly to secondary (no dependency on primary)
  - Correct target record ID is used via mapping table lookup
```

---

## DynamoDB Table Design

### Table Schema

```
Table Name: AgentCoreMemoryRecordMapping
Type: DynamoDB Global Table (us-east-1 ↔ us-west-2)

Primary Key:
├── Partition Key (PK): source_record_id (String)
└── Sort Key (SK): target_region (String)

Attributes:
├── target_record_id (String)      - The new ID in target region
├── source_region (String)         - Origin region (us-east-1)
├── actor_id (String)              - Actor who owns the record
├── source_namespace (String)      - Original namespace
├── target_namespace (String)      - Transformed namespace (replicated/...)
├── source_memory_id (String)      - Primary memory ID
├── target_memory_id (String)      - Secondary memory ID
├── is_strategy_record (Boolean)   - True if record is from a memory strategy
├── memory_strategy_id (String)    - Strategy ID (e.g., "UserPreferenceExtractor-xxx")
└── replicated_at (String)         - ISO timestamp
```

### Example Item (Regular Record)

```json
{
  "source_record_id": "mem-11111111-1111-1111-1111-111111111111",
  "target_region": "us-west-2",
  "target_record_id": "mem-22222222-2222-2222-2222-222222222222",
  "source_region": "us-east-1",
  "actor_id": "dr-test-1790008632",
  "source_namespace": "dr-test-1790008632/laptop_preferences",
  "target_namespace": "replicated/dr-test-1790008632/laptop_preferences",
  "source_memory_id": "dr_memory_primary-AbCdE12345",
  "target_memory_id": "dr_memory_secondary-FgHiJ67890",
  "is_strategy_record": false,
  "memory_strategy_id": "",
  "replicated_at": "2026-09-21T16:37:12Z"
}
```

### Example Item (Strategy-Based Record)

```json
{
  "source_record_id": "mem-33333333-3333-3333-3333-333333333333",
  "target_region": "us-west-2",
  "target_record_id": "mem-44444444-4444-4444-4444-444444444444",
  "source_region": "us-east-1",
  "actor_id": "testuser123",
  "source_namespace": "/users/testuser123/preferences/communication",
  "target_namespace": "replicated/users/testuser123/preferences/communication",
  "source_memory_id": "dr_memory_primary-KlMnO12345",
  "target_memory_id": "dr_memory_secondary-PqRsT67890",
  "is_strategy_record": true,
  "memory_strategy_id": "UserPreferenceExtractor-a1B2c3D4e5",
  "replicated_at": "2026-09-24T16:12:58.073768+00:00"
}
```

### Access Pattern

| Pattern | Key Condition | Use Case |
|---------|---------------|----------|
| Source → Target | `PK = source_record_id, SK = target_region` | Lookup target ID for UPDATE/DELETE replication |

---

## Lambda Handler Logic

### Event Processing Flow

```python
def handler(event, context):
    for record in parse_kinesis_records(event):
        event_type = record.get("eventType")
        source_record_id = record.get("recordId")
        
        if event_type == "LongTermMemory":  # CREATE
            # 1. Create record in target region
            target_id = create_record_in_target(record)
            # 2. Write mapping to DynamoDB
            write_mapping(source_record_id, target_id, record)
            
        elif event_type == "UPDATE":
            # 1. Lookup mapping
            target_id = get_target_record_id(source_record_id)
            if target_id:
                # 2. Update record in target region
                update_record_in_target(target_id, record)
            else:
                handle_missing_mapping(record)  # DLQ
                
        elif event_type == "DELETE":
            # 1. Lookup mapping
            target_id = get_target_record_id(source_record_id)
            if target_id:
                # 2. Delete record in target region
                delete_record_in_target(target_id)
                # 3. Delete mapping entry
                delete_mapping(source_record_id)
            else:
                log_warning(f"No mapping for: {source_record_id}")
```

### Mapping Operations

```python
def write_mapping(source_record_id, target_record_id, record):
    """Write mapping after successful CREATE."""
    mapping_table.put_item(
        Item={
            "source_record_id": source_record_id,
            "target_region": TARGET_REGION,
            "target_record_id": target_record_id,
            "source_region": SOURCE_REGION,
            "actor_id": record["actorId"],
            "source_namespace": record.get("namespace", "default"),
            "target_namespace": f"replicated/{record.get('namespace', 'default')}",
            "source_memory_id": SOURCE_MEMORY_ID,
            "target_memory_id": TARGET_MEMORY_ID,
            "replicated_at": datetime.now(timezone.utc).isoformat(),
        },
        ConditionExpression="attribute_not_exists(source_record_id)",
    )

def get_target_record_id(source_record_id):
    """Lookup target record ID for UPDATE/DELETE."""
    response = mapping_table.get_item(
        Key={
            "source_record_id": source_record_id,
            "target_region": TARGET_REGION,
        }
    )
    item = response.get("Item")
    return item["target_record_id"] if item else None

def delete_mapping(source_record_id):
    """Delete mapping after successful DELETE."""
    mapping_table.delete_item(
        Key={
            "source_record_id": source_record_id,
            "target_region": TARGET_REGION,
        }
    )
```

---

## Implementation Plan (Completed)

### Phase 1: Infrastructure (CDK) ✅

1. **Created DynamoDB Global Table stack** (`stacks/global_stack.py`)
   - Config table for active region tracking
   - Mapping table for source→target Record IDs
   - Global Table replication to us-west-2
   - Point-in-time recovery enabled

2. **Updated Replication Stack** (`stacks/replication_stack.py`)
   - Added DynamoDB permissions to Lambda IAM role
   - Pass mapping table name as environment variable

### Phase 2: Lambda Handler Updates ✅

1. **Updated handler.py** to:
   - Import DynamoDB client
   - Handle CREATE → write mapping
   - Handle UPDATE → lookup mapping → update record
   - Handle DELETE → lookup mapping → delete record → delete mapping

2. **Added error handling**
   - Missing mapping → logged and skipped
   - DynamoDB errors → retry with backoff

### Phase 3: DR Client ✅

1. **Created unified dr_client.py** with:
   - Automatic record ID translation during failover
   - `_translate_record_id()` - source→target lookup
   - `_reverse_translate_record_id()` - target→source for writes during failover
   - Commands: status, init, seed, list, get, create, update, delete, failover

### Phase 4: Testing ✅

1. **Integration tests completed**:
   - CREATE → verified mapping exists
   - UPDATE → verified target record updated
   - DELETE → verified target record and mapping deleted
   - Failover → verified record ID translation works
   - Failback → verified normal operations resume

---

## Files Created/Modified

### Created Files

| File | Purpose |
|------|---------|
| `stacks/global_stack.py` | CDK stack for DynamoDB Global Tables (config + mapping) |
| `scripts/dr_client.py` | Unified DR client with automatic record ID translation |

### Modified Files

| File | Changes |
|------|---------|
| `lambda/handler.py` | Added mapping logic for CREATE/UPDATE/DELETE events |
| `stacks/replication_stack.py` | Added DynamoDB permissions, env vars for mapping table |
| `app.py` | Import and instantiate GlobalStack |

---

## Event Type Summary

| Event Type | Source ID Available | Target ID Required | Mapping Action |
|------------|--------------------|--------------------|----------------|
| CREATE (LongTermMemory) | ✅ In event | ✅ From API response | **Write** mapping |
| UPDATE | ✅ In event | ✅ From mapping lookup | **Read** mapping |
| DELETE | ✅ In event | ✅ From mapping lookup | **Read** then **Delete** mapping |

---

## Testing Procedures

> **Note:** All testing is now performed using the unified `dr_client.py` and `replication_test.py` scripts:
> ```bash
> # Regular records
> python scripts/dr_client.py seed --count 3     # Create test records
> python scripts/dr_client.py list --namespace <prefix>  # List records
> python scripts/dr_client.py get --record-id <id>       # Get with auto-translation
> python scripts/dr_client.py failover --region us-west-2  # Test failover
>
> # Strategy-based records
> python scripts/dr_client.py seed --strategy user_preference --actor-id user123 --count 3
> python scripts/dr_client.py seed --strategy semantic --actor-id agent007 --count 3
>
> # Replication test (validates end-to-end replication)
> python scripts/replication_test.py --count 10
> python scripts/replication_test.py --strategy user_preference --actor-id testuser --count 5
> python scripts/replication_test.py --strategy semantic --actor-id testagent --count 5
> ```

### TEST: Update Replication

This test validates that when a record is updated in the primary region, the update is correctly replicated to the secondary region using the DynamoDB mapping table to find the target record ID.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        TEST: Update Replication                              │
└─────────────────────────────────────────────────────────────────────────────┘

Step 1: Select a Record from Primary
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: list_memory_records (bedrock-agentcore)
    
    primary_client.list_memory_records(
        memoryId=primary_memory_id,
        namespace=namespace,           # e.g., "dr-test-1789574495"
        maxResults=10
    )
    
    Response:
    {
        "memoryRecordSummaries": [
            {"memoryRecordId": "mem-55555555-5555-5555-..."}
        ]
    }
    
    → Extract: source_record_id = "mem-55555555-..."


Step 2: Lookup Target Record ID from DynamoDB Mapping Table
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: DynamoDB get_item
    
    mapping_table.get_item(
        Key={
            "source_record_id": "mem-55555555-...",
            "target_region": "us-west-2"
        }
    )
    
    Response:
    {
        "Item": {
            "source_record_id": "mem-55555555-...",
            "target_record_id": "mem-66666666-6666-6666-...",
            "source_namespace": "dr-test-1789574495/laptop_preferences",
            "target_namespace": "replicated/dr-test-1789574495/laptop_preferences",
            ...
        }
    }
    
    → Extract: target_record_id = "mem-66666666-..."


Step 3: Get Current Content from Secondary (Before Update)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: get_memory_record (bedrock-agentcore)
    
    secondary_client.get_memory_record(
        memoryId=secondary_memory_id,
        memoryRecordId=target_record_id    # ← Uses mapped ID from Step 2
    )
    
    Response:
    {
        "memoryRecord": {
            "content": {"text": "User prefers Dell XPS 15 with 32GB RAM..."}
        }
    }
    
    → Save for comparison: before_content


Step 4: Update Record in Primary
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: batch_update_memory_records (bedrock-agentcore)
    
    primary_client.batch_update_memory_records(
        memoryId=primary_memory_id,
        records=[{
            "memoryRecordId": source_record_id,
            "content": {"text": "UPDATED CONTENT - Test at 2026-09-16T..."},
            "timestamp": datetime.now(timezone.utc)
        }]
    )
    
    → Triggers CDC Event to Kinesis:
    {
        "memoryStreamEvent": {
            "eventType": "MemoryRecordUpdated",
            "memoryRecordId": "mem-55555555-...",
            "memoryRecordText": "UPDATED CONTENT - Test at 2026-09-16T..."
        }
    }
    
    → Lambda processes event:
       1. Looks up mapping: mem-55555555-... → mem-66666666-...
       2. Calls batch_update_memory_records on secondary with target_record_id


Step 5: Wait for Replication & Verify Secondary Updated
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: get_memory_record (bedrock-agentcore) - polling
    
    for i in range(15):  # 30s timeout, poll every 2s
        secondary_client.get_memory_record(
            memoryId=secondary_memory_id,
            memoryRecordId=target_record_id
        )
        
        if "UPDATED CONTENT" in response["memoryRecord"]["content"]["text"]:
            ✓ UPDATE REPLICATION TEST PASSED
            break
        
        sleep(2)


Summary of APIs Used:
━━━━━━━━━━━━━━━━━━━━━
| Step | API                          | Service           | Region    |
|------|------------------------------|-------------------|-----------|
| 1    | list_memory_records          | bedrock-agentcore | us-east-1 |
| 2    | DynamoDB.get_item            | dynamodb          | us-east-1 |
| 3    | get_memory_record            | bedrock-agentcore | us-west-2 |
| 4    | batch_update_memory_records  | bedrock-agentcore | us-east-1 |
| 5    | get_memory_record (polling)  | bedrock-agentcore | us-west-2 |
```

---

### TEST: Delete Replication

This test validates that when a record is deleted in the primary region, the deletion is correctly replicated to the secondary region and the mapping entry is removed from DynamoDB.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        TEST: Delete Replication                              │
└─────────────────────────────────────────────────────────────────────────────┘

Step 1: Create a Test Record in Primary
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: batch_create_memory_records (bedrock-agentcore)
    
    primary_client.batch_create_memory_records(
        memoryId=primary_memory_id,
        records=[{
            "requestIdentifier": "req-delete-test-uuid",    # Idempotency key
            "content": {"text": "DELETE TEST RECORD - Created at ..."},
            "namespaces": ["dr-test-1789574495/delete_test"],
            "timestamp": datetime.now(timezone.utc)
        }]
    )
    
    Response:
    {
        "successfulRecords": [
            {"memoryRecordId": "mem-77777777-7777-7777-..."}
        ]
    }
    
    → Extract: source_record_id = "mem-77777777-..."
    
    → Triggers CDC Event to Kinesis:
    {
        "memoryStreamEvent": {
            "eventType": "MemoryRecordCreated",
            "memoryRecordId": "mem-77777777-...",
            "memoryRecordText": "DELETE TEST RECORD - Created at ..."
        }
    }
    
    → Lambda processes event:
       1. Creates record in secondary via batch_create_memory_records
       2. Writes mapping to DynamoDB


Step 2: Wait for Initial Replication (Mapping to Appear in DynamoDB)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: DynamoDB get_item - polling
    
    for i in range(15):  # 30s timeout, poll every 2s
        mapping_table.get_item(
            Key={
                "source_record_id": "mem-77777777-...",
                "target_region": "us-west-2"
            }
        )
        
        if "Item" in response:
            target_record_id = response["Item"]["target_record_id"]
            # → target_record_id = "mem-88888888-..."
            break
        
        sleep(2)


Step 3: Verify Record Exists in Secondary
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: get_memory_record (bedrock-agentcore)
    
    secondary_client.get_memory_record(
        memoryId=secondary_memory_id,
        memoryRecordId=target_record_id    # ← Uses mapped ID from Step 2
    )
    
    Response:
    {
        "memoryRecord": {
            "memoryRecordId": "mem-88888888-...",
            "content": {"text": "DELETE TEST RECORD - Created at ..."}
        }
    }
    
    → Confirms record exists in secondary ✓


Step 4: Delete Record in Primary
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: batch_delete_memory_records (bedrock-agentcore)
    
    primary_client.batch_delete_memory_records(
        memoryId=primary_memory_id,
        records=[{"memoryRecordId": source_record_id}]
    )
    
    → Triggers CDC Event to Kinesis:
    {
        "memoryStreamEvent": {
            "eventType": "MemoryRecordDeleted",
            "memoryRecordId": "mem-77777777-..."
        }
    }
    
    → Lambda processes event:
       1. Looks up mapping: mem-77777777-... → mem-88888888-...
       2. Calls batch_delete_memory_records on secondary with target_record_id
       3. Deletes mapping entry from DynamoDB


Step 5: Wait for Delete Replication & Verify
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    API: DynamoDB get_item + get_memory_record - polling
    
    for i in range(15):  # 30s timeout, poll every 2s
        
        # Check 1: Mapping should be removed from DynamoDB
        mapping_response = mapping_table.get_item(
            Key={
                "source_record_id": "mem-77777777-...",
                "target_region": "us-west-2"
            }
        )
        
        if "Item" not in mapping_response:
            print("Mapping removed ✓")
            
            # Check 2: Record should be deleted from secondary
            try:
                secondary_client.get_memory_record(
                    memoryId=secondary_memory_id,
                    memoryRecordId=target_record_id
                )
                # If we get here, record still exists
            except ResourceNotFoundException:
                print("Record deleted from secondary ✓")
                ✓ DELETE REPLICATION TEST PASSED
                break
        
        sleep(2)


Summary of APIs Used:
━━━━━━━━━━━━━━━━━━━━━
| Step | API                          | Service           | Region    |
|------|------------------------------|-------------------|-----------|
| 1    | batch_create_memory_records  | bedrock-agentcore | us-east-1 |
| 2    | DynamoDB.get_item (polling)  | dynamodb          | us-east-1 |
| 3    | get_memory_record            | bedrock-agentcore | us-west-2 |
| 4    | batch_delete_memory_records  | bedrock-agentcore | us-east-1 |
| 5a   | DynamoDB.get_item (polling)  | dynamodb          | us-east-1 |
| 5b   | get_memory_record            | bedrock-agentcore | us-west-2 |
```

---

### API Reference Summary

| API | Service | Purpose |
|-----|---------|---------|
| `batch_create_memory_records` | bedrock-agentcore | Create new memory records (triggers MemoryRecordCreated CDC event) |
| `batch_update_memory_records` | bedrock-agentcore | Update existing memory records (triggers MemoryRecordUpdated CDC event) |
| `batch_delete_memory_records` | bedrock-agentcore | Delete memory records (triggers MemoryRecordDeleted CDC event) |
| `list_memory_records` | bedrock-agentcore | List records by namespace prefix |
| `get_memory_record` | bedrock-agentcore | Get a single record by ID |
| `DynamoDB.get_item` | dynamodb | Lookup source→target record ID mapping |
| `DynamoDB.put_item` | dynamodb | Write mapping after CREATE replication |
| `DynamoDB.delete_item` | dynamodb | Remove mapping after DELETE replication |

---

## Resolved Questions

1. **Conflict resolution** - If a mapping already exists (edge case), the `ConditionExpression="attribute_not_exists(source_record_id)"` prevents overwrites. Duplicate CREATE events are handled gracefully.

2. **Metrics/Alarms** - CloudWatch alarms configured:
   - Lambda error rate alarm
   - DLQ depth alarm (failed replication events)

3. **Backfill strategy** - Not required for this prototype. Fresh records are created with mappings from the start.

---

## Next Steps

All implementation tasks have been completed:

- [x] Review and approve this plan
- [x] Create `stacks/global_stack.py` (DynamoDB Global Tables for config and mapping)
- [x] Update `lambda/handler.py` with mapping logic (CREATE/UPDATE/DELETE)
- [x] Update `stacks/replication_stack.py` with IAM permissions
- [x] Deploy and test with new CREATE events
- [x] Test UPDATE and DELETE replication
- [x] Implement DR client with automatic record ID translation
- [x] Test failover/failback scenarios

### Implementation Summary

The mapping layer has been fully implemented with:

1. **DynamoDB Global Tables** (`stacks/global_stack.py`)
   - `AgentCoreMemoryDRConfig` - Tracks active region
   - `AgentCoreMemoryRecordMapping` - Maps source→target Record IDs

2. **Lambda Handler** (`lambda/handler.py`)
   - CREATE: Writes mapping after successful replication
   - UPDATE: Looks up mapping, updates target record
   - DELETE: Looks up mapping, deletes target record and mapping entry

3. **Unified DR Client** (`scripts/dr_client.py`)
   - Automatic record ID translation during failover
   - Commands: status, init, seed, list, get, create, update, delete, failover
   - During failover: READ/UPDATE/DELETE use forward translation (source→target) and operate on secondary
   - CREATE always routes to primary to ensure proper CDC replication flow
