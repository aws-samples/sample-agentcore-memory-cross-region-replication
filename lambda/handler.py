# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
AgentCore Memory Cross-Region Replication Consumer

Consumes memory record stream events from Kinesis and replicates
them to a remote region's AgentCore Memory instance.

Supports:
- CREATE (MemoryRecordCreated): Creates record in target, writes mapping to DynamoDB
- UPDATE (MemoryRecordUpdated): Looks up target ID from mapping, updates record
- DELETE (MemoryRecordDeleted): Looks up target ID from mapping, deletes record and mapping

Loop prevention: replicated records use a 'replicated/' namespace prefix.
The consumer skips events where any namespace starts with 'replicated/'.

Based on AWS Labs sample:
https://github.com/awslabs/agentcore-samples/tree/main/06-workshops/04-AgentCore-memory/03-advanced-patterns/06-streaming-for-cross-region-replication
"""

import base64
import hashlib
import json
import logging
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Environment variables
REMOTE_REGION = os.environ["REMOTE_REGION"]
REMOTE_MEMORY_ID = os.environ["REMOTE_MEMORY_ID"]
LOCAL_REGION = os.environ["LOCAL_REGION"]
LOCAL_MEMORY_ID = os.environ.get("LOCAL_MEMORY_ID", "")
DLQ_URL = os.environ["DLQ_URL"]
MAPPING_TABLE_NAME = os.environ.get("MAPPING_TABLE_NAME", "AgentCoreMemoryRecordMapping")

# Loop prevention prefix
REPLICATED_PREFIX = "replicated/"

# Strategy namespace patterns (used by long-term memory strategies)
STRATEGY_NAMESPACE_PATTERNS = [
    "/users/",      # UserPreferenceMemoryStrategy
    "/actors/",     # SemanticMemoryStrategy
    "/summaries/",  # SummaryMemoryStrategy (future)
    "/strategy/",   # EpisodicMemoryStrategy (future)
]

# Boto3 clients
remote_client = boto3.client("bedrock-agentcore", region_name=REMOTE_REGION)
sqs_client = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb", region_name=LOCAL_REGION)
mapping_table = dynamodb.Table(MAPPING_TABLE_NAME)

# Event types
CREATE_EVENTS = {"MemoryRecordCreated"}
UPDATE_EVENTS = {"MemoryRecordUpdated"}
DELETE_EVENTS = {"MemoryRecordDeleted"}
SKIP_EVENTS = {"StreamingEnabled"}
RETRYABLE_ERRORS = {"ThrottledException", "ServiceException"}


def lambda_handler(event, context):
    """Process a batch of Kinesis records containing memory stream events."""
    
    logger.info(json.dumps({
        "action": "batch_received",
        "record_count": len(event.get("Records", [])),
        "remote_region": REMOTE_REGION,
        "remote_memory_id": REMOTE_MEMORY_ID
    }))
    
    stats = {"created": 0, "updated": 0, "deleted": 0, "skipped": 0, "errors": 0}
    
    for record in event["Records"]:
        try:
            # Decode Kinesis record
            payload = json.loads(
                base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            )
        except Exception as e:
            logger.error(json.dumps({
                "action": "malformed_record",
                "error": str(e),
                "kinesis_sequence": record.get("kinesis", {}).get("sequenceNumber", "N/A")
            }))
            _safe_dlq_send({"raw_record": str(record)}, "malformed", str(e))
            stats["errors"] += 1
            continue

        # Extract stream event from payload
        stream_event = payload.get("memoryStreamEvent", {})
        event_type = stream_event.get("eventType", "Unknown")
        record_id = stream_event.get("memoryRecordId", "N/A")

        logger.info(json.dumps({
            "action": "received",
            "event_type": event_type,
            "memory_record_id": record_id
        }))

        # Skip non-replicable events
        if event_type in SKIP_EVENTS:
            logger.info(json.dumps({
                "action": "skipped",
                "event_type": event_type,
                "reason": "skip_event_type"
            }))
            stats["skipped"] += 1
            continue

        # Loop prevention: skip if already replicated
        if _is_replicated(stream_event):
            logger.info(json.dumps({
                "action": "skipped",
                "memory_record_id": record_id,
                "reason": "replicated prefix"
            }))
            stats["skipped"] += 1
            continue

        # Route to appropriate handler based on event type
        try:
            if event_type in CREATE_EVENTS:
                _handle_create(stream_event)
                stats["created"] += 1
                
            elif event_type in UPDATE_EVENTS:
                _handle_update(stream_event)
                stats["updated"] += 1
                
            elif event_type in DELETE_EVENTS:
                _handle_delete(stream_event)
                stats["deleted"] += 1
                
            else:
                logger.warning(json.dumps({
                    "action": "skipped",
                    "event_type": event_type,
                    "reason": "unknown event type"
                }))
                stats["skipped"] += 1
                
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code in RETRYABLE_ERRORS:
                # Let ESM retry
                logger.warning(json.dumps({
                    "action": "retryable_error",
                    "memory_record_id": record_id,
                    "error_code": code
                }))
                raise
            else:
                # Non-retryable, send to DLQ
                _safe_dlq_send(stream_event, "non_retryable", str(e))
                stats["errors"] += 1
    
    logger.info(json.dumps({
        "action": "batch_complete",
        "stats": stats
    }))
    
    return {"statusCode": 200, "stats": stats}


def _is_replicated(stream_event):
    """Check if record was already replicated (prevent infinite loops)."""
    namespaces = stream_event.get("namespaces") or []
    return any(ns.startswith(REPLICATED_PREFIX) for ns in namespaces)


def _is_strategy_namespace(namespace):
    """Check if namespace is from a memory strategy (e.g., /users/{actorId}/preferences/)."""
    if not namespace:
        return False
    return any(pattern in namespace for pattern in STRATEGY_NAMESPACE_PATTERNS)


def _transform_namespaces_for_replication(original_namespaces):
    """Transform namespaces for replication with replicated/ prefix.
    
    Handles both regular namespaces and strategy-based namespaces:
    - Regular: "my/namespace" -> "replicated/my/namespace"
    - Strategy: "/users/actor123/preferences/" -> "replicated/users/actor123/preferences/"
    
    The leading slash is removed for strategy namespaces to ensure consistency.
    """
    if not original_namespaces:
        return [f"{REPLICATED_PREFIX}default"]
    
    replicated = []
    for ns in original_namespaces:
        if ns.startswith("/"):
            # Strategy namespace - remove leading slash before adding prefix
            replicated.append(f"{REPLICATED_PREFIX}{ns[1:]}")
        else:
            replicated.append(f"{REPLICATED_PREFIX}{ns}")
    
    return replicated


def _handle_create(stream_event):
    """Handle MemoryRecordCreated: create record in target and write mapping."""
    
    source_record_id = stream_event.get("memoryRecordId", "")
    memory_record_text = stream_event.get("memoryRecordText")
    
    if not memory_record_text:
        _safe_dlq_send(stream_event, "missing_content", "memoryRecordText absent")
        return
    
    # Get original namespaces
    original_namespaces = stream_event.get("namespaces") or []
    source_namespace = original_namespaces[0] if original_namespaces else "default"
    
    # Transform namespaces for replication
    # Strategy namespaces (e.g., /users/{actorId}/preferences/) need special handling
    replicated_namespaces = _transform_namespaces_for_replication(original_namespaces)

    # Generate deterministic request ID for idempotency
    event_time = stream_event.get("eventTime", "")
    request_id = hashlib.sha256(
        f"{LOCAL_REGION}:{source_record_id}:{event_time}".encode()
    ).hexdigest()[:36]

    # Parse timestamp
    try:
        dt = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        dt = datetime.now(timezone.utc)

    # Call BatchCreateMemoryRecords on remote region
    response = remote_client.batch_create_memory_records(
        memoryId=REMOTE_MEMORY_ID,
        records=[{
            "requestIdentifier": request_id,
            "content": {"text": memory_record_text},
            "namespaces": replicated_namespaces,
            "timestamp": dt
        }]
    )

    # Check for partial failures
    failed = response.get("failedRecords", [])
    if failed:
        raise ClientError(
            {
                "Error": {
                    "Code": "BatchPartialFailure",
                    "Message": failed[0].get("errorMessage", "unknown")
                }
            },
            "BatchCreateMemoryRecords"
        )
    
    # Extract target record ID from response
    created_records = response.get("successfulRecords", [])
    if not created_records:
        logger.warning(json.dumps({
            "action": "no_created_records",
            "source_record_id": source_record_id,
            "response": response
        }))
        return
    
    target_record_id = created_records[0].get("memoryRecordId", "")
    
    if target_record_id:
        # Write mapping to DynamoDB
        _write_mapping(
            source_record_id=source_record_id,
            target_record_id=target_record_id,
            source_namespace=source_namespace,
            target_namespace=replicated_namespaces[0] if replicated_namespaces else "",
            stream_event=stream_event
        )
        
        logger.info(json.dumps({
            "action": "replicated_and_mapped",
            "source_record_id": source_record_id,
            "target_record_id": target_record_id,
            "source_namespace": source_namespace,
            "target_namespace": replicated_namespaces[0] if replicated_namespaces else "",
            "remote_region": REMOTE_REGION
        }))
    else:
        logger.warning(json.dumps({
            "action": "no_target_record_id",
            "source_record_id": source_record_id,
            "response": response
        }))


def _handle_update(stream_event):
    """Handle MemoryRecordUpdated: lookup mapping and update target record."""
    
    source_record_id = stream_event.get("memoryRecordId", "")
    memory_record_text = stream_event.get("memoryRecordText")
    
    if not memory_record_text:
        _safe_dlq_send(stream_event, "missing_content", "memoryRecordText absent for update")
        return
    
    # Lookup target record ID from mapping
    target_record_id = _get_target_record_id(source_record_id)
    
    if not target_record_id:
        logger.warning(json.dumps({
            "action": "mapping_not_found",
            "source_record_id": source_record_id,
            "event_type": "UPDATE"
        }))
        _safe_dlq_send(stream_event, "mapping_not_found", f"No mapping for {source_record_id}")
        return
    
    # Parse timestamp from event
    event_time = stream_event.get("eventTime", "")
    try:
        dt = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        dt = datetime.now(timezone.utc)
    
    # Call BatchUpdateMemoryRecords on remote region
    response = remote_client.batch_update_memory_records(
        memoryId=REMOTE_MEMORY_ID,
        records=[{
            "memoryRecordId": target_record_id,
            "content": {"text": memory_record_text},
            "timestamp": dt
        }]
    )
    
    # Check for failures
    failed = response.get("failedRecords", [])
    if failed:
        raise ClientError(
            {
                "Error": {
                    "Code": "BatchPartialFailure",
                    "Message": failed[0].get("errorMessage", "unknown")
                }
            },
            "BatchUpdateMemoryRecords"
        )
    
    logger.info(json.dumps({
        "action": "updated",
        "source_record_id": source_record_id,
        "target_record_id": target_record_id,
        "remote_region": REMOTE_REGION
    }))


def _handle_delete(stream_event):
    """Handle MemoryRecordDeleted: lookup mapping, delete target record and mapping."""
    
    source_record_id = stream_event.get("memoryRecordId", "")
    
    # Lookup target record ID from mapping
    target_record_id = _get_target_record_id(source_record_id)
    
    if not target_record_id:
        logger.warning(json.dumps({
            "action": "mapping_not_found_for_delete",
            "source_record_id": source_record_id,
            "reason": "Record may have been deleted before initial replication"
        }))
        # Not sending to DLQ - record may have been deleted before replication
        return
    
    # Call BatchDeleteMemoryRecords on remote region
    response = remote_client.batch_delete_memory_records(
        memoryId=REMOTE_MEMORY_ID,
        records=[{"memoryRecordId": target_record_id}]
    )
    
    # Check for failures
    failed = response.get("failedRecords", [])
    if failed:
        raise ClientError(
            {
                "Error": {
                    "Code": "BatchPartialFailure",
                    "Message": failed[0].get("errorMessage", "unknown")
                }
            },
            "BatchDeleteMemoryRecords"
        )
    
    # Delete the mapping entry
    _delete_mapping(source_record_id)
    
    logger.info(json.dumps({
        "action": "deleted",
        "source_record_id": source_record_id,
        "target_record_id": target_record_id,
        "remote_region": REMOTE_REGION
    }))


# ============================================================================
# DynamoDB Mapping Operations
# ============================================================================

def _write_mapping(source_record_id, target_record_id, source_namespace, target_namespace, stream_event):
    """Write source→target record ID mapping to DynamoDB."""
    
    # Determine if this is a strategy-generated record
    is_strategy_record = _is_strategy_namespace(source_namespace)
    
    try:
        mapping_table.put_item(
            Item={
                "source_record_id": source_record_id,
                "target_region": REMOTE_REGION,
                "target_record_id": target_record_id,
                "source_region": LOCAL_REGION,
                "actor_id": stream_event.get("actorId", ""),
                "source_namespace": source_namespace,
                "target_namespace": target_namespace,
                "source_memory_id": LOCAL_MEMORY_ID,
                "target_memory_id": REMOTE_MEMORY_ID,
                "is_strategy_record": is_strategy_record,
                "memory_strategy_id": stream_event.get("memoryStrategyId", ""),
                "replicated_at": datetime.now(timezone.utc).isoformat()
            },
            ConditionExpression="attribute_not_exists(source_record_id)"
        )
        
        logger.info(json.dumps({
            "action": "mapping_written",
            "source_record_id": source_record_id,
            "target_record_id": target_record_id,
            "is_strategy_record": is_strategy_record
        }))
        
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            # Mapping already exists (idempotent)
            logger.info(json.dumps({
                "action": "mapping_exists",
                "source_record_id": source_record_id
            }))
        else:
            raise


def _get_target_record_id(source_record_id):
    """Lookup target record ID from mapping table."""
    
    try:
        response = mapping_table.get_item(
            Key={
                "source_record_id": source_record_id,
                "target_region": REMOTE_REGION
            }
        )
        
        item = response.get("Item")
        return item.get("target_record_id") if item else None
        
    except ClientError as e:
        logger.error(json.dumps({
            "action": "mapping_lookup_failed",
            "source_record_id": source_record_id,
            "error": str(e)
        }))
        return None


def _delete_mapping(source_record_id):
    """Delete mapping entry after successful delete replication."""
    
    try:
        mapping_table.delete_item(
            Key={
                "source_record_id": source_record_id,
                "target_region": REMOTE_REGION
            }
        )
        
        logger.info(json.dumps({
            "action": "mapping_deleted",
            "source_record_id": source_record_id
        }))
        
    except ClientError as e:
        logger.error(json.dumps({
            "action": "mapping_delete_failed",
            "source_record_id": source_record_id,
            "error": str(e)
        }))


# ============================================================================
# Error Handling
# ============================================================================

def _safe_dlq_send(stream_event, error_type, error_message):
    """Send failed event to DLQ with error context."""
    
    record_id = stream_event.get("memoryRecordId", "N/A")
    
    logger.error(json.dumps({
        "action": "dlq",
        "memory_record_id": record_id,
        "error_type": error_type,
        "error_message": error_message
    }))
    
    try:
        sqs_client.send_message(
            QueueUrl=DLQ_URL,
            MessageBody=json.dumps({
                "source_region": LOCAL_REGION,
                "event_type": stream_event.get("eventType", "Unknown"),
                "memory_id": stream_event.get("memoryId", ""),
                "memory_record_id": record_id,
                "error_type": error_type,
                "error_message": error_message,
                "original_event": stream_event
            })
        )
    except Exception as dlq_err:
        # Log but don't crash if DLQ write fails
        logger.error(json.dumps({
            "action": "dlq_write_failed",
            "memory_record_id": record_id,
            "dlq_error": str(dlq_err)
        }))
