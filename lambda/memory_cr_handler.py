# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Custom Resource Handler for AgentCore Memory

Handles Create, Update, and Delete operations for AgentCore Memory resources.
Used by CDK Custom Resource to manage Memory lifecycle.
"""

import boto3
import json
import os
import time
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)


class ScopeViolation(Exception):
    """Raised when an event asks the handler to act outside its own stack's resources."""


def _expected_memory_name():
    """Memory name this function manages, set by the stack (fail closed if missing)."""
    name = os.environ.get("MEMORY_NAME")
    if not name:
        raise ScopeViolation("MEMORY_NAME environment variable is not set")
    return name


def _owns_memory_id(memory_id):
    """True only for IDs of this stack's memory (IDs have the form '<name>-<suffix>')."""
    return bool(memory_id) and memory_id.startswith(f"{_expected_memory_name()}-")


def _validate_scope(properties):
    """Reject events that try to redirect the handler to other memories, regions, roles or streams.

    The Lambda can be invoked directly by any principal with lambda:InvokeFunction,
    so event contents are untrusted. Values are checked against environment
    variables that only the stack sets.
    """
    lambda_region = os.environ.get("AWS_REGION")
    requested_region = properties.get("Region")
    if requested_region and lambda_region and requested_region != lambda_region:
        raise ScopeViolation(f"Region {requested_region} does not match function region {lambda_region}")

    memory_name = properties.get("MemoryName")
    if memory_name != _expected_memory_name():
        raise ScopeViolation(f"MemoryName {memory_name!r} is not managed by this function")

    if properties.get("StreamingEnabled", "false") == "true":
        allowed_stream = os.environ.get("ALLOWED_KINESIS_STREAM_ARN")
        allowed_role = os.environ.get("ALLOWED_STREAMING_ROLE_ARN")
        if not allowed_stream or properties.get("KinesisStreamArn") != allowed_stream:
            raise ScopeViolation("KinesisStreamArn is not the stream configured for this stack")
        if not allowed_role or properties.get("StreamingRoleArn") != allowed_role:
            raise ScopeViolation("StreamingRoleArn is not the role configured for this stack")

    return lambda_region or requested_region


def handler(event, context):
    """CloudFormation Custom Resource handler."""
    
    request_type = event["RequestType"]
    properties = event["ResourceProperties"]
    
    logger.info(json.dumps({
        "action": "custom_resource_invoked",
        "request_type": request_type,
        "properties": properties
    }))
    
    try:
        properties = dict(properties)
        properties["Region"] = _validate_scope(properties)

        if request_type == "Create":
            return on_create(properties)
        elif request_type == "Update":
            return on_update(event, properties)
        elif request_type == "Delete":
            return on_delete(event, properties)
        else:
            raise ValueError(f"Unknown RequestType: {request_type}")
            
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        raise


def _parse_memory_strategies(strategies_json):
    """Parse memory strategies from JSON string and convert to API format.
    
    Input format (from CDK):
    [
        {"type": "userPreferenceMemoryStrategy", "name": "...", "namespaceTemplates": [...]},
        {"type": "semanticMemoryStrategy", "name": "...", "namespaceTemplates": [...]}
    ]
    
    Output format (for create_memory API):
    [
        {"userPreferenceMemoryStrategy": {"name": "...", "namespaceTemplates": [...]}},
        {"semanticMemoryStrategy": {"name": "...", "namespaceTemplates": [...]}}
    ]
    """
    if not strategies_json:
        return None
    
    try:
        strategies = json.loads(strategies_json) if isinstance(strategies_json, str) else strategies_json
        
        if not strategies or not isinstance(strategies, list):
            return None
        
        api_strategies = []
        for strategy in strategies:
            strategy_type = strategy.get("type")
            if not strategy_type:
                logger.warning(f"Strategy missing 'type' field: {strategy}")
                continue
            
            # Build the strategy config (exclude 'type' from the nested dict)
            strategy_config = {k: v for k, v in strategy.items() if k != "type"}
            
            # Format for API: {strategyType: {config}}
            api_strategies.append({strategy_type: strategy_config})
            
            logger.info(f"Added strategy: {strategy_type} with name '{strategy_config.get('name', 'N/A')}'")
        
        return api_strategies if api_strategies else None
        
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning(f"Failed to parse memory strategies: {e}")
        return None


def find_memory_by_name(client, memory_name):
    """Find an existing memory by name and return its ID, or None if not found."""
    
    try:
        paginator = client.get_paginator("list_memories")
        for page in paginator.paginate():
            for memory in page.get("memories", []):
                if memory.get("name") == memory_name:
                    # Check if memory is in a usable state
                    status = memory.get("status", "")
                    if status in ["ACTIVE", "CREATING"]:
                        return memory.get("id")
                    elif status == "DELETING":
                        logger.info(f"Found memory '{memory_name}' but it's being deleted, waiting...")
                        # Wait for deletion then return None to create new
                        wait_for_deleted(client, memory.get("id"))
                        return None
        return None
    except Exception as e:
        logger.warning(f"Error listing memories: {e}")
        return None


def on_create(properties):
    """Create a new AgentCore Memory."""
    
    region = properties.get("Region")
    memory_name = properties["MemoryName"]
    description = properties.get("Description", "")
    event_expiry = int(properties.get("EventExpiryDuration", 30))
    
    client = boto3.client("bedrock-agentcore-control", region_name=region)
    
    logger.info(f"Creating memory '{memory_name}' in {region}...")
    
    # Check if memory with this name already exists
    existing_memory_id = find_memory_by_name(client, memory_name)
    
    if existing_memory_id:
        logger.info(f"Memory '{memory_name}' already exists with ID: {existing_memory_id}, adopting it")
        memory_id = existing_memory_id
    else:
        # Parse memory strategies if provided
        memory_strategies = _parse_memory_strategies(properties.get("MemoryStrategies"))
        
        # Build create_memory kwargs
        create_kwargs = {
            "name": memory_name,
            "description": description,
            "eventExpiryDuration": event_expiry,
        }
        
        # Add memory strategies if configured
        if memory_strategies:
            create_kwargs["memoryStrategies"] = memory_strategies
            logger.info(f"Configuring {len(memory_strategies)} memory strategies")
        
        # Create memory
        response = client.create_memory(**create_kwargs)
        
        memory_id = response["memory"]["id"]
        logger.info(f"Memory created: {memory_id}")
    
    # Wait for ACTIVE status
    memory_id = wait_for_active(client, memory_id)
    
    # Enable streaming if configured
    streaming_enabled = properties.get("StreamingEnabled", "false") == "true"
    if streaming_enabled:
        kinesis_arn = properties.get("KinesisStreamArn")
        streaming_role = properties.get("StreamingRoleArn")
        
        if kinesis_arn and streaming_role:
            logger.info(f"Enabling streaming for {memory_id}...")
            
            stream_delivery = {
                "resources": [{
                    "kinesis": {
                        "dataStreamArn": kinesis_arn,
                        "contentConfigurations": [{
                            "type": "MEMORY_RECORDS",
                            "level": "FULL_CONTENT"
                        }]
                    }
                }]
            }
            
            client.update_memory(
                memoryId=memory_id,
                memoryExecutionRoleArn=streaming_role,
                streamDeliveryResources=stream_delivery,
            )
            
            logger.info(f"Streaming enabled for {memory_id}")
    
    return {
        "PhysicalResourceId": memory_id,
        "Data": {
            "MemoryId": memory_id,
            "MemoryName": memory_name,
            "Region": region,
            "StreamingEnabled": str(streaming_enabled).lower()
        }
    }


def on_update(event, properties):
    """Update an existing AgentCore Memory."""
    
    physical_id = event.get("PhysicalResourceId")
    region = properties.get("Region")
    
    if not _owns_memory_id(physical_id):
        raise ScopeViolation(f"Memory {physical_id!r} is not managed by this function")
    
    client = boto3.client("bedrock-agentcore-control", region_name=region)
    
    logger.info(f"Updating memory {physical_id}...")
    
    # Check if streaming config changed
    streaming_enabled = properties.get("StreamingEnabled", "false") == "true"
    
    if streaming_enabled:
        kinesis_arn = properties.get("KinesisStreamArn")
        streaming_role = properties.get("StreamingRoleArn")
        
        if kinesis_arn and streaming_role:
            stream_delivery = {
                "resources": [{
                    "kinesis": {
                        "dataStreamArn": kinesis_arn,
                        "contentConfigurations": [{
                            "type": "MEMORY_RECORDS",
                            "level": "FULL_CONTENT"
                        }]
                    }
                }]
            }
            
            client.update_memory(
                memoryId=physical_id,
                memoryExecutionRoleArn=streaming_role,
                streamDeliveryResources=stream_delivery,
            )
            
            logger.info(f"Streaming updated for {physical_id}")
    
    return {
        "PhysicalResourceId": physical_id,
        "Data": {
            "MemoryId": physical_id,
            "MemoryName": properties["MemoryName"],
            "Region": region,
            "StreamingEnabled": str(streaming_enabled).lower()
        }
    }


def on_delete(event, properties):
    """Delete an AgentCore Memory."""
    
    physical_id = event.get("PhysicalResourceId")
    region = properties.get("Region")
    
    if not physical_id or physical_id.startswith("FAILED"):
        logger.info("No valid physical ID, skipping delete")
        return {"PhysicalResourceId": physical_id}
    
    if not _owns_memory_id(physical_id):
        # Not this stack's memory (e.g. a failed create's placeholder ID, or a
        # crafted event). Never delete it; return success so stack deletion
        # is not blocked.
        logger.warning(f"Memory {physical_id!r} is not managed by this function, skipping delete")
        return {"PhysicalResourceId": physical_id}
    
    client = boto3.client("bedrock-agentcore-control", region_name=region)
    
    logger.info(f"Deleting memory {physical_id}...")
    
    try:
        client.delete_memory(memoryId=physical_id)
        logger.info(f"Delete initiated for {physical_id}")
        
        # Wait for deletion to complete
        wait_for_deleted(client, physical_id)
        
    except client.exceptions.ResourceNotFoundException:
        logger.info(f"Memory {physical_id} already deleted")
    except Exception as e:
        logger.warning(f"Error deleting memory: {e}")
        # Don't fail the delete - resource may already be gone
    
    return {"PhysicalResourceId": physical_id}


def wait_for_active(client, memory_id, max_attempts=60):
    """Wait for memory to reach ACTIVE status."""
    
    for attempt in range(max_attempts):
        response = client.get_memory(memoryId=memory_id)
        status = response["memory"]["status"]
        
        if status == "ACTIVE":
            logger.info(f"Memory {memory_id} is ACTIVE")
            return memory_id
        elif status in ["FAILED", "DELETING"]:
            raise Exception(f"Memory {memory_id} failed with status: {status}")
        
        logger.info(f"Memory status: {status}, waiting... (attempt {attempt+1}/{max_attempts})")
        time.sleep(5)
    
    raise Exception(f"Timeout waiting for memory {memory_id} to become ACTIVE")


def wait_for_deleted(client, memory_id, max_attempts=60):
    """Wait for memory to be fully deleted."""
    
    for attempt in range(max_attempts):
        try:
            response = client.get_memory(memoryId=memory_id)
            status = response["memory"]["status"]
            
            if status == "DELETING":
                logger.info(f"Memory {memory_id} still deleting... (attempt {attempt+1}/{max_attempts})")
                time.sleep(5)
            else:
                logger.info(f"Memory {memory_id} status: {status}")
                time.sleep(5)
                
        except client.exceptions.ResourceNotFoundException:
            logger.info(f"Memory {memory_id} deleted successfully")
            return
        except Exception as e:
            if "ResourceNotFoundException" in str(e):
                logger.info(f"Memory {memory_id} deleted successfully")
                return
            raise
    
    logger.warning(f"Timeout waiting for memory {memory_id} deletion, continuing anyway")
