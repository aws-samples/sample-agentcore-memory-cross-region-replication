# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

#!/usr/bin/env python3
"""
AgentCore Memory Cross-Region Replication CDK App

Deploys complete infrastructure for active-passive DR replication:

1. Global Stack (us-east-1):
   - DynamoDB Global Table for DR configuration
   - DynamoDB Global Table for Record ID mapping

2. Primary Regional Stack (us-east-1):
   - Kinesis Data Stream for CDC events
   - IAM Role for Memory streaming

3. Primary Memory Stack (us-east-1):
   - AgentCore Memory with streaming ENABLED
   - Delivers CDC events to Kinesis

4. Secondary Memory Stack (us-west-2):
   - AgentCore Memory with streaming DISABLED
   - Target for replicated records

5. Replication Stack (us-east-1):
   - Lambda consumer (in same region as Kinesis - required by AWS)
   - SQS Dead Letter Queue
   - CloudWatch alarms

Architecture:
    us-east-1                              us-west-2
    ─────────                              ─────────
    ┌─────────────┐                        ┌─────────────┐
    │  Memory     │                        │  Memory     │
    │  (Primary)  │                        │ (Secondary) │
    │  Streaming  │                        │  No Stream  │
    └──────┬──────┘                        └──────▲──────┘
           │ CDC                                  │
           ▼                                      │
    ┌─────────────┐                               │
    │  Kinesis    │                               │
    │  Stream     │                               │
    └──────┬──────┘                               │
           │ Event Source                         │
           ▼                                      │
    ┌─────────────┐       Cross-Region API       │
    │  Lambda     │───────────────────────────────┘
    │  Consumer   │
    └──────┬──────┘
           │
    ┌──────▼──────┐
    │  DynamoDB   │ (Global Table)
    │  Mapping    │
    └─────────────┘

NOTE: Lambda event source mappings require the Kinesis stream and Lambda 
to be in the same region. The Lambda makes cross-region API calls to the 
secondary region's AgentCore Memory.

Usage:
    cd sample-agentcore-memory-cross-region-replication
    source .venv/bin/activate
    cdk deploy --all
"""

import aws_cdk as cdk
from stacks.global_stack import GlobalStack
from stacks.regional_stack import RegionalStack
from stacks.memory_stack import MemoryStack
from stacks.replication_stack import ReplicationStack
from stacks.latency_test_stack import LatencyTestStack

app = cdk.App()

# Configuration
PRIMARY_REGION = "us-east-1"
SECONDARY_REGION = "us-west-2"

# =============================================================================
# STAGE 1: Global Stack (DynamoDB Global Tables)
# =============================================================================
global_stack = GlobalStack(
    app, "AgentCoreMemoryDR-Global",
    primary_region=PRIMARY_REGION,
    secondary_region=SECONDARY_REGION,
    env=cdk.Environment(region=PRIMARY_REGION)
)

# =============================================================================
# STAGE 2: Primary Regional Stack (Kinesis + Streaming Role)
# =============================================================================
primary_regional_stack = RegionalStack(
    app, "AgentCoreMemoryDR-Primary",
    env_name="primary",
    env=cdk.Environment(region=PRIMARY_REGION)
)
primary_regional_stack.add_dependency(global_stack)

# =============================================================================
# STAGE 3: Primary Memory Stack (Memory with Streaming)
# =============================================================================
primary_memory_stack = MemoryStack(
    app, "AgentCoreMemoryDR-PrimaryMemory",
    env_name="primary",
    kinesis_stream_arn=primary_regional_stack.memory_stream.stream_arn,
    streaming_role_arn=primary_regional_stack.streaming_role.role_arn,
    env=cdk.Environment(region=PRIMARY_REGION)
)
primary_memory_stack.add_dependency(primary_regional_stack)

# =============================================================================
# STAGE 4: Secondary Memory Stack (Memory without Streaming)
# =============================================================================
secondary_memory_stack = MemoryStack(
    app, "AgentCoreMemoryDR-SecondaryMemory",
    env_name="secondary",
    env=cdk.Environment(region=SECONDARY_REGION)
)
secondary_memory_stack.add_dependency(global_stack)

# =============================================================================
# STAGE 5: Replication Stack (Lambda Consumer)
# Deployed after both Memory stacks so it can reference their IDs
# =============================================================================
replication_stack = ReplicationStack(
    app, "AgentCoreMemoryDR-Replication",
    kinesis_stream_arn=primary_regional_stack.memory_stream.stream_arn,
    primary_memory_id=primary_memory_stack.memory_id,
    secondary_memory_id=secondary_memory_stack.memory_id,
    remote_region=SECONDARY_REGION,
    env=cdk.Environment(region=PRIMARY_REGION)
)
replication_stack.add_dependency(primary_memory_stack)
replication_stack.add_dependency(secondary_memory_stack)

# =============================================================================
# STAGE 6: Latency Test Stacks (Lambda functions for in-region testing)
# =============================================================================

# Primary Region Latency Test Lambda (direct retrieval)
primary_latency_test_stack = LatencyTestStack(
    app, "AgentCoreMemoryDR-LatencyTestPrimary",
    env_name="primary",
    memory_id=primary_memory_stack.memory_id,
    env=cdk.Environment(region=PRIMARY_REGION)
)
primary_latency_test_stack.add_dependency(primary_memory_stack)

# Secondary Region Latency Test Lambda (mapping lookup + retrieval)
secondary_latency_test_stack = LatencyTestStack(
    app, "AgentCoreMemoryDR-LatencyTestSecondary",
    env_name="secondary",
    memory_id=secondary_memory_stack.memory_id,
    mapping_table_name="AgentCoreMemoryRecordMapping",  # Global table replica
    env=cdk.Environment(region=SECONDARY_REGION)
)
secondary_latency_test_stack.add_dependency(secondary_memory_stack)
secondary_latency_test_stack.add_dependency(global_stack)  # Needs mapping table

app.synth()
