# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Global Stack for AgentCore Memory DR

Creates DynamoDB Global Tables:
1. Config Table - tracks active region and memory IDs
2. Mapping Table - tracks source→target record ID mappings for UPDATE/DELETE replication
"""

from aws_cdk import (
    Stack,
    CfnOutput,
    RemovalPolicy,
    aws_dynamodb as dynamodb,
)
from constructs import Construct


class GlobalStack(Stack):
    """DynamoDB Global Tables for cross-region replication coordination."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        primary_region: str,
        secondary_region: str,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.primary_region = primary_region
        self.secondary_region = secondary_region

        # DynamoDB Global Table for configuration
        self.config_table = dynamodb.TableV2(
            self, "ReplicationConfigTable",
            table_name="AgentCoreMemoryDRConfig",
            partition_key=dynamodb.Attribute(
                name="PK",
                type=dynamodb.AttributeType.STRING
            ),
            billing=dynamodb.Billing.on_demand(),
            removal_policy=RemovalPolicy.DESTROY,
            # Global Table replication
            replicas=[
                dynamodb.ReplicaTableProps(region=secondary_region)
            ]
        )

        # DynamoDB Global Table for Record ID Mapping
        # Tracks source_record_id → target_record_id for UPDATE/DELETE replication
        self.mapping_table = dynamodb.TableV2(
            self, "RecordMappingTable",
            table_name="AgentCoreMemoryRecordMapping",
            partition_key=dynamodb.Attribute(
                name="source_record_id",
                type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="target_region",
                type=dynamodb.AttributeType.STRING
            ),
            billing=dynamodb.Billing.on_demand(),
            removal_policy=RemovalPolicy.DESTROY,
            point_in_time_recovery=True,
            # Global Table replication
            replicas=[
                dynamodb.ReplicaTableProps(region=secondary_region)
            ]
        )

        # Outputs
        CfnOutput(
            self, "ConfigTableName",
            value=self.config_table.table_name,
            description="DynamoDB Global Table for DR configuration"
        )

        CfnOutput(
            self, "ConfigTableArn",
            value=self.config_table.table_arn,
            description="DynamoDB Global Table ARN"
        )

        CfnOutput(
            self, "MappingTableName",
            value=self.mapping_table.table_name,
            description="DynamoDB Global Table for record ID mapping"
        )

        CfnOutput(
            self, "MappingTableArn",
            value=self.mapping_table.table_arn,
            description="Mapping Table ARN"
        )
