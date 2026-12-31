# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Regional Stack for AgentCore Memory DR

Creates the Kinesis Data Stream and Streaming Role for AgentCore Memory.
The Lambda consumer is created in a separate ReplicationStack to avoid
circular dependencies with Memory stacks.

Deployed in us-east-1 (primary region).
"""

from aws_cdk import (
    Stack,
    Duration,
    CfnOutput,
    RemovalPolicy,
    aws_kinesis as kinesis,
    aws_iam as iam,
)
from constructs import Construct


class RegionalStack(Stack):
    """Kinesis infrastructure for AgentCore Memory DR replication."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        env_name: str,  # "primary"
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.env_name = env_name

        # Kinesis Data Stream for memory record streaming
        self.memory_stream = kinesis.Stream(
            self, "MemoryStream",
            stream_name=f"agentcore-memory-dr-stream-{env_name}",
            shard_count=1,
            retention_period=Duration.hours(24),
            stream_mode=kinesis.StreamMode.PROVISIONED,
            # Server-side encryption with the AWS managed key (alias/aws/kinesis)
            encryption=kinesis.StreamEncryption.MANAGED,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # IAM Role for Memory Streaming (AgentCore Memory -> Kinesis)
        self.streaming_role = iam.Role(
            self, "MemoryStreamingRole",
            role_name=f"agentcore-memory-streaming-role-{env_name}",
            assumed_by=iam.ServicePrincipal("bedrock-agentcore.amazonaws.com"),
            description="Allows AgentCore Memory to write to Kinesis stream"
        )
        # Ensure IAM role is deleted on stack destroy
        self.streaming_role.apply_removal_policy(RemovalPolicy.DESTROY)

        self.streaming_role.add_to_policy(iam.PolicyStatement(
            sid="KinesisStreamWrite",
            effect=iam.Effect.ALLOW,
            actions=[
                "kinesis:PutRecords",
                "kinesis:DescribeStream"
            ],
            resources=[self.memory_stream.stream_arn]
        ))

        # Outputs
        CfnOutput(
            self, "StreamArn",
            value=self.memory_stream.stream_arn,
            description="Kinesis stream ARN for memory record streaming",
            export_name="AgentCoreMemoryDR-PrimaryStreamArn"
        )

        CfnOutput(
            self, "StreamName",
            value=self.memory_stream.stream_name,
            description="Kinesis stream name"
        )

        CfnOutput(
            self, "MemoryStreamingRoleArn",
            value=self.streaming_role.role_arn,
            description="IAM role ARN for AgentCore Memory streaming",
            export_name="AgentCoreMemoryDR-StreamingRoleArn"
        )
