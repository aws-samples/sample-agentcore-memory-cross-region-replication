# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Replication Stack for AgentCore Memory DR

Creates the Lambda consumer that replicates from Primary to Secondary.
This stack is separate because:
1. Lambda event source requires Kinesis and Lambda in same region
2. Lambda needs Memory IDs from both regions
3. Memory stacks must exist before Lambda can be configured

Deployed in us-east-1 (same region as Kinesis stream).
"""

from aws_cdk import (
    Stack,
    Duration,
    CfnOutput,
    RemovalPolicy,
    aws_kinesis as kinesis,
    aws_lambda as lambda_,
    aws_sqs as sqs,
    aws_iam as iam,
    aws_cloudwatch as cloudwatch,
    aws_lambda_event_sources as event_sources,
    aws_logs as logs,
)
from constructs import Construct
import os


# Table names (must match global_stack.py)
MAPPING_TABLE_NAME = "AgentCoreMemoryRecordMapping"


class ReplicationStack(Stack):
    """Lambda consumer stack for AgentCore Memory DR replication."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        kinesis_stream_arn: str,
        primary_memory_id: str,
        secondary_memory_id: str,
        remote_region: str,  # Secondary region (us-west-2)
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Reference the existing Kinesis stream
        kinesis_stream = kinesis.Stream.from_stream_arn(
            self, "KinesisStream",
            stream_arn=kinesis_stream_arn
        )

        # SQS Dead Letter Queue for failed replication
        self.dlq = sqs.Queue(
            self, "ReplicationDLQ",
            queue_name="agentcore-replication-dlq-primary",
            retention_period=Duration.days(14),
            visibility_timeout=Duration.minutes(5),
            # Server-side encryption with the AWS managed KMS key (alias/aws/sqs)
            encryption=sqs.QueueEncryption.KMS_MANAGED,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # IAM Role for Lambda Replication Consumer
        self.replication_role = iam.Role(
            self, "ReplicationRole",
            role_name="agentcore-replication-role-primary",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ]
        )
        # Ensure IAM role is deleted on stack destroy
        self.replication_role.apply_removal_policy(RemovalPolicy.DESTROY)

        # Kinesis read permissions (same region)
        self.replication_role.add_to_policy(iam.PolicyStatement(
            sid="KinesisReadLocal",
            effect=iam.Effect.ALLOW,
            actions=[
                "kinesis:GetRecords",
                "kinesis:GetShardIterator",
                "kinesis:DescribeStream",
                "kinesis:DescribeStreamSummary",
                "kinesis:ListShards",
                "kinesis:ListStreams"
            ],
            resources=[kinesis_stream_arn]
        ))

        # DLQ write permissions
        self.replication_role.add_to_policy(iam.PolicyStatement(
            sid="DLQWrite",
            effect=iam.Effect.ALLOW,
            actions=["sqs:SendMessage"],
            resources=[self.dlq.queue_arn]
        ))

        # CROSS-REGION AgentCore Memory write permissions (to secondary region)
        self.replication_role.add_to_policy(iam.PolicyStatement(
            sid="RemoteAgentCoreMemory",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:BatchCreateMemoryRecords",
                "bedrock-agentcore:BatchUpdateMemoryRecords",
                "bedrock-agentcore:BatchDeleteMemoryRecords"
            ],
            resources=[f"arn:aws:bedrock-agentcore:{remote_region}:{self.account}:memory/*"]
        ))

        # DynamoDB Mapping Table permissions (both regions for Global Table)
        self.replication_role.add_to_policy(iam.PolicyStatement(
            sid="MappingTableAccess",
            effect=iam.Effect.ALLOW,
            actions=[
                "dynamodb:GetItem",
                "dynamodb:PutItem",
                "dynamodb:DeleteItem",
                "dynamodb:Query"
            ],
            resources=[
                f"arn:aws:dynamodb:{self.region}:{self.account}:table/{MAPPING_TABLE_NAME}",
                f"arn:aws:dynamodb:{remote_region}:{self.account}:table/{MAPPING_TABLE_NAME}"
            ]
        ))

        # Lambda function for replication (in primary region, pushes to secondary)
        lambda_code_path = os.path.join(os.path.dirname(__file__), "..", "lambda")
        
        # Explicit log group with retention. Avoids the CDK LogRetention helper,
        # whose role needs logs:PutRetentionPolicy on Resource "*".
        replication_log_group = logs.LogGroup(
            self, "ReplicationConsumerLogGroup",
            log_group_name="/aws/lambda/agentcore-replication-consumer-primary",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.replication_lambda = lambda_.Function(
            self, "ReplicationConsumer",
            function_name="agentcore-replication-consumer-primary",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.lambda_handler",
            code=lambda_.Code.from_asset(lambda_code_path),
            memory_size=256,
            timeout=Duration.seconds(60),
            role=self.replication_role,
            environment={
                # Source is local (primary)
                "LOCAL_REGION": self.region,
                "LOCAL_MEMORY_ID": primary_memory_id,
                # Target is remote (secondary)
                "REMOTE_REGION": remote_region,
                "REMOTE_MEMORY_ID": secondary_memory_id,
                "DLQ_URL": self.dlq.queue_url,
                "MAPPING_TABLE_NAME": MAPPING_TABLE_NAME
            },
            log_group=replication_log_group,
        )

        # Same-region Kinesis Event Source Mapping
        self.replication_lambda.add_event_source(
            event_sources.KinesisEventSource(
                kinesis_stream,
                starting_position=lambda_.StartingPosition.TRIM_HORIZON,
                batch_size=10,
                bisect_batch_on_error=True,
                retry_attempts=3,
                max_record_age=Duration.hours(1),
                on_failure=event_sources.SqsDlq(self.dlq)
            )
        )

        # CloudWatch Alarms
        # Lambda errors alarm
        cloudwatch.Alarm(
            self, "LambdaErrorAlarm",
            alarm_name="agentcore-replication-lambda-errors-primary",
            metric=self.replication_lambda.metric_errors(period=Duration.minutes(5)),
            threshold=0,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD
        )

        # DLQ depth alarm
        cloudwatch.Alarm(
            self, "DLQDepthAlarm",
            alarm_name="agentcore-replication-dlq-depth-primary",
            metric=self.dlq.metric_approximate_number_of_messages_visible(
                period=Duration.minutes(5)
            ),
            threshold=0,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD
        )

        # Outputs
        CfnOutput(
            self, "LambdaArn",
            value=self.replication_lambda.function_arn,
            description="Replication Lambda function ARN"
        )

        CfnOutput(
            self, "DLQUrl",
            value=self.dlq.queue_url,
            description="Dead Letter Queue URL"
        )

        CfnOutput(
            self, "DLQArn",
            value=self.dlq.queue_arn,
            description="Dead Letter Queue ARN"
        )
