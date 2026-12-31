# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Memory Stack for AgentCore Memory DR

Creates AgentCore Memory resources using Custom Resources:
- Primary Memory (us-east-1): Streaming ENABLED with Kinesis delivery
- Secondary Memory (us-west-2): Streaming DISABLED (DR standby)

Both memories are configured with long-term memory strategies:
- UserPreferenceMemoryStrategy: Extracts user preferences from conversations
- SemanticMemoryStrategy: Extracts factual information and context

Custom Resources handle:
- Memory creation via bedrock-agentcore-control API
- Memory strategies configuration
- Streaming configuration for primary memory
- Cleanup on stack deletion
"""

from aws_cdk import (
    Stack,
    Duration,
    CfnOutput,
    CustomResource,
    RemovalPolicy,
    custom_resources as cr,
    aws_lambda as lambda_,
    aws_iam as iam,
    aws_logs as logs,
)
from constructs import Construct
import json
import os


# Default memory strategies configuration
DEFAULT_MEMORY_STRATEGIES = [
    {
        "type": "userPreferenceMemoryStrategy",
        "name": "UserPreferenceExtractor",
        "namespaceTemplates": ["/users/{actorId}/preferences/"]
    },
    {
        "type": "semanticMemoryStrategy",
        "name": "SemanticFactExtractor",
        "namespaceTemplates": ["/actors/{actorId}/facts/"]
    }
]


class MemoryStack(Stack):
    """Creates AgentCore Memory resources via Custom Resources."""

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        env_name: str,  # "primary" or "secondary"
        kinesis_stream_arn: str = None,  # Only for primary
        streaming_role_arn: str = None,  # Only for primary
        memory_strategies: list = None,  # Optional custom strategies
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.env_name = env_name
        self.is_primary = env_name == "primary"
        self.memory_strategies = memory_strategies or DEFAULT_MEMORY_STRATEGIES

        # IAM Role for Custom Resource Lambda
        self.cr_role = iam.Role(
            self, "MemoryCustomResourceRole",
            role_name=f"agentcore-memory-cr-role-{env_name}",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ]
        )
        # Ensure IAM role is deleted on stack destroy
        self.cr_role.apply_removal_policy(RemovalPolicy.DESTROY)

        memory_name = f"dr_memory_{env_name}"

        # CreateMemory and ListMemories do not support resource-level permissions
        # (see the Service Authorization Reference for bedrock-agentcore), so they
        # require Resource "*". Limit them to this stack's region.
        self.cr_role.add_to_policy(iam.PolicyStatement(
            sid="AgentCoreMemoryCreateList",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:CreateMemory",
                "bedrock-agentcore:ListMemories",
            ],
            resources=["*"],
            conditions={"StringEquals": {"aws:RequestedRegion": self.region}},
        ))

        # Get/Update/Delete only on this stack's memory. Memory IDs have the
        # form "<memory name>-<suffix>", so this excludes every other memory.
        self.cr_role.add_to_policy(iam.PolicyStatement(
            sid="AgentCoreMemoryManageOwn",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:GetMemory",
                "bedrock-agentcore:UpdateMemory",
                "bedrock-agentcore:DeleteMemory",
            ],
            resources=[
                f"arn:aws:bedrock-agentcore:{self.region}:{self.account}:memory/{memory_name}-*"
            ],
        ))

        streaming_configured = bool(self.is_primary and kinesis_stream_arn and streaming_role_arn)

        # PassRole only for the streaming role, and only to AgentCore.
        # The secondary memory has no streaming, so it gets no PassRole at all.
        if streaming_configured:
            self.cr_role.add_to_policy(iam.PolicyStatement(
                sid="PassStreamingRoleToAgentCore",
                effect=iam.Effect.ALLOW,
                actions=["iam:PassRole"],
                resources=[streaming_role_arn],
                conditions={
                    "StringEquals": {"iam:PassedToService": "bedrock-agentcore.amazonaws.com"}
                },
            ))

        # The handler refuses to act on anything other than these values, so a
        # direct invocation with a crafted event cannot target other memories,
        # roles or streams.
        cr_environment = {"MEMORY_NAME": memory_name}
        if streaming_configured:
            cr_environment["ALLOWED_KINESIS_STREAM_ARN"] = kinesis_stream_arn
            cr_environment["ALLOWED_STREAMING_ROLE_ARN"] = streaming_role_arn

        # Custom Resource Lambda
        lambda_code_path = os.path.join(os.path.dirname(__file__), "..", "lambda")
        
        # Explicit log groups with retention. Avoids the CDK LogRetention helper,
        # whose role needs logs:PutRetentionPolicy on Resource "*".
        cr_log_group = logs.LogGroup(
            self, "MemoryCustomResourceHandlerLogGroup",
            log_group_name=f"/aws/lambda/agentcore-memory-cr-handler-{env_name}",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )
        provider_log_group = logs.LogGroup(
            self, "MemoryProviderLogGroup",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.cr_lambda = lambda_.Function(
            self, "MemoryCustomResourceHandler",
            function_name=f"agentcore-memory-cr-handler-{env_name}",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="memory_cr_handler.handler",
            code=lambda_.Code.from_asset(lambda_code_path),
            memory_size=256,
            timeout=Duration.minutes(10),
            role=self.cr_role,
            log_group=cr_log_group,
            environment=cr_environment,
        )

        # Custom Resource Provider
        self.cr_provider = cr.Provider(
            self, "MemoryProvider",
            on_event_handler=self.cr_lambda,
            log_group=provider_log_group,
        )

        # Build properties for Custom Resource
        memory_props = {
            "MemoryName": memory_name,
            "Description": f"AgentCore Memory for DR replication ({self.region})",
            "EventExpiryDuration": 30,
            "Region": self.region,
            "MemoryStrategies": json.dumps(self.memory_strategies),
        }

        # Add streaming configuration for primary only
        if streaming_configured:
            memory_props["StreamingEnabled"] = "true"
            memory_props["KinesisStreamArn"] = kinesis_stream_arn
            memory_props["StreamingRoleArn"] = streaming_role_arn

        # Create Memory Custom Resource
        self.memory_resource = CustomResource(
            self, "MemoryResource",
            service_token=self.cr_provider.service_token,
            properties=memory_props,
        )

        # Extract memory ID from Custom Resource
        self.memory_id = self.memory_resource.get_att_string("MemoryId")

        # Outputs
        CfnOutput(
            self, "MemoryId",
            value=self.memory_id,
            description=f"AgentCore Memory ID ({env_name})"
        )

        CfnOutput(
            self, "MemoryName",
            value=f"dr_memory_{env_name}",
            description=f"AgentCore Memory Name ({env_name})"
        )
