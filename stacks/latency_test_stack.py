# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Latency Test Stack for AgentCore Memory DR

Deploys Lambda functions for in-region latency testing:

- Primary Region (us-east-1):
  - Lambda function for direct memory retrieval testing
  - Tests baseline latency without mapping layer

- Secondary Region (us-west-2):
  - Lambda function for mapping + retrieval testing
  - Simulates DR failover scenario
  - Measures both DynamoDB lookup and memory retrieval latency

These Lambda functions run co-located with their respective Memory resources,
providing accurate latency measurements that exclude network latency from
a developer's local machine.
"""

from aws_cdk import (
    Stack,
    Duration,
    CfnOutput,
    RemovalPolicy,
    aws_lambda as lambda_,
    aws_iam as iam,
    aws_logs as logs,
)
from constructs import Construct
import os


class LatencyTestStack(Stack):
    """
    Deploys Lambda functions for latency testing in each region.
    """

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        env_name: str,  # "primary" or "secondary"
        memory_id: str,  # Memory ID for this region
        mapping_table_name: str = None,  # Only needed for secondary
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.env_name = env_name
        self.is_primary = env_name == "primary"

        # Lambda code path
        lambda_code_path = os.path.join(os.path.dirname(__file__), "..", "lambda")

        # =======================================================================
        # IAM Role for Lambda
        # =======================================================================
        self.lambda_role = iam.Role(
            self, "LatencyTestLambdaRole",
            role_name=f"agentcore-latency-test-role-{env_name}",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ]
        )
        self.lambda_role.apply_removal_policy(RemovalPolicy.DESTROY)

        # AgentCore Memory read permissions
        self.lambda_role.add_to_policy(iam.PolicyStatement(
            sid="AgentCoreMemoryRead",
            effect=iam.Effect.ALLOW,
            actions=[
                "bedrock-agentcore:GetMemory",
                "bedrock-agentcore:GetMemoryRecord",
                "bedrock-agentcore:ListMemoryRecords",
            ],
            resources=[f"arn:aws:bedrock-agentcore:{self.region}:{self.account}:memory/*"]
        ))

        # DynamoDB permissions (for secondary region - mapping table lookup)
        if not self.is_primary and mapping_table_name:
            self.lambda_role.add_to_policy(iam.PolicyStatement(
                sid="DynamoDBMappingTableRead",
                effect=iam.Effect.ALLOW,
                actions=[
                    "dynamodb:GetItem",
                    "dynamodb:Query",
                    "dynamodb:Scan",
                ],
                resources=[
                    f"arn:aws:dynamodb:{self.region}:{self.account}:table/{mapping_table_name}",
                    f"arn:aws:dynamodb:{self.region}:{self.account}:table/{mapping_table_name}/index/*",
                ]
            ))

        # =======================================================================
        # Lambda Function
        # =======================================================================
        handler_file = "latency_test_primary" if self.is_primary else "latency_test_secondary"
        
        # Explicit log group with retention. Avoids the CDK LogRetention helper,
        # whose role needs logs:PutRetentionPolicy on Resource "*".
        latency_log_group = logs.LogGroup(
            self, "LatencyTestFunctionLogGroup",
            log_group_name=f"/aws/lambda/agentcore-latency-test-{env_name}",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )

        self.latency_test_lambda = lambda_.Function(
            self, "LatencyTestFunction",
            function_name=f"agentcore-latency-test-{env_name}",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler=f"{handler_file}.handler",
            code=lambda_.Code.from_asset(lambda_code_path),
            memory_size=256,
            timeout=Duration.minutes(5),  # Allow for multiple iterations
            role=self.lambda_role,
            environment={
                "MEMORY_ID": memory_id,
                "ENV_NAME": env_name,
                **({"MAPPING_TABLE_NAME": mapping_table_name} if mapping_table_name else {})
            },
            log_group=latency_log_group,
        )

        # =======================================================================
        # Outputs
        # =======================================================================
        CfnOutput(
            self, "LatencyTestFunctionName",
            value=self.latency_test_lambda.function_name,
            description=f"Latency test Lambda function name ({env_name})"
        )

        CfnOutput(
            self, "LatencyTestFunctionArn",
            value=self.latency_test_lambda.function_arn,
            description=f"Latency test Lambda function ARN ({env_name})"
        )

        CfnOutput(
            self, "LatencyTestRegion",
            value=self.region,
            description=f"Region for latency test Lambda ({env_name})"
        )
