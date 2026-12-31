# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Unit tests for the replication Lambda handler (lambda/handler.py).

Tests cover:
- CREATE event handling (MemoryRecordCreated)
- UPDATE event handling (MemoryRecordUpdated)  
- DELETE event handling (MemoryRecordDeleted)
- Loop prevention (replicated/ namespace prefix)
- Error handling and DLQ routing
- DynamoDB mapping operations
"""

import base64
import json
import os
import sys
import pytest
from unittest.mock import MagicMock, patch
from botocore.exceptions import ClientError

# Add lambda directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda'))


@pytest.fixture
def handler_module():
    """Import handler module with mocked boto3 clients."""
    # Set environment variables before import
    os.environ["REMOTE_REGION"] = "us-west-2"
    os.environ["REMOTE_MEMORY_ID"] = "test-remote-memory-id"
    os.environ["LOCAL_REGION"] = "us-east-1"
    os.environ["LOCAL_MEMORY_ID"] = "test-local-memory-id"
    os.environ["DLQ_URL"] = "https://sqs.us-east-1.amazonaws.com/123456789/test-dlq"
    os.environ["MAPPING_TABLE_NAME"] = "test-mapping-table"
    
    with patch('boto3.client') as mock_client, \
         patch('boto3.resource') as mock_resource:
        
        # Mock bedrock-agentcore client
        mock_agentcore = MagicMock()
        mock_agentcore.batch_create_memory_records.return_value = {
            "successfulRecords": [{"memoryRecordId": "mem-target-12345"}],
            "failedRecords": []
        }
        mock_agentcore.batch_update_memory_records.return_value = {
            "successfulRecords": [{"memoryRecordId": "mem-target-12345"}],
            "failedRecords": []
        }
        mock_agentcore.batch_delete_memory_records.return_value = {
            "successfulRecords": [{"memoryRecordId": "mem-target-12345"}],
            "failedRecords": []
        }
        
        # Mock SQS client
        mock_sqs = MagicMock()
        mock_sqs.send_message.return_value = {"MessageId": "test-msg-id"}
        
        # Mock DynamoDB resource and table
        mock_dynamodb = MagicMock()
        mock_table = MagicMock()
        mock_dynamodb.Table.return_value = mock_table
        
        def client_factory(service_name, **kwargs):
            if service_name == "bedrock-agentcore":
                return mock_agentcore
            elif service_name == "sqs":
                return mock_sqs
            return MagicMock()
        
        def resource_factory(service_name, **kwargs):
            if service_name == "dynamodb":
                return mock_dynamodb
            return MagicMock()
        
        mock_client.side_effect = client_factory
        mock_resource.side_effect = resource_factory
        
        # Import the module
        import importlib
        import handler as handler_mod
        importlib.reload(handler_mod)
        
        # Return module and mocks
        yield {
            "module": handler_mod,
            "agentcore": mock_agentcore,
            "sqs": mock_sqs,
            "dynamodb": mock_dynamodb,
            "table": mock_table
        }


def create_kinesis_event(event_type, record_id, content="Test content", namespaces=None):
    """Create a sample Kinesis event for testing."""
    payload = {
        "memoryStreamEvent": {
            "eventType": event_type,
            "memoryRecordId": record_id,
            "memoryRecordText": content,
            "namespaces": namespaces or ["test-namespace"],
            "eventTime": "2026-09-21T10:00:00Z",
            "actorId": "test-actor-123"
        }
    }
    
    encoded_data = base64.b64encode(json.dumps(payload).encode()).decode()
    
    return {
        "Records": [{
            "kinesis": {
                "data": encoded_data,
                "sequenceNumber": "12345"
            },
            "eventSource": "aws:kinesis"
        }]
    }


class TestLambdaHandler:
    """Tests for the main lambda_handler function."""
    
    def test_create_event_success(self, handler_module):
        """Test successful CREATE event processing."""
        module = handler_module["module"]
        mock_agentcore = handler_module["agentcore"]
        mock_table = handler_module["table"]
        
        event = create_kinesis_event(
            event_type="MemoryRecordCreated",
            record_id="mem-source-12345",
            content="Test memory content",
            namespaces=["test-namespace"]
        )
        
        result = module.lambda_handler(event, None)
        
        assert result["statusCode"] == 200
        assert result["stats"]["created"] == 1
        
        # Verify batch_create was called
        mock_agentcore.batch_create_memory_records.assert_called_once()
        
        # Verify mapping was written
        mock_table.put_item.assert_called_once()
    
    def test_update_event_success(self, handler_module):
        """Test successful UPDATE event processing with mapping lookup."""
        module = handler_module["module"]
        mock_agentcore = handler_module["agentcore"]
        mock_table = handler_module["table"]
        
        # Mock mapping lookup to return target ID
        mock_table.get_item.return_value = {
            "Item": {
                "source_record_id": "mem-source-12345",
                "target_record_id": "mem-target-67890"
            }
        }
        
        event = create_kinesis_event(
            event_type="MemoryRecordUpdated",
            record_id="mem-source-12345",
            content="Updated content",
            namespaces=["test-namespace"]
        )
        
        result = module.lambda_handler(event, None)
        
        assert result["statusCode"] == 200
        assert result["stats"]["updated"] == 1
        
        # Verify batch_update was called with target ID
        mock_agentcore.batch_update_memory_records.assert_called_once()
        call_args = mock_agentcore.batch_update_memory_records.call_args
        assert call_args.kwargs["records"][0]["memoryRecordId"] == "mem-target-67890"
    
    def test_delete_event_success(self, handler_module):
        """Test successful DELETE event processing with mapping cleanup."""
        module = handler_module["module"]
        mock_agentcore = handler_module["agentcore"]
        mock_table = handler_module["table"]
        
        # Mock mapping lookup
        mock_table.get_item.return_value = {
            "Item": {
                "source_record_id": "mem-source-12345",
                "target_record_id": "mem-target-67890"
            }
        }
        
        event = create_kinesis_event(
            event_type="MemoryRecordDeleted",
            record_id="mem-source-12345",
            namespaces=["test-namespace"]
        )
        
        result = module.lambda_handler(event, None)
        
        assert result["statusCode"] == 200
        assert result["stats"]["deleted"] == 1
        
        # Verify delete was called
        mock_agentcore.batch_delete_memory_records.assert_called_once()
        
        # Verify mapping was deleted
        mock_table.delete_item.assert_called_once()
    
    def test_loop_prevention_skips_replicated_namespace(self, handler_module):
        """Test that events with replicated/ namespace prefix are skipped."""
        module = handler_module["module"]
        mock_agentcore = handler_module["agentcore"]
        
        # Event with replicated/ prefix should be skipped
        event = create_kinesis_event(
            event_type="MemoryRecordCreated",
            record_id="mem-source-12345",
            content="Replicated content",
            namespaces=["replicated/test-namespace"]
        )
        
        result = module.lambda_handler(event, None)
        
        assert result["statusCode"] == 200
        assert result["stats"]["skipped"] == 1
        assert result["stats"]["created"] == 0
        
        # Verify no API calls were made
        mock_agentcore.batch_create_memory_records.assert_not_called()
    
    def test_update_without_mapping_sends_to_dlq(self, handler_module):
        """Test that UPDATE without mapping sends event to DLQ."""
        module = handler_module["module"]
        mock_table = handler_module["table"]
        mock_sqs = handler_module["sqs"]
        
        # No mapping found
        mock_table.get_item.return_value = {}
        
        event = create_kinesis_event(
            event_type="MemoryRecordUpdated",
            record_id="mem-unknown-12345",
            content="Updated content"
        )
        
        result = module.lambda_handler(event, None)
        
        # Should not crash, but send to DLQ
        assert result["statusCode"] == 200
        mock_sqs.send_message.assert_called_once()
    
    def test_skip_streaming_enabled_event(self, handler_module):
        """Test that StreamingEnabled events are skipped."""
        module = handler_module["module"]
        mock_agentcore = handler_module["agentcore"]
        
        payload = {
            "memoryStreamEvent": {
                "eventType": "StreamingEnabled",
                "memoryId": "test-memory"
            }
        }
        encoded_data = base64.b64encode(json.dumps(payload).encode()).decode()
        
        event = {
            "Records": [{
                "kinesis": {
                    "data": encoded_data,
                    "sequenceNumber": "12345"
                }
            }]
        }
        
        result = module.lambda_handler(event, None)
        
        assert result["stats"]["skipped"] == 1
    
    def test_malformed_record_sends_to_dlq(self, handler_module):
        """Test that malformed records are sent to DLQ."""
        module = handler_module["module"]
        mock_sqs = handler_module["sqs"]
        
        # Invalid base64 data
        event = {
            "Records": [{
                "kinesis": {
                    "data": "not-valid-base64!!!",
                    "sequenceNumber": "12345"
                }
            }]
        }
        
        result = module.lambda_handler(event, None)
        
        assert result["stats"]["errors"] == 1
        mock_sqs.send_message.assert_called_once()


class TestIsReplicated:
    """Tests for the _is_replicated helper function."""
    
    def test_detects_replicated_prefix(self, handler_module):
        """Test detection of replicated/ prefix."""
        module = handler_module["module"]
        
        # Should detect replicated prefix
        event = {"namespaces": ["replicated/test-namespace"]}
        assert module._is_replicated(event) is True
        
        # Should not flag non-replicated namespace
        event = {"namespaces": ["test-namespace"]}
        assert module._is_replicated(event) is False
        
        # Should handle empty namespaces
        event = {"namespaces": []}
        assert module._is_replicated(event) is False
        
        # Should handle missing namespaces
        event = {}
        assert module._is_replicated(event) is False


class TestStrategyNamespaces:
    """Tests for strategy namespace handling."""
    
    def test_is_strategy_namespace_user_preference(self, handler_module):
        """Test detection of user preference strategy namespace."""
        module = handler_module["module"]
        
        # User preference namespace patterns
        assert module._is_strategy_namespace("/users/actor123/preferences/") is True
        assert module._is_strategy_namespace("/users/user456/preferences/theme") is True
        assert module._is_strategy_namespace("/users/test/preferences/communication") is True
    
    def test_is_strategy_namespace_semantic(self, handler_module):
        """Test detection of semantic strategy namespace."""
        module = handler_module["module"]
        
        # Semantic namespace patterns
        assert module._is_strategy_namespace("/actors/agent007/facts/") is True
        assert module._is_strategy_namespace("/actors/bot123/facts/project") is True
        assert module._is_strategy_namespace("/actors/assistant/facts/knowledge") is True
    
    def test_is_strategy_namespace_regular(self, handler_module):
        """Test that regular namespaces are not flagged as strategy namespaces."""
        module = handler_module["module"]
        
        # Regular namespaces should not be detected as strategy
        assert module._is_strategy_namespace("test-namespace") is False
        assert module._is_strategy_namespace("dr-test/laptop_preferences") is False
        assert module._is_strategy_namespace("my/custom/namespace") is False
        assert module._is_strategy_namespace("") is False
        assert module._is_strategy_namespace(None) is False
    
    def test_transform_namespaces_regular(self, handler_module):
        """Test namespace transformation for regular namespaces."""
        module = handler_module["module"]
        
        # Regular namespace transformation
        result = module._transform_namespaces_for_replication(["test-namespace"])
        assert result == ["replicated/test-namespace"]
        
        # Multiple namespaces
        result = module._transform_namespaces_for_replication(["ns1", "ns2"])
        assert result == ["replicated/ns1", "replicated/ns2"]
        
        # Empty namespaces
        result = module._transform_namespaces_for_replication([])
        assert result == ["replicated/default"]
        
        # None namespaces
        result = module._transform_namespaces_for_replication(None)
        assert result == ["replicated/default"]
    
    def test_transform_namespaces_strategy(self, handler_module):
        """Test namespace transformation for strategy namespaces."""
        module = handler_module["module"]
        
        # User preference strategy namespace (has leading slash)
        result = module._transform_namespaces_for_replication(["/users/actor123/preferences/"])
        assert result == ["replicated/users/actor123/preferences/"]
        
        # Semantic strategy namespace (has leading slash)
        result = module._transform_namespaces_for_replication(["/actors/agent007/facts/"])
        assert result == ["replicated/actors/agent007/facts/"]
        
        # Mixed namespaces
        result = module._transform_namespaces_for_replication([
            "/users/user1/preferences/",
            "regular-namespace"
        ])
        assert result == [
            "replicated/users/user1/preferences/",
            "replicated/regular-namespace"
        ]
    
    def test_create_event_with_strategy_namespace(self, handler_module):
        """Test CREATE event processing with strategy namespace."""
        module = handler_module["module"]
        mock_agentcore = handler_module["agentcore"]
        mock_table = handler_module["table"]
        
        # Create event with user preference strategy namespace
        event = create_kinesis_event(
            event_type="MemoryRecordCreated",
            record_id="mem-strategy-12345",
            content="User prefers dark mode theme",
            namespaces=["/users/testuser/preferences/theme"]
        )
        
        result = module.lambda_handler(event, None)
        
        assert result["statusCode"] == 200
        assert result["stats"]["created"] == 1
        
        # Verify batch_create was called with transformed namespace
        mock_agentcore.batch_create_memory_records.assert_called_once()
        call_args = mock_agentcore.batch_create_memory_records.call_args
        records = call_args.kwargs["records"]
        assert records[0]["namespaces"] == ["replicated/users/testuser/preferences/theme"]
        
        # Verify mapping was written with is_strategy_record flag
        mock_table.put_item.assert_called_once()
        call_args = mock_table.put_item.call_args
        item = call_args.kwargs["Item"]
        assert item["is_strategy_record"] is True
        assert item["source_namespace"] == "/users/testuser/preferences/theme"
        assert item["target_namespace"] == "replicated/users/testuser/preferences/theme"


class TestMappingOperations:
    """Tests for DynamoDB mapping operations."""
    
    def test_write_mapping_success(self, handler_module):
        """Test successful mapping write."""
        module = handler_module["module"]
        mock_table = handler_module["table"]
        
        stream_event = {
            "actorId": "test-actor",
            "eventTime": "2026-09-21T10:00:00Z"
        }
        
        module._write_mapping(
            source_record_id="mem-source-123",
            target_record_id="mem-target-456",
            source_namespace="test-ns",
            target_namespace="replicated/test-ns",
            stream_event=stream_event
        )
        
        mock_table.put_item.assert_called_once()
        call_args = mock_table.put_item.call_args
        item = call_args.kwargs["Item"]
        
        assert item["source_record_id"] == "mem-source-123"
        assert item["target_record_id"] == "mem-target-456"
        assert item["source_namespace"] == "test-ns"
        assert item["target_namespace"] == "replicated/test-ns"
    
    def test_write_mapping_idempotent(self, handler_module):
        """Test that duplicate mapping writes are idempotent."""
        module = handler_module["module"]
        mock_table = handler_module["table"]
        
        # Simulate ConditionalCheckFailedException (item already exists)
        mock_table.put_item.side_effect = ClientError(
            {"Error": {"Code": "ConditionalCheckFailedException"}},
            "PutItem"
        )
        
        # Should not raise
        module._write_mapping(
            source_record_id="mem-source-123",
            target_record_id="mem-target-456",
            source_namespace="test-ns",
            target_namespace="replicated/test-ns",
            stream_event={}
        )
    
    def test_get_target_record_id_found(self, handler_module):
        """Test successful mapping lookup."""
        module = handler_module["module"]
        mock_table = handler_module["table"]
        
        mock_table.get_item.return_value = {
            "Item": {"target_record_id": "mem-target-789"}
        }
        
        result = module._get_target_record_id("mem-source-123")
        
        assert result == "mem-target-789"
    
    def test_get_target_record_id_not_found(self, handler_module):
        """Test mapping lookup when not found."""
        module = handler_module["module"]
        mock_table = handler_module["table"]
        
        mock_table.get_item.return_value = {}
        
        result = module._get_target_record_id("mem-unknown")
        
        assert result is None
    
    def test_delete_mapping_success(self, handler_module):
        """Test successful mapping deletion."""
        module = handler_module["module"]
        mock_table = handler_module["table"]
        
        module._delete_mapping("mem-source-123")
        
        mock_table.delete_item.assert_called_once()
        call_args = mock_table.delete_item.call_args
        assert call_args.kwargs["Key"]["source_record_id"] == "mem-source-123"
