# Copyright (c) 2026 Amazon.com and Affiliates.
# SPDX-License-Identifier: Apache-2.0

"""
Unit tests for the Memory Custom Resource handler (lambda/memory_cr_handler.py).

Tests cover:
- Create operation (new AgentCore Memory)
- Update operation (enable/update streaming)
- Delete operation (delete Memory)
- Wait for ACTIVE status
- Wait for deletion
- Error handling
"""

import os
import sys
import json
import pytest
from unittest.mock import MagicMock, patch

# Add lambda directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'lambda'))


TEST_STREAM_ARN = "arn:aws:kinesis:us-east-1:123456789:stream/test"
TEST_ROLE_ARN = "arn:aws:iam::123456789:role/streaming-role"


@pytest.fixture(autouse=True)
def stack_environment():
    """Environment variables the MemoryStack sets on the custom resource Lambda."""
    with patch.dict(os.environ, {
        "AWS_REGION": "us-east-1",
        "MEMORY_NAME": "test-memory",
        "ALLOWED_KINESIS_STREAM_ARN": TEST_STREAM_ARN,
        "ALLOWED_STREAMING_ROLE_ARN": TEST_ROLE_ARN,
    }):
        yield


def create_cfn_event(request_type, properties, physical_id=None):
    """Create a sample CloudFormation Custom Resource event."""
    event = {
        "RequestType": request_type,
        "ResourceProperties": properties,
        "StackId": "arn:aws:cloudformation:us-east-1:123456789:stack/test/guid",
        "RequestId": "test-request-id",
        "LogicalResourceId": "TestMemory"
    }
    if physical_id:
        event["PhysicalResourceId"] = physical_id
    return event


class TestMemoryCRHandler:
    """Tests for the Custom Resource handler."""
    
    def test_create_memory_success(self):
        """Test successful memory creation."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            # Mock create_memory response
            mock_agentcore.create_memory.return_value = {
                "memory": {
                    "id": "test-memory-id-123",
                    "status": "CREATING"
                }
            }
            
            # Mock get_memory to return ACTIVE
            mock_agentcore.get_memory.return_value = {
                "memory": {
                    "id": "test-memory-id-123",
                    "status": "ACTIVE"
                }
            }
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Create",
                properties={
                    "Region": "us-east-1",
                    "MemoryName": "test-memory",
                    "Description": "Test memory description",
                    "EventExpiryDuration": "30",
                    "StreamingEnabled": "false"
                }
            )
            
            result = memory_cr_handler.handler(event, None)
            
            assert result["PhysicalResourceId"] == "test-memory-id-123"
            assert result["Data"]["MemoryId"] == "test-memory-id-123"
            assert result["Data"]["MemoryName"] == "test-memory"
            assert result["Data"]["Region"] == "us-east-1"
            
            mock_agentcore.create_memory.assert_called_once_with(
                name="test-memory",
                description="Test memory description",
                eventExpiryDuration=30
            )
    
    def test_create_memory_with_streaming(self):
        """Test memory creation with streaming enabled."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            mock_agentcore.create_memory.return_value = {
                "memory": {"id": "test-memory-id-123", "status": "CREATING"}
            }
            mock_agentcore.get_memory.return_value = {
                "memory": {"id": "test-memory-id-123", "status": "ACTIVE"}
            }
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Create",
                properties={
                    "Region": "us-east-1",
                    "MemoryName": "test-memory",
                    "StreamingEnabled": "true",
                    "KinesisStreamArn": "arn:aws:kinesis:us-east-1:123456789:stream/test",
                    "StreamingRoleArn": "arn:aws:iam::123456789:role/streaming-role"
                }
            )
            
            result = memory_cr_handler.handler(event, None)
            
            assert result["Data"]["StreamingEnabled"] == "true"
            
            # Verify update_memory was called to enable streaming
            mock_agentcore.update_memory.assert_called_once()
            call_kwargs = mock_agentcore.update_memory.call_args.kwargs
            assert call_kwargs["memoryId"] == "test-memory-id-123"
            assert "streamDeliveryResources" in call_kwargs
    
    def test_update_memory_streaming(self):
        """Test updating memory streaming configuration."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Update",
                properties={
                    "Region": "us-east-1",
                    "MemoryName": "test-memory",
                    "StreamingEnabled": "true",
                    "KinesisStreamArn": "arn:aws:kinesis:us-east-1:123456789:stream/test",
                    "StreamingRoleArn": "arn:aws:iam::123456789:role/streaming-role"
                },
                physical_id="test-memory-existing1"
            )
            
            result = memory_cr_handler.handler(event, None)
            
            assert result["PhysicalResourceId"] == "test-memory-existing1"
            mock_agentcore.update_memory.assert_called_once()
    
    def test_delete_memory_success(self):
        """Test successful memory deletion."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            # Create a proper exception class
            class ResourceNotFoundException(Exception):
                pass
            
            mock_agentcore.exceptions.ResourceNotFoundException = ResourceNotFoundException
            
            # Simulate deletion completing
            mock_agentcore.get_memory.side_effect = [
                {"memory": {"status": "DELETING"}},
                ResourceNotFoundException("deleted")
            ]
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id="test-memory-todelete1"
            )
            
            result = memory_cr_handler.handler(event, None)
            
            assert result["PhysicalResourceId"] == "test-memory-todelete1"
            mock_agentcore.delete_memory.assert_called_once_with(memoryId="test-memory-todelete1")
    
    def test_delete_memory_already_deleted(self):
        """Test delete when memory already deleted."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            # Create a proper exception class
            class ResourceNotFoundException(Exception):
                pass
            
            mock_agentcore.exceptions.ResourceNotFoundException = ResourceNotFoundException
            mock_agentcore.delete_memory.side_effect = ResourceNotFoundException("not found")
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id="test-memory-gone1"
            )
            
            # Should not raise
            result = memory_cr_handler.handler(event, None)
            assert result["PhysicalResourceId"] == "test-memory-gone1"
    
    def test_delete_skips_failed_physical_id(self):
        """Test that delete skips resources that failed to create."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id="FAILED-create-error"
            )
            
            result = memory_cr_handler.handler(event, None)
            
            # Should skip deletion
            mock_agentcore.delete_memory.assert_not_called()
            assert result["PhysicalResourceId"] == "FAILED-create-error"
    
    def test_delete_skips_empty_physical_id(self):
        """Test that delete skips when no physical ID."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id=""
            )
            
            result = memory_cr_handler.handler(event, None)
            
            mock_agentcore.delete_memory.assert_not_called()


class TestScopeEnforcement:
    """A direct invocation with a crafted event must not reach other memories, regions, roles or streams."""

    def _load_handler(self):
        import importlib
        import memory_cr_handler
        importlib.reload(memory_cr_handler)
        return memory_cr_handler

    def test_delete_other_memory_is_skipped(self):
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id="victim_memory-abc123"
            )
            result = handler.handler(event, None)

            mock_agentcore.delete_memory.assert_not_called()
            assert result["PhysicalResourceId"] == "victim_memory-abc123"

    def test_delete_with_lookalike_prefix_is_skipped(self):
        """'test-memory2-x' must not match the 'test-memory-' prefix."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id="test-memory2-abc123"
            )
            handler.handler(event, None)
            mock_agentcore.delete_memory.assert_not_called()

    def test_update_other_memory_is_rejected(self):
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            event = create_cfn_event(
                request_type="Update",
                properties={
                    "Region": "us-east-1",
                    "MemoryName": "test-memory",
                    "StreamingEnabled": "true",
                    "KinesisStreamArn": TEST_STREAM_ARN,
                    "StreamingRoleArn": TEST_ROLE_ARN,
                },
                physical_id="victim_memory-abc123"
            )
            with pytest.raises(handler.ScopeViolation):
                handler.handler(event, None)
            mock_agentcore.update_memory.assert_not_called()

    def test_foreign_memory_name_is_rejected(self):
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "victim_memory"},
                physical_id="victim_memory-abc123"
            )
            with pytest.raises(handler.ScopeViolation):
                handler.handler(event, None)
            mock_agentcore.delete_memory.assert_not_called()

    def test_foreign_region_is_rejected(self):
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "eu-west-1", "MemoryName": "test-memory"},
                physical_id="test-memory-abc123"
            )
            with pytest.raises(handler.ScopeViolation):
                handler.handler(event, None)
            mock_agentcore.delete_memory.assert_not_called()

    @pytest.mark.parametrize("field,value", [
        ("KinesisStreamArn", "arn:aws:kinesis:us-east-1:999999999999:stream/attacker"),
        ("StreamingRoleArn", "arn:aws:iam::123456789:role/agentcore-other-role"),
    ])
    def test_foreign_stream_or_role_is_rejected(self, field, value):
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            properties = {
                "Region": "us-east-1",
                "MemoryName": "test-memory",
                "StreamingEnabled": "true",
                "KinesisStreamArn": TEST_STREAM_ARN,
                "StreamingRoleArn": TEST_ROLE_ARN,
            }
            properties[field] = value
            event = create_cfn_event("Update", properties, physical_id="test-memory-abc123")
            with pytest.raises(handler.ScopeViolation):
                handler.handler(event, None)
            mock_agentcore.update_memory.assert_not_called()

    def test_missing_memory_name_env_fails_closed(self):
        with patch('boto3.client') as mock_client, patch.dict(os.environ, {}, clear=False):
            os.environ.pop("MEMORY_NAME", None)
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            handler = self._load_handler()

            event = create_cfn_event(
                request_type="Delete",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"},
                physical_id="test-memory-abc123"
            )
            with pytest.raises(handler.ScopeViolation):
                handler.handler(event, None)
            mock_agentcore.delete_memory.assert_not_called()


class TestWaitForActive:
    """Tests for wait_for_active function."""
    
    def test_wait_for_active_immediate(self):
        """Test when memory is immediately active."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            mock_agentcore.get_memory.return_value = {
                "memory": {"id": "test-id", "status": "ACTIVE"}
            }
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            result = memory_cr_handler.wait_for_active(mock_agentcore, "test-id", max_attempts=5)
            
            assert result == "test-id"
            mock_agentcore.get_memory.assert_called_once()
    
    def test_wait_for_active_with_creating_status(self):
        """Test waiting through CREATING status."""
        with patch('boto3.client') as mock_client, \
             patch('time.sleep'):  # Skip actual sleep
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            # First call returns CREATING, second returns ACTIVE
            mock_agentcore.get_memory.side_effect = [
                {"memory": {"id": "test-id", "status": "CREATING"}},
                {"memory": {"id": "test-id", "status": "ACTIVE"}}
            ]
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            result = memory_cr_handler.wait_for_active(mock_agentcore, "test-id", max_attempts=5)
            
            assert result == "test-id"
            assert mock_agentcore.get_memory.call_count == 2
    
    def test_wait_for_active_failed_status(self):
        """Test failure when memory status is FAILED."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            mock_agentcore.get_memory.return_value = {
                "memory": {"id": "test-id", "status": "FAILED"}
            }
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            with pytest.raises(Exception) as exc_info:
                memory_cr_handler.wait_for_active(mock_agentcore, "test-id", max_attempts=5)
            
            assert "FAILED" in str(exc_info.value)
    
    def test_wait_for_active_timeout(self):
        """Test timeout when memory never becomes active."""
        with patch('boto3.client') as mock_client, \
             patch('time.sleep'):
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            # Always return CREATING
            mock_agentcore.get_memory.return_value = {
                "memory": {"id": "test-id", "status": "CREATING"}
            }
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            with pytest.raises(Exception) as exc_info:
                memory_cr_handler.wait_for_active(mock_agentcore, "test-id", max_attempts=3)
            
            assert "Timeout" in str(exc_info.value)


class TestWaitForDeleted:
    """Tests for wait_for_deleted function."""
    
    def test_wait_for_deleted_immediate(self):
        """Test when memory is immediately deleted."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            class ResourceNotFoundException(Exception):
                pass
            
            mock_agentcore.exceptions.ResourceNotFoundException = ResourceNotFoundException
            mock_agentcore.get_memory.side_effect = ResourceNotFoundException("not found")
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            # Should not raise
            memory_cr_handler.wait_for_deleted(mock_agentcore, "test-id", max_attempts=5)
    
    def test_wait_for_deleted_with_deleting_status(self):
        """Test waiting through DELETING status."""
        with patch('boto3.client') as mock_client, \
             patch('time.sleep'):
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            class ResourceNotFoundException(Exception):
                pass
            
            mock_agentcore.exceptions.ResourceNotFoundException = ResourceNotFoundException
            
            # First returns DELETING, then raises ResourceNotFoundException
            mock_agentcore.get_memory.side_effect = [
                {"memory": {"status": "DELETING"}},
                ResourceNotFoundException("deleted")
            ]
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            # Should not raise
            memory_cr_handler.wait_for_deleted(mock_agentcore, "test-id", max_attempts=5)
            
            assert mock_agentcore.get_memory.call_count == 2


class TestUnknownRequestType:
    """Tests for unknown request type handling."""
    
    def test_unknown_request_type_raises(self):
        """Test that unknown request type raises ValueError."""
        with patch('boto3.client'):
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            event = create_cfn_event(
                request_type="InvalidType",
                properties={"Region": "us-east-1", "MemoryName": "test-memory"}
            )
            
            with pytest.raises(ValueError) as exc_info:
                memory_cr_handler.handler(event, None)
            
            assert "Unknown RequestType" in str(exc_info.value)


class TestParseMemoryStrategies:
    """Tests for the _parse_memory_strategies helper function."""
    
    def test_parse_strategies_from_json_string(self):
        """Test parsing strategies from JSON string."""
        import importlib
        import memory_cr_handler
        importlib.reload(memory_cr_handler)
        
        strategies_json = json.dumps([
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
        ])
        
        result = memory_cr_handler._parse_memory_strategies(strategies_json)
        
        assert result is not None
        assert len(result) == 2
        
        # Check user preference strategy
        assert "userPreferenceMemoryStrategy" in result[0]
        assert result[0]["userPreferenceMemoryStrategy"]["name"] == "UserPreferenceExtractor"
        assert result[0]["userPreferenceMemoryStrategy"]["namespaceTemplates"] == ["/users/{actorId}/preferences/"]
        
        # Check semantic strategy
        assert "semanticMemoryStrategy" in result[1]
        assert result[1]["semanticMemoryStrategy"]["name"] == "SemanticFactExtractor"
        assert result[1]["semanticMemoryStrategy"]["namespaceTemplates"] == ["/actors/{actorId}/facts/"]
    
    def test_parse_strategies_from_list(self):
        """Test parsing strategies from list (already parsed)."""
        import importlib
        import memory_cr_handler
        importlib.reload(memory_cr_handler)
        
        strategies_list = [
            {
                "type": "userPreferenceMemoryStrategy",
                "name": "TestExtractor",
                "namespaceTemplates": ["/test/"]
            }
        ]
        
        result = memory_cr_handler._parse_memory_strategies(strategies_list)
        
        assert result is not None
        assert len(result) == 1
        assert "userPreferenceMemoryStrategy" in result[0]
    
    def test_parse_strategies_empty(self):
        """Test parsing empty strategies."""
        import importlib
        import memory_cr_handler
        importlib.reload(memory_cr_handler)
        
        # Empty string
        assert memory_cr_handler._parse_memory_strategies("") is None
        
        # None
        assert memory_cr_handler._parse_memory_strategies(None) is None
        
        # Empty list
        assert memory_cr_handler._parse_memory_strategies("[]") is None
    
    def test_parse_strategies_invalid_json(self):
        """Test parsing invalid JSON returns None."""
        import importlib
        import memory_cr_handler
        importlib.reload(memory_cr_handler)
        
        result = memory_cr_handler._parse_memory_strategies("not valid json")
        assert result is None
    
    def test_parse_strategies_missing_type(self):
        """Test parsing strategies with missing type field."""
        import importlib
        import memory_cr_handler
        importlib.reload(memory_cr_handler)
        
        # Strategy without 'type' field should be skipped
        strategies_json = json.dumps([
            {"name": "NoTypeStrategy", "namespaceTemplates": ["/test/"]}
        ])
        
        result = memory_cr_handler._parse_memory_strategies(strategies_json)
        
        # Should return None since no valid strategies
        assert result is None
    
    def test_create_memory_with_strategies(self):
        """Test memory creation with strategies configured."""
        with patch('boto3.client') as mock_client:
            mock_agentcore = MagicMock()
            mock_client.return_value = mock_agentcore
            
            mock_agentcore.create_memory.return_value = {
                "memory": {"id": "test-memory-id-123", "status": "CREATING"}
            }
            mock_agentcore.get_memory.return_value = {
                "memory": {"id": "test-memory-id-123", "status": "ACTIVE"}
            }
            
            import importlib
            import memory_cr_handler
            importlib.reload(memory_cr_handler)
            
            strategies_json = json.dumps([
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
            ])
            
            event = create_cfn_event(
                request_type="Create",
                properties={
                    "Region": "us-east-1",
                    "MemoryName": "test-memory",
                    "Description": "Test memory with strategies",
                    "EventExpiryDuration": "30",
                    "StreamingEnabled": "false",
                    "MemoryStrategies": strategies_json
                }
            )
            
            result = memory_cr_handler.handler(event, None)
            
            assert result["PhysicalResourceId"] == "test-memory-id-123"
            
            # Verify create_memory was called with memoryStrategies
            mock_agentcore.create_memory.assert_called_once()
            call_kwargs = mock_agentcore.create_memory.call_args.kwargs
            
            assert "memoryStrategies" in call_kwargs
            assert len(call_kwargs["memoryStrategies"]) == 2
            
            # Verify strategy format for API
            strategies = call_kwargs["memoryStrategies"]
            assert "userPreferenceMemoryStrategy" in strategies[0]
            assert "semanticMemoryStrategy" in strategies[1]
