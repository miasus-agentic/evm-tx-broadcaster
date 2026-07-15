"""
Tests for EVM Transaction Broadcaster.
Run: python -m pytest tests/ -v
"""

import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from broadcaster import (
    BroadcastError,
    BroadcastResult,
    RPCError,
    RPCNode,
    TxBroadcaster,
)


class TestRPCNode(unittest.TestCase):
    def test_default_name(self):
        node = RPCNode(url="https://eth.llamarpc.com")
        assert node.name == "eth.llamarpc.com"

    def test_custom_name(self):
        node = RPCNode(url="https://rpc.example.com", name="Primary")
        assert node.name == "Primary"

    def test_truncated_name(self):
        long = "a" * 100 + ".com"
        node = RPCNode(url=f"https://{long}")
        assert len(node.name) <= 40


class TestTxBroadcaster(unittest.TestCase):
    def setUp(self):
        self.rpcs = [
            "https://rpc1.example.com",
            "https://rpc2.example.com",
        ]
        self.broadcaster = TxBroadcaster(self.rpcs)

    def test_init(self):
        assert len(self.broadcaster.nodes) == 2
        assert self.broadcaster.timeout == 10.0

    def test_make_rpc_payload(self):
        payload = json.loads(
            self.broadcaster._make_rpc_payload("eth_blockNumber", [])
        )
        assert payload["jsonrpc"] == "2.0"
        assert payload["method"] == "eth_blockNumber"
        assert payload["params"] == []

    def test_custom_timeout(self):
        b = TxBroadcaster(self.rpcs, timeout=30.0)
        assert b.timeout == 30.0


class TestRPCError(unittest.TestCase):
    def test_error_message(self):
        err = RPCError(code=-32000, message="insufficient funds")
        assert "insufficient funds" in str(err)
        assert err.code == -32000

    def test_error_with_data(self):
        err = RPCError(code=-32602, message="Invalid params", data={"hint": "bad"})
        assert err.data == {"hint": "bad"}


class TestBroadcastResult(unittest.TestCase):
    def test_result_fields(self):
        r = BroadcastResult(
            tx_hash="0xabc",
            rpc_used="node1",
            latency_ms=150.5,
            block_number=12345,
            attempts=3,
        )
        assert r.tx_hash == "0xabc"
        assert r.block_number == 12345


class TestBroadcastError(unittest.TestCase):
    def test_error_with_details(self):
        err = BroadcastError(
            "All RPCs failed",
            errors={"rpc1": "timeout", "rpc2": "500"},
        )
        assert err.errors["rpc1"] == "timeout"


class TestAsyncBroadcast(unittest.TestCase):
    """Test async broadcast logic with mocked HTTP."""

    def test_health_check_no_crash(self):
        """Health check should handle empty RPC list gracefully."""
        b = TxBroadcaster([])
        results = asyncio.run(b.health_check())
        assert results == []


if __name__ == "__main__":
    unittest.main()
