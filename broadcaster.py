#!/usr/bin/env python3
"""
EVM Transaction Broadcaster
Broadcasts signed transactions to multiple RPC endpoints in parallel.
Returns the first successful response for minimum latency.
"""

import asyncio
import json
import sys
import time
from dataclasses import dataclass, field
from typing import Optional

import aiohttp


@dataclass
class RPCNode:
    url: str
    name: str = ""
    chain_id: int = 0
    latency_ms: float = 0
    failures: int = 0
    last_error: str = ""

    def __post_init__(self):
        if not self.name:
            self.name = self.url.split("//")[1].split("/")[0][:40]


@dataclass
class BroadcastResult:
    tx_hash: str
    rpc_used: str
    latency_ms: float
    block_number: Optional[int] = None
    attempts: int = 0
    errors: dict = field(default_factory=dict)


class TxBroadcaster:
    """Broadcasts raw signed transactions to multiple EVM RPC endpoints."""

    def __init__(self, rpc_urls: list[str], timeout: float = 10.0):
        self.timeout = timeout
        self.nodes = [RPCNode(url=url) for url in rpc_urls]
        self._session: Optional[aiohttp.ClientSession] = None

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout)
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    def _make_rpc_payload(self, method: str, params: list) -> str:
        return json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        })

    async def _send_rpc(self, node: RPCNode, method: str, params: list) -> dict:
        session = await self._get_session()
        payload = self._make_rpc_payload(method, params)
        start = time.monotonic()

        async with session.post(
            node.url,
            data=payload,
            headers={"Content-Type": "application/json"},
        ) as resp:
            elapsed = (time.monotonic() - start) * 1000
            node.latency_ms = elapsed
            data = await resp.json()

            if "error" in data:
                raise RPCError(
                    code=data["error"].get("code", -1),
                    message=data["error"].get("message", "Unknown error"),
                    data=data["error"].get("data"),
                )
            return data

    async def _send_raw_tx(self, node: RPCNode, raw_tx: str) -> str:
        result = await self._send_rpc(node, "eth_sendRawTransaction", [raw_tx])
        return result["result"]

    async def _get_tx_receipt(self, node: RPCNode, tx_hash: str) -> Optional[dict]:
        try:
            result = await self._send_rpc(node, "eth_getTransactionReceipt", [tx_hash])
            return result.get("result")
        except Exception:
            return None

    async def _send_raw_tx_first_success(self, raw_tx: str) -> tuple[str, RPCNode]:
        """Send to all RPCs in parallel, return first success."""
        errors = {}

        async def try_node(node: RPCNode):
            try:
                tx_hash = await self._send_raw_tx(node, raw_tx)
                return tx_hash, node
            except Exception as e:
                node.failures += 1
                node.last_error = str(e)
                errors[node.name] = str(e)
                return None

        tasks = [asyncio.create_task(try_node(node)) for node in self.nodes]
        try:
            for coro in asyncio.as_completed(tasks):
                result = await coro
                if result is not None:
                    # Cancel remaining tasks
                    for t in tasks:
                        if not t.done():
                            t.cancel()
                    return result
            raise BroadcastError(f"All {len(self.nodes)} RPCs failed", errors=errors)
        finally:
            for t in tasks:
                if not t.done():
                    t.cancel()

    async def broadcast(self, raw_tx: str, wait_receipt: bool = False) -> BroadcastResult:
        """
        Broadcast a signed transaction to all configured RPCs.
        Returns the first successful tx hash.
        """
        start = time.monotonic()
        tx_hash, winning_node = await self._send_raw_tx_first_success(raw_tx)
        elapsed = (time.monotonic() - start) * 1000

        result = BroadcastResult(
            tx_hash=tx_hash,
            rpc_used=winning_node.name,
            latency_ms=round(elapsed, 2),
            attempts=len(self.nodes),
            errors={n.name: n.last_error for n in self.nodes if n.last_error},
        )

        if wait_receipt:
            receipt = await self._wait_for_receipt(tx_hash, winning_node)
            if receipt:
                result.block_number = int(receipt.get("blockNumber", "0x0"), 16)

        return result

    async def _wait_for_receipt(
        self, tx_hash: str, preferred_node: RPCNode, max_wait: float = 60.0
    ) -> Optional[dict]:
        """Poll for transaction receipt."""
        deadline = time.monotonic() + max_wait
        poll_interval = 0.5

        while time.monotonic() < deadline:
            receipt = await self._get_tx_receipt(preferred_node, tx_hash)
            if receipt:
                return receipt
            await asyncio.sleep(poll_interval)
            poll_interval = min(poll_interval * 1.5, 3.0)
        return None

    async def health_check(self) -> list[dict]:
        """Check health of all configured RPC endpoints."""
        results = []

        async def check_node(node: RPCNode) -> dict:
            try:
                start = time.monotonic()
                result = await self._send_rpc(node, "eth_blockNumber", [])
                latency = (time.monotonic() - start) * 1000
                block = int(result["result"], 16)

                # Get chain ID
                chain_result = await self._send_rpc(node, "eth_chainId", [])
                chain_id = int(chain_result["result"], 16)

                node.chain_id = chain_id
                node.latency_ms = round(latency, 2)

                return {
                    "name": node.name,
                    "url": node.url,
                    "status": "ok",
                    "block": block,
                    "chain_id": chain_id,
                    "latency_ms": round(latency, 2),
                }
            except Exception as e:
                node.failures += 1
                return {
                    "name": node.name,
                    "url": node.url,
                    "status": "error",
                    "error": str(e),
                }

        tasks = [check_node(node) for node in self.nodes]
        results = await asyncio.gather(*tasks)
        return list(results)

    async def get_pending_nonce(self, address: str, rpc_url: Optional[str] = None) -> int:
        """Get pending transaction count (including mempool txs)."""
        node = self.nodes[0] if not rpc_url else RPCNode(url=rpc_url)
        result = await self._send_rpc(
            node, "eth_getTransactionCount", [address, "pending"]
        )
        return int(result["result"], 16)

    async def estimate_gas(self, tx: dict, rpc_url: Optional[str] = None) -> int:
        """Estimate gas for a transaction."""
        node = self.nodes[0] if not rpc_url else RPCNode(url=rpc_url)
        result = await self._send_rpc(node, "eth_estimateGas", [tx])
        return int(result["result"], 16)

    async def get_gas_price(self) -> list[dict]:
        """Get gas prices from all endpoints."""
        results = []

        async def fetch_price(node: RPCNode) -> dict:
            try:
                result = await self._send_rpc(node, "eth_gasPrice", [])
                price_gwei = int(result["result"], 16) / 1e9
                return {"rpc": node.name, "gas_price_gwei": round(price_gwei, 4)}
            except Exception as e:
                return {"rpc": node.name, "error": str(e)}

        tasks = [fetch_price(node) for node in self.nodes]
        results = await asyncio.gather(*tasks)
        return list(results)


class RPCError(Exception):
    def __init__(self, code: int, message: str, data=None):
        self.code = code
        self.message = message
        self.data = data
        super().__init__(f"RPC Error {code}: {message}")


class BroadcastError(Exception):
    def __init__(self, message: str, errors: dict = None):
        self.errors = errors or {}
        super().__init__(message)
