#!/usr/bin/env python3
"""
CLI for EVM Transaction Broadcaster.
Usage:
    python cli.py broadcast <raw_tx_hex> [--rpc URL ...] [--wait-receipt]
    python cli.py health [--rpc URL ...]
    python cli.py gas [--rpc URL ...]
    python cli.py nonce <address> [--rpc URL]
"""

import argparse
import asyncio
import json
import os
import sys

from broadcaster import TxBroadcaster


DEFAULT_RPCS = [
    "https://eth.llamarpc.com",
    "https://rpc.ankr.com/eth",
    "https://eth.drpc.org",
    "https://cloudflare-eth.com",
]


def get_rpc_urls(args_rpc: list[str] | None) -> list[str]:
    """Resolve RPC URLs from args, env, or defaults."""
    if args_rpc:
        return args_rpc

    env_rpc = os.environ.get("ETH_RPC_URLS", "")
    if env_rpc:
        return [u.strip() for u in env_rpc.split(",") if u.strip()]

    return DEFAULT_RPCS


def print_json(data):
    print(json.dumps(data, indent=2))


async def cmd_broadcast(args):
    rpcs = get_rpc_urls(args.rpc)
    broadcaster = TxBroadcaster(rpcs, timeout=args.timeout)

    try:
        result = await broadcaster.broadcast(
            args.raw_tx, wait_receipt=args.wait_receipt
        )
        output = {
            "tx_hash": result.tx_hash,
            "rpc_used": result.rpc_used,
            "latency_ms": result.latency_ms,
            "attempts": result.attempts,
        }
        if result.block_number is not None:
            output["block_number"] = result.block_number
        if result.errors:
            output["errors"] = result.errors
        print_json(output)
    except Exception as e:
        print_json({"error": str(e)})
        sys.exit(1)
    finally:
        await broadcaster.close()


async def cmd_health(args):
    rpcs = get_rpc_urls(args.rpc)
    broadcaster = TxBroadcaster(rpcs, timeout=args.timeout)

    try:
        results = await broadcaster.health_check()
        # Sort by latency (healthy first)
        results.sort(key=lambda r: (r["status"] != "ok", r.get("latency_ms", 999)))
        print_json(results)
    finally:
        await broadcaster.close()


async def cmd_gas(args):
    rpcs = get_rpc_urls(args.rpc)
    broadcaster = TxBroadcaster(rpcs, timeout=args.timeout)

    try:
        results = await broadcaster.get_gas_price()
        print_json(results)
    finally:
        await broadcaster.close()


async def cmd_nonce(args):
    rpcs = get_rpc_urls(args.rpc)
    broadcaster = TxBroadcaster(rpcs, timeout=args.timeout)

    try:
        nonce = await broadcaster.get_pending_nonce(args.address, rpc_url=args.rpc[0] if args.rpc else None)
        print_json({"address": args.address, "pending_nonce": nonce})
    finally:
        await broadcaster.close()


def main():
    parser = argparse.ArgumentParser(
        description="EVM Transaction Broadcaster — parallel multi-RPC tx submission"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # broadcast
    p_broadcast = sub.add_parser("broadcast", help="Broadcast signed raw transaction")
    p_broadcast.add_argument("raw_tx", help="Signed raw transaction hex (0x...)")
    p_broadcast.add_argument("--rpc", nargs="+", help="RPC endpoint URLs")
    p_broadcast.add_argument("--timeout", type=float, default=10.0, help="Request timeout in seconds")
    p_broadcast.add_argument("--wait-receipt", action="store_true", help="Wait for tx receipt")

    # health
    p_health = sub.add_parser("health", help="Check RPC endpoint health")
    p_health.add_argument("--rpc", nargs="+", help="RPC endpoint URLs")
    p_health.add_argument("--timeout", type=float, default=10.0)

    # gas
    p_gas = sub.add_parser("gas", help="Get gas prices from all RPCs")
    p_gas.add_argument("--rpc", nargs="+", help="RPC endpoint URLs")
    p_gas.add_argument("--timeout", type=float, default=10.0)

    # nonce
    p_nonce = sub.add_parser("nonce", help="Get pending nonce for address")
    p_nonce.add_argument("address", help="Ethereum address (0x...)")
    p_nonce.add_argument("--rpc", nargs="+", help="RPC endpoint URLs")
    p_nonce.add_argument("--timeout", type=float, default=10.0)

    args = parser.parse_args()

    cmd_map = {
        "broadcast": cmd_broadcast,
        "health": cmd_health,
        "gas": cmd_gas,
        "nonce": cmd_nonce,
    }

    asyncio.run(cmd_map[args.command](args))


if __name__ == "__main__":
    main()
