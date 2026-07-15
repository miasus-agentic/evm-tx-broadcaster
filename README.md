# evm-tx-broadcaster

Parallel multi-RPC EVM transaction broadcaster. Sends signed transactions to multiple RPC endpoints simultaneously, returns the first successful response.

## Why

Single-RPC submission is a latency bottleneck for:
- MEV/searcher bots competing on speed
- Arbitrage execution where seconds matter
- High-frequency on-chain operations
- DApps that need reliable tx submission despite RPC outages

By broadcasting to N RPCs in parallel, you get `latency = min(all RPCs)` instead of `latency = avg(one RPC)`.

## Install

```bash
pip install -r requirements.txt
```

## CLI Usage

### Health check all RPCs
```bash
python cli.py health
python cli.py health --rpc https://eth.llamarpc.com https://rpc.ankr.com/eth
```

### Get gas prices from all endpoints
```bash
python cli.py gas
```

### Get pending nonce
```bash
python cli.py nonce 0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045
```

### Broadcast a signed transaction
```bash
python cli.py broadcast 0x02f87...signed_tx_hex
python cli.py broadcast 0x02f87... --wait-receipt
python cli.py broadcast 0x02f87... --rpc https://rpc1.com https://rpc2.com --timeout 15
```

## Python API

```python
import asyncio
from broadcaster import TxBroadcaster

async def main():
    rpcs = [
        "https://eth.llamarpc.com",
        "https://rpc.ankr.com/eth",
        "https://eth.drpc.org",
        "https://cloudflare-eth.com",
    ]

    broadcaster = TxBroadcaster(rpcs, timeout=10.0)

    # Health check
    health = await broadcaster.health_check()
    for h in health:
        print(f"{h['name']}: {h['status']} ({h.get('latency_ms', '?')}ms)")

    # Broadcast
    result = await broadcaster.broadcast("0x02f87...", wait_receipt=True)
    print(f"Tx: {result.tx_hash}")
    print(f"Winner: {result.rpc_used} ({result.latency_ms}ms)")
    print(f"Block: {result.block_number}")

    await broadcaster.close()

asyncio.run(main())
```

## Environment Variables

| Variable | Description |
|---|---|
| `ETH_RPC_URLS` | Comma-separated RPC URLs (fallback if `--rpc` not used) |

## Architecture

```
┌─────────────┐
│  Raw Tx Hex  │
└──────┬──────┘
       │
       ▼
┌──────────────────┐
│   TxBroadcaster   │
│                    │
│  ┌───┐ ┌───┐ ┌───┐│
│  │RPC│ │RPC│ │RPC││  ← concurrent broadcast
│  │ 1 │ │ 2 │ │ 3 ││
│  └─┬─┘ └─┬─┘ └─┬─┘│
│    │      │      │  │
│    ▼      ▼      ▼  │
│  first success wins │
└──────────┬──────────┘
           │
           ▼
    ┌──────────────┐
    │ BroadcastResult│
    │  tx_hash       │
    │  rpc_used      │
    │  latency_ms    │
    │  block_number  │
    └──────────────┘
```

1. Client sends signed raw tx to broadcaster
2. Broadcaster fires `eth_sendRawTransaction` to all RPCs concurrently via `asyncio`
3. First successful response wins — remaining requests cancelled
4. Optional: polls winning RPC for transaction receipt
5. Returns `BroadcastResult` with tx hash, winning RPC, latency, and any errors

## Default RPCs

When no `--rpc` flag or `ETH_RPC_URLS` env var is set:
- `https://eth.llamarpc.com`
- `https://rpc.ankr.com/eth`
- `https://eth.drpc.org`
- `https://cloudflare-eth.com`

## Run Tests

```bash
python -m pytest tests/ -v
```

## License

MIT
