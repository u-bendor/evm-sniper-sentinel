import asyncio
import logging
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import aiohttp
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("sentinel")


@dataclass
class RPCNode:
    url: str
    failures: int = 0
    last_latency_ms: float = 0.0
    cooldown_until: float = 0.0


class FailoverRPCClient:
    """Async JSON-RPC client with latency tracking and circuit-breaker failover."""

    def __init__(self, urls: List[str], timeout_sec: float = 4.0):
        self.nodes = [RPCNode(url=u.strip()) for u in urls if u.strip()]
        if not self.nodes:
            raise ValueError("At least one valid RPC endpoint must be configured.")
        self.timeout = aiohttp.ClientTimeout(total=timeout_sec)

    def _active_nodes(self) -> List[RPCNode]:
        now = time.monotonic()
        healthy = [n for n in self.nodes if n.cooldown_until <= now]
        return sorted(healthy or self.nodes, key=lambda n: (n.failures, n.last_latency_ms))

    async def call(self, session: aiohttp.ClientSession, method: str, params: List[Any]) -> Any:
        payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        last_err: Optional[Exception] = None

        for node in self._active_nodes():
            t0 = time.monotonic()
            try:
                async with session.post(node.url, json=payload, timeout=self.timeout) as resp:
                    resp.raise_for_status()
                    data = await resp.json()
                    if "error" in data:
                        raise RuntimeError(f"RPC Error: {data['error']}")
                    node.last_latency_ms = (time.monotonic() - t0) * 1000
                    node.failures = 0
                    return data["result"]
            except Exception as exc:
                node.failures += 1
                node.cooldown_until = time.monotonic() + min(30.0, 2.0 ** node.failures)
                last_err = exc
                logger.warning("Node %s failed (%d): %s", node.url, node.failures, exc)

        raise RuntimeError(f"All RPC nodes exhausted. Last error: {last_err}")


async def dispatch_alert(session: aiohttp.ClientSession, text: str) -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        logger.info("[ALERT-DRYRUN] %s", text)
        return

    url = f"https://telegram.org{token}/sendMessage"
    try:
        async with session.post(url, json={"chat_id": chat_id, "text": text, "parse_mode": "Markdown"}) as r:
            r.raise_for_status()
    except Exception as exc:
        logger.error("Failed to dispatch Telegram alert: %s", exc)


async def monitor_loop() -> None:
    rpc_urls = os.getenv("RPC_ENDPOINTS", "").split(",")
    target_contract = os.getenv("TARGET_CONTRACT", "").strip()
    event_topic = os.getenv("EVENT_TOPIC", "").strip()
    poll_interval = float(os.getenv("POLL_INTERVAL_SEC", "2.0"))

    client = FailoverRPCClient(rpc_urls)
    last_processed_block: Optional[int] = None

    async with aiohttp.ClientSession() as session:
        logger.info("Sentinel initialized | contract=%s | nodes=%d", target_contract, len(client.nodes))
        while True:
            try:
                latest_hex = await client.call(session, "eth_blockNumber", [])
                latest_block = int(latest_hex, 16)

                if last_processed_block is None:
                    last_processed_block = latest_block - 1

                if latest_block > last_processed_block:
                    from_block = last_processed_block + 1
                    # Cap block range per query to avoid RPC payload limits
                    to_block = min(latest_block, from_block + 20)

                    logs: List[Dict[str, Any]] = await client.call(
                        session,
                        "eth_getLogs",
                        [{
                            "fromBlock": hex(from_block),
                            "toBlock": hex(to_block),
                            "address": target_contract,
                            "topics": [event_topic] if event_topic else [],
                        }],
                    )

                    if logs:
                        msg = (
                            f"*EVM Sentinel Triggered*\n"
                            f"Blocks: `{from_block} -> {to_block}`\n"
                            f"Matched Logs: `{len(logs)}`\n"
                            f"Latest Tx: `{logs[-1].get('transactionHash')}`"
                        )
                        await dispatch_alert(session, msg)

                    last_processed_block = to_block
            except Exception as exc:
                logger.error("Polling cycle error: %s", exc)

            await asyncio.sleep(poll_interval)


if __name__ == "__main__":
    try:
        asyncio.run(monitor_loop())
    except KeyboardInterrupt:
        logger.info("Sentinel stopped gracefully.")
