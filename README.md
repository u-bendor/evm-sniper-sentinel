# evm-sniper-sentinel


[![CI](https://github.com/u-bendor/evm-sniper-sentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/u-bendor/evm-sniper-sentinel/actions/workflows/ci.yml)

High-concurrency, asynchronous EVM on-chain event monitor featuring automatic multi-RPC circuit-breaker failover, bounded block-range pagination, and real-time Telegram webhook alerting.

## Architecture

```text
+-------------------+       +------------------------+       +--------------------+

|  EVM RPC Pool     | <---> |  FailoverRPCClient     | ----> |  Block Cursor &    |
| (Infura/Alchemy/  |       | (Latency Ranking +     |       |  eth_getLogs Engine|
|  Public Nodes)    |       |  Exponential Backoff)  |       +---------+----------+
+-------------------+       +------------------------+                 |
                                                                       v
                                                             +--------------------+

                                                             |  Alert Dispatcher  |
                                                             | (Telegram / DryRun)|
                                                             +--------------------+
```

## Key Engineering Highlights

* **Zero Single-Point-of-Failure RPC Routing:** Tracks per-node response latency and applies exponential cooldown backoff upon HTTP 429/5xx errors.
* **Deterministic Block Cursor:** Prevents missed logs during chain reorganizations or temporary network stalls via bounded `fromBlock -> toBlock` windowing.
* **Production Containerization:** Ships with a minimal `python:3.12-slim` Docker image and `docker-compose.yml`.

## Quickstart

```bash
cp .env.example .env
python3 -m unittest discover -s tests
docker compose up -d --build
```
