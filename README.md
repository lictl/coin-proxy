# coin-proxy

A small, self-healing load balancer for blockchain node APIs, written in Go.
Put it in front of a list of public and private RPC providers. It sends each
call to the best upstream that can serve it, works around rate limits and
outages, and learns which upstream supports which method.

Supported chain families:

| kind      | Protocols                                   | Height probe     | Identity check                          |
|-----------|---------------------------------------------|------------------|-----------------------------------------|
| `evm`     | JSON-RPC 2.0 (single + batch)               | `eth_blockNumber`| `eth_chainId` == `chain_id`             |
| `solana`  | JSON-RPC 2.0 (single + batch)               | `getSlot`        | `getGenesisHash` == `genesis_hash`      |
| `bitcoin` | Bitcoin Core JSON-RPC 1.0/2.0, Esplora REST | `getblockcount` / `GET /blocks/tip/height` | `getblockchaininfo.chain` == `network` |

Any EVM-compatible chain works (Ethereum, Base, Arbitrum, BSC, Polygon…).

## Features

- **Editable upstream list.** Upstreams are defined in YAML. The file is
  watched and reloaded live (also on `SIGHUP` or `POST /admin/reload`), and
  upstreams can be added, removed, disabled or reset through the admin API.
  An upstream whose settings did not change keeps its learned state.
- **Capability detection.**
  - Protocol: `protocol: auto` tries JSON-RPC, then the chain's REST health
    path, so a Bitcoin Core node and an Esplora API can sit in one list.
  - Batch support: probed with a two-call batch and re-learned from traffic.
    Batches go to a batch-capable upstream in one request. Otherwise they
    are split and the calls run in parallel.
  - Methods: a `method not found`-style answer (code `-32601`, or messages
    such as "method not whitelisted" or "not available on your plan") marks
    the method unsupported on that upstream for `unsupported_ttl`. The call
    is retried elsewhere. Some optional methods (`debug_*`, `trace_*`,
    `txpool_*`, …) are probed up front.
  - Data availability: pruned / non-archive / no-`txindex` answers
    ("missing trie node", "Use -txindex", Solana `-32011`…) are retried on
    another upstream without penalising the node.
  - Static rules: `methods.allow` / `methods.deny` with `prefix_*`
    wildcards.
- **Load balancing.** Upstreams are grouped by `priority` (lower first, for
  example private nodes before public ones). Within a group the proxy picks
  by weighted random on a score made from `weight`, latency (EWMA), error
  rate and in-flight requests. Upstreams lagging more than `max_block_lag`
  behind the best head are skipped.
- **Rate limits, adaptive.** Each upstream has a token bucket. On `429` or a
  quota error the upstream cools down (`Retry-After` honoured, otherwise
  exponential backoff), and its rate is halved. Without a configured limit,
  a limit is learned from the request rate seen when the 429 arrived. The
  rate then climbs back (AIMD). When the preferred tier runs out of tokens,
  traffic spills over to the next tier.
- **Self-healing.** After `failure_threshold` consecutive failures (transport
  errors, 5xx, garbage, auth errors) the circuit opens with exponential
  backoff (2s to 5m). A background health probe or a single half-open trial
  request closes it again. Wrong-chain upstreams are excluded and re-checked
  every 10 minutes.
- **Retries.** Each call is tried on up to `max_attempts` different
  upstreams. Ordinary JSON-RPC errors (reverts, invalid params, nonce too
  low) are answers, not failures, and are returned as-is.
- **Operations.** Prometheus metrics, a JSON status page, optional client API
  keys, CORS, and credentials redacted in every status and log output.

## Quick start

```bash
go install github.com/lictl/coin-proxy/cmd/coin-proxy@latest
cp config.example.yaml config.yaml
coin-proxy -config config.yaml
```

```bash
curl -s localhost:8545/eth -d '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}'
curl -s localhost:8545/sol -d '{"jsonrpc":"2.0","id":1,"method":"getSlot"}'
curl -s localhost:8545/btc -d '{"jsonrpc":"1.0","id":1,"method":"getblockcount","params":[]}'
curl -s localhost:8545/btc/rest/blocks/tip/height
curl -s localhost:9545/admin/status
```

With Docker:

```bash
docker build -t coin-proxy .
docker run -p 8545:8545 -v $PWD/config.yaml:/etc/coin-proxy/config.yaml coin-proxy
```

## Endpoints

Public listener (`server.listen`, default `:8545`):

| Method | Path                     | Description                                        |
|--------|--------------------------|----------------------------------------------------|
| POST   | `/{chain}`               | JSON-RPC, single call or batch                     |
| any    | `/{chain}/rest/{path…}`  | REST passthrough to `protocol: rest` upstreams     |
| GET    | `/healthz`               | liveness and healthy upstream count per chain      |

Admin listener (`admin.listen`, default `127.0.0.1:9545`, optional bearer
`admin.token`):

| Method | Path                                                | Description                       |
|--------|-----------------------------------------------------|-----------------------------------|
| GET    | `/metrics`                                          | Prometheus metrics                |
| GET    | `/admin/status`                                     | live state of every upstream      |
| GET    | `/admin/config`                                     | active config (secrets redacted)  |
| POST   | `/admin/reload`                                     | reload the config file            |
| POST   | `/admin/chains/{chain}/upstreams`                   | add or replace an upstream (JSON or YAML body) |
| DELETE | `/admin/chains/{chain}/upstreams/{name}`            | remove an upstream                |
| POST   | `/admin/chains/{chain}/upstreams/{name}/{action}`   | `enable`, `disable` or `reset`    |

```bash
curl -s -XPOST localhost:9545/admin/chains/eth/upstreams \
  -d '{"name":"ankr","url":"https://rpc.ankr.com/eth","priority":1,"rate_limit":{"rps":10}}'
```

Admin API edits live in memory only. The next file reload replaces them, so
edit the file for changes you want to keep. Listener addresses are read at
startup only.

## Configuration

See [config.example.yaml](config.example.yaml) for a complete example.
`${VAR}` in the file is replaced with the environment variable, which keeps
API keys out of the file.

Upstream options:

| Key             | Default | Meaning |
|-----------------|---------|---------|
| `name`, `url`   | –       | required; `http://user:pass@host` works for Bitcoin Core |
| `protocol`      | `auto`  | `auto`, `jsonrpc` or `rest` |
| `priority`      | `0`     | lower tiers are used first |
| `weight`        | `1`     | relative share inside a tier |
| `rate_limit`    | none    | `{rps, burst}`; without it the limit is learned from 429s |
| `batch`         | `auto`  | `auto`, `true` or `false` |
| `max_batch`     | `100`   | larger client batches are split |
| `methods`       | –       | `{allow: [...], deny: [...]}`, `prefix_*` wildcards |
| `headers`       | –       | extra request headers (e.g. API keys) |
| `timeout`       | `upstream_timeout` | per-request timeout |
| `health_path`   | chain default | REST health path |
| `probe_methods` | `true`  | probe optional methods at startup and every `unsupported_ttl` |
| `disabled`      | `false` | start disabled |

Chain options: `name` (URL path), `kind` (`evm`, `solana` or `bitcoin`),
`chain_id` / `genesis_hash` / `network` (identity checks), `max_block_lag`
(defaults: evm 5, solana 50, bitcoin 1), `max_attempts`.

## Errors returned by the proxy

| Code     | Meaning |
|----------|---------|
| `-32050` | no healthy upstream could serve the call |
| `-32005` | every usable upstream is rate limited and the queue wait ran out |
| `-32700` / `-32600` | parse error / invalid request |

When every upstream answered with an error (for example the method is
unsupported everywhere), the last upstream's answer is returned unchanged.

## Development

```bash
make test    # unit tests with the race detector
make lint    # golangci-lint (pinned version, see .golangci.yml)
make vuln    # govulncheck
make e2e     # Docker end-to-end suite
```

The e2e suite (`e2e/`) starts a Docker Compose stack:

- real `anvil` nodes (two on chain 31337, one on the wrong chain);
- a regtest `bitcoind` with `txindex`, reached through a basic-auth URL;
- synthetic Solana nodes, one of them on the wrong genesis;
- a fault-injection upstream (`e2e/chaosnode`) that can be switched to fail,
  hang, return 429, reject batches or hide methods at runtime;
- the coin-proxy image built from this repository.

The tests cover failover and self-healing, timeouts, 429 cooldowns,
rate-limit spillover between tiers, learning unsupported methods, batch
fallback, wrong-chain exclusion, stopping and restarting a node container,
a Bitcoin wallet flow (mine, send, confirm), hot reload (including a
broken file), the admin API, credential redaction and metrics. Set
`E2E_KEEP=1` to leave the stack running for inspection.

## Similar projects

These were reviewed before building coin-proxy. Pick one of them if it fits
better:

| Project | Language | Chains | Notes |
|---------|----------|--------|-------|
| [drpcorg/nodecore](https://github.com/drpcorg/nodecore) | Go | many, from dRPC's chain specs | the most complete Go option: scoring, hedging, caching, quorum. Heavier, tied to the dRPC spec format |
| [drpcorg/dshackle](https://github.com/drpcorg/dshackle) | Kotlin/JVM | EVM, Bitcoin, others | mature fault-tolerant balancer, gRPC API |
| [erpc/erpc](https://github.com/erpc/erpc) | Go | EVM only | strong caching, failover, rate-limit budgets |
| [ethereum-optimism/infra `proxyd`](https://github.com/ethereum-optimism/infra/tree/main/proxyd) | Go | EVM only | method allow-lists, consensus-aware routing |
| [BinaryArchaism/rpcgate](https://github.com/BinaryArchaism/rpcgate) | Go | EVM only | lightweight |

coin-proxy aims to be one small, dependency-light binary that treats
Bitcoin (JSON-RPC **and** Esplora REST), Solana and EVM equally, and learns
upstream capabilities at runtime instead of relying on a central spec.

## Not yet supported

- WebSocket subscriptions (`eth_subscribe`, Solana `*Subscribe`)
- Response caching and request hedging
- Persisting admin API edits back to the config file

## License

MIT
