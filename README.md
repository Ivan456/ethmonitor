# Ethereum Monitor Microservice

A simple Golang microservice that monitors the Ethereum blockchain for transactions involving a list of user addresses.

---

## Features

* Connects directly to Ethereum via JSON-RPC (no 3rd-party APIs like Etherscan)
* Monitors blocks in real-time
* Detects transactions involving tracked addresses
* Outputs transaction details:

  * `userId`
  * `from`
  * `to`
  * `amount`
  * `hash`
  * `blockNumber`
* Handles retry logic for temporary RPC failures
* Supports multiple workers (default 2)
* Logs all transactions (mandatory)

---

## Environment Variables & Defaults

| Variable           | Default                                 | Description                                      |
| ------------------ | --------------------------------------- | ------------------------------------------------ |
| `RPC_URL`          | `https://mainnet.infura.io/v3/YOUR_KEY` | Ethereum JSON-RPC URL                            |
| `USERS_FILE`       | `users.json`                            | Path to JSON file containing users and addresses |
| `START_BLOCK`      | `0`                                     | Block number to start monitoring from            |
| `WORKERS`          | `2`                                     | Number of concurrent workers                     |
| `POLL_INTERVAL_MS` | `2000`                                  | Polling interval in milliseconds                 |
| `MAX_RETRIES`      | `5`                                     | Maximum retries for fetching a block             |

---

## Users File Example

`users.json`:

```json
[
  {"userId": "user1", "address": "0x1234..."},
  {"userId": "user2", "address": "0xabcd..."}
]
```

---

## Running the Service

```go
func main() {
    cfg := ethmonitor.LoadConfig()
    client, err := ethmonitor.NewClient(cfg)
    if err != nil {
        log.Fatal(err)
    }
    ctx := context.Background()
    client.Run(ctx, cfg.StartBlock)
}
```

Logs are printed to stdout by default.

---

## Retry & Edge Cases

* **RPC Failures**: Retries each block up to `MAX_RETRIES` with exponential backoff.
* **Block Reorganization (Reorgs)**: Not fully implemented but can be handled by:

  1. Storing last `N` blocks
  2. Comparing block hashes before finalizing transactions
  3. Reprocessing blocks if a fork is detected
* **Interruptible Instances**: `dispatcher` listens to `ctx.Done()` for graceful shutdown.

---

## Output Example

```text
User user1 sent tx 0xabc123 amount 1000000000000000000 (block 12345678)
User user2 received tx 0xabc123 amount 1000000000000000000 (block 12345678)
```

---

## Mermaid Diagram

```mermaid
flowchart TD
    A[Start Service] --> B[Load Config & Users]
    B --> C[Connect to Ethereum RPC]
    C --> D[Dispatcher: poll latest block]
    D -->|New Block| E[Send block number to Worker]
    E --> F[Worker fetches block & retries on failure]
    F --> G[Process transactions]
    G --> H{Transaction involves user?}
    H -->|Yes| I[Output: userId, from, to, amount, hash, blockNumber]
    H -->|No| J[Ignore]
    F --> K{Max retries reached?}
    K -->|Yes| L[Log error]
    K -->|No| F
    D -->|No new block| D
    subgraph Edge Cases
        F
        K
        M[Block Reorg: reprocess last N blocks]
    end
```

---

---

## Forward Logs to Kafka or Other Message Brokers

The service itself does **not include Kafka integration**, but you can forward logs externally.
This keeps the service simple while allowing flexible integration with Kafka or any other log-based system.

---

### 1. Use a Log Forwarder (Recommended)

A **log forwarder/agent** is the most reliable way to ship logs to Kafka in production.
Common choices:

* **Fluent Bit** (lightweight, widely used in Kubernetes and cloud)
* **Filebeat** (Elastic Stack integration)
* **Vector** (modern Rust-based log pipeline)

#### Example: Fluent Bit → Kafka

```ini
[INPUT]
    Name    tail
    Path    /var/log/ethmonitor.log
    Parser  json

[OUTPUT]
    Name        kafka
    Match       *
    Brokers     localhost:9092
    Topics      eth-transactions
```

Advantages:

* Robust buffering & retrying (prevents log loss if Kafka is down)
* Can enrich logs with metadata (host, timestamp, etc.)
* Supports multiple outputs (e.g., Kafka + Elasticsearch + S3)

---

### 2. Pipe stdout directly to Kafka (Simpler, less reliable)

If your service logs to `stdout`, you can forward logs with tools like **kafkacat** or Kafka’s built-in CLI producer.

```bash
./ethmonitor | kafkacat -P -b localhost:9092 -t eth-transactions
```

or using Kafka CLI:

```bash
./ethmonitor | kafka-console-producer --broker-list localhost:9092 --topic eth-transactions
```

Advantages:

* Zero configuration
* Works for quick testing or local setups

Limitations:

* No buffering or retries (logs may be lost if Kafka is unavailable)
* Not recommended for production workloads

---

