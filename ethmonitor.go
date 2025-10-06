// Copyright 2025 Ivan Vodzich
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.


package ethmonitor

import (
    "context"
    "encoding/json"
    "errors"
    "fmt"
    "log"
    "math/big"
    "os"
    "strconv"
    "sync"
    "time"

    "github.com/ethereum/go-ethereum/common"
    "github.com/ethereum/go-ethereum/core/types"
    "github.com/ethereum/go-ethereum/ethclient"
)

type Config struct {
    RPCURL       string
    UsersFile    string
    StartBlock   uint64
    Workers      int
    PollInterval time.Duration
    MaxRetries   int
}

func LoadConfig() *Config {
    return &Config{
        RPCURL:       getEnv("RPC_URL", "https://mainnet.infura.io/v3/YOUR_KEY"),
        UsersFile:    getEnv("USERS_FILE", "users.json"),
        StartBlock:   getUintEnv("START_BLOCK", 0),
        Workers:      getIntEnv("WORKERS", 2),
        PollInterval: getDurationEnv("POLL_INTERVAL_MS", 2000) * time.Millisecond,
        MaxRetries:   getIntEnv("MAX_RETRIES", 5),
    }
}

func getEnv(key, fallback string) string {
    if val := os.Getenv(key); val != "" {
        return val
    }
    return fallback
}
func getIntEnv(key string, fallback int) int {
    if val := os.Getenv(key); val != "" {
        if v, err := strconv.Atoi(val); err == nil {
            return v
        }
    }
    return fallback
}
func getUintEnv(key string, fallback uint64) uint64 {
    if val := os.Getenv(key); val != "" {
        if v, err := strconv.ParseUint(val, 10, 64); err == nil {
            return v
        }
    }
    return fallback
}
func getDurationEnv(key string, fallback int) time.Duration {
    if val := os.Getenv(key); val != "" {
        if v, err := strconv.Atoi(val); err == nil {
            return time.Duration(v)
        }
    }
    return time.Duration(fallback)
}

type Client struct {
    RPC           *ethclient.Client
    Users         map[common.Address]string
    cfg           *Config
    lastProcessed uint64
}

type User struct {
    UserID  string `json:"userId"`
    Address string `json:"address"`
}

func NewClient(cfg *Config) (*Client, error) {
    client, err := ethclient.Dial(cfg.RPCURL)
    if err != nil {
        return nil, err
    }

    users, err := loadUsers(cfg.UsersFile)
    if err != nil {
        return nil, err
    }

    return &Client{
        RPC:   client,
        Users: users,
        cfg:   cfg,
    }, nil
}

func loadUsers(path string) (map[common.Address]string, error) {
    file, err := os.ReadFile(path)
    if err != nil {
        return nil, err
    }
    var list []User
    if err := json.Unmarshal(file, &list); err != nil {
        return nil, err
    }
    addrMap := make(map[common.Address]string)
    for _, u := range list {
        addrMap[common.HexToAddress(u.Address)] = u.UserID
    }
    return addrMap, nil
}

func (c *Client) fetchBlock(ctx context.Context, blockNum uint64) (*types.Block, error) {
    delay := time.Millisecond * 500
    for attempt := 0; attempt < c.cfg.MaxRetries; attempt++ {
        block, err := c.RPC.BlockByNumber(ctx, big.NewInt(int64(blockNum)))
        if err == nil {
            return block, nil
        }
        log.Printf("Retry %d for block %d after error: %v", attempt+1, blockNum, err)
        select {
        case <-ctx.Done():
            return nil, ctx.Err()
        case <-time.After(delay):
        }
        delay *= 2
    }
    return nil, errors.New("max retries reached for block " + strconv.FormatUint(blockNum, 10))
}

func (c *Client) processBlock(ctx context.Context, blockNum uint64) error {
    block, err := c.fetchBlock(ctx, blockNum)
    if err != nil {
        return err
    }
    return c.handleTransactions(ctx, block, blockNum)
}

func (c *Client) handleTransactions(ctx context.Context, block *types.Block, blockNum uint64) error {
    chainID, err := c.RPC.NetworkID(ctx)
    if err != nil {
        return err
    }
    signer := types.LatestSignerForChainID(chainID)

    for _, tx := range block.Transactions() {
        c.handleTransaction(tx, signer, blockNum)
    }
    log.Printf("Processed block %d\n", blockNum)
    return nil
}

func (c *Client) handleTransaction(tx *types.Transaction, signer types.Signer, blockNum uint64) {
    msg, err := types.Sender(signer, tx)
    if err != nil {
        return
    }
    from := msg.Hex()
    to := ""
    if tx.To() != nil {
        to = tx.To().Hex()
    }

    if userId, ok := c.Users[common.HexToAddress(from)]; ok {
        fmt.Printf("User %s sent tx %s amount %s (block %d)\n",
            userId, tx.Hash().Hex(), tx.Value().String(), blockNum)
    }
    if userId, ok := c.Users[common.HexToAddress(to)]; ok {
        fmt.Printf("User %s received tx %s amount %s (block %d)\n",
            userId, tx.Hash().Hex(), tx.Value().String(), blockNum)
    }
}

func (c *Client) Run(ctx context.Context, startBlock uint64) error {
    jobs := make(chan uint64, c.cfg.Workers)
    var wg sync.WaitGroup

    for w := 0; w < c.cfg.Workers; w++ {
        wg.Add(1)
        go c.worker(ctx, jobs, &wg)
    }

    c.dispatcher(ctx, jobs, startBlock)

    wg.Wait()
    return nil
}

func (c *Client) worker(ctx context.Context, jobs <-chan uint64, wg *sync.WaitGroup) {
    defer wg.Done()
    for blockNum := range jobs {
        if err := c.processBlock(ctx, blockNum); err != nil {
            log.Println("Error:", err)
        }
        c.lastProcessed = blockNum
    }
}

func (c *Client) dispatcher(ctx context.Context, jobs chan<- uint64, startBlock uint64) {
    current := startBlock
    for {
        head, err := c.RPC.BlockNumber(ctx)
        if err != nil {
            log.Println("Error fetching head:", err)
            select {
            case <-ctx.Done():
                close(jobs)
                return
            case <-time.After(c.cfg.PollInterval):
                continue
            }
        }

        if current <= head {
            select {
            case jobs <- current:
                current++
            case <-ctx.Done():
                close(jobs)
                return
            }
        } else {
            select {
            case <-ctx.Done():
                close(jobs)
                return
            case <-time.After(c.cfg.PollInterval):
            }
        }
    }
}
