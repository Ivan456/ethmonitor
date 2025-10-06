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


package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "syscall"

    "github.com/joho/godotenv"
    "github.com/ivan456/ethmonitor"
)

func main() {
    // Load .env file
    if err := godotenv.Load(); err != nil {
        log.Println("No .env file found, falling back to system env")
    }

    cfg := ethmonitor.LoadConfig()
    client, err := ethmonitor.NewClient(cfg)
    if err != nil {
        log.Fatal("Error creating client:", err)
    }

    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()

    // graceful shutdown
    sigCh := make(chan os.Signal, 1)
    signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
    go func() {
        <-sigCh
        log.Println("Shutting down gracefully...")
        cancel()
    }()

    start := cfg.StartBlock
    log.Printf("Starting from block %d\n", start)
    if err := client.Run(ctx, start); err != nil {
        log.Fatal(err)
    }
}
