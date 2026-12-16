package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	store, err := OpenStore("00001.wal")
	if err != nil {
		log.Fatalf("failed to open store: %v", err)
	}
	defer store.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Println("Starting ValkyrieKV server on :7001...")
	
	if err := serveTCP(ctx, ":7001", store); err != nil {
		log.Fatalf("server error: %v", err)
	}

	log.Println("ValkyrieKV server shut down gracefully.")
}