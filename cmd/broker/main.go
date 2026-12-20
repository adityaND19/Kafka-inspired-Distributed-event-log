package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vipin-yadav/kafka-lite/pkg/broker"
	"github.com/vipin-yadav/kafka-lite/pkg/storage"
)

func main() {
	id := flag.String("id", "broker-1", "Unique broker identifier")
	host := flag.String("host", "127.0.0.1", "Host or IP to bind")
	port := flag.Int("port", 9091, "Port to listen on")
	dataDir := flag.String("data-dir", "./data", "Base directory for disk storage")
	coordAddr := flag.String("coordinator", "127.0.0.1:8000", "Coordinator gRPC address")
	fsync := flag.Bool("fsync", true, "Fsync on commit for durability")
	flag.Parse()

	log.Printf("[%s] Starting broker daemon on %s:%d (data: %s, coordinator: %s)...",
		*id, *host, *port, *dataDir, *coordAddr)

	storageCfg := storage.DefaultPartitionConfig()
	storageCfg.FsyncOnCommit = *fsync

	server, err := broker.NewBrokerServer(broker.BrokerConfig{
		BrokerID:        *id,
		Host:            *host,
		Port:            int32(*port),
		DataDir:         *dataDir,
		CoordinatorAddr: *coordAddr,
		StorageConfig:   storageCfg,
		SyncInterval:    50 * time.Millisecond,
	})
	if err != nil {
		log.Fatalf("[%s] Failed to create broker server: %v", *id, err)
	}

	if err := server.Start(); err != nil {
		log.Fatalf("[%s] Failed to start broker server: %v", *id, err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Printf("[%s] Received shutdown signal, stopping...", *id)
	server.Stop()
	log.Printf("[%s] Broker stopped successfully.", *id)
}
