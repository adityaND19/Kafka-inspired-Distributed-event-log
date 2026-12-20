package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/vipin-yadav/kafka-lite/pkg/consensus"
	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

func main() {
	port := flag.Int("port", 8000, "Coordinator gRPC listening port")
	leaseMs := flag.Int("lease-ms", 2000, "Partition lease timeout in milliseconds")
	flag.Parse()

	log.Printf("[Coordinator] Starting consensus ownership service on port %d (lease: %dms)...", *port, *leaseMs)

	cfg := consensus.CoordinatorConfig{
		HeartbeatTimeout: time.Duration(*leaseMs) * time.Millisecond,
		LeaseDuration:    time.Duration(*leaseMs) * time.Millisecond,
		GroupTimeout:     time.Duration(*leaseMs*2) * time.Millisecond,
		MonitorInterval:  150 * time.Millisecond,
	}

	coord := consensus.NewCoordinator(cfg)
	defer coord.Stop()

	lis, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", *port))
	if err != nil {
		log.Fatalf("Failed to listen on port %d: %v", *port, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterOwnershipServiceServer(grpcServer, coord)

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("gRPC server error: %v", err)
		}
	}()

	log.Printf("[Coordinator] Ownership & Consensus service listening on :%d", *port)

	// Graceful shutdown handling
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("[Coordinator] Shutting down gracefully...")
	grpcServer.GracefulStop()
	log.Println("[Coordinator] Stopped.")
}
