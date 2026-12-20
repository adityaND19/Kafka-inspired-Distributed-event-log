package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/vipin-yadav/kafka-lite/pkg/client"
	pb "github.com/vipin-yadav/kafka-lite/pkg/proto/eventlog"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	coordAddr := "127.0.0.1:8000"

	switch os.Args[1] {
	case "create-topic":
		fs := flag.NewFlagSet("create-topic", flag.ExitOnError)
		topic := fs.String("topic", "events", "Topic name")
		parts := fs.Int("partitions", 3, "Number of partitions")
		rf := fs.Int("rf", 2, "Replication factor")
		fs.StringVar(&coordAddr, "coordinator", coordAddr, "Coordinator address")
		fs.Parse(os.Args[2:])

		conn, err := grpc.Dial(coordAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("Failed connecting to coordinator: %v", err)
		}
		defer conn.Close()

		c := pb.NewOwnershipServiceClient(conn)
		resp, err := c.CreateTopic(context.Background(), &pb.CreateTopicRequest{
			Topic:             *topic,
			NumPartitions:     int32(*parts),
			ReplicationFactor: int32(*rf),
		})
		if err != nil || resp.ErrorCode != pb.ErrorCode_OK {
			log.Fatalf("Create topic failed: %v, code: %v", err, resp.GetErrorCode())
		}
		fmt.Printf("✓ Created topic '%s' with %d partitions (Replication Factor: %d)\n", *topic, *parts, *rf)

	case "metadata":
		fs := flag.NewFlagSet("metadata", flag.ExitOnError)
		fs.StringVar(&coordAddr, "coordinator", coordAddr, "Coordinator address")
		fs.Parse(os.Args[2:])

		conn, err := grpc.Dial(coordAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("Failed connecting to coordinator: %v", err)
		}
		defer conn.Close()

		c := pb.NewOwnershipServiceClient(conn)
		resp, err := c.GetClusterMetadata(context.Background(), &pb.ClusterMetadataRequest{})
		if err != nil {
			log.Fatalf("Fetch metadata failed: %v", err)
		}

		fmt.Println("=== CLUSTER BROKERS ===")
		for _, b := range resp.Brokers {
			fmt.Printf("• %s -> %s:%d\n", b.BrokerId, b.Host, b.Port)
		}
		fmt.Println("\n=== TOPICS & PARTITIONS ===")
		for _, t := range resp.Topics {
			fmt.Printf("Topic: %s (%d partitions)\n", t.Topic, len(t.Partitions))
			for _, p := range t.Partitions {
				fmt.Printf("  └─ Partition %d | Leader: %s (Epoch %d) | Replicas: %v | ISR: %v\n",
					p.PartitionId, p.LeaderId, p.LeaderEpoch, p.Replicas, p.Isr)
			}
		}

	case "produce":
		fs := flag.NewFlagSet("produce", flag.ExitOnError)
		topic := fs.String("topic", "events", "Topic name")
		key := fs.String("key", "", "Message key")
		val := fs.String("value", "", "Message value")
		fs.StringVar(&coordAddr, "coordinator", coordAddr, "Coordinator address")
		fs.Parse(os.Args[2:])

		prod, err := client.NewProducer(client.ProducerConfig{
			CoordinatorAddr: coordAddr,
		})
		if err != nil {
			log.Fatalf("Failed creating producer: %v", err)
		}
		defer prod.Close()

		part, offset, err := prod.Send(context.Background(), *topic, []byte(*key), []byte(*val))
		if err != nil {
			log.Fatalf("Produce failed: %v", err)
		}
		fmt.Printf("✓ Produced message to topic '%s' [Partition %d, Offset %d]\n", *topic, part, offset)

	case "consume":
		fs := flag.NewFlagSet("consume", flag.ExitOnError)
		topic := fs.String("topic", "events", "Topic name")
		group := fs.String("group", "default-group", "Consumer group ID")
		fs.StringVar(&coordAddr, "coordinator", coordAddr, "Coordinator address")
		fs.Parse(os.Args[2:])

		cons, err := client.NewConsumer(client.ConsumerConfig{
			CoordinatorAddr: coordAddr,
			GroupID:         *group,
			Topics:          []string{*topic},
		})
		if err != nil {
			log.Fatalf("Failed creating consumer: %v", err)
		}
		defer cons.Close()

		fmt.Printf("Consuming from topic '%s' (Group: '%s')...\n", *topic, *group)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			records, err := cons.Poll(ctx)
			cancel()
			if err != nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			for _, r := range records {
				fmt.Printf("[Offset %d] Key: %s | Value: %s\n", r.Offset, string(r.Key), string(r.Value))
			}
			time.Sleep(100 * time.Millisecond)
		}

	default:
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage: kafka-cli <command> [flags]")
	fmt.Println("Commands:")
	fmt.Println("  create-topic  - Create a new topic with partitions and replication")
	fmt.Println("  metadata      - View cluster status, brokers, topics, and ISR state")
	fmt.Println("  produce       - Send a message to a topic")
	fmt.Println("  consume       - Read messages as part of a consumer group")
}
