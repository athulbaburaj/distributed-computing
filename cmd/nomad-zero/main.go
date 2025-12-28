package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	pb "nomad-zero/api/proto"
	"nomad-zero/pkg/leader"
	"nomad-zero/pkg/worker"

	"google.golang.org/grpc"
)

func main() {
	if len(os.Args) < 2 {
		help()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "leader":
		runLeader()
	case "worker":
		runWorker()
	case "run":
		runJob(os.Args[2:])
	default:
		help()
	}
}

func help() {
	fmt.Println("Nomad-Zero: Distributed OS-Level Orchestrator")
	fmt.Println("Usage:")
	fmt.Println("  nomad-zero leader --port <port>")
	fmt.Println("  nomad-zero worker --leader <address> --port <port>")
	fmt.Println("  nomad-zero run --leader <address> <command> [args...]")
}

func runLeader() {
	fs := flag.NewFlagSet("leader", flag.ExitOnError)
	port := fs.Int("port", 8080, "Port to listen on")
	fs.Parse(os.Args[2:])

	if err := leader.StartLeader(*port); err != nil {
		log.Fatalf("Leader failed: %v", err)
	}
}

func runWorker() {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	leaderAddr := fs.String("leader", "localhost:8080", "Address of the leader")
	port := fs.Int("port", 9090, "Port to listen on")
	fs.Parse(os.Args[2:])

	// Note: gopsutil needs to be installed via go mod tidy
	if err := worker.StartWorker(*leaderAddr, *port); err != nil {
		log.Fatalf("Worker failed: %v", err)
	}
}

func runJob(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	leaderAddr := fs.String("leader", "localhost:8080", "Address of the leader")
	memLimit := fs.Int64("mem", 50, "Memory limit in MB")
	fs.Parse(args)
	
	cmdArgs := fs.Args()
	if len(cmdArgs) < 1 {
		fmt.Println("Error: Command required")
		os.Exit(1)
	}

	conn, err := grpc.Dial(*leaderAddr, grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to connect to leader: %v", err)
	}
	defer conn.Close()

	client := pb.NewOrchestratorClient(conn)
	req := &pb.JobRequest{
		Command:       cmdArgs[0],
		Args:          cmdArgs[1:],
		MemoryLimitMb: *memLimit,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.SubmitJob(ctx, req)
	if err != nil {
		log.Fatalf("Job submission failed: %v", err)
	}

	fmt.Printf("Job ID: %s\nStatus: %s\nOutput:\n%s\n", resp.JobId, resp.Status, resp.Output)
}
