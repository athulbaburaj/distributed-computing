package worker

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	pb "nomad-zero/api/proto"
	"nomad-zero/pkg/sandbox"

	"google.golang.org/grpc"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/mem"
)

// WorkerServer implements the Orchestrator service to receive jobs
type WorkerServer struct {
	pb.UnimplementedOrchestratorServer
	ID string
}

// SubmitJob receives a job from the Leader (acting as proxy or unrelated client) and executes it
func (s *WorkerServer) SubmitJob(ctx context.Context, req *pb.JobRequest) (*pb.JobResponse, error) {
	log.Printf("Received job: %s %v", req.Command, req.Args)

	// Use Sandbox to execute
	cfg := sandbox.SandboxConfig{
		MemoryLimitMB: int(req.MemoryLimitMb),
		CgroupName:    fmt.Sprintf("job-%d", time.Now().UnixNano()),
	}
	
	output, err := sandbox.Run(ctx, cfg, req.Command, req.Args)
	status := "Completed"
	if err != nil {
		status = "Failed"
		log.Printf("Job failed: %v", err)
	}

	return &pb.JobResponse{
		JobId:  "job-result", // In a real system, ID comes from Request
		Output: output,
		Status: status,
	}, nil
}

func StartWorker(leaderAddr string, workerPort int) error {
	hostname, _ := os.Hostname()
	workerID := fmt.Sprintf("%s-%d", hostname, workerPort)
	workerAddr := fmt.Sprintf("%s:%d", hostname, workerPort)

	// 1. Start gRPC Server to listen for SubmitJob
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", workerPort))
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}
	s := grpc.NewServer()
	workerServer := &WorkerServer{ID: workerID}
	pb.RegisterOrchestratorServer(s, workerServer)
	
	go func() {
		log.Printf("Worker listening on :%d", workerPort)
		if err := s.Serve(lis); err != nil {
			log.Fatalf("failed to serve worker: %v", err)
		}
	}()

	// 2. Connect to Leader
	conn, err := grpc.Dial(leaderAddr, grpc.WithInsecure())
	if err != nil {
		return fmt.Errorf("failed to connect to leader: %v", err)
	}
	defer conn.Close()
	
	client := pb.NewOrchestratorClient(conn)

	// 3. Register
	v, _ := mem.VirtualMemory()
	c, _ := cpu.Info()
	cores := 1
	if len(c) > 0 {
		cores = int(c[0].Cores)
	}
	
	regReq := &pb.WorkerInfo{
		Id:              workerID,
		Address:         workerAddr,
		AvailableMemory: int64(v.Available),
		CpuCores:        int32(cores),
	}
	
	_, err = client.RegisterWorker(context.Background(), regReq)
	if err != nil {
		return fmt.Errorf("registration failed: %v", err)
	}
	log.Printf("Successfully registered with Leader at %s", leaderAddr)

	// 4. Heartbeat Loop
	stream, err := client.Heartbeat(context.Background())
	if err != nil {
		return fmt.Errorf("failed to start heartbeat stream: %v", err)
	}

	go func() {
		for {
			cpuPercent, _ := cpu.Percent(time.Second, false)
			usage := 0.0
			if len(cpuPercent) > 0 {
				usage = cpuPercent[0]
			}
			v, _ := mem.VirtualMemory()
			
			err := stream.Send(&pb.WorkerHeartbeat{
				WorkerId:          workerID,
				CpuUsagePercent:   usage,
				MemoryUsageBytes:  int64(v.Used),
			})
			if err != nil {
				log.Printf("Heartbeat failed: %v", err)
				// Reconnect logic would go here
				return
			}
			time.Sleep(2 * time.Second)
		}
	}()

	// Block forever (or until signal)
	select {}
}
