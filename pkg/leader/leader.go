package leader

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "nomad-zero/api/proto"

	"google.golang.org/grpc"
)

// OrchestratorServer implements the gRPC server
type OrchestratorServer struct {
	pb.UnimplementedOrchestratorServer
	
	mu          sync.RWMutex
	workers     map[string]*WorkerStatus // WorkerID -> Status
}

type WorkerStatus struct {
	Address          string
	LastHeartbeat    time.Time
	CPUUsage         float64
	MemoryUsage      int64
	AvailableMemory  int64
}

func NewOrchestratorServer() *OrchestratorServer {
	return &OrchestratorServer{
		workers: make(map[string]*WorkerStatus),
	}
}

// RegisterWorker handles new worker joins
func (s *OrchestratorServer) RegisterWorker(ctx context.Context, req *pb.WorkerInfo) (*pb.RegistrationResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.workers[req.Id] = &WorkerStatus{
		Address:         req.Address,
		LastHeartbeat:   time.Now(),
		AvailableMemory: req.AvailableMemory,
	}
	
	log.Printf("Worker registered: %s at %s", req.Id, req.Address)
	return &pb.RegistrationResponse{Success: true, Message: "Registered"}, nil
}

// Heartbeat receives stream of stats
func (s *OrchestratorServer) Heartbeat(stream pb.Orchestrator_HeartbeatServer) error {
	for {
		stats, err := stream.Recv()
		if err != nil {
			return err
		}

		s.mu.Lock()
		if w, ok := s.workers[stats.WorkerId]; ok {
			w.LastHeartbeat = time.Now()
			w.CPUUsage = stats.CpuUsagePercent
			w.MemoryUsage = stats.MemoryUsageBytes
		}
		s.mu.Unlock()
	}
}

// SubmitJob finds the least loaded worker and forwards the job
func (s *OrchestratorServer) SubmitJob(ctx context.Context, req *pb.JobRequest) (*pb.JobResponse, error) {
	s.mu.RLock()
	// Simple Scheduling: Least CPU usage
	var bestWorkerID string
	var minCPU float64 = 100.0
	found := false

	for id, w := range s.workers {
		// Check liveness (e.g., heartbeat within last 10s)
		if time.Since(w.LastHeartbeat) > 10*time.Second {
			continue
		}
		
		if w.CPUUsage < minCPU {
			minCPU = w.CPUUsage
			bestWorkerID = id
			found = true
		}
	}
	
	var targetWorker *WorkerStatus
	if found {
		targetWorker = s.workers[bestWorkerID]
	}
	s.mu.RUnlock()

	if !found {
		return nil, fmt.Errorf("no active workers found")
	}

	// Forward Job to Worker
	// Note: In real setup, Leader calls Worker. But here Worker calls Leader?
	// The prompt Says: 
	// "Worker: On receiving a job, it executes it through the Sandbox and streams the stdout/stderr back to the Leader."
	// "Define gRPC service (Orchestrator) with two RPCs: RegisterWorker and SubmitJob"
	// SubmitJob is "to push a command to a worker".
	// Wait. The PROMPT defines `SubmitJob` as part of `Orchestrator` service. 
	// BUT `SubmitJob` is usually Client -> Leader.
	// How does Leader -> Worker happen?
	// 1. Worker runs a gRPC server too?
	// 2. Or Bi-directional streaming?
	// The prompt requirement says: "Define a gRPC service (Orchestrator) with two RPCs: RegisterWorker ... and SubmitJob (to push a command to a worker)."
	// This phrasing is ambiguous. "SubmitJob to push a command to a worker" implies usage, but defining it on Orchestrator usually means Client -> Leader.
	// If the Worker is purely a client to the Leader (connecting via Register and Heartbeat), then the Leader needs a way to push jobs.
	// Standard pattern: The Heartbeat stream can be used to send commands BACK to worker (Bi-directional).
	// OR, the Worker runs a gRPC Server and Leader dials it.
	// Given "RegisterWorker" provides "Address" (host:port), it implies the Worker calls Register, saying "I am listening on Address".
	// So Leader should Dial the Worker.
	// So we need a `WorkerService` definition too, OR `SubmitJob` is implemented by Worker?
	// The prompt says "Define **a** gRPC service (Orchestrator)". Singular.
	// Maybe `SubmitJob` is called BY THE LEADER TO THE WORKER?
	// If `Orchestrator` service has `SubmitJob`, and Worker implements `Orchestrator` service?
	// No, `RegisterWorker` is definitely Worker -> Leader.
	// So Leader implements `Orchestrator`.
	// Client -> Leader: `SubmitJob`.
	// Leader -> Worker: ???
	
	// Implementation assumption: 
	// Leader dials Worker. Worker implements a method to accept jobs.
	// Since I can only define what's requested ("Define a gRPC service (Orchestrator)"), I will add a `RunJob` method to the *Service Definition* intended for the Worker, 
	// OR I will assume `SubmitJob` is used for both (Client->Leader and Leader->Worker).
	// Let's assume Worker acts as a gRPC Server as well for execution.
	// The prompt implies "Worker: On receiving a job...".
	// Let's create a separate `Worker` service or add `ExecuteJob` to the proto.
	// I'll add `ExecuteJob` to the Proto for Leader->Worker communication.
	
	// BUT I already wrote the proto. I can edit it.
	// Or I can use `SubmitJob` on the worker too.
	
	// Let's use `SubmitJob` for Leader -> Worker as well.
	
	conn, err := grpc.Dial(targetWorker.Address, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to worker: %v", err)
	}
	defer conn.Close()
	
	workerClient := pb.NewOrchestratorClient(conn)
	// Proxy the request
	return workerClient.SubmitJob(ctx, req)
}

func StartLeader(port int) error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return err
	}
	
	s := grpc.NewServer()
	pb.RegisterOrchestratorServer(s, NewOrchestratorServer())
	
	log.Printf("Leader listening on :%d", port)
	return s.Serve(lis)
}
