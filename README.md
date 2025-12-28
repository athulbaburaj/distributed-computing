# Nomad-Zero implementation

A distributed OS-level process orchestrator prototype.

## Architecture

This project demonstrates two key distributed systems concepts:

### 1. Resource Isolation (OS-Level)
Nomad-Zero uses **Linux Namespaces** and **Cgroups v2** to isolate worker tasks.
- **Namespaces**: The `CLONE_NEWPID`, `CLONE_NEWNS`, and `CLONE_NEWUTS` flags allow the task to run in its own process ID space and mount namespace.
- **Cgroups**: Each task is assigned a Cgroup to enforce strict memory limits (e.g., 50MB). If the task exceeds this, the kernel OOM killer terminates it.

See `pkg/sandbox/sandbox.go`.

### 2. Eventual Consistency (Control Plane)
The Leader maintains a "Best-Effort" view of the cluster state.
- **Heartbeats**: Workers stream their CPU/Memory usage to the Leader every 2 seconds.
- **Scheduling**: The Leader uses a "Least-Loaded" algorithm based on the latest heartbeat. This data is **eventually consistent**; a worker might be overloaded by the time a job arrives if the heartbeat is stale.

## Project Structure

- `cmd/nomad-zero`: Main entrypoint.
- `pkg/leader`: Orchestrator logic and gRPC server.
- `pkg/worker`: Worker logic, heartbeat loop, and execution agent.
- `pkg/sandbox`: Low-level OS primitives for isolation.
- `api/proto`: gRPC service definitions.

## Prerequisites

- **Linux** (or WSL2 with Systemd/Cgroup v2 enabled).
- **Go 1.21+**
- **Protobuf Compiler** (`protoc`)

## Usage

1. **Install Dependencies**
   ```bash
   go mod tidy
   ```

2. **Generate Proto**
   ```bash
   protoc --go_out=. --go-grpc_out=. api/proto/orchestrator.proto
   ```

3. **Start Leader**
   ```bash
   go run cmd/nomad-zero/main.go leader --port 8080
   ```

4. **Start Worker** (Requires Root for Cgroups)
   ```bash
   sudo go run cmd/nomad-zero/main.go worker --leader localhost:8080 --port 9090
   ```

5. **Submit Job**
   ```bash
   go run cmd/nomad-zero/main.go run --leader localhost:8080 --mem 50 -- /bin/echo "Hello Distributed World"
   ```
