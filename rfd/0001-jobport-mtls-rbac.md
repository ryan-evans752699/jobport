# RFD 001: jobport — Lightweight Job Execution Service with mTLS and RBAC

**RFD Number**: 001  
**Title**: Lightweight Job Execution Service with mTLS and RBAC  
**Author(s)**: Ryan Evans <revans752699@gmail.com>  
**Date**: 2025-08-13  
**Status**: Draft  
**Implementor(s)**: Ryan Evans  
**Status History**:
- 2025-08-12: Draft created
- 2025-08-13: Updated to incorporate reviewer clarifications on buffering, backpressure, certificates, CLI errors, concurrent streaming, and job failure handling
- 2025-08-13: Added `ClientChannels` mechanism for multiple concurrent clients and updated tests
- 2025-08-13: Restructured to add Error Handling section, refined Streaming Output, and enhanced testing plan
- 2025-08-13: Switched to `log/slog` for logging, added job ID format validation test, and enhanced `StopJobResponse` proto with `error_message` field
- 2025-08-13: Streamlined Streaming Output section, simplified Output Streaming Flow diagram, and consolidated implementation details for clarity

## Background

Modern distributed systems require secure, lightweight mechanisms to execute and manage jobs remotely. Existing solutions often lack fine-grained access control, real-time output streaming, or rely on heavy dependencies that increase complexity. The `jobport` service addresses these gaps by providing a minimal job execution system with:

- Mutual TLS (mTLS) authentication
- Role-based access control (RBAC)
- Real-time output streaming
- In-memory job storage

This design prioritizes security and simplicity, without imposing resource constraints.

## Goals

- Provide a lightweight job execution service with minimal dependencies
- Ensure secure communication using mTLS with client certificate verification
- Implement RBAC with roles (`owner`, `admin`, `readonly`) based on client certificate fields
- Support real-time streaming of job output with immediate forwarding
- Use in-memory storage for jobs and full output history
- Handle arbitrary process output (text, binary, large logs)
- Support multiple concurrent clients streaming the same job output

## Non-Goals

- Persistent storage of job history
- Complex workflow orchestration or job dependencies
- Integration with external authentication beyond mTLS
- Non-Linux OS support
- Resource limits or cgroup integration (deferred)
- Shell evaluation of commands to avoid injection attacks

## Design Details

### Architecture Overview

#### Components
- **CLI (`jobctl`)**:
  - Authenticates via client certificates; communicates with API server over mTLS
  - Commands: `start`, `stop`, `status`, `stream`
  - Configured with certificate, key, and CA file paths via flags or environment variables
  - Buffers streamed output in memory (no persistent local cache)
  - Maps transient gRPC errors to user-friendly messages (e.g., `Unavailable` → “Error: server unavailable”)

- **API Server**:
  - gRPC server enforcing mTLS and verifying client certificates against a trusted CA
  - Extracts CN and OU from client cert; enforces RBAC
  - Delegates job execution to `jobmanager` library
  - Uses gRPC status codes (`InvalidArgument`, `NotFound`, `PermissionDenied`, `FailedPrecondition`)

- **JobManager Library (`jobmanager`)**:
  - Manages job lifecycle, in-memory storage, output streaming, and RBAC
  - Executes jobs via `os/exec`, forwards output via channels
  - Isolates slow/disconnected clients to protect healthy clients

#### TLS & Certificate Management
- **Server**: Requires CA-signed client certificates (`RequireAndVerifyClientCert`)
- **Client**: Generates private key and CSR with CN (e.g., `user@example.com`) and OU (e.g., `owner`); CA signs certificate
- **Supported Cipher Suites**:
  - `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`
  - `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`
  - `TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256`
  - `TLS_AES_256_GCM_SHA384` (TLS 1.3)
  - `TLS_AES_128_GCM_SHA256` (TLS 1.3)
  - `TLS_CHACHA20_POLY1305_SHA256` (TLS 1.3)
- **Certificate Generation Script Example**:
  ```bash
  #!/bin/bash
  openssl ecparam -name secp384r1 -genkey -out client.key
  openssl req -new -key client.key -out client.csr -subj "/CN=user@example.com/OU=owner"
  openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client.crt -days 365 -sha384
  ```
- **Potential Enhancements**: Certificate rotation or revocation (e.g., CRLs)

#### Authorization & RBAC
- **Roles**: Extracted from client certificate’s OU field (`owner`, `admin`, `readonly`)
- **Permissions**:
  | RPC           | Owner              | Admin           | Readonly        |
  |---------------|--------------------|-----------------|-----------------|
  | `StartJob`    | ✅                 | ✅              | ❌              |
  | `StopJob`     | Own jobs only      | Any job         | ❌              |
  | `GetStatus`   | Own jobs only      | Any job         | Any job         |
  | `StreamOutput`| Own jobs only      | Any job         | Any job         |
- Enforced on every API call to minimize privilege escalation risks
- `readonly` cannot start/stop jobs

### Data Model & Concurrency

```go
type Job struct {
    ID        string        // UUIDv4 unique identifier
    Owner     string        // Extracted from client cert CN
    Command   []string      // Command and args
    Status    string        // RUNNING, STOPPED, COMPLETED, FAILED
    Output    bytes.Buffer  // Combined stdout/stderr history
    StartedAt time.Time
    EndedAt   *time.Time
    Err       error
}

type JobEntry struct {
    Job           *Job                      // Job data
    mu            sync.Mutex                // Per-job mutex for thread-safe access
    ClientChannels map[chan []byte]struct{} // Tracks active client channels
    cmd           *exec.Cmd                 // Command for stopping
}

type JobManager struct {
    jobs map[string]*JobEntry // Thread-safe map of job entries
    mu   sync.RWMutex         // Mutex for map access
}
```

- **Concurrency**:
  - `JobEntry.mu` protects `Job.Output` and `ClientChannels` during concurrent access
  - `JobManager.mu` ensures thread-safe access to the job map
- **Output Streaming Flow**:
  ```mermaid
  graph TD
      A[Process stdout/stderr] --> B[Reader goroutine]
      B --> C[Job.Output buffer + fan-out]
      C --> D[ClientChannel 1]
      C --> E[ClientChannel 2]
      C --> F[ClientChannel N]
  ```
    - Dedicated goroutine reads stdout/stderr as raw bytes
    - Output stored in Job.Output and fanned out to buffered channels
    - Non-blocking sends isolate slow clients
    - Idle clients (>30s, configurable) closed with DeadlineExceeded

### Job Status Lifecycle

The job status lifecycle defines the states a job can enter, ensuring clear state management and client visibility through `GetStatus` and `StreamOutput` RPCs.

| Status     | When Set                              | Notes                                                                 |
|------------|---------------------------------------|----------------------------------------------------------------------|
| RUNNING    | After `StartJob` starts process       | `StartedAt` set; visible via `GetStatus`                             |
| STOPPED    | After `StopJob` succeeds              | `EndedAt` set; visible via `GetStatus`                               |
| COMPLETED  | Process exits with status 0           | `EndedAt` set; `Err`=nil; `StreamOutput` closes with `OK`            |
| FAILED     | Process exits non-zero or errors      | `EndedAt` set; `Err` populated; `StreamOutput` closes with `FailedPrecondition` |

### Streaming Output

The `jobport` service streams job output (stdout and stderr) in real-time to multiple concurrent clients, supporting arbitrary data with low latency and robust backpressure.

- **Mechanism**: A dedicated goroutine per job reads stdout/stderr from `os/exec` pipes as raw bytes (e.g., `yes | head -n 10000000`, `cat /dev/urandom | head -c 1000`), storing output in a thread-safe `Job.Output` (`bytes.Buffer`) for historical access and forwarding it via `JobEntry.ClientChannels`. The `StreamOutput` RPC sends historical output followed by live `OutputChunk` messages.
- **Concurrency and Backpressure**: Multiple clients subscribe via `StreamOutput`, each assigned a buffered channel (`make(chan []byte, 100)`) in `JobEntry.ClientChannels`, protected by `JobEntry.mu`. Non-blocking `select` drops chunks for slow clients, with full output available via `GetStatus` or reconnect. Idle clients (no reads for 30s, configurable via `--stream-idle-timeout`) are closed with `DeadlineExceeded`, removing their channels.
- **Completion/Failure**: Streams close on job completion (`OK`) or failure (`FailedPrecondition`), ensuring final output delivery with no data loss.
- **Validation**: Tested with large text (`yes | head -n 10000000`), binary data (`cat /dev/urandom | head -c 1000`), concurrent streaming (multiple `jobctl stream --job-id <id>`), and slow client isolation (one client piped to `sleep 1`).

### Error Handling

The `jobport` service handles errors gracefully to ensure reliability and a good user experience.

- **Server-Side Logging**: 
  - All errors (e.g., job failures, RBAC violations, transient failures) are logged with job ID and context using the Go standard library’s `log/slog` for structured logging.
  - Errors use `ERROR` level, while job lifecycle events (e.g., start, stop, completion) use `INFO` level for debugging and monitoring.
- **Job Execution Errors**:
  - Invalid commands (e.g., empty `--command`) return `InvalidArgument` with “Error: command cannot be empty”.
  - Job execution failures (e.g., `exit 1`) result in `StreamOutput` closing with `FailedPrecondition` and `GetStatus` reporting `JobStatus.FAILED` with `error_message` populated from `Job.Err`.
- **Client Errors**:
  - RBAC violations (e.g., `owner` stopping another’s job) return `PermissionDenied` with “Error: only admins can stop jobs owned by others”.
  - Invalid job IDs (e.g., `jobctl stream --job-id invalid-uuid`) return `NotFound` with “Error: job not found”.
- **Transient Failures**:
  - Network issues (e.g., server `Unavailable`) are not retried automatically and display CLI messages like “Error: server unavailable, please try again”.
  - CLI commands timeout after 10 seconds (configurable), returning “Error: request timed out”.
- **Streaming Errors**:
  - Slow or disconnected clients have streams closed after 30 seconds (configurable) with `DeadlineExceeded`.
  - Streams for non-existent jobs return `NotFound`.

### Handling Arbitrary Process Output

Commands are executed via `os/exec` without shell evaluation, capturing output as raw bytes to support text, binary, or large logs. Output is stored in `Job.Output` and streamed via `ClientChannels`, with thread-safe access via `JobEntry.mu`.

### Security Considerations

`jobport` prioritizes security to prevent unauthorized access and ensure safe execution:

- **mTLS**: Enforces CA-signed client certificates with modern TLS cipher suites (see [Certificate Management](#tls--certificate-management)).
- **RBAC**: Permissions checked per API call, restricting `owner` to own jobs and `readonly` to non-destructive actions (see **Authorization**).
- **Command Execution**: Uses `os/exec` without shell evaluation to prevent injection (e.g., no pipe/semicolon interpretation).
- **Certificate Misuse**: Manual certificate generation sufficient; rotation/revocation proposed for future releases.
- **Data Isolation**: Thread-safe `JobManager` prevents data leaks between jobs/clients.

### Design Considerations

- **Job ID Format**: UUIDv4 ensures global uniqueness, reducing collision risks. Alternatives (e.g., incrementing IDs) risk collisions and metadata leakage.
- **CLI Buffering**: Output is buffered in memory without limits, acceptable per the challenge’s scope but noted as a potential future limitation.
- **Backpressure**: Slow clients have chunks dropped, with full output available via `GetStatus`. A configurable channel buffer size (e.g., 100) balances brief delays and stability.
- **Timeouts**: The 30-second idle client timeout (streaming) and 10-second CLI request timeout are configurable via server flags (e.g., `--stream-idle-timeout`) and CLI flags (e.g., `--timeout`), respectively.
- **Certificates**: Manual certificate generation is sufficient; revocation is not required.

## Implementation Plan

### Phase 1: Core Job Lifecycle & Storage
- Implement thread-safe `jobmanager` library for job creation, starting, and stopping
- Store job metadata and output in-memory, validated with simple commands
- **Deliverables**: Working `jobmanager` library

### Phase 2: gRPC API Server
- Build API server with mTLS authentication and RBAC enforcement based on CN and OU
- Implement `StartJob`, `StopJob`, and `GetStatus` RPCs
- **Deliverables**: Secure API server with tests

### Phase 3: CLI Integration
- Develop `jobctl` CLI with commands mapped to RPCs
- Integrate certificate handling and transient error messaging
- **Deliverables**: Functional CLI

### Phase 4: Real-Time Streaming
- Implement output forwarding via `ClientChannels` and goroutines
- Add `StreamOutput` RPC with backpressure handling and failure propagation
- Validate arbitrary output and large logs
- **Deliverables**: Streaming functionality with validation

## Testing Plan

Minimal, manual validation tests ensure functionality without complexity.

- **Phase 1**:
  - Verify job lifecycle (create, start, stop) and output storage
  - Test concurrent job creation (e.g., `for i in {1..10}; do jobctl start --command "sleep 10" & done`) for thread safety
  - Test job ID format: Attempt to access a job with an invalid UUID (e.g., `jobctl status --job-id invalid`), expect `InvalidArgument` with “Error: invalid job ID format”
- **Phase 2**:
  - Test mTLS with valid/invalid certificates (e.g., `jobctl start --cert expired.crt`, expect TLS error)
  - Test RBAC (e.g., `owner` stopping another’s job, expect `PermissionDenied`)
  - Test RBAC for restricted actions: Run `jobctl start --command "ls -la"` with a `readonly` role certificate, expect `PermissionDenied` with “Error: readonly role cannot start jobs”
  - Verify cipher suite negotiation (e.g., `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`) using `openssl s_client`
- **Phase 3**:
  - Validate CLI commands and errors (e.g., `jobctl start --command ""`, expect “Error: command cannot be empty”; restart `jobport` during `jobctl status`, expect “Error: server unavailable”)
- **Phase 4**:
  - Confirm streaming of arbitrary output (e.g., `yes | head -n 10000000`, `cat /dev/urandom | head -c 1000`) without crashes
  - Test concurrent streaming: Run multiple `jobctl stream --job-id <id>` (e.g., `tail -f /var/log/syslog`), verify identical output
  - Test slow client isolation: Pipe one `jobctl stream --job-id <id>` to `sleep 1`, confirm healthy client receives output without delay
  - Test client disconnect: Terminate `jobctl stream --job-id <id>` (Ctrl+C), verify server frees resources
  - Test job failure: Run `jobctl start --command "exit 1"; jobctl stream --job-id <id>`, confirm stream closes with `FailedPrecondition` and `jobctl status` reports failure with `error_message`
  - Test idle timeout: Run `jobctl stream --job-id <id>`, keep idle for >30 seconds, confirm stream closes with `DeadlineExceeded`
  - Test invalid job ID: Run `jobctl stream --job-id invalid-uuid`, expect “Error: job not found”
- **Phase 5**: Validate end-to-end functionality with multiple clients; use `gofmt` and `go vet` for code quality

## API Specification

```proto
syntax = "proto3";

package jobservice;

option go_package = "github.com/ryan-evans752699/jobport/api/jobservicepb";

message StartJobRequest {
  repeated string command = 1;
}

message StartJobResponse {
  string job_id = 1;
}

message StopJobRequest {
  string job_id = 1;
}

message StopJobResponse {
  bool success = 1;
  string error_message = 2; // Optional, populated if success is false (e.g., RBAC violation)
}

message GetStatusRequest {
  string job_id = 1;
}

enum JobStatus {
  UNKNOWN = 0;
  RUNNING = 1;
  STOPPED = 2;
  COMPLETED = 3;
  FAILED = 4;
}

message GetStatusResponse {
  JobStatus status = 1;
  string owner = 2;
  string started_at = 3; // RFC3339
  string ended_at = 4;   // Empty if not ended
  bytes output = 5;      // Full output history
  string error_message = 6; // Optional, populated only if status is FAILED, empty otherwise
}

message StreamOutputRequest {
  string job_id = 1;
}

message OutputChunk {
  bytes data = 1; // Real-time output chunk
}

service JobService {
  rpc StartJob(StartJobRequest) returns (StartJobResponse);
  rpc StopJob(StopJobRequest) returns (StopJobResponse);
  rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);
  rpc StreamOutput(StreamOutputRequest) returns (stream OutputChunk);
}
```

## Example CLI Invocations

- **Start a Job**:
  ```bash
  jobctl start --cert client.crt --key client.key --ca ca.crt --command "ls -la"
  ```
  Output: `Job started with ID: 123e4567-e89b-12d3-a456-426614174000`

- **Stop a Job**:
  ```bash
  jobctl stop --cert client.crt --key client.key --ca ca.crt --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output: `Job stopped successfully`

- **Get Job Status (Running)**:
  ```bash
  jobctl status --cert client.crt --key client.key --ca ca.crt --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output:
  ```
  Job ID: 123e4567-e89b-12d3-a456-426614174000
  Status: running
  Owner: user@example.com
  Started: 2025-08-12T10:00:00Z
  Output: dir1  dir2  file.txt
  ```

- **Get Job Status (Failed)**:
  ```bash
  jobctl start --cert client.crt --key client.key --ca ca.crt --command "exit 1"
  jobctl status --cert client.crt --key client.key --ca ca.crt --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output:
  ```
  Job ID: 123e4567-e89b-12d3-a456-426614174000
  Status: failed
  Owner: user@example.com
  Started: 2025-08-12T10:00:00Z
  Ended: 2025-08-12T10:00:01Z
  Output: <none>
  Error: command exited with status 1
  ```

- **Stream Job Output**:
  ```bash
  jobctl stream --cert client.crt --key client.key --ca ca.crt --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output: Streams historical and live output, e.g., `dir1  dir2  file.txt`

- **RBAC Violation (Stop Job)**:
  ```bash
  jobctl stop --cert client.crt --key client.key --ca ca.crt --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output: `Error: only admins can stop jobs owned by others`

## Future Work

- Implement persistent storage for job history
- Add job resource limits using cgroups
- Support certificate rotation and automated renewal
- Enhance RBAC with granular policies or ABAC
- Expose monitoring metrics (e.g., job execution latency, error rates) via Prometheus for operational insights
- Support horizontal scaling with multiple `jobport` servers and a shared job store (e.g., Redis) for distributed environments

## References

- [gRPC Documentation](https://grpc.io/docs/)
- [Go os/exec Package](https://pkg.go.dev/os/exec)
- [Cobra CLI Library](https://github.com/spf13/cobra)