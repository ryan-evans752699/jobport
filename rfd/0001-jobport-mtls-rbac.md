# RFD 001: jobport — Lightweight Job Execution Service with mTLS and RBAC

**RFD Number**: 001  
**Title**: Lightweight Job Execution Service with mTLS and RBAC  
**Author(s)**: Ryan Evans <revans752699@gmail.com>  
**Date**: 2025-08-13  
**Status**: Draft  
**Implementor(s)**: TBD  
**Status History**:  
- 2025-08-12: Draft created  
- 2025-08-13: Updated to incorporate reviewer clarifications on buffering, backpressure, certificates, CLI errors, concurrent streaming, and job failure handling  
- 2025-08-13: Added ClientChannels mechanism for multiple concurrent clients and updated tests  
- 2025-08-13: Restructured to add Error Handling section, refined Streaming Output, and enhanced testing plan  
- 2025-08-13: Switched to `log/slog` for logging, added job ID format validation test, and enhanced `StopJobResponse` proto with `error_message` field

## Background

Modern distributed systems require secure, lightweight mechanisms to execute and manage jobs remotely. Existing solutions often lack fine-grained access control, real-time output streaming, or rely on heavy dependencies that increase complexity. The `jobport` service addresses these gaps by providing a minimal job execution system with mutual TLS (mTLS) authentication and role-based access control (RBAC), tailored for environments where security and simplicity are paramount. In-memory storage is used for job state and output to prioritize performance and simplicity, with no resource constraints required per the challenge scope.

## What

A secure, lightweight job execution service with a gRPC API and CLI for authenticated, role-based execution of Linux commands, supporting real-time output streaming and in-memory job storage.

## Why

To provide a minimal, secure system that allows authenticated clients to execute Linux commands, stream job output in real-time, and manage jobs with simple RBAC, addressing the need for a lightweight, secure job execution framework.

## Goals

- Provide a lightweight job execution service with minimal dependencies.
- Ensure secure communication using mTLS with client certificate verification.
- Implement RBAC with roles (owner, admin, readonly) based on client certificate fields.
- Support real-time streaming of job output with immediate forwarding from the underlying process.
- Use in-memory storage for jobs and their output (full history from start to current time).
- Handle arbitrary process output (text, binary, or large logs).
- Support multiple concurrent clients streaming the same job output.

## Non-Goals

- Persistent storage of job history (in-memory storage is sufficient).
- Support for complex workflow orchestration or job dependencies.
- Integration with external authentication systems beyond mTLS.
- Support for non-Linux operating systems.
- Resource limits or cgroup integration (deferred to future work).
- Shell evaluation of commands to avoid injection attacks.

## Design Details

### Architecture Overview

- **CLI (jobctl)**: A user-facing client that authenticates with client certificates and communicates with the API server via mTLS. It supports commands (`start`, `stop`, `status`, `stream`) configured with certificate, key, and CA file paths via flags or environment variables. The CLI buffers streamed output in memory without limits, as resource constraints are not required. This buffering is scoped to a single CLI invocation and is discarded when the command exits — no persistent local caching is performed. Transient gRPC failures (e.g., `Unavailable`) are mapped to user-friendly error messages (e.g., “Error: server unavailable”). 
- **API Server**: A gRPC server that handles mTLS, verifies client certificates against a trusted CA, extracts client identity (CN) and role (OU), enforces RBAC, and delegates job execution to the `jobmanager` library. It uses gRPC status codes (e.g., `InvalidArgument`, `NotFound`, `PermissionDenied`, `FailedPrecondition`) and closes streams on job completion or failure to prevent client hangs.
- **jobmanager (library)**: A Go package managing job lifecycle, in-memory storage, output streaming, and RBAC enforcement. It executes jobs as OS processes using `os/exec`, forwarding output via channels. Slow or disconnected clients are isolated to avoid impacting healthy clients.

### Data Model

```go
type Job struct {
    ID        string        // UUIDv4 unique identifier
    Owner     string        // Extracted from client cert CN
    Command   []string      // Command and args for execution
    Status    string        // "running", "stopped", "completed", "failed"
    Output    bytes.Buffer  // Combined stdout and stderr history
    StartedAt time.Time     // Job start time (RFC3339)
    EndedAt   *time.Time    // Job end time or nil if running
    Err       error         // Error if job failed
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

- **JobEntry** encapsulates a `Job` with a `sync.Mutex` for thread-safe access to `Job.Output` and `ClientChannels` during concurrent operations (e.g., multiple clients streaming the same job).
- **JobManager** uses a `sync.RWMutex` to protect the `jobs` map, allowing multiple readers (e.g., `GetStatus`) and exclusive writers (e.g., `StartJob`).

### Concurrency Model Diagram
```
[Process stdout/stderr] 
    --> [Reader goroutine] 
        --> [Job.Output buffer + fan-out] 
            --> [ClientChannel(s)]
```

### Job Status Lifecycle

The job status lifecycle defines the states a job can enter during execution, ensuring clear state management and client visibility through `GetStatus` and `StreamOutput` RPCs. The following table outlines each status, when it is set, and associated metadata updates.

| Status     | When Set | Notes |
|-----------|----------|-------|
| RUNNING   | When `StartJob` successfully starts the OS process | `StartedAt` is set; visible via `GetStatus` |
| STOPPED   | When `StopJob` is invoked successfully | `EndedAt` is set; visible via `GetStatus` |
| COMPLETED | When the process exits with status 0 | `EndedAt` is set, `Err` is nil; `StreamOutput` closes with `OK` |
| FAILED    | When the process exits with non-zero status or errors | `EndedAt` is set, `Err` populated; `StreamOutput` closes with `FailedPrecondition` |

### Streaming Output

The `jobport` service provides real-time streaming of job output (stdout and stderr) to multiple concurrent clients, handling arbitrary process output (text, binary, or large logs) with low latency and robust backpressure management.

- **Mechanism**: A dedicated goroutine per job reads stdout/stderr from `os/exec` pipes as raw bytes, supporting arbitrary data (e.g., `yes | head -n 10000000`, `cat /dev/urandom | head -c 1000`). Output is stored in `Job.Output` (thread-safe `bytes.Buffer`) for historical access and forwarded to clients via `JobEntry.ClientChannels`. The `StreamOutput` RPC delivers historical output followed by live `OutputChunk` messages.
- **Concurrency**: Multiple clients subscribe via `StreamOutput`, each assigned a buffered Go channel (e.g., `make(chan []byte, 100)`) in `JobEntry.ClientChannels`, protected by `JobEntry.mu`. Output is fanned out using non-blocking sends to avoid blocking on slow clients. Client channels are also cleaned up immediately upon stream termination (client disconnect) or when the job reaches a terminal state (COMPLETED, FAILED, or STOPPED) to avoid goroutine and memory leaks.
- **Backpressure**: Slow clients have chunks dropped via non-blocking `select` to avoid blocking healthy clients. Dropped chunks are not queued for retransmission, but full output is available via `GetStatus` or a new `StreamOutput` call. Idle clients (no reads for 30 seconds, configurable) have streams closed with `DeadlineExceeded`, with channels removed from `ClientChannels`.
- **Job Completion/Failure**: Streams close on job completion (`OK`) or failure (`FailedPrecondition`), delivering final output. Clients receive historical output first, ensuring no data loss.
- **Validation**: Tested with large text (`yes | head -n 10000000`), binary data (`cat /dev/urandom | head -c 1000`), concurrent streaming (multiple `jobctl stream --job-id <id>`), and slow client isolation (one client piped to `sleep 1`).

### Error Handling

The `jobport` service handles errors gracefully to ensure reliability and a good user experience. All internal Go errors are wrapped with context and mapped to the appropriate gRPC status code before being returned to the client — raw errors are never exposed. For example, `exec.ExitError` is translated into `FailedPrecondition` with a human-readable message.

- **Server-Side Logging**: 
  - All errors (e.g., job failures, RBAC violations, transient failures) are logged with job ID and context using the Go standard library’s `log/slog` for structured logging. Errors use `ERROR` level, while job lifecycle events (e.g., start, stop, completion) use `INFO` level for debugging and monitoring.
- **Job Execution Errors**:
  - Invalid commands (e.g., empty `--command`) return `InvalidArgument` with messages like “Error: command cannot be empty”.
  - Job execution failures (e.g., `exit 1`) result in `StreamOutput` closing with `FailedPrecondition` and `GetStatus` reporting `JobStatus.FAILED` with `error_message` populated from `Job.Err`.
- **Client Errors**:
  - RBAC violations (e.g., `owner` stopping another’s job) return `PermissionDenied` with messages like “Error: only admins can stop jobs owned by others”.
  - Invalid job IDs (e.g., `jobctl stream --job-id invalid-uuid`) return `NotFound` with “Error: job not found”.
- **Transient Failures**:
  - Network issues (e.g., server `Unavailable`) use gRPC’s default retry mechanism, with CLI messages like “Error: server unavailable, please try again”.
  - CLI commands timeout after 10 seconds (configurable), returning “Error: request timed out”.
- **Streaming Errors**:
  - Slow or disconnected clients have streams closed after 30 seconds (configurable) with `DeadlineExceeded`.
  - Streams for non-existent jobs return `NotFound`.

### Certificate Management

- **CA Configuration**: The API server uses a trusted CA certificate to verify client certificates during mTLS with `RequireAndVerifyClientCert`.
- **Client Certificate Generation**: Clients generate a private key and CSR with CN (e.g., `user@example.com`) and OU (e.g., `owner`). The CA signs the CSR to produce `client.crt`. A `generate-certs.sh` script is provided:
  ```bash
  #!/bin/bash
  openssl ecparam -name secp384r1 -genkey -out client.key
  openssl req -new -key client.key -out client.csr -subj "/CN=user@example.com/OU=owner"
  openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client.crt -days 365 -sha384
  ```
- **Security**: mTLS enforces CA-signed client certificates with modern TLS cipher suites:
  - `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`
  - `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`
  - `TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256`
  - `TLS_AES_256_GCM_SHA384` (TLS 1.3)
  - `TLS_AES_128_GCM_SHA256` (TLS 1.3)
  - `TLS_CHACHA20_POLY1305_SHA256` (TLS 1.3)
- **Potential Enhancements**: Support certificate rotation or revocation (e.g., CRLs).

### Authorization

Roles are extracted from the client certificate’s OU field (e.g., `OU=owner`) during the mTLS handshake. Each RPC enforces permissions:
- `StartJob`: All roles can create jobs.
- `StopJob`: Restricted to the job’s owner (matching CN) or `admin`.
- `GetStatus`/`StreamOutput`: `owner` for their jobs; `admin`/`readonly` for all jobs.

| Role      | Permissions                          |
|-----------|------------------------------------|
| Owner     | View, stop, and stream own jobs only |
| Admin     | View, stop, and stream all jobs      |
| Readonly  | View and stream all jobs; no stop actions |

Authorization is enforced on every API call to minimize privilege escalation risks.

Note: The `readonly` role is explicitly prohibited from starting or stopping any jobs — it may only view or stream existing jobs. This restriction is enforced at the API layer before invoking any job lifecycle operations.


### TLS Flow

1. CLI loads `client.crt`, `client.key`, and `ca.crt` for the TLS handshake.
2. Server enforces `RequireAndVerifyClientCert`, validating the client certificate and extracting CN and OU.
3. API calls are authorized based on CN, OU, and strong TLS cipher suites.

### In-Memory Storage

Jobs and outputs are stored in a thread-safe `map[string]*JobEntry` with `sync.RWMutex`. Full output history is retained in memory without limits, as resource constraints are not required. No persistence is implemented.

### Handling Arbitrary Process Output

Commands are executed via `os/exec` without shell evaluation, capturing output as raw bytes to support text, binary, or large logs. Output is stored in `Job.Output` and streamed via `ClientChannels`, with thread-safe access via `JobEntry.mu`.

### Design Considerations

- **Job ID Format**: UUIDv4 ensures global uniqueness, reducing collision risks. Alternatives (e.g., incrementing IDs) risk collisions and metadata leakage.
- **CLI Buffering**: Output is buffered in memory without limits, acceptable per the challenge’s scope but noted as a potential future limitation.
- **Backpressure**: Slow clients have chunks dropped, with full output available via `GetStatus`. A configurable channel buffer size (e.g., 100) balances brief delays and stability.
- **Timeouts**: The 30-second idle client timeout (streaming) and 10-second CLI request timeout are configurable via server flags (e.g., `--stream-idle-timeout`) and CLI flags (e.g., `--timeout`), respectively.
- **Certificates**: Manual certificate generation is sufficient; revocation is not required.

## Implementation Plan

### Phase 1: Core Job Lifecycle and In-Memory Storage
- Implement thread-safe `jobmanager` for job creation, starting, and stopping.
- Store job metadata and output in-memory, validated with simple commands.
- **Deliverables**: Working `jobmanager` library.

### Phase 2: gRPC API Server with mTLS and RBAC
- Build API server with mTLS and RBAC based on CN and OU.
- Implement `StartJob`, `StopJob`, and `GetStatus` RPCs.
- **Deliverables**: Secure API server with tests.

### Phase 3: CLI Integration
- Develop `jobctl` CLI with commands mapped to RPCs.
- Integrate certificate handling and error messages for transient failures.
- **Deliverables**: Functional CLI.

### Phase 4: Real-Time Output Streaming
- Implement output forwarding via `ClientChannels` and goroutines.
- Add `StreamOutput` RPC with backpressure handling and job failure propagation.
- Validate arbitrary output and large logs.
- **Deliverables**: Streaming functionality with validation.

## Testing Plan

Minimal, manual validation tests ensure functionality without complexity. Scenarios include:

- **Phase 1**:
  - Verify job lifecycle (create, start, stop) and output storage.
  - Test concurrent job creation (e.g., `for i in {1..10}; do jobctl start --command "sleep 10" & done`) for thread safety.
  - Test job ID format: Attempt to access a job with an invalid UUID (e.g., `jobctl status --job-id invalid`), expect `InvalidArgument` with “Error: invalid job ID format”.
- **Phase 2**:
  - Test mTLS with valid/invalid certificates (e.g., `jobctl start --cert expired.crt`, expect TLS error).
  - Test RBAC (e.g., `owner` stopping another’s job, expect `PermissionDenied`).
  - Verify cipher suite negotiation (e.g., `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384`) using `openssl s_client`.
  - Test RBAC for restricted actions: Run `jobctl start --command "ls -la"` with a `readonly` role certificate, expect `PermissionDenied` with “Error: readonly role cannot start jobs”.
- **Phase 3**:
  - Validate CLI commands and errors (e.g., `jobctl start --command ""`, expect “Error: command cannot be empty”; restart `jobport` during `jobctl status`, expect “Error: server unavailable”).
- **Phase 4**:
  - Confirm streaming of arbitrary output (e.g., `yes | head -n 10000000`, `cat /dev/urandom | head -c 1000`) without crashes.
  - Test concurrent streaming: Run multiple `jobctl stream --job-id <id>` (e.g., `tail -f /var/log/syslog`), verify identical output.
  - Test slow client isolation: Pipe one `jobctl stream --job-id <id>` to `sleep 1`, confirm healthy client receives output without delay.
  - Test client disconnect: Terminate `jobctl stream --job-id <id>` (Ctrl+C), verify server frees resources.
  - Test job failure: Run `jobctl start --command "exit 1"; jobctl stream --job-id <id>`, confirm stream closes with `FailedPrecondition` and `jobctl status` reports failure with `error_message`.
  - Test idle timeout: Run `jobctl stream --job-id <id>`, keep idle for >30 seconds, confirm stream closes with `DeadlineExceeded`.
  - Test invalid job ID: Run `jobctl stream --job-id invalid-uuid`, expect “Error: job not found”.
- **Phase 5**: Validate end-to-end functionality with multiple clients; use `gofmt` and `go vet` for code quality.

## API Specification (Proto)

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
  ```plaintext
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
  ```plaintext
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
  Output: Streams historical and live output, e.g., `dir1  dir2  file.txt`.

- **RBAC Violation (Stop Job)**:
  ```bash
  jobctl stop --cert client.crt --key client.key --ca ca.crt --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output: `Error: only admins can stop jobs owned by others`.

## Future Work

- Implement persistent storage for job history.
- Add job resource limits using cgroups.
- Support certificate rotation and automated renewal.
- Enhance RBAC with granular policies or ABAC.
- Add metrics for job execution and streaming performance (e.g., Prometheus).
- Expose monitoring metrics (e.g., job execution latency, error rates) via Prometheus for operational insights.
- Support horizontal scaling with multiple `jobport` servers and a shared job store (e.g., Redis) for distributed environments.

## References

- [gRPC Documentation](https://grpc.io/docs/)
- [Go os/exec Package](https://pkg.go.dev/os/exec)
- [Cobra CLI Library](https://github.com/spf13/cobra)