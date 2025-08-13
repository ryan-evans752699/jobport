# RFD 001: jobport — Lightweight Job Execution Service with mTLS and RBAC

**RFD Number**: 001  
**Title**: Lightweight Job Execution Service with mTLS and RBAC  
**Author(s)**: Ryan Evans <revans752699@gmail.com>  
**Date**: 2025-08-12  
**Status**: Draft  
**Implementor(s)**: TBD  
**Status History**:  
- 2025-08-12: Draft created  
- 2025-08-12: Updated for Level 4 requirements with in-memory storage and notification mechanism

## Background

Modern distributed systems require secure, lightweight mechanisms to execute and manage jobs remotely. Existing solutions often lack fine-grained access control, real-time output streaming, or rely on heavy dependencies that increase complexity. The `jobport` service addresses these gaps by providing a minimal job execution system with mutual TLS (mTLS) authentication and role-based access control (RBAC), tailored for environments where security and simplicity are paramount.

In this project, in-memory storage for job state and output is acceptable due to challenge constraints and a focus on simplicity and performance, avoiding the overhead of persistent storage.

## What

A secure, lightweight job execution service with a gRPC API and CLI for authenticated and role-based execution of Linux commands, supporting real-time output streaming and in-memory job storage.

## Why

Provide a minimal, secure system that allows authenticated clients to execute Linux commands, stream job output in real-time, and manage jobs with simple RBAC.

## Goals

- Provide a lightweight job execution service with minimal dependencies.
- Ensure secure communication using mTLS with client certificate verification.
- Implement RBAC with roles (owner, admin, readonly) based on client certificate fields.
- Support real-time streaming of job output with immediate forwarding from the underlying process.
- Use in-memory storage for jobs and their output (full history from start to current time).
- Handle arbitrary process output from any server process.

## Non-Goals

- Persistent storage of job history (in-memory storage is sufficient).
- Support for complex workflow orchestration or job dependencies.
- Integration with external authentication systems beyond mTLS.
- Support for non-Linux operating systems.
- Resource limits or cgroup integration (deferred to future work).
- No shell evaluation is done to avoid injection attacks.
- Support for multiple concurrent consumers streaming the same job output (only one consumer per stream).

## Design Details

### Architecture

- **CLI (jobctl)**: A user-facing client that authenticates with client certificates and communicates with the API server via mTLS. It supports commands like `start`, `stop`, `status`, and `stream`. CLI users configure the client certificate, private key, and CA certificate file paths via command-line flags or environment variables.
- **API Server**: A gRPC server that handles mTLS, verifies client certificates against a trusted CA, extracts client identity (CN) and role (OU), enforces RBAC, and delegates job execution to the `jobmanager` library. The API mirrors the library’s functionality exactly. The server handles graceful shutdown by cleaning up running jobs and goroutines (planned for future phases).
- **jobmanager (library)**: A Go package managing job lifecycle, in-memory storage, output streaming, and RBAC enforcement. It executes jobs as OS processes using Go’s `os/exec` package and forwards output immediately to subscribed clients via channels.
- **OS Process**: Jobs are executed as OS processes, with stdout and stderr captured and forwarded in real-time to the API server for streaming.

### Data Model

```go
type Job struct {
    ID        string        // UUIDv4 unique identifier
    Owner     string        // Extracted from client cert CN
    Command   []string      // Command and args for execution
    Status    string        // "running", "stopped", "completed"
    Output    bytes.Buffer  // Combined stdout and stderr history (full output from start)
    OutputCh  chan []byte   // Live streaming channel for real-time output
    StartedAt time.Time     // Job start time (RFC3339)
    EndedAt   *time.Time    // Job end time or nil if running
}

type JobEntry struct {
    Job  *Job         // Job data
    mu   sync.Mutex   // Per-job mutex for thread-safe access
}

type JobManager struct {
    jobs map[string]*JobEntry // Thread-safe map of job entries
    mu   sync.RWMutex         // Mutex for map access
}
```
- The **JobEntry** struct encapsulates a Job with a dedicated `sync.Mutex` to ensure thread-safe access to `Job.Output` and `Job.OutputCh` during concurrent operations (e.g., streaming and status retrieval).
- The **JobManager** struct uses a `sync.RWMutex` to protect the jobs map, allowing multiple readers (e.g., `GetStatus`) and exclusive writers (e.g., `StartJob`), preventing data races.

### Notification Mechanism

To ensure immediate output forwarding:

- The **jobmanager** library uses Go’s `os/exec` package to execute jobs and captures stdout/stderr via pipes.
- Output is read in real-time using a dedicated goroutine per job, writing to the `Job.OutputCh` channel within a `JobEntry.mu` lock to prevent data races.
- The API server subscribes to `Job.OutputCh` for each `StreamOutput` request, forwarding output to clients as soon as it’s received, with backpressure handled via buffered channels (e.g., `make(chan []byte, 100)`) to avoid networking issues.
- The `Job.Output` buffer stores the full output history (from start to current time) in memory for retrieval via `GetStatus` or `StreamOutput`, protected by `JobEntry.mu`.
- Goroutines are cleaned up by closing `OutputCh` when the job process terminates (e.g., via `cmd.Wait()`), to prevent leaks and concurrency pitfalls.

Example goroutine reading and forwarding output:

```go
go func() {
    scanner := bufio.NewScanner(multi)
    for scanner.Scan() {
        data := scanner.Bytes()
        jobEntry.mu.Lock()
        jobEntry.Job.Output.Write(data)
        jobEntry.mu.Unlock()
        jobEntry.Job.OutputCh <- data
    }
    close(jobEntry.Job.OutputCh)
}()
```

### API Specification

The API is implemented using gRPC with a direct 1:1 mapping to the `jobmanager` library’s functionality, providing clear separation between transport and business logic.

The full protobuf definition is provided in the [API Specification (Proto)](#api-specification-proto) section.

Key points:
- Unary RPCs for `StartJob`, `StopJob`, and `GetStatus` provide synchronous control and status retrieval.
- `StreamOutput` uses server-side streaming to deliver historical and real-time output chunks efficiently.
- All message fields are designed to be minimal and unambiguous, using bytes for output to support arbitrary data.

The API enforces strict validation on inputs (e.g., non-empty job IDs, valid commands) to reduce server-side errors and potential misuse.

### Certificate Management

- **CA Configuration**: The `jobport` API server is configured with a trusted Certificate Authority (CA) certificate to verify client certificates during the mTLS handshake. The CA’s private key is securely managed by an administrator and never exposed to clients or servers at runtime.
- **Client Certificate Generation**:
  - Clients generate a private key and create a Certificate Signing Request (CSR) embedding their Common Name (CN) and Organizational Unit (OU) to represent identity and role (e.g., `/CN=user@example.com/OU=owner`).
  - The CSR is signed by the CA, producing a client certificate used for mTLS authentication.
  - Clients receive their certificate, private key, and the CA certificate for CLI use.
  - Example OpenSSL commands are provided for transparency and ease of use.
- **Security Best Practices**:
  - Certificate lifetimes and renewal policies should be defined and automated as future work.
  - The system assumes a secure channel for certificate distribution and private key storage.
- **Potential Enhancements**:
  - Support for certificate revocation lists (CRLs) or Online Certificate Status Protocol (OCSP) to revoke compromised or expired certificates.
  - Automated certificate rotation to minimize manual overhead and security risks.

### Authorization

Roles are strictly derived from the client certificate’s Organizational Unit (OU) field, and the Common Name (CN) represents the job owner identity. This simplifies the RBAC model while ensuring strong cryptographic identity binding.

| Role      | Permissions                          |
|-----------|------------------------------------|
| Owner     | View, stop, and stream only own jobs |
| Admin     | View, stop, and stream all jobs      |
| Readonly  | View and stream all jobs; no stop actions |

- The API server enforces these permissions by checking the authenticated client’s CN and OU against the job’s `Owner` and the requested action.
- Authorization checks are performed on every API call, minimizing risk of privilege escalation.
- The model assumes certificate issuance is tightly controlled to prevent role spoofing.
- Future enhancements could include more granular roles or attribute-based access control (ABAC).

### TLS Flow

1. The CLI loads the user’s client certificate, private key, and the cluster CA certificate, ensuring trusted communication.
2. During connection to the API server, the CLI presents its client certificate as part of the TLS handshake.
3. The API server enforces `RequireAndVerifyClientCert`, validating the client certificate against the trusted CA certificate.
4. Upon successful verification, the server extracts the Common Name (CN) as the client identity and the Organizational Unit (OU) as the role.
5. Subsequent API calls are authorized based on the CN and OU, ensuring clients can only perform permitted actions.

**Additional Notes:**
- Mutual TLS guarantees both server and client identities, protecting against man-in-the-middle attacks.
- The server must carefully validate certificates to avoid acceptance of expired or revoked certificates (though revocation is currently a future work item).
- Certificate validation includes checking expiration and CA trust chains.

### In-Memory Storage

- Jobs and their outputs are stored entirely in memory within the `jobmanager` library, using a thread-safe map (`map[string]*JobEntry`).
- The `Job.Output` buffer maintains the complete combined stdout and stderr history from job start to the current moment, enabling retrieval of full output at any time.
- No persistence or disk storage is implemented, aligning with the challenge scope and minimizing complexity.
- To prevent uncontrolled memory growth in future iterations, output size limits or eviction policies may be considered.

### Handling Arbitrary Process Output

- The `jobmanager` executes arbitrary Linux commands using `os/exec` without shell interpretation, accepting a command slice (`[]string`) directly to avoid injection risks.
- Output is handled as raw byte streams to support text, binary data, or any other output format transparently.
- The live output channel (`OutputCh`) streams byte slices (`[]byte`), ensuring compatibility with any process output without data corruption.
- The in-memory `Job.Output` buffer aggregates all output to provide historical data during status queries or when a new client starts streaming.
- This design supports diverse job output types, including logs, binary data, and long-running streaming outputs.

### Design Considerations

#### Job ID Format

- UUIDv4 is selected for job IDs to guarantee global uniqueness without centralized coordination, reducing collision risks in distributed environments.
- Using UUIDs prevents leaking metadata like job creation order or count, enhancing privacy and security.
- While incrementing IDs or timestamps could simplify debugging, they introduce risks in distributed setups and possible metadata leakage.
- UUID storage overhead is minor and justified by its benefits and widespread Go library support.
- **Open Questions:**
  - Should flexibility be allowed for other ID schemes if clients require it?
  - Are there integration constraints mandating a specific ID format?

#### Security Model

- Authentication and authorization are embedded in client certificates via mTLS, with CN representing identity and OU representing role.
- This eliminates dependencies on external auth systems and reduces attack surface.
- Certificate revocation and rotation are not implemented initially, flagged as future work to improve security lifecycle management.
- Commands are executed directly via `os/exec` with argument arrays, avoiding shell parsing to prevent command injection vulnerabilities.
- **Open Questions:**
  - Should certificate lifecycle management (revocation, rotation) be prioritized earlier to mitigate compromised credentials?
  - Are additional layers of authorization needed beyond RBAC (e.g., attribute-based access control)?

#### Output Streaming and Buffering

- In-memory buffering of complete job output enables immediate access and replay but risks high memory consumption for lengthy or verbose jobs.
- Backpressure is addressed by buffering output channels to decouple job output from client consumption speed, avoiding blocking the job process.
- The system must handle slow or disconnected clients gracefully, avoiding resource leaks or deadlocks.
- Considerations for future improvements include output size limits, drop policies, or segmented streaming.
- **Open Questions:**
  - What are the expected upper bounds on job output volume or runtime to validate this approach?
  - Should backpressure or output trimming policies be configurable or automatic?

---

### Implementation Plan

#### Phase 1: Core Job Lifecycle and In-Memory Storage
- Implement thread-safe job lifecycle management in `jobmanager` with job creation, starting, and stopping.
- Store job metadata and full output in-memory, validating by executing simple commands and inspecting output buffers.
- Deliverables: A working `jobmanager` library supporting basic job management and output capture.
- Rationale: Establish foundational functionality with minimal complexity and dependencies.

#### Phase 2: gRPC API Server with mTLS and RBAC
- Build the API server with mTLS client certificate verification using a trusted CA.
- Enforce RBAC based on CN and OU fields for authorization.
- Implement RPCs `StartJob`, `StopJob`, and `GetStatus` mapped directly to `jobmanager` functions.
- Deliverables: Secure API server validated with simple tests for mTLS and RBAC.
- Rationale: Provide secure, role-aware access to job management.

#### Phase 3: CLI Integration
- Develop the `jobctl` CLI with commands mapped 1:1 to API RPCs.
- Integrate client certificate handling for mTLS authentication.
- Deliverables: Functional CLI enabling users to start, stop, and query jobs.
- Rationale: Complete the user-facing interface with straightforward command mapping.

#### Phase 4: Real-Time Output Streaming
- Implement real-time job output forwarding via channels and goroutines.
- Add `StreamOutput` RPC for streaming combined historical and live output.
- Validate support for arbitrary output types and large logs.
- Deliverables: Streaming functionality with manual validation of output continuity and correctness.
- Rationale: Provide responsive, real-time feedback on job execution status.

---

### Testing Plan

- Employ minimal, manual validation tests for each phase to ensure correct functionality without complexity.
- Test scenarios include:
  - Job lifecycle correctness (create, start, stop) and output buffering.
  - mTLS authentication and RBAC enforcement with varying client certificates.
  - CLI command correctness and seamless API interaction.
  - Real-time streaming of textual, binary, and large-volume outputs.
- Testing rationale emphasizes simplicity and iterative validation aligned with Level 4 challenge scope.

---

### Security Considerations

- All communication is secured with mutual TLS using verified client certificates issued by a trusted CA.
- Client identity (CN) and role (OU) fields in certificates enforce strict, role-based authorization.
- Direct execution of commands via `os/exec` with argument arrays mitigates injection attack risks.
- No persistent job data storage reduces long-term exposure risk.
- Revocation and rotation of certificates are acknowledged as security enhancements planned for future iterations.
- Emphasis is placed on minimal attack surface and principle of least privilege for job operations.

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
}

message GetStatusRequest {
  string job_id = 1;
}

enum JobStatus {
  UNKNOWN = 0;
  RUNNING = 1;
  STOPPED = 2;
  COMPLETED = 3;
}

message GetStatusResponse {
  JobStatus status = 1;
  string owner = 2;
  string started_at = 3; // RFC3339 string
  string ended_at = 4;   // empty if not ended
  bytes output = 5;      // Full output history from start
}

message StreamOutputRequest {
  string job_id = 1;
}

message OutputChunk {
  bytes data = 1;        // Real-time output chunk
}

service JobService {
  rpc StartJob(StartJobRequest) returns (StartJobResponse);
  rpc StopJob(StopJobRequest) returns (StopJobResponse);
  rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);
  rpc StreamOutput(StreamOutputRequest) returns (stream OutputChunk);
}
```

## Example CLI Invocations

The `jobctl` CLI provides a 1:1 mapping to the API and library, using Cobra for command-line parsing. Below are example invocations:

- **Start a Job**:
  ```bash
  jobctl start --cert client.crt --key client.key --ca ca.crt \
    --command "ls -la"
  ```
  Output: `Job started with ID: 123e4567-e89b-12d3-a456-426614174000`

- **Stop a Job**:
  ```bash
  jobctl stop --cert client.crt --key client.key --ca ca.crt \
    --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output: `Job stopped successfully`

- **Get Job Status**:
  ```bash
  jobctl status --cert client.crt --key client.key --ca ca.crt \
    --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output:
  ```plaintext
  Job ID: 123e4567-e89b-12d3-a456-426614174000
  Status: running
  Owner: user@example.com
  Started: 2025-08-12T10:00:00Z
  Output: <full job output>
  ```

- **Stream Job Output**:
  ```bash
  jobctl stream --cert client.crt --key client.key --ca ca.crt \
    --job-id 123e4567-e89b-12d3-a456-426614174000
  ```
  Output: Streams historical and live output in real-time, e.g., `dir1  dir2  file.txt`.

## Future Work

- Implement persistent storage for job history using a database or file system.
- Add job resource limits using cgroups for CPU and memory constraints.
- Support certificate rotation, revocation, and automated renewal.
- Enhance RBAC with more granular policies and role definitions.
- Allow multiple concurrent consumers for job output streams.

## References

- [gRPC Documentation](https://grpc.io/docs/)
- [Go os/exec Package](https://pkg.go.dev/os/exec)
- [Cobra CLI Library](https://github.com/spf13/cobra)
