package jobport

import (
	"context"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/exp/slog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "jobport/api/jobservicepb"
)

// =============================
// Job & JobEntry
// =============================

// Job represents a single job with its metadata and state.
type Job struct {
	ID        string         // Unique identifier for the job (UUID).
	Owner     string         // User who started the job (from client certificate CN).
	Command   []string       // Command and arguments to execute.
	Status    pb.JobStatus   // Current status (RUNNING, COMPLETED, STOPPED, FAILED).
	Output    *DynamicBuffer // Buffer for capturing stdout/stderr output.
	StartedAt time.Time      // Timestamp when the job started.
	Err       error          // Error if the job failed or was stopped.
}

// JobEntry holds the job state and execution context, with synchronization primitives.
type JobEntry struct {
	Job    *Job            // The job metadata and state.
	Mu     sync.Mutex      // Mutex to protect access to Job fields (exported for server access).
	cmd    *exec.Cmd       // The running command (unexported to encapsulate execution).
	ctx    context.Context // Context for canceling the job.
	notify chan struct{}   // Buffered channel to signal output or status changes.
}

// GetStatus safely retrieves the job's status with mutex protection.
func (je *JobEntry) GetStatus() pb.JobStatus {
	je.Mu.Lock()
	defer je.Mu.Unlock()
	return je.Job.Status
}

// =============================
// DynamicBuffer
// =============================

// DynamicBuffer is a thread-safe buffer for accumulating job output (stdout/stderr).
type DynamicBuffer struct {
	mu     sync.Mutex // Mutex to protect buffer access.
	buffer []byte     // Dynamically growing byte slice for output.
}

// NewDynamicBuffer creates a new buffer with an initial capacity of 4KB.
func NewDynamicBuffer() *DynamicBuffer {
	return &DynamicBuffer{
		buffer: make([]byte, 0, 4096), // Pre-allocate 4KB to reduce reallocations.
	}
}

// Write appends data to the buffer, returning the number of bytes written.
func (db *DynamicBuffer) Write(p []byte) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.buffer = append(db.buffer, p...)
	return len(p), nil
}

// Bytes returns a copy of the buffer's contents.
func (db *DynamicBuffer) Bytes() []byte {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make([]byte, len(db.buffer))
	copy(out, db.buffer)
	return out
}

// Len returns the current length of the buffer.
func (db *DynamicBuffer) Len() int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return len(db.buffer)
}

// =============================
// JobManager
// =============================

// JobManager manages a collection of jobs, providing thread-safe access.
type JobManager struct {
	jobs map[string]*JobEntry // Map of job IDs to JobEntry objects.
	mu   sync.RWMutex         // RWMutex for concurrent access to the jobs map.
}

// NewJobManager initializes a new JobManager with an empty job map.
func NewJobManager() *JobManager {
	slog.Debug("New JobManager created", "timestamp", timestamp())
	return &JobManager{
		jobs: make(map[string]*JobEntry),
	}
}

// GetJobEntry retrieves a JobEntry by ID, validating the ID as a UUID.
func (jm *JobManager) GetJobEntry(jobID string) (*JobEntry, bool) {
	if _, err := uuid.Parse(jobID); err != nil {
		return nil, false // Invalid UUID format.
	}
	jm.mu.RLock()
	defer jm.mu.RUnlock()
	je, ok := jm.jobs[jobID]
	return je, ok
}

// GetStatus returns the Job object for a given ID, with mutex protection.
func (jm *JobManager) GetStatus(jobID string) (*Job, error) {
	je, ok := jm.GetJobEntry(jobID)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "job %s not found", jobID)
	}
	je.Mu.Lock()
	defer je.Mu.Unlock()
	return je.Job, nil
}

// =============================
// Job Lifecycle
// =============================

// StartJob creates and starts a new job, returning its ID.
func (jm *JobManager) StartJob(command []string, owner string) (string, error) {
	if len(command) == 0 {
		return "", status.Errorf(codes.InvalidArgument, "command cannot be empty")
	}

	// Validate that the executable exists on the system.
	executable := command[0]
	if _, err := exec.LookPath(executable); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "executable %s not found", executable)
	}

	// Create a cancellable context for the job.
	ctx, cancel := context.WithCancel(context.Background())
	jobID := uuid.New().String()
	job := &Job{
		ID:        jobID,
		Owner:     owner,
		Command:   command,
		Status:    pb.JobStatus_RUNNING,
		StartedAt: time.Now(),
		Output:    NewDynamicBuffer(),
	}

	// Initialize the command and JobEntry.
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	je := &JobEntry{
		Job:    job,
		cmd:    cmd,
		ctx:    ctx,
		notify: make(chan struct{}, 1), // Buffered channel to avoid blocking signals.
	}

	// Store the JobEntry in the jobs map.
	jm.mu.Lock()
	jm.jobs[jobID] = je
	jm.mu.Unlock()

	// Start job execution in a separate goroutine.
	go je.executeJob(cancel)

	return jobID, nil
}

// StopJob terminates a running job by sending an interrupt signal.
func (jm *JobManager) StopJob(jobID string) error {
	je, exists := jm.GetJobEntry(jobID)
	if !exists {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	je.Mu.Lock()
	defer je.Mu.Unlock()

	if je.Job.Status != pb.JobStatus_RUNNING {
		return status.Errorf(codes.FailedPrecondition, "job %s not running", jobID)
	}

	if je.cmd != nil && je.cmd.Process != nil {
		// Send interrupt signal to allow graceful termination.
		if err := je.cmd.Process.Signal(os.Interrupt); err != nil {
			slog.Debug("Failed to send interrupt", "job_id", jobID, "err", err)
		}
		done := make(chan error, 1)
		go func() { done <- je.cmd.Wait() }()

		// Wait for termination or force kill after 2 seconds.
		select {
		case <-time.After(2 * time.Second):
			if err := je.cmd.Process.Kill(); err != nil {
				slog.Debug("Failed to kill job", "job_id", jobID, "err", err)
			}
		case <-done:
		}
	}

	// Update job status to STOPPED and set error.
	je.Job.Status = pb.JobStatus_STOPPED
	je.Job.Err = status.Errorf(codes.Canceled, "stopped by user")
	// Signal streamers of status change.
	select {
	case je.notify <- struct{}{}:
	default:
		// Non-blocking send to avoid blocking if channel is full.
	}

	return nil
}

// =============================
// Job Execution
// =============================

// executeJob runs the job's command and manages its lifecycle.
func (je *JobEntry) executeJob(cancel context.CancelFunc) {
	defer cancel() // Ensure context is canceled when job completes or fails.

	// Set up stdout and stderr pipes for capturing output.
	stdoutPipe, err := je.cmd.StdoutPipe()
	if err != nil {
		je.Mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = status.Errorf(codes.InvalidArgument, "failed to get stdout pipe: %v", err)
		select {
		case je.notify <- struct{}{}: // Signal streamers of failure.
		default:
		}
		je.Mu.Unlock()
		return
	}
	stderrPipe, err := je.cmd.StderrPipe()
	if err != nil {
		je.Mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = status.Errorf(codes.InvalidArgument, "failed to get stderr pipe: %v", err)
		select {
		case je.notify <- struct{}{}: // Signal streamers of failure.
		default:
		}
		je.Mu.Unlock()
		return
	}

	// Start the command.
	if err := je.cmd.Start(); err != nil {
		slog.Error("Failed to start command", "command", je.Job.Command, "err", err)
		je.Mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = status.Errorf(codes.InvalidArgument, "failed to start command: %v", err)
		select {
		case je.notify <- struct{}{}: // Signal streamers of failure.
		default:
		}
		je.Mu.Unlock()
		return
	}

	// Stream stdout and stderr in separate goroutines.
	go je.streamPipe(stdoutPipe, "stdout")
	go je.streamPipe(stderrPipe, "stderr")

	// Wait for the command to complete.
	err = je.cmd.Wait()
	je.Mu.Lock()
	defer je.Mu.Unlock()

	if err != nil {
		slog.Error("Command failed", "command", je.Job.Command, "err", err)
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = status.Errorf(codes.FailedPrecondition, "command failed: %v", err)
	} else {
		je.Job.Status = pb.JobStatus_COMPLETED
	}

	// Signal streamers of status change.
	select {
	case je.notify <- struct{}{}:
	default:
		// Non-blocking send to avoid blocking if channel is full.
	}
}

// streamPipe reads from a pipe (stdout/stderr) and writes to the job's output buffer.
func (je *JobEntry) streamPipe(pipe io.ReadCloser, pipeName string) {
	defer pipe.Close()
	buf := make([]byte, 16*1024) // 16KB read buffer.
	for {
		n, err := pipe.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])
			je.Mu.Lock()
			je.Job.Output.Write(data) // Append output to buffer.
			select {
			case je.notify <- struct{}{}: // Signal streamers of new output.
			default:
				// Non-blocking send to avoid blocking if channel is full.
			}
			je.Mu.Unlock()
		}
		if err != nil {
			if err != io.EOF {
				slog.Debug("Error reading from pipe", "pipe", pipeName, "job_id", je.Job.ID, "err", err)
			}
			return // Exit on EOF or error.
		}
	}
}

// =============================
// Streaming Output
// =============================

const (
	maxChunkSize        = 1 << 20          // 1 MiB max chunk size for streaming.
	idleTimeoutDuration = 30 * time.Second // Timeout for idle streams.
)

// StreamOutput sends job output to the client in real-time, stopping gracefully for COMPLETED/STOPPED jobs.
func (jm *JobManager) StreamOutput(ctx context.Context, jobID string, send func([]byte) error) error {
	je, ok := jm.GetJobEntry(jobID)
	if !ok {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	var lastSend time.Time = time.Now()
	timer := time.NewTimer(idleTimeoutDuration)
	defer timer.Stop()

	pos := 0 // Tracks the position in the output buffer sent to the client.
	for {
		je.Mu.Lock()
		buf := je.Job.Output.Bytes()
		if len(buf) > pos {
			// Send available output in chunks up to maxChunkSize.
			n := min(maxChunkSize, len(buf)-pos)
			chunkCopy := make([]byte, n)
			copy(chunkCopy, buf[pos:pos+n])
			je.Mu.Unlock()

			if err := send(chunkCopy); err != nil {
				return err // Client disconnected or send failed.
			}

			pos += n
			lastSend = time.Now()
			timer.Reset(idleTimeoutDuration)
			continue
		}

		// Check job status and exit if not running.
		if je.Job.Status != pb.JobStatus_RUNNING {
			je.Mu.Unlock()
			if je.Job.Status == pb.JobStatus_FAILED {
				return status.Errorf(codes.FailedPrecondition, je.Job.Err.Error())
			}
			// COMPLETED or STOPPED: return nil for graceful closure.
			return nil
		}
		je.Mu.Unlock()

		// Check for idle timeout.
		if time.Since(lastSend) > idleTimeoutDuration {
			return status.Errorf(codes.DeadlineExceeded, "idle timeout")
		}

		// Wait for new output, status change, or client cancellation.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-je.notify:
			continue
		case <-timer.C:
			return status.Errorf(codes.DeadlineExceeded, "idle timeout")
		}
	}
}

// =============================
// Helpers
// =============================

// timestamp returns the current time in a formatted string.
func timestamp() string {
	return time.Now().Format("2006-01-02 15:04:05.000")
}

// min returns the smaller of two integers.
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
