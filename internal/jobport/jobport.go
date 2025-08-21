package jobport

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "jobport/api/jobservicepb"
)

// DynamicBuffer is a thread-safe buffer that implements io.Writer and signals writes.
type DynamicBuffer struct {
	data   []byte
	mu     sync.Mutex
	notify chan struct{} // Channel to signal writes (passed from JobEntry)
}

func NewDynamicBuffer(notify chan struct{}) *DynamicBuffer {
	return &DynamicBuffer{
		data:   make([]byte, 0),
		notify: notify,
	}
}

func (b *DynamicBuffer) Write(p []byte) (n int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.data = append(b.data, p...)
	n = len(p)
	// Signal write to notify streaming clients
	select {
	case b.notify <- struct{}{}:
	default:
	}
	return n, nil
}

func (b *DynamicBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data
}

type Job struct {
	ID        string
	Owner     string
	Command   []string
	Status    pb.JobStatus
	Output    *DynamicBuffer
	StartedAt time.Time
	Err       error
}

type JobEntry struct {
	Job    *Job
	Mu     sync.Mutex
	cmd    *exec.Cmd
	ctx    context.Context
	notify chan struct{}
}

type JobManager struct {
	jobs map[string]*JobEntry
	mu   sync.RWMutex
}

func NewJobManager() *JobManager {
	return &JobManager{
		jobs: make(map[string]*JobEntry),
	}
}

func generateUUID() string {
	// Placeholder for UUIDv4 generation (e.g., using github.com/google/uuid)
	return "123e4567-e89b-12d3-a456-426614174000"
}

func (jm *JobManager) StartJob(command []string, owner string) (string, error) {
	if len(command) == 0 {
		return "", status.Error(codes.InvalidArgument, "command cannot be empty")
	}
	id := generateUUID()
	ctx, cancel := context.WithCancel(context.Background())
	notify := make(chan struct{}, 1)
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	je := &JobEntry{
		Job: &Job{
			ID:        id,
			Owner:     owner,
			Command:   command,
			Status:    pb.JobStatus_RUNNING,
			Output:    NewDynamicBuffer(notify),
			StartedAt: time.Now(),
		},
		cmd:    cmd,
		ctx:    ctx,
		notify: notify,
	}
	// Set Stdout and Stderr to the same DynamicBuffer
	cmd.Stdout = je.Job.Output
	cmd.Stderr = je.Job.Output
	if err := cmd.Start(); err != nil {
		cancel()
		return "", status.Errorf(codes.InvalidArgument, "start command: %v", err)
	}
	jm.mu.Lock()
	jm.jobs[id] = je
	jm.mu.Unlock()
	// Goroutine to wait for process completion and update state
	go func() {
		err := cmd.Wait()
		je.Mu.Lock()
		defer je.Mu.Unlock()
		if err != nil {
			je.Job.Status = pb.JobStatus_FAILED
			je.Job.Err = err
		} else {
			je.Job.Status = pb.JobStatus_COMPLETED
		}
		cancel()
		// Signal completion to streamers
		select {
		case je.notify <- struct{}{}:
		default:
		}
	}()
	return id, nil
}

func (jm *JobManager) StopJob(jobID string) error {
	jm.mu.RLock()
	je, exists := jm.jobs[jobID]
	jm.mu.RUnlock()
	if !exists {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}
	je.Mu.Lock()
	defer je.Mu.Unlock()
	if je.Job.Status != pb.JobStatus_RUNNING {
		return status.Errorf(codes.FailedPrecondition, "job %s not running", jobID)
	}
	if err := je.cmd.Process.Signal(os.Interrupt); err != nil {
		return status.Errorf(codes.Internal, "signal interrupt: %v", err)
	}
	// Wait for graceful termination (2s grace period)
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-je.ctx.Done():
	case <-timer.C:
		if err := je.cmd.Process.Kill(); err != nil {
			return status.Errorf(codes.Internal, "kill process: %v", err)
		}
	}
	je.Job.Status = pb.JobStatus_STOPPED
	je.Job.Err = fmt.Errorf("stopped by user")
	// Signal stop to streamers
	select {
	case je.notify <- struct{}{}:
	default:
	}
	return nil
}

func (jm *JobManager) GetStatus(jobID string) (*Job, error) {
	jm.mu.RLock()
	je, exists := jm.jobs[jobID]
	jm.mu.RUnlock()
	if !exists {
		return nil, status.Errorf(codes.NotFound, "job %s not found", jobID)
	}
	je.Mu.Lock()
	defer je.Mu.Unlock()
	return je.Job, nil
}

func (jm *JobManager) GetJobEntry(jobID string) (*JobEntry, bool) {
	jm.mu.RLock()
	defer jm.mu.RUnlock()
	je, exists := jm.jobs[jobID]
	return je, exists
}

func (jm *JobManager) StreamOutput(ctx context.Context, jobID string, send func([]byte) error) error {
	jm.mu.RLock()
	je, exists := jm.jobs[jobID]
	jm.mu.RUnlock()
	if !exists {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}
	const maxChunkSize = 1 << 20 // 1 MiB
	const idleTimeoutDuration = 30 * time.Second
	timer := time.NewTimer(idleTimeoutDuration)
	defer timer.Stop()
	pos := 0
	for {
		je.Mu.Lock()
		buf := je.Job.Output.Bytes()
		if len(buf) > pos {
			n := min(maxChunkSize, len(buf)-pos)
			chunkCopy := make([]byte, n)
			copy(chunkCopy, buf[pos:pos+n])
			je.Mu.Unlock()
			if err := send(chunkCopy); err != nil {
				return err
			}
			pos += n
			timer.Reset(idleTimeoutDuration)
			continue
		}
		if je.Job.Status != pb.JobStatus_RUNNING {
			je.Mu.Unlock()
			if je.Job.Status == pb.JobStatus_FAILED {
				return status.Errorf(codes.FailedPrecondition, je.Job.Err.Error())
			}
			return nil
		}
		je.Mu.Unlock()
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

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
