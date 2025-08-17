package jobport

import (
	"context"
	"io"
	"log"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "jobport/api/jobservicepb"
)

// =============================
// Job & JobEntry
// =============================

type Job struct {
	ID        string
	Owner     string
	Command   []string
	Status    pb.JobStatus
	Output    *DynamicBuffer // dynamically growing buffer
	StartedAt time.Time
	Err       error
}

type JobEntry struct {
	Job     *Job
	mu      sync.Mutex
	cmd     *exec.Cmd
	clients map[chan []byte]struct{}
	newData chan []byte
}

// =============================
// DynamicBuffer
// =============================

type DynamicBuffer struct {
	mu     sync.Mutex
	buffer []byte
}

func NewDynamicBuffer() *DynamicBuffer {
	return &DynamicBuffer{
		buffer: make([]byte, 0, 1024*1024), // start 1MB
	}
}

func (db *DynamicBuffer) Write(p []byte) (int, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.buffer = append(db.buffer, p...)
	return len(p), nil
}

func (db *DynamicBuffer) Bytes() []byte {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make([]byte, len(db.buffer))
	copy(out, db.buffer)
	return out
}

// =============================
// JobManager
// =============================

type JobManager struct {
	jobs map[string]*JobEntry
	mu   sync.RWMutex
}

func NewJobManager() *JobManager {
	log.Printf("[%s] [DEBUG] New JobManager created", timestamp())
	return &JobManager{
		jobs: make(map[string]*JobEntry),
	}
}

func (jm *JobManager) GetJobEntry(jobID string) (*JobEntry, bool) {
	jm.mu.RLock()
	defer jm.mu.RUnlock()
	je, ok := jm.jobs[jobID]
	return je, ok
}

func (jm *JobManager) GetStatus(jobID string) (*Job, error) {
	je, ok := jm.GetJobEntry(jobID)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "job %s not found", jobID)
	}
	je.mu.Lock()
	defer je.mu.Unlock()
	return je.Job, nil
}

// =============================
// Job Lifecycle
// =============================

func (jm *JobManager) StartJob(command []string, owner string) (string, error) {
	if len(command) == 0 {
		return "", status.Errorf(codes.InvalidArgument, "command cannot be empty")
	}

	jobID := uuid.New().String()
	job := &Job{
		ID:        jobID,
		Owner:     owner,
		Command:   command,
		Status:    pb.JobStatus_RUNNING,
		StartedAt: time.Now(),
		Output:    NewDynamicBuffer(),
	}

	cmd := exec.CommandContext(context.Background(), command[0], command[1:]...)
	je := &JobEntry{
		Job: job,
		cmd: cmd,
	}

	je.initBroadcaster()

	jm.mu.Lock()
	jm.jobs[jobID] = je
	jm.mu.Unlock()

	go je.executeJob()

	return jobID, nil
}

func (jm *JobManager) StopJob(jobID string) error {
	je, exists := jm.GetJobEntry(jobID)
	if !exists {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	je.mu.Lock()
	defer je.mu.Unlock()

	if je.Job.Status != pb.JobStatus_RUNNING {
		return status.Errorf(codes.FailedPrecondition, "job %s not running", jobID)
	}

	if je.cmd != nil && je.cmd.Process != nil {
		if err := je.cmd.Process.Signal(os.Interrupt); err != nil {
			log.Printf("[DEBUG] Failed to send interrupt: %v", err)
		}
		done := make(chan error, 1)
		go func() { done <- je.cmd.Wait() }()

		select {
		case <-time.After(2 * time.Second):
			if err := je.cmd.Process.Kill(); err != nil {
				log.Printf("[DEBUG] Failed to kill job %s: %v", jobID, err)
			}
		case <-done:
		}
	}

	je.Job.Status = pb.JobStatus_STOPPED
	je.Job.Err = status.Errorf(codes.Canceled, "stopped by user")

	close(je.newData)
	return nil
}

// =============================
// Job Execution & Broadcasting
// =============================

func (je *JobEntry) initBroadcaster() {
	je.newData = make(chan []byte, 128)
	je.clients = make(map[chan []byte]struct{})

	go func() {
		for data := range je.newData {
			je.mu.Lock()
			for ch := range je.clients {
				select {
				case ch <- data:
				default:
					// drop only for this client if channel full
				}
			}
			je.mu.Unlock()
		}
		je.mu.Lock()
		for ch := range je.clients {
			close(ch)
		}
		je.clients = nil
		je.mu.Unlock()
	}()
}

func (je *JobEntry) broadcastOutput(data []byte) {
	select {
	case je.newData <- data:
	default:
	}
}

func (je *JobEntry) executeJob() {
	stdoutPipe, _ := je.cmd.StdoutPipe()
	stderrPipe, _ := je.cmd.StderrPipe()

	if err := je.cmd.Start(); err != nil {
		je.mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = err
		je.mu.Unlock()
		close(je.newData)
		return
	}

	go je.streamPipe(stdoutPipe)
	go je.streamPipe(stderrPipe)

	err := je.cmd.Wait()

	je.mu.Lock()
	defer je.mu.Unlock()

	if err != nil {
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = err
	} else {
		je.Job.Status = pb.JobStatus_COMPLETED
	}

	close(je.newData)
}

func (je *JobEntry) streamPipe(pipe io.ReadCloser) {
	buf := make([]byte, 16*1024)
	for {
		n, err := pipe.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])
			je.Job.Output.Write(data)
			je.broadcastOutput(data)
		}
		if err != nil {
			return
		}
	}
}

// =============================
// Client Subscription
// =============================

const maxChunkSize = 1 << 20 // 1 MiB

func (je *JobEntry) SubscribeClient() <-chan []byte {
	ch := make(chan []byte, 64)
	je.mu.Lock()
	if je.clients == nil {
		je.initBroadcaster()
	}
	je.clients[ch] = struct{}{}
	history := je.Job.Output.Bytes()
	je.mu.Unlock()

	go func() {
		for len(history) > 0 {
			n := maxChunkSize
			if len(history) < n {
				n = len(history)
			}
			chunk := history[:n]
			history = history[n:]
			ch <- chunk
		}
	}()

	return ch
}

func (jm *JobManager) StreamOutput(ctx context.Context, jobID string, send func([]byte) error) error {
	je, ok := jm.GetJobEntry(jobID)
	if !ok {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	clientCh := je.SubscribeClient()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case data, ok := <-clientCh:
			if !ok {
				return nil
			}
			if len(data) == 0 {
				continue
			}
			if err := send(data); err != nil {
				return err
			}
		}
	}
}

// =============================
// Helper
// =============================

func timestamp() string {
	return time.Now().Format("2006-01-02 15:04:05.000")
}
