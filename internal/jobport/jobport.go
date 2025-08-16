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

// Job represents a single background job
type Job struct {
	ID        string       // unique identifier
	Owner     string       // client who started the job
	Command   []string     // command executed
	Status    pb.JobStatus // current job status
	Output    *RingBuffer  // accumulated stdout/stderr
	StartedAt time.Time    // start time
	EndedAt   *time.Time   // end time (nil if running)
	Err       error        // any error encountered
}

// JobEntry wraps a Job and manages execution + broadcasting to clients
type JobEntry struct {
	Job       *Job
	mu        sync.Mutex
	cmd       *exec.Cmd
	clients   map[chan []byte]struct{} // active client subscriptions
	broadcast chan []byte              // live output broadcaster
}

// JobManager keeps track of all jobs in the system
type JobManager struct {
	jobs          map[string]*JobEntry
	mu            sync.RWMutex
	maxOutputSize int // e.g., 5 * 1024 * 1024
}

// =============================
// Ring Buffer for Job Output
// =============================

type RingBuffer struct {
	mu     sync.Mutex
	buffer []byte
	size   int
	start  int
	length int
}

func NewRingBuffer(size int) *RingBuffer {
	return &RingBuffer{buffer: make([]byte, size), size: size}
}

func (rb *RingBuffer) Write(p []byte) (int, error) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	for _, b := range p {
		if rb.length < rb.size {
			rb.buffer[(rb.start+rb.length)%rb.size] = b
			rb.length++
		} else {
			// overwrite oldest
			rb.buffer[rb.start] = b
			rb.start = (rb.start + 1) % rb.size
		}
	}
	return len(p), nil
}

func (rb *RingBuffer) Bytes() []byte {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	out := make([]byte, rb.length)
	for i := 0; i < rb.length; i++ {
		out[i] = rb.buffer[(rb.start+i)%rb.size]
	}
	return out
}

// =============================
// JobManager Methods
// =============================

const DefaultMaxOutput = 5 * 1024 * 1024 // 5 MB

// NewJobManager initializes an empty JobManager
func NewJobManager() *JobManager {
	log.Printf("[%s] [DEBUG] New JobManager created", timestamp())
	return &JobManager{
		jobs:          make(map[string]*JobEntry),
		maxOutputSize: DefaultMaxOutput,
	}
}

// GetJobEntry retrieves a JobEntry by ID
func (jm *JobManager) GetJobEntry(jobID string) (*JobEntry, bool) {
	jm.mu.RLock()
	defer jm.mu.RUnlock()
	je, ok := jm.jobs[jobID]
	log.Printf("[%s] [DEBUG] GetJobEntry(%s) found=%v", timestamp(), jobID, ok)
	return je, ok
}

// GetStatus returns the current state of a Job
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

// StartJob creates and runs a new Job asynchronously
func (jm *JobManager) StartJob(command []string, owner string) (string, error) {
	log.Printf("[%s] [DEBUG] StartJob called by %s with command: %v", timestamp(), owner, command)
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
		Output:    NewRingBuffer(jm.maxOutputSize),
	}

	cmd := exec.CommandContext(context.Background(), command[0], command[1:]...)
	je := &JobEntry{
		Job:       job,
		cmd:       cmd,
		clients:   make(map[chan []byte]struct{}),
		broadcast: make(chan []byte),
	}

	jm.mu.Lock()
	jm.jobs[jobID] = je
	jm.mu.Unlock()

	go je.executeJob()

	return jobID, nil
}

// StopJob attempts to terminate a running Job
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
		log.Printf("[DEBUG] Sending interrupt to job %s", jobID)
		if err := je.cmd.Process.Signal(os.Interrupt); err != nil {
			log.Printf("[DEBUG] Failed to send interrupt: %v", err)
		}

		done := make(chan error, 1)
		go func() { done <- je.cmd.Wait() }()

		select {
		case <-time.After(2 * time.Second):
			log.Printf("[DEBUG] Job %s did not exit on interrupt, killing", jobID)
			if err := je.cmd.Process.Kill(); err != nil {
				log.Printf("[DEBUG] Failed to kill job %s: %v", jobID, err)
			}
		case err := <-done:
			if err != nil {
				log.Printf("[DEBUG] Job %s exited with error: %v", jobID, err)
			} else {
				log.Printf("[DEBUG] Job %s exited cleanly", jobID)
			}
		}
	}

	je.Job.Status = pb.JobStatus_STOPPED
	now := time.Now()
	je.Job.EndedAt = &now
	je.Job.Err = status.Errorf(codes.Canceled, "stopped by user")

	// Close broadcaster and all client subscriptions
	close(je.broadcast)
	for ch := range je.clients {
		close(ch)
	}
	je.clients = nil

	log.Printf("[DEBUG] Job %s stopped", jobID)
	return nil
}

// =============================
// Job Execution & Broadcasting
// =============================

func (je *JobEntry) executeJob() {
	stdoutPipe, _ := je.cmd.StdoutPipe()
	stderrPipe, _ := je.cmd.StderrPipe()

	if err := je.cmd.Start(); err != nil {
		je.mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = err
		t := time.Now()
		je.Job.EndedAt = &t
		je.mu.Unlock()
		return
	}

	go je.streamPipe(stdoutPipe)
	go je.streamPipe(stderrPipe)

	err := je.cmd.Wait()

	je.mu.Lock()
	defer je.mu.Unlock()
	now := time.Now()
	je.Job.EndedAt = &now

	if err != nil {
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = err
	} else {
		je.Job.Status = pb.JobStatus_COMPLETED
	}

	close(je.broadcast)
	for ch := range je.clients {
		close(ch)
	}
	je.clients = nil
}

func (je *JobEntry) streamPipe(pipe io.ReadCloser) {
	buf := make([]byte, 16*1024)
	for {
		n, err := pipe.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])
			je.broadcastOutput(data)
		}
		if err != nil {
			return
		}
	}
}

// BroadcastOutput sends data to all subscribed clients
func (je *JobEntry) broadcastOutput(p []byte) {
	je.mu.Lock()
	defer je.mu.Unlock()
	je.Job.Output.Write(p)

	for ch := range je.clients {
		// non-blocking per client
		go func(c chan []byte, data []byte) {
			c <- data
		}(ch, p)
	}
}

// SubscribeClient returns a channel that receives historical + live output
func (je *JobEntry) SubscribeClient() <-chan []byte {
	ch := make(chan []byte)
	je.mu.Lock()
	if je.clients == nil {
		je.clients = make(map[chan []byte]struct{})
	}
	je.clients[ch] = struct{}{}
	history := je.Job.Output.Bytes()
	je.mu.Unlock()

	go func() {
		if len(history) > 0 {
			ch <- history
		}
	}()

	return ch
}

// StreamOutput streams job output to a single client, including historical output
func (jm *JobManager) StreamOutput(ctx context.Context, jobID string, send func([]byte) error) error {
	je, ok := jm.GetJobEntry(jobID)
	if !ok {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	// Subscribe the client to receive both historical and live output
	clientCh := je.SubscribeClient()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err() // client disconnected
		case data, ok := <-clientCh:
			if !ok {
				return nil // job finished, broadcaster closed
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
