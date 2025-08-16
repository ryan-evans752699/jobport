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
	ID        string       // unique identifier
	Owner     string       // client who started the job
	Command   []string     // command executed
	Status    pb.JobStatus // current job status
	Output    *RingBuffer  // accumulated stdout/stderr
	StartedAt time.Time
	EndedAt   *time.Time
	Err       error
}

type JobEntry struct {
	Job       *Job
	mu        sync.Mutex
	cmd       *exec.Cmd
	clients   map[chan []byte]struct{} // active subscriber channels
	broadcast chan []byte              // internal broadcaster
	done      chan struct{}            // signals job finished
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
// JobManager
// =============================

type JobManager struct {
	jobs          map[string]*JobEntry
	mu            sync.RWMutex
	maxOutputSize int
}

const DefaultMaxOutput = 5 * 1024 * 1024

func NewJobManager() *JobManager {
	log.Printf("[%s] [DEBUG] New JobManager created", timestamp())
	return &JobManager{
		jobs:          make(map[string]*JobEntry),
		maxOutputSize: DefaultMaxOutput,
	}
}

func (jm *JobManager) GetJobEntry(jobID string) (*JobEntry, bool) {
	jm.mu.RLock()
	defer jm.mu.RUnlock()
	je, ok := jm.jobs[jobID]
	log.Printf("[%s] [DEBUG] GetJobEntry(%s) found=%v", timestamp(), jobID, ok)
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
		Output:    NewRingBuffer(jm.maxOutputSize),
	}

	cmd := exec.CommandContext(context.Background(), command[0], command[1:]...)
	je := &JobEntry{
		Job:       job,
		cmd:       cmd,
		clients:   make(map[chan []byte]struct{}),
		broadcast: make(chan []byte, 100), // small internal buffer
		done:      make(chan struct{}),
	}

	jm.mu.Lock()
	jm.jobs[jobID] = je
	jm.mu.Unlock()

	go je.executeJob()
	go je.sendToBroadcast()

	return jobID, nil
}

func (jm *JobManager) StopJob(jobID string) error {
	je, ok := jm.GetJobEntry(jobID)
	if !ok {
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
			_ = je.cmd.Process.Kill()
		case <-done:
		}
	}

	je.Job.Status = pb.JobStatus_STOPPED
	now := time.Now()
	je.Job.EndedAt = &now
	je.Job.Err = status.Errorf(codes.Canceled, "stopped by user")
	close(je.done) // signal all subscribers job is done
	return nil
}

// =============================
// Job Execution & Output
// =============================

func (je *JobEntry) executeJob() {
	stdout, _ := je.cmd.StdoutPipe()
	stderr, _ := je.cmd.StderrPipe()

	if err := je.cmd.Start(); err != nil {
		je.mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = err
		t := time.Now()
		je.Job.EndedAt = &t
		close(je.done)
		je.mu.Unlock()
		return
	}

	go je.streamPipe(stdout)
	go je.streamPipe(stderr)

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

	close(je.done) // all subscribers know job finished
}

func (je *JobEntry) streamPipe(pipe io.ReadCloser) {
	buf := make([]byte, 16*1024)
	for {
		n, err := pipe.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])
			je.broadcast <- data // always send to broadcast
			je.Job.Output.Write(data)
		}
		if err != nil {
			return
		}
	}
}

// Fan-out broadcaster: send broadcast to all clients, non-blocking
func (je *JobEntry) sendToBroadcast() {
	for {
		select {
		case data := <-je.broadcast:
			je.mu.Lock()
			for ch := range je.clients {
				select {
				case ch <- data:
				default: // skip slow client
				}
			}
			je.mu.Unlock()
		case <-je.done:
			je.mu.Lock()
			for ch := range je.clients {
				close(ch)
			}
			je.clients = nil
			je.mu.Unlock()
			return
		}
	}
}

// SubscribeClient returns a channel that receives historical + live output
func (je *JobEntry) SubscribeClient() <-chan []byte {
	ch := make(chan []byte, 100)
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

// StreamOutput streams job output to a single client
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
