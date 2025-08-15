package jobport

import (
	"bytes"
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
	ID        string        // unique identifier
	Owner     string        // client who started the job
	Command   []string      // command executed
	Status    pb.JobStatus  // current job status
	Output    bytes.Buffer  // accumulated stdout/stderr
	StartedAt time.Time     // start time
	EndedAt   *time.Time    // end time (nil if running)
	Err       error         // any error encountered
}

// JobEntry wraps a Job and manages client connections and command execution
type JobEntry struct {
	Job          *Job
	mu           sync.Mutex                 // protects Job and ClientQueues
	ClientQueues map[*clientQueue]struct{} // all connected clients for live streaming
	cmd          *exec.Cmd                  // underlying OS process
}

// JobManager keeps track of all jobs in the system
type JobManager struct {
	jobs map[string]*JobEntry
	mu   sync.RWMutex // protects jobs map
}

// =============================
// clientQueue
// =============================

// clientQueue buffers output for a single client. Each client gets its own queue.
type clientQueue struct {
	mu     sync.Mutex
	queue  [][]byte   // queued output chunks
	cond   *sync.Cond // signals new data
	closed bool       // set when client disconnects
}

// newClientQueue initializes a clientQueue
func newClientQueue() *clientQueue {
	cq := &clientQueue{}
	cq.cond = sync.NewCond(&cq.mu)
	return cq
}

// enqueue adds data to the client's queue and signals waiting readers
func (cq *clientQueue) enqueue(data []byte) {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	if cq.closed {
		log.Printf("[%s] [DEBUG] Attempted to enqueue to closed clientQueue", timestamp())
		return
	}
	cq.queue = append(cq.queue, data)
	cq.cond.Signal()
	log.Printf("[%s] [DEBUG] Enqueued %d bytes to clientQueue", timestamp(), len(data))
}

// dequeue removes and returns the next chunk of data for the client
// blocks if the queue is empty until new data arrives or the queue is closed
func (cq *clientQueue) dequeue() ([]byte, bool) {
	cq.mu.Lock()
	defer cq.mu.Unlock()
	for len(cq.queue) == 0 && !cq.closed {
		cq.cond.Wait()
	}
	if len(cq.queue) == 0 && cq.closed {
		return nil, false
	}
	data := cq.queue[0]
	cq.queue = cq.queue[1:]
	log.Printf("[%s] [DEBUG] Dequeued %d bytes from clientQueue", timestamp(), len(data))
	return data, true
}

// close marks the queue as closed and wakes up any waiting goroutines
func (cq *clientQueue) close() {
	cq.mu.Lock()
	cq.closed = true
	cq.cond.Broadcast()
	cq.mu.Unlock()
	log.Printf("[%s] [DEBUG] clientQueue closed", timestamp())
}

// =============================
// JobManager Methods
// =============================

// NewJobManager initializes an empty JobManager
func NewJobManager() *JobManager {
	log.Printf("[%s] [DEBUG] New JobManager created", timestamp())
	return &JobManager{
		jobs: make(map[string]*JobEntry),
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

// =============================
// Job Lifecycle
// =============================

// AddClientQueue adds a client queue to receive live output
func (je *JobEntry) AddClientQueue(cq *clientQueue) {
	je.mu.Lock()
	defer je.mu.Unlock()
	if je.ClientQueues == nil {
		je.ClientQueues = make(map[*clientQueue]struct{})
	}
	je.ClientQueues[cq] = struct{}{}
	log.Printf("[%s] [DEBUG] Added clientQueue; total queues=%d for job %s", timestamp(), len(je.ClientQueues), je.Job.ID)
}

// RemoveClientQueue removes a client queue and closes it
func (je *JobEntry) RemoveClientQueue(cq *clientQueue) {
	je.mu.Lock()
	defer je.mu.Unlock()
	delete(je.ClientQueues, cq)
	cq.close()
	log.Printf("[%s] [DEBUG] Removed clientQueue; total queues=%d for job %s", timestamp(), len(je.ClientQueues), je.Job.ID)
}

// =============================
// Job Execution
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
	}

	cmd := exec.CommandContext(context.Background(), command[0], command[1:]...)
	je := &JobEntry{
		Job:          job,
		ClientQueues: make(map[*clientQueue]struct{}),
		cmd:          cmd,
	}

	jm.mu.Lock()
	jm.jobs[jobID] = je
	jm.mu.Unlock()

	log.Printf("[%s] [DEBUG] Job %s added to JobManager", timestamp(), jobID)
	go je.ExecuteJob(cmd) // run asynchronously

	return jobID, nil
}

// StopJob attempts to terminate a running Job
func (jm *JobManager) StopJob(jobID string) error {
	jm.mu.RLock()
	je, exists := jm.jobs[jobID]
	jm.mu.RUnlock()
	if !exists {
		return status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	je.mu.Lock()
	defer je.mu.Unlock()

	if je.Job.Status != pb.JobStatus_RUNNING {
		return status.Errorf(codes.FailedPrecondition, "job %s not running", jobID)
	}

	// Attempt graceful termination first
	if je.cmd != nil && je.cmd.Process != nil {
		log.Printf("[DEBUG] Sending interrupt to job %s", jobID)
		if err := je.cmd.Process.Signal(os.Interrupt); err != nil {
			log.Printf("[DEBUG] Failed to send interrupt: %v", err)
		}

		// Wait a short period for process to exit gracefully
		done := make(chan error, 1)
		go func() {
			done <- je.cmd.Wait()
		}()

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

	for cq := range je.ClientQueues {
		cq.close()
	}
	je.ClientQueues = nil

	log.Printf("[DEBUG] Job %s stopped", jobID)
	return nil
}

// GetStatus returns the current state of a Job
func (jm *JobManager) GetStatus(jobID string) (*Job, error) {
	log.Printf("[%s] [DEBUG] GetStatus called for job %s", timestamp(), jobID)
	jm.mu.RLock()
	je, exists := jm.jobs[jobID]
	jm.mu.RUnlock()
	if !exists {
		return nil, status.Errorf(codes.NotFound, "job %s not found", jobID)
	}

	je.mu.Lock()
	defer je.mu.Unlock()
	log.Printf("[%s] [DEBUG] Job %s status=%v", timestamp(), jobID, je.Job.Status)
	return je.Job, nil
}

// =============================
// ExecuteJob and Streaming
// =============================

// ExecuteJob runs the command and streams output to connected clients
func (je *JobEntry) ExecuteJob(cmd *exec.Cmd) error {
	log.Printf("[%s] [DEBUG] ExecuteJob started for job %s", timestamp(), je.Job.ID)
	stdoutPipe, _ := cmd.StdoutPipe()
	stderrPipe, _ := cmd.StderrPipe()
	reader := io.MultiReader(stdoutPipe, stderrPipe)

	if err := cmd.Start(); err != nil {
		je.mu.Lock()
		je.Job.Status = pb.JobStatus_FAILED
		je.Job.Err = status.Errorf(codes.Internal, "failed to start: %v", err)
		je.mu.Unlock()
		log.Printf("[%s] [DEBUG] ExecuteJob failed to start job %s: %v", timestamp(), je.Job.ID, err)
		return err
	}

	// Buffer to read large chunks efficiently from stdout/stderr
	buf := make([]byte, 64*1024)
	for {
		n, err := reader.Read(buf)
		if n > 0 {
			data := append([]byte(nil), buf[:n]...)

			// Protect Job state and broadcast to clients
			je.mu.Lock()
			je.Job.Output.Write(data)
			for cq := range je.ClientQueues {
				cq.enqueue(data)
			}
			je.mu.Unlock()
			log.Printf("[%s] [DEBUG] Job %s wrote %d bytes of output", timestamp(), je.Job.ID, n)
		}
		if err != nil {
			if err != io.EOF {
				je.mu.Lock()
				je.Job.Status = pb.JobStatus_FAILED
				je.Job.Err = status.Errorf(codes.Internal, "read error: %v", err)
				je.mu.Unlock()
				log.Printf("[%s] [DEBUG] Job %s read error: %v", timestamp(), je.Job.ID, err)
			}
			break
		}
	}

	cmd.Wait()
	je.mu.Lock()
	if je.Job.Status == pb.JobStatus_RUNNING {
		je.Job.Status = pb.JobStatus_COMPLETED
	}
	now := time.Now()
	je.Job.EndedAt = &now
	for cq := range je.ClientQueues {
		cq.close()
	}
	je.ClientQueues = nil
	je.mu.Unlock()
	log.Printf("[%s] [DEBUG] ExecuteJob completed for job %s", timestamp(), je.Job.ID)
	return je.Job.Err
}

// StreamOutput streams job output to a single client, including historical output
func (je *JobEntry) StreamOutput(send func([]byte) error) error {
	log.Printf("[%s] [DEBUG] StreamOutput called for job %s", timestamp(), je.Job.ID)
	cq := newClientQueue()
	je.AddClientQueue(cq)
	defer je.RemoveClientQueue(cq)
	log.Printf("[%s] [DEBUG] Client connected for job %s; total clients=%d", timestamp(), je.Job.ID, len(je.ClientQueues))

	// Send historical output first
	je.mu.Lock()
	history := append([]byte(nil), je.Job.Output.Bytes()...)
	je.mu.Unlock()
	if len(history) > 0 {
		log.Printf("[%s] [DEBUG] StreamOutput sending historical %d bytes for job %s", timestamp(), len(history), je.Job.ID)
		if err := send(history); err != nil {
			return err
		}
	}

	// Stream live output
	for {
		data, ok := cq.dequeue()
		if !ok {
			log.Printf("[%s] [DEBUG] StreamOutput ended for job %s", timestamp(), je.Job.ID)
			return je.Job.Err
		}
		if err := send(data); err != nil {
			return err
		}
	}
}

// =============================
// Helper
// =============================

// timestamp returns a formatted timestamp for logging
func timestamp() string {
	return time.Now().Format("2006-01-02 15:04:05.000")
}
