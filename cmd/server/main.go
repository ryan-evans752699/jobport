package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"net"
	"os"

	"golang.org/x/exp/slog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "jobport/api/jobservicepb"
	"jobport/internal/jobport"
)

// JobServiceServer implements the gRPC JobService interface.
type JobServiceServer struct {
	pb.UnimplementedJobServiceServer
	manager *jobport.JobManager // Manages job lifecycle and state.
}

// NewJobServiceServer creates a new JobServiceServer with a JobManager.
func NewJobServiceServer() *JobServiceServer {
	return &JobServiceServer{
		manager: jobport.NewJobManager(),
	}
}

// extractClientRole extracts the Common Name (CN) and Organizational Unit (OU) from the client's TLS certificate.
func extractClientRole(ctx context.Context) (cn string, ou string, err error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", "", status.Error(codes.Unauthenticated, "no peer found")
	}

	tlsAuth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsAuth.State.PeerCertificates) == 0 {
		return "", "", status.Error(codes.Unauthenticated, "no client certificate provided")
	}

	cert := tlsAuth.State.PeerCertificates[0]
	cn = cert.Subject.CommonName
	if len(cert.Subject.OrganizationalUnit) > 0 {
		ou = cert.Subject.OrganizationalUnit[0]
	} else {
		ou = ""
	}

	return cn, ou, nil
}

// enforceRBAC checks if the client is authorized to perform the specified action on a job.
func enforceRBAC(ou, action string, cn string, job *jobport.Job) error {
	switch action {
	case "start":
		// Only admin and owner roles can start jobs.
		if ou != "admin" && ou != "owner" {
			return status.Errorf(codes.PermissionDenied, "role %s cannot start jobs", ou)
		}
	case "stop", "status", "stream":
		// Admin and readonly roles have full access; owners can access their own jobs.
		if ou == "admin" || ou == "readonly" {
			return nil
		}
		if ou == "owner" && job != nil && job.Owner == cn {
			return nil
		}
		return status.Errorf(codes.PermissionDenied, "role %s not authorized for job %s", ou, job.ID)
	default:
		return status.Errorf(codes.InvalidArgument, "unknown action %s", action)
	}
	return nil
}

// StartJob handles the gRPC StartJob request, creating a new job.
func (s *JobServiceServer) StartJob(ctx context.Context, req *pb.StartJobRequest) (*pb.StartJobResponse, error) {
	// Authenticate client and extract role.
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		slog.Error("Failed to extract client role", "err", err)
		return nil, err
	}

	// Check RBAC permissions.
	if err := enforceRBAC(ou, "start", cn, nil); err != nil {
		slog.Error("RBAC enforcement failed", "action", "start", "role", ou, "err", err)
		return nil, err
	}

	// Validate command.
	if len(req.Command) == 0 {
		err := status.Error(codes.InvalidArgument, "command cannot be empty")
		slog.Error("Invalid command", "err", err)
		return nil, err
	}

	// Start the job via JobManager.
	jobID, err := s.manager.StartJob(req.Command, cn)
	if err != nil {
		slog.Error("Failed to start job", "command", req.Command, "err", err)
		return nil, err
	}

	slog.Info("Job started", "job_id", jobID, "owner", cn)
	return &pb.StartJobResponse{JobId: jobID}, nil
}

// StopJob handles the gRPC StopJob request, terminating a running job.
func (s *JobServiceServer) StopJob(ctx context.Context, req *pb.StopJobRequest) (*pb.StopJobResponse, error) {
	// Authenticate client and extract role.
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		slog.Error("Failed to extract client role", "err", err)
		return nil, err
	}

	// Retrieve job entry.
	jobEntry, exists := s.manager.GetJobEntry(req.JobId)
	if !exists {
		err := status.Errorf(codes.NotFound, "job %s not found", req.JobId)
		slog.Error("Job not found", "job_id", req.JobId, "err", err)
		return nil, err
	}

	// Check RBAC permissions.
	if err := enforceRBAC(ou, "stop", cn, jobEntry.Job); err != nil {
		slog.Error("RBAC enforcement failed", "action", "stop", "role", ou, "job_id", req.JobId, "err", err)
		return nil, err
	}

	// Stop the job via JobManager.
	if err := s.manager.StopJob(req.JobId); err != nil {
		slog.Error("Failed to stop job", "job_id", req.JobId, "err", err)
		return &pb.StopJobResponse{Success: false, ErrorMessage: err.Error()}, err
	}

	slog.Info("Job stopped", "job_id", req.JobId, "owner", cn)
	return &pb.StopJobResponse{Success: true}, nil
}

// GetStatus handles the gRPC GetStatus request, returning job metadata.
func (s *JobServiceServer) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	// Authenticate client and extract role.
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		slog.Error("Failed to extract client role", "err", err)
		return nil, err
	}

	// Retrieve job status.
	job, err := s.manager.GetStatus(req.JobId)
	if err != nil {
		slog.Error("Failed to get job status", "job_id", req.JobId, "err", err)
		return nil, err
	}

	// Check RBAC permissions.
	if err := enforceRBAC(ou, "status", cn, job); err != nil {
		slog.Error("RBAC enforcement failed", "action", "status", "role", ou, "job_id", req.JobId, "err", err)
		return nil, err
	}

	// Build response, excluding output and ended_at per reviewer feedback.
	resp := &pb.GetStatusResponse{
		Status:    job.Status,
		Owner:     job.Owner,
		StartedAt: timestamppb.New(job.StartedAt),
	}
	if job.Err != nil {
		resp.ErrorMessage = job.Err.Error()
	}

	slog.Info("Job status retrieved", "job_id", req.JobId, "status", job.Status, "owner", cn)
	return resp, nil
}

// StreamOutput handles the gRPC StreamOutput request, streaming job output to the client.
func (s *JobServiceServer) StreamOutput(req *pb.StreamOutputRequest, stream pb.JobService_StreamOutputServer) error {
	// Authenticate client and extract role.
	cn, ou, err := extractClientRole(stream.Context())
	if err != nil {
		slog.Error("Failed to extract client role", "err", err)
		return err
	}

	// Retrieve job entry.
	jobEntry, exists := s.manager.GetJobEntry(req.JobId)
	if !exists {
		err := status.Errorf(codes.NotFound, "job %s not found", req.JobId)
		slog.Error("Job not found", "job_id", req.JobId, "err", err)
		return err
	}

	// Check RBAC permissions.
	if err := enforceRBAC(ou, "stream", cn, jobEntry.Job); err != nil {
		slog.Error("RBAC enforcement failed", "action", "stream", "role", ou, "job_id", req.JobId, "err", err)
		return err
	}

	// Stream output using JobManager.
	err = s.manager.StreamOutput(stream.Context(), req.JobId, func(data []byte) error {
		return stream.Send(&pb.OutputChunk{Data: data})
	})
	if err != nil {
		if status.Code(err) == codes.DeadlineExceeded {
			slog.Info("Stream timeout", "job_id", req.JobId, "owner", cn, "err", err)
			return err
		} else if status.Code(err) == codes.FailedPrecondition {
			slog.Error("Stream closed due to job failure", "job_id", req.JobId, "owner", cn, "err", err)
			return err
		} else {
			slog.Error("Stream error", "job_id", req.JobId, "owner", cn, "err", err)
			return err
		}
	}

	// Log final job status for debugging.
	jobEntry.Mu.Lock()
	finalStatus := jobEntry.Job.Status
	jobEntry.Mu.Unlock()
	slog.Info("Stream completed", "job_id", req.JobId, "owner", cn, "status", finalStatus)
	return nil
}

// main sets up and runs the gRPC server with TLS authentication.
func main() {
	port := flag.String("port", ":50051", "gRPC server port")
	flag.Parse()

	// Load server certificate and key.
	serverCert, err := tls.LoadX509KeyPair("./certs/server.crt", "./certs/server.key")
	if err != nil {
		slog.Error("Failed to load server cert/key", "err", err)
		os.Exit(1)
	}

	// Load CA certificate for client verification.
	caCertPEM, err := os.ReadFile("./certs/ca.crt")
	if err != nil {
		slog.Error("Failed to load CA cert", "err", err)
		os.Exit(1)
	}
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCertPEM) {
		slog.Error("Failed to append CA cert to pool")
		os.Exit(1)
	}

	// Configure TLS with client authentication.
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caCertPool,
		MinVersion:   tls.VersionTLS13,
		CipherSuites: []uint16{
			tls.TLS_AES_256_GCM_SHA384,
			tls.TLS_AES_128_GCM_SHA256,
			tls.TLS_CHACHA20_POLY1305_SHA256,
		},
	}

	// Start TCP listener.
	lis, err := net.Listen("tcp", *port)
	if err != nil {
		slog.Error("Failed to listen", "port", *port, "err", err)
		os.Exit(1)
	}

	// Create gRPC server with TLS credentials.
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)))
	pb.RegisterJobServiceServer(grpcServer, NewJobServiceServer())

	slog.Info("gRPC server listening", "address", lis.Addr())
	if err := grpcServer.Serve(lis); err != nil {
		slog.Error("Failed to serve", "err", err)
		os.Exit(1)
	}
}
