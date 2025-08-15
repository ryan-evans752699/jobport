package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io/ioutil"
	"log"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "jobport/api/jobservicepb"
	"jobport/internal/jobport"
)

// JobServiceServer implements the JobService gRPC interface
type JobServiceServer struct {
	pb.UnimplementedJobServiceServer
	manager *jobport.JobManager
}

func NewJobServiceServer() *JobServiceServer {
	return &JobServiceServer{
		manager: jobport.NewJobManager(),
	}
}

// --------------------
// mTLS / Role Helpers
// --------------------

func extractClientRole(ctx context.Context) (cn string, ou string, err error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		log.Printf("[DEBUG] No peer found in context")
		return "", "", status.Error(codes.Unauthenticated, "no peer found")
	}
	tlsAuth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsAuth.State.PeerCertificates) == 0 {
		log.Printf("[DEBUG] No client certificate found")
		return "", "", status.Error(codes.Unauthenticated, "no client cert")
	}
	cert := tlsAuth.State.PeerCertificates[0]

	cn = cert.Subject.CommonName
	if len(cert.Subject.OrganizationalUnit) > 0 {
		ou = cert.Subject.OrganizationalUnit[0]
	}

	log.Printf("[DEBUG] Client connected CN=%s OU=%v", cn, ou)
	return cn, ou, nil
}

// simple RBAC enforcement
func enforceRBAC(ou, action string, cn string, job *jobport.Job) error {
	log.Printf("[DEBUG] Enforcing RBAC: action=%s, CN=%s, OU=%s, jobID=%v", action, cn, ou, func() string {
		if job != nil {
			return job.ID
		}
		return ""
	}())
	switch action {
	case "start":
		if ou != "admin" && ou != "owner" {
			return status.Errorf(codes.PermissionDenied, "role %s cannot start jobs", ou)
		}
	case "stop", "status", "stream":
		switch ou {
		case "admin", "readonly":
			return nil
		case "owner":
			if job != nil && job.Owner == cn {
				return nil
			}
			return status.Errorf(codes.PermissionDenied, "owner %s not authorized for job %s", cn, job.ID)
		default:
			return status.Errorf(codes.PermissionDenied, "role %s not allowed", ou)
		}
	default:
		return status.Errorf(codes.InvalidArgument, "unknown action %s", action)
	}
	return nil
}

// --------------------
// gRPC Handlers
// --------------------

func (s *JobServiceServer) StartJob(ctx context.Context, req *pb.StartJobRequest) (*pb.StartJobResponse, error) {
	log.Printf("[DEBUG] StartJob called with command=%v", req.Command)
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		log.Printf("[DEBUG] StartJob extractClientRole failed: %v", err)
		return nil, err
	}

	if err := enforceRBAC(ou, "start", cn, nil); err != nil {
		log.Printf("[DEBUG] StartJob RBAC denied: %v", err)
		return nil, err
	}

	jobID, err := s.manager.StartJob(req.Command, cn)
	if err != nil {
		log.Printf("[DEBUG] StartJob failed to start job: %v", err)
		return &pb.StartJobResponse{ErrorMessage: err.Error()}, err
	}

	log.Printf("[DEBUG] Job %s started by %s (%s)", jobID, cn, ou)
	return &pb.StartJobResponse{JobId: jobID}, nil
}

func (s *JobServiceServer) StopJob(ctx context.Context, req *pb.StopJobRequest) (*pb.StopJobResponse, error) {
	log.Printf("[DEBUG] StopJob called for jobID=%s", req.JobId)
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		log.Printf("[DEBUG] StopJob extractClientRole failed: %v", err)
		return nil, err
	}

	job, exists := s.manager.GetJobEntry(req.JobId)
	if !exists {
		log.Printf("[DEBUG] StopJob job not found: %s", req.JobId)
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.JobId)
	}

	if err := enforceRBAC(ou, "stop", cn, job.Job); err != nil {
		log.Printf("[DEBUG] StopJob RBAC denied: %v", err)
		return nil, err
	}

	if err := s.manager.StopJob(req.JobId); err != nil {
		log.Printf("[DEBUG] StopJob failed: %v", err)
		return &pb.StopJobResponse{ErrorMessage: err.Error()}, err
	}

	log.Printf("[DEBUG] Job %s stopped by %s (%s)", req.JobId, cn, ou)
	return &pb.StopJobResponse{Success: true}, nil
}

func (s *JobServiceServer) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	log.Printf("[DEBUG] GetStatus called for jobID=%s", req.JobId)
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		log.Printf("[DEBUG] GetStatus extractClientRole failed: %v", err)
		return nil, err
	}

	job, err := s.manager.GetStatus(req.JobId)
	if err != nil {
		log.Printf("[DEBUG] GetStatus failed: %v", err)
		return &pb.GetStatusResponse{ErrorMessage: err.Error()}, err
	}

	if err := enforceRBAC(ou, "status", cn, job); err != nil {
		log.Printf("[DEBUG] GetStatus RBAC denied: %v", err)
		return nil, err
	}

	var endedAt *timestamppb.Timestamp
	if job.EndedAt != nil {
		endedAt = timestamppb.New(*job.EndedAt)
	}

	var errMsg string
	if job.Err != nil {
		errMsg = job.Err.Error()
	}

	log.Printf("[DEBUG] GetStatus returning status=%v for jobID=%s", job.Status, req.JobId)
	return &pb.GetStatusResponse{
		Status:       job.Status,
		Owner:        job.Owner,
		StartedAt:    timestamppb.New(job.StartedAt),
		EndedAt:      endedAt,
		ErrorMessage: errMsg,
	}, nil
}

func (s *JobServiceServer) StreamOutput(req *pb.StreamOutputRequest, stream pb.JobService_StreamOutputServer) error {
	log.Printf("[DEBUG] StreamOutput called for jobID=%s", req.JobId)
	cn, ou, err := extractClientRole(stream.Context())
	if err != nil {
		log.Printf("[DEBUG] StreamOutput extractClientRole failed: %v", err)
		return err
	}

	jobEntry, exists := s.manager.GetJobEntry(req.JobId)
	if !exists {
		log.Printf("[DEBUG] StreamOutput job not found: %s", req.JobId)
		return status.Errorf(codes.NotFound, "job %s not found", req.JobId)
	}

	if err := enforceRBAC(ou, "stream", cn, jobEntry.Job); err != nil {
		log.Printf("[DEBUG] StreamOutput RBAC denied: %v", err)
		return err
	}

	log.Printf("[DEBUG] Streaming output for job %s to client %s (%s)", req.JobId, cn, ou)
	return jobEntry.StreamOutput(func(data []byte) error {
		return stream.Send(&pb.OutputChunk{Data: data})
	})
}

// --------------------
// Main
// --------------------

func main() {
	log.Printf("[DEBUG] Loading server certificates...")
	serverCert, err := tls.LoadX509KeyPair("./certs/server.crt", "./certs/server.key")
	if err != nil {
		log.Fatalf("failed to load server cert/key: %v", err)
	}

	caCertPEM, err := ioutil.ReadFile("./certs/ca.crt")
	if err != nil {
		log.Fatalf("failed to load CA cert: %v", err)
	}
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCertPEM) {
		log.Fatalf("failed to append CA cert to pool")
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    caCertPool,
		MinVersion:   tls.VersionTLS13,
	}

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)))
	pb.RegisterJobServiceServer(grpcServer, NewJobServiceServer())

	log.Printf("[DEBUG] gRPC server listening on %v with mTLS", lis.Addr())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
