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

// JobServiceServer implements the gRPC JobService and delegates job management to JobManager
type JobServiceServer struct {
	pb.UnimplementedJobServiceServer
	manager *jobport.JobManager
}

// NewJobServiceServer initializes a new JobServiceServer with an empty JobManager
func NewJobServiceServer() *JobServiceServer {
	return &JobServiceServer{
		manager: jobport.NewJobManager(),
	}
}

// --------------------
// mTLS / Role Helpers
// --------------------

// extractClientRole reads the client's certificate from the gRPC context
// and returns the CommonName (CN) and OrganizationalUnit (OU) for RBAC purposes.
func extractClientRole(ctx context.Context) (cn string, ou string, err error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", "", status.Error(codes.Unauthenticated, "no peer found")
	}

	tlsAuth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsAuth.State.PeerCertificates) == 0 {
		return "", "", status.Error(codes.Unauthenticated, "no client cert")
	}

	cert := tlsAuth.State.PeerCertificates[0]
	cn = cert.Subject.CommonName
	if len(cert.Subject.OrganizationalUnit) > 0 {
		ou = cert.Subject.OrganizationalUnit[0]
	}

	return cn, ou, nil
}

// enforceRBAC checks if the client (based on OU/CN) is allowed to perform the given action
func enforceRBAC(ou, action string, cn string, job *jobport.Job) error {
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

// StartJob handles the gRPC request to start a new job.
func (s *JobServiceServer) StartJob(ctx context.Context, req *pb.StartJobRequest) (*pb.StartJobResponse, error) {
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		return nil, err
	}

	if err := enforceRBAC(ou, "start", cn, nil); err != nil {
		return nil, err
	}

	jobID, err := s.manager.StartJob(req.Command, cn)
	if err != nil {
		return &pb.StartJobResponse{ErrorMessage: err.Error()}, err
	}

	return &pb.StartJobResponse{JobId: jobID}, nil
}

// StopJob handles stopping a running job.
func (s *JobServiceServer) StopJob(ctx context.Context, req *pb.StopJobRequest) (*pb.StopJobResponse, error) {
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		return nil, err
	}

	jobEntry, exists := s.manager.GetJobEntry(req.JobId)
	if !exists {
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.JobId)
	}

	if err := enforceRBAC(ou, "stop", cn, jobEntry.Job); err != nil {
		return nil, err
	}

	if err := s.manager.StopJob(req.JobId); err != nil {
		return &pb.StopJobResponse{ErrorMessage: err.Error()}, err
	}

	return &pb.StopJobResponse{Success: true}, nil
}

// GetStatus handles fetching the current status of a job.
func (s *JobServiceServer) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	cn, ou, err := extractClientRole(ctx)
	if err != nil {
		return nil, err
	}

	job, err := s.manager.GetStatus(req.JobId)
	if err != nil {
		return &pb.GetStatusResponse{ErrorMessage: err.Error()}, err
	}

	if err := enforceRBAC(ou, "status", cn, job); err != nil {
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

	return &pb.GetStatusResponse{
		Status:       job.Status,
		Owner:        job.Owner,
		StartedAt:    timestamppb.New(job.StartedAt),
		EndedAt:      endedAt,
		ErrorMessage: errMsg,
	}, nil
}

// StreamOutput streams live output of a job to a connected client.
func (s *JobServiceServer) StreamOutput(req *pb.StreamOutputRequest, stream pb.JobService_StreamOutputServer) error {
	cn, ou, err := extractClientRole(stream.Context())
	if err != nil {
		return err
	}

	return s.manager.StreamOutput(stream.Context(), req.JobId, func(data []byte) error {
		jobEntry, exists := s.manager.GetJobEntry(req.JobId)
		if !exists {
			return status.Errorf(codes.NotFound, "job %s not found", req.JobId)
		}

		if err := enforceRBAC(ou, "stream", cn, jobEntry.Job); err != nil {
			return err
		}

		return stream.Send(&pb.OutputChunk{Data: data})
	})
}

// --------------------
// Main
// --------------------

func main() {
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

	log.Printf("gRPC server listening on %v with mTLS", lis.Addr())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
