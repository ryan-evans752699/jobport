package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"log"
	"os"

	jobpb "jobport/api/jobservicepb"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// certDir specifies the directory containing TLS certificates.
const certDir = "./certs"

// main sets up and runs the Cobra CLI for the jobport service.
func main() {
	root := &cobra.Command{
		Use:   "jobcli",
		Short: "CLI for jobport gRPC server",
	}

	// Add subcommands for job operations.
	root.AddCommand(startCmd())
	root.AddCommand(stopCmd())
	root.AddCommand(statusCmd())
	root.AddCommand(streamCmd())

	// Execute the CLI and handle errors.
	if err := root.Execute(); err != nil {
		log.Fatal(err)
	}
}

// newClientConn creates a gRPC client connection with TLS credentials.
func newClientConn() (*grpc.ClientConn, error) {
	// Load client certificate and key.
	cert, err := tls.LoadX509KeyPair(certDir+"/client.crt", certDir+"/client.key")
	if err != nil {
		return nil, fmt.Errorf("failed to load client cert/key: %v", err)
	}

	// Load CA certificate for server verification.
	caCert, err := os.ReadFile(certDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("failed to read CA cert: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("failed to append CA cert")
	}

	// Configure TLS for the gRPC connection.
	tlsCfg := &tls.Config{
		Certificates:       []tls.Certificate{cert},
		RootCAs:            caPool,
		InsecureSkipVerify: false,
	}

	// Connect to the server at localhost:50051.
	return grpc.Dial("localhost:50051", grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
}

// startCmd defines the "start" command to initiate a new job.
func startCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "start -- <command...>",
		Short: "Start a job",
		Args:  cobra.MinimumNArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			// Establish gRPC connection.
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			// Send StartJob request with the provided command.
			resp, err := client.StartJob(context.Background(), &jobpb.StartJobRequest{Command: args})
			if err != nil {
				log.Fatalf("StartJob failed: %v", err)
			}
			fmt.Printf("Started job: %s\n", resp.JobId)
		},
	}
}

// stopCmd defines the "stop" command to terminate a running job.
func stopCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stop <jobID>",
		Short: "Stop a job",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			// Establish gRPC connection.
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			// Send StopJob request for the specified job ID.
			resp, err := client.StopJob(context.Background(), &jobpb.StopJobRequest{JobId: args[0]})
			if err != nil {
				log.Fatalf("StopJob failed: %v", err)
			}
			if resp.Success {
				fmt.Printf("Job %s stopped\n", args[0])
			}
		},
	}
}

// statusCmd defines the "status" command to retrieve job status.
func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status <jobID>",
		Short: "Get job status",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			// Establish gRPC connection.
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			// Send GetStatus request for the specified job ID.
			resp, err := client.GetStatus(context.Background(), &jobpb.GetStatusRequest{JobId: args[0]})
			if err != nil {
				log.Fatalf("GetStatus failed: %v", err)
			}

			// Print job status and metadata.
			fmt.Printf("JobID: %s\nStatus: %s\nOwner: %s\n", args[0], resp.Status.String(), resp.Owner)
			if resp.ErrorMessage != "" {
				fmt.Printf("Error: %s\n", resp.ErrorMessage)
			}
		},
	}
}

// streamCmd defines the "stream" command to stream job output in real-time.
func streamCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stream <jobID>",
		Short: "Stream job output",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			// Establish gRPC connection.
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			// Initiate streaming for the specified job ID.
			stream, err := client.StreamOutput(context.Background(), &jobpb.StreamOutputRequest{JobId: args[0]})
			if err != nil {
				log.Fatalf("StreamOutput failed: %v", err)
			}

			// Receive and print output chunks until the stream ends.
			for {
				chunk, err := stream.Recv()
				if err == io.EOF {
					fmt.Println("Stream completed")
					break
				}
				if err != nil {
					if status.Code(err) == codes.FailedPrecondition {
						log.Fatalf("Job failed: %v", err)
					} else if status.Code(err) == codes.DeadlineExceeded {
						log.Fatalf("Stream timed out: %v", err)
					} else {
						log.Fatalf("StreamOutput failed: %v", err)
					}
				}
				os.Stdout.Write(chunk.Data)
			}
		},
	}
}
