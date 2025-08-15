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
	"google.golang.org/grpc/credentials"
)

const certDir = "./certs"

func main() {
	root := &cobra.Command{
		Use:   "jobcli",
		Short: "CLI for jobport gRPC server",
	}

	root.AddCommand(startCmd())
	root.AddCommand(stopCmd())
	root.AddCommand(statusCmd())
	root.AddCommand(streamCmd())

	if err := root.Execute(); err != nil {
		log.Fatal(err)
	}
}

func newClientConn() (*grpc.ClientConn, error) {
	// Load client cert
	cert, err := tls.LoadX509KeyPair(certDir+"/client.crt", certDir+"/client.key")
	if err != nil {
		return nil, fmt.Errorf("failed to load client cert/key: %v", err)
	}

	// Load CA cert
	caCert, err := os.ReadFile(certDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("failed to read CA cert: %v", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("failed to append CA cert")
	}

	tlsCfg := &tls.Config{
		Certificates:       []tls.Certificate{cert},
		RootCAs:            caPool,
		InsecureSkipVerify: false,
	}

	return grpc.Dial("localhost:50051", grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
}

func startCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "start -- <command...>",
		Short: "Start a job",
		Args:  cobra.MinimumNArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			resp, err := client.StartJob(context.Background(), &jobpb.StartJobRequest{Command: args})
			if err != nil {
				log.Fatalf("StartJob failed: %v", err)
			}
			fmt.Printf("Started job: %s\n", resp.JobId)
		},
	}
}

func stopCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stop <jobID>",
		Short: "Stop a job",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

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

func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status <jobID>",
		Short: "Get job status",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			resp, err := client.GetStatus(context.Background(), &jobpb.GetStatusRequest{JobId: args[0]})
			if err != nil {
				log.Fatalf("GetStatus failed: %v", err)
			}

			fmt.Printf("JobID: %s\nStatus: %s\nOwner: %s\n", args[0], resp.Status.String(), resp.Owner)
			if resp.ErrorMessage != "" {
				fmt.Printf("Error: %s\n", resp.ErrorMessage)
			}
		},
	}
}

func streamCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "stream <jobID>",
		Short: "Stream job output",
		Args:  cobra.ExactArgs(1),
		Run: func(cmd *cobra.Command, args []string) {
			conn, err := newClientConn()
			if err != nil {
				log.Fatal(err)
			}
			defer conn.Close()
			client := jobpb.NewJobServiceClient(conn)

			stream, err := client.StreamOutput(context.Background(), &jobpb.StreamOutputRequest{JobId: args[0]})
			if err != nil {
				log.Fatalf("StreamOutput failed: %v", err)
			}

			for {
				chunk, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					log.Fatalf("StreamOutput failed: %v", err)
				}
				os.Stdout.Write(chunk.Data)
				os.Stdout.Write([]byte("\n"))
			}
		},
	}
}
