// grpc-go's interop server, which also records how a call ends:
// recorder <address>
//
// A call with an x-interop-call-id is recorded under it. An EmptyCall with the
// ID in x-interop-call-outcome gets the outcome back in the same header.
package main

import (
	"context"
	"log"
	"net"
	"os"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/interop"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
)

const (
	callID      = "x-interop-call-id"
	callOutcome = "x-interop-call-outcome"
)

var outcomes sync.Map

func record(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	id := metadata.ValueFromIncomingContext(stream.Context(), callID)
	if len(id) == 0 {
		return handler(srv, stream)
	}
	outcomes.Store(id[0], "running")
	err := handler(srv, stream)
	if err == nil {
		outcomes.Store(id[0], "completed")
	} else {
		outcomes.Store(id[0], "aborted")
	}
	return err
}

func tell(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if id := metadata.ValueFromIncomingContext(ctx, callOutcome); len(id) > 0 {
		outcome, ok := outcomes.Load(id[0])
		if !ok {
			outcome = "unknown"
		}
		if err := grpc.SetHeader(ctx, metadata.Pairs(callOutcome, outcome.(string))); err != nil {
			return nil, err
		}
	}
	return handler(ctx, req)
}

func main() {
	listener, err := net.Listen("tcp", os.Args[1])
	if err != nil {
		log.Fatal(err)
	}
	server := grpc.NewServer(grpc.StreamInterceptor(record), grpc.UnaryInterceptor(tell))
	pb.RegisterTestServiceServer(server, interop.NewTestServer())
	log.Fatal(server.Serve(listener))
}
