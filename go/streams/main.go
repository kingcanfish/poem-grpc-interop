// Cases for streams that end early or out of turn, for a server that records
// how a call ends: streams <address> <case>
//
// They are the ones of the same name in poem/src/bin/client.rs.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	callID      = "x-interop-call-id"
	callOutcome = "x-interop-call-outcome"
)

var id = fmt.Sprintf("go-%d", os.Getpid())

func outputRequest(sizes ...int32) *pb.StreamingOutputCallRequest {
	request := &pb.StreamingOutputCallRequest{}
	for _, size := range sizes {
		parameters := &pb.ResponseParameters{Size: size}
		request.ResponseParameters = append(request.ResponseParameters, parameters)
	}
	return request
}

type receiver interface {
	Recv() (*pb.StreamingOutputCallResponse, error)
}

func expect(stream receiver, sizes ...int) error {
	for _, size := range sizes {
		response, err := stream.Recv()
		if err != nil {
			return err
		}
		if got := len(response.GetPayload().GetBody()); got != size {
			return fmt.Errorf("a response of %d bytes instead of %d", got, size)
		}
	}
	return nil
}

func halfDuplex(ctx context.Context, client pb.TestServiceClient) error {
	stream, err := client.HalfDuplexCall(ctx)
	if err != nil {
		return err
	}
	for _, size := range []int32{31415, 9, 2653, 58979} {
		if err := stream.Send(outputRequest(size)); err != nil {
			return err
		}
	}
	result := make(chan error, 1)
	go func() { result <- expect(stream, 31415) }()
	select {
	case err := <-result:
		return fmt.Errorf("an answer before the request ended, error: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	if err := <-result; err != nil {
		return err
	}
	if err := expect(stream, 9, 2653, 58979); err != nil {
		return err
	}
	if _, err := stream.Recv(); err != io.EOF {
		return fmt.Errorf("the call ended with %v", err)
	}
	return nil
}

func errorInResponse(ctx context.Context, client pb.TestServiceClient) error {
	const message = "aborted after some messages"
	stream, err := client.FullDuplexCall(ctx)
	if err != nil {
		return err
	}
	if err := stream.Send(outputRequest(31415, 9)); err != nil {
		return err
	}
	if err := expect(stream, 31415, 9); err != nil {
		return err
	}
	echo := &pb.EchoStatus{Code: int32(codes.Aborted), Message: message}
	if err := stream.Send(&pb.StreamingOutputCallRequest{ResponseStatus: echo}); err != nil {
		return err
	}
	_, err = stream.Recv()
	if s := status.Convert(err); s.Code() != codes.Aborted || s.Message() != message {
		return fmt.Errorf("the call ended with %v", err)
	}
	return nil
}

// waitForOutcome waits until the outcome isn't current anymore, and checks what
// it is.
func waitForOutcome(ctx context.Context, client pb.TestServiceClient, current, expected string) error {
	start := time.Now()
	for {
		var header metadata.MD
		ask := metadata.AppendToOutgoingContext(ctx, callOutcome, id)
		if _, err := client.EmptyCall(ask, &pb.Empty{}, grpc.Header(&header)); err != nil {
			return err
		}
		outcome := header.Get(callOutcome)
		if len(outcome) != 1 {
			return errors.New("this server records no calls")
		}
		if outcome[0] != current || time.Since(start) > 5*time.Second {
			if outcome[0] != expected {
				return fmt.Errorf("the call is %s for the server", outcome[0])
			}
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// serverSeesCancel begins a call, cancels it, and checks that the server's
// handler stops.
func serverSeesCancel(
	ctx context.Context,
	client pb.TestServiceClient,
	begin func(context.Context) error,
) error {
	call, cancel := context.WithCancel(metadata.AppendToOutgoingContext(ctx, callID, id))
	defer cancel()
	if err := begin(call); err != nil {
		return err
	}
	if err := waitForOutcome(ctx, client, "unknown", "running"); err != nil {
		return err
	}
	cancel()
	return waitForOutcome(ctx, client, "running", "aborted")
}

func run(address, name string) error {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewTestServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	switch name {
	case "half_duplex":
		return halfDuplex(ctx, client)
	case "error_in_response":
		return errorInResponse(ctx, client)
	case "server_sees_cancel_after_begin":
		return serverSeesCancel(ctx, client, func(ctx context.Context) error {
			_, err := client.StreamingInputCall(ctx)
			return err
		})
	case "server_sees_cancel_after_first_response":
		return serverSeesCancel(ctx, client, func(ctx context.Context) error {
			stream, err := client.FullDuplexCall(ctx)
			if err != nil {
				return err
			}
			if err := stream.Send(outputRequest(31415)); err != nil {
				return err
			}
			return expect(stream, 31415)
		})
	case "server_sees_cancel_of_responses":
		return serverSeesCancel(ctx, client, func(ctx context.Context) error {
			request := &pb.StreamingOutputCallRequest{}
			for i := 0; i < 6000; i++ {
				parameters := &pb.ResponseParameters{Size: 9, IntervalUs: 10_000}
				request.ResponseParameters = append(request.ResponseParameters, parameters)
			}
			stream, err := client.StreamingOutputCall(ctx, request)
			if err != nil {
				return err
			}
			return expect(stream, 9)
		})
	}
	return errors.New("unknown case")
}

func main() {
	if err := run(os.Args[1], os.Args[2]); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}
