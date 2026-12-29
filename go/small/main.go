// Uploads 20,000 small messages, each of which grpc-go sends in a DATA frame
// of its own: small <address>
package main

import (
	"context"
	"fmt"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/interop/grpc_testing"
)

const messages = 20000

func upload(address string) error {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	stream, err := pb.NewTestServiceClient(conn).StreamingInputCall(context.Background())
	if err != nil {
		return err
	}
	request := &pb.StreamingInputCallRequest{Payload: &pb.Payload{Body: []byte{1}}}
	for i := 0; i < messages; i++ {
		// The error of a call that has failed is the one of CloseAndRecv.
		if stream.Send(request) != nil {
			break
		}
	}
	response, err := stream.CloseAndRecv()
	if err != nil {
		return err
	}
	if size := response.GetAggregatedPayloadSize(); size != messages {
		return fmt.Errorf("the server got %d of %d messages", size, messages)
	}
	return nil
}

func main() {
	if err := upload(os.Args[1]); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}
