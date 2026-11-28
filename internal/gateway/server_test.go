package gateway

import (
	"context"
	"net"
	"testing"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestDeliverToConnectedAndOfflineDevice(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	gw := New(nil)
	relayv1.RegisterGatewayServer(srv, gw)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := relayv1.NewGatewayClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s, err := client.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.Send(&relayv1.DeviceFrame{Frame: &relayv1.DeviceFrame_Hello{Hello: &relayv1.Hello{DeviceId: "d1"}}})
	for gw.Connected() == 0 {
		time.Sleep(10 * time.Millisecond)
	}

	res, err := client.Deliver(ctx, &relayv1.DeliverRequest{DeviceId: "d1", Notification: &relayv1.Notification{MessageId: "m1"}})
	if err != nil || res.Status != relayv1.DeliverResponse_ACCEPTED {
		t.Fatalf("deliver to d1: %v %v", res, err)
	}
	f, err := s.Recv()
	if err != nil || f.GetNotification().GetMessageId() != "m1" {
		t.Fatalf("recv: %v %v", f, err)
	}

	res, err = client.Deliver(ctx, &relayv1.DeliverRequest{DeviceId: "nobody"})
	if err != nil || res.Status != relayv1.DeliverResponse_OFFLINE {
		t.Fatalf("deliver to offline: %v %v", res, err)
	}
}
