package gateway

import (
	"context"
	"log/slog"
	"sync"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/inbox"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const sendBuffer = 64

type device struct {
	out  chan *relayv1.GatewayFrame
	done chan struct{}
}

type Server struct {
	relayv1.UnimplementedGatewayServer

	inbox    *inbox.Inbox // nil disables offline delivery
	mu       sync.Mutex
	devices  map[string]*device
	draining chan struct{}
}

func New(in *inbox.Inbox) *Server {
	return &Server{inbox: in, devices: make(map[string]*device), draining: make(chan struct{})}
}

// Drain ends every device stream so devices reconnect elsewhere.
func (s *Server) Drain() {
	close(s.draining)
}

func (s *Server) Connect(stream relayv1.Gateway_ConnectServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil || hello.DeviceId == "" {
		return status.Error(codes.InvalidArgument, "first frame must be hello")
	}

	id := hello.DeviceId
	d := &device{out: make(chan *relayv1.GatewayFrame, sendBuffer), done: make(chan struct{})}
	s.register(id, d)
	defer s.unregister(id, d)

	var fromInbox sync.Map
	go func() {
		for {
			f, err := stream.Recv()
			if err != nil {
				close(d.done)
				return
			}
			ack := f.GetAck()
			if ack == nil {
				continue
			}
			// Only inbox messages need a delete; live ones were never stored.
			if _, ok := fromInbox.LoadAndDelete(ack.MessageId); ok {
				if err := s.inbox.Delete(context.Background(), id, ack.MessageId); err != nil {
					slog.Warn("inbox delete", "device", id, "err", err)
				}
			}
		}
	}()

	// Flush what queued up while the device was away, before any live message.
	// shortcut: a message stored while its device is mid-connect waits for the next reconnect.
	if s.inbox != nil {
		pending, err := s.inbox.Pending(stream.Context(), id)
		if err != nil {
			slog.Warn("inbox read", "device", id, "err", err)
		}
		for _, n := range pending {
			fromInbox.Store(n.MessageId, true)
			if err := stream.Send(&relayv1.GatewayFrame{Frame: &relayv1.GatewayFrame_Notification{Notification: n}}); err != nil {
				return err
			}
		}
	}

	for {
		select {
		case f := <-d.out:
			if err := stream.Send(f); err != nil {
				return err
			}
		case <-d.done:
			return nil
		case <-stream.Context().Done():
			return nil
		case <-s.draining:
			return status.Error(codes.Unavailable, "gateway draining")
		}
	}
}

func (s *Server) Deliver(ctx context.Context, req *relayv1.DeliverRequest) (*relayv1.DeliverResponse, error) {
	s.mu.Lock()
	d := s.devices[req.DeviceId]
	s.mu.Unlock()
	if d == nil {
		return &relayv1.DeliverResponse{Status: relayv1.DeliverResponse_OFFLINE}, nil
	}

	frame := &relayv1.GatewayFrame{Frame: &relayv1.GatewayFrame_Notification{Notification: req.Notification}}
	select {
	case d.out <- frame:
		return &relayv1.DeliverResponse{Status: relayv1.DeliverResponse_ACCEPTED}, nil
	case <-d.done:
		return &relayv1.DeliverResponse{Status: relayv1.DeliverResponse_OFFLINE}, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (s *Server) Connected() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.devices)
}

func (s *Server) register(id string, d *device) {
	s.mu.Lock()
	old := s.devices[id]
	s.devices[id] = d
	s.mu.Unlock()
	if old != nil {
		slog.Info("device reconnected, dropping old stream", "device", id)
	}
}

func (s *Server) unregister(id string, d *device) {
	s.mu.Lock()
	if s.devices[id] == d {
		delete(s.devices, id)
	}
	s.mu.Unlock()
}
