package manager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	commonnet "github.com/longhorn/go-common-libs/net"
	rpc "github.com/longhorn/types/pkg/generated/bimrpc"

	"github.com/longhorn/backing-image-manager/api"
	"github.com/longhorn/backing-image-manager/pkg/types"
	"github.com/longhorn/backing-image-manager/pkg/util"
)

// stubSyncServer accepts each receive request and records its port. It
// reports the file in the state that fileState holds. It starts no receiver.
type stubSyncServer struct {
	*httptest.Server
	fileState       atomic.Value
	receivePort     atomic.Value
	receiveRequests atomic.Int32
}

func startStubSyncServer(t *testing.T, filePath, uuid string) *stubSyncServer {
	t.Helper()
	stub := &stubSyncServer{}
	stub.setFileState(types.StateStarting)
	stub.Server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			stub.receiveRequests.Add(1)
			stub.receivePort.Store(request.URL.Query().Get("port"))
			writer.WriteHeader(http.StatusOK)
			return
		}
		info := &api.FileInfo{
			FilePath: filePath,
			UUID:     uuid,
			State:    stub.fileState.Load().(string),
		}
		// The monitor of the manager lists all files.
		var body any = info
		if request.URL.Path == "/v1/files" {
			body = map[string]*api.FileInfo{filePath: info}
		}
		_ = json.NewEncoder(writer).Encode(body)
	}))
	t.Cleanup(stub.Close)
	return stub
}

func (s *stubSyncServer) setFileState(state types.State) {
	s.fileState.Store(string(state))
}

// startSyncSender serves sender on a local gRPC server and returns its
// address.
func startSyncSender(t *testing.T, sender rpc.BackingImageManagerServiceServer) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	rpc.RegisterBackingImageManagerServiceServer(server, sender)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveErr; err != nil {
			t.Errorf("sync sender server failed: %v", err)
		}
	})
	return listener.Addr().String()
}

// freeReceiverPortRange returns a free port and a port range that starts at
// it. The release after a sync also frees the next port, so the range holds
// both ports.
func freeReceiverPortRange(t *testing.T) (int, string) {
	t.Helper()
	listener, err := net.Listen("tcp4", ":0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port, fmt.Sprintf("%d-%d", port, port+1)
}

// waitForPortRelease waits until Sync releases the receiver port and the
// next port, so no goroutine of Sync runs after the test.
func waitForPortRelease(t *testing.T, manager *Manager, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		start, end, err := manager.allocatePorts(2)
		if err == nil {
			if err := manager.releasePorts(start, end); err != nil {
				t.Fatal(err)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Sync to release the receiver port")
}

// endSyncAtCleanup sets an ending file state at the test cleanup and waits
// for the port release, also when the test stops early. The wait of Sync for
// an ending state does not stop when the context is canceled.
func endSyncAtCleanup(t *testing.T, stub *stubSyncServer, manager *Manager, state types.State) {
	t.Helper()
	t.Cleanup(func() {
		stub.setFileState(state)
		waitForPortRelease(t, manager, 15*time.Second)
	})
}

// ipv6PodIPResolver returns a resolver that reports a test error for a family
// other than IPv6, and returns ip and err for IPv6.
func ipv6PodIPResolver(t *testing.T, ip string, err error) util.PodIPResolver {
	t.Helper()
	return func(family commonnet.IPFamily) (string, error) {
		t.Helper()
		if family != commonnet.IPFamilyIPv6 {
			t.Errorf("resolver IP family = %q, want %q", family, commonnet.IPFamilyIPv6)
			return "", fmt.Errorf("unexpected IP family %q", family)
		}
		return ip, err
	}
}

type recordingSyncSender struct {
	rpc.UnimplementedBackingImageManagerServiceServer
	toAddresses chan string
}

func (s *recordingSyncSender) Send(_ context.Context, req *rpc.SendRequest) (*emptypb.Empty, error) {
	select {
	case s.toAddresses <- req.ToAddress:
	default:
	}
	return &emptypb.Empty{}, nil
}

func TestSyncUsesConfiguredIPFamily(t *testing.T) {
	const (
		biName = "sync-configured-ip-family"
		biUUID = "sync-configured-ip-family-uuid"
		// A documentation address: the stub sender records it and never
		// dials it.
		podIP = "2001:db8::10"
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	diskPath := t.TempDir()
	syncServer := startStubSyncServer(t, types.GetBackingImageFilePath(diskPath, biName, biUUID), biUUID)
	sender := &recordingSyncSender{toAddresses: make(chan string, 1)}
	senderAddress := startSyncSender(t, sender)

	receiverPort, portRange := freeReceiverPortRange(t)
	manager, err := NewManager(ctx, syncServer.Listener.Addr().String(), commonnet.IPFamilyIPv6,
		"sync-configured-ip-family-disk", diskPath, portRange, ipv6PodIPResolver(t, podIP, nil))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Sync(ctx, &rpc.SyncRequest{
		Spec: &rpc.BackingImageSpec{
			Name: biName,
			Uuid: biUUID,
			Size: MockFileSize,
		},
		FromAddress: senderAddress,
	}); err != nil {
		t.Fatal(err)
	}
	endSyncAtCleanup(t, syncServer, manager, types.StateReady)

	var toAddress string
	select {
	case toAddress = <-sender.toAddresses:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Sync to request the sender")
	}
	if want := fmt.Sprintf("[%s]:%d", podIP, receiverPort); toAddress != want {
		t.Errorf("sender address = %q, want %q", toAddress, want)
	}
	if got, want := syncServer.receivePort.Load(), strconv.Itoa(receiverPort); got != want {
		t.Errorf("receiver port = %v, want %q", got, want)
	}
}

func TestSyncResolverFailureStartsNoReceiver(t *testing.T) {
	const (
		biName = "sync-resolver-failure"
		biUUID = "sync-resolver-failure-uuid"
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	diskPath := t.TempDir()
	syncServer := startStubSyncServer(t, types.GetBackingImageFilePath(diskPath, biName, biUUID), biUUID)

	resolverErr := errors.New("no usable IPv6 address")
	manager, err := NewManager(ctx, syncServer.Listener.Addr().String(), commonnet.IPFamilyIPv6,
		"sync-resolver-failure-disk", diskPath, "39011-39011", ipv6PodIPResolver(t, "", resolverErr))
	if err != nil {
		t.Fatal(err)
	}

	_, err = manager.Sync(ctx, &rpc.SyncRequest{
		Spec: &rpc.BackingImageSpec{
			Name: biName,
			Uuid: biUUID,
			Size: MockFileSize,
		},
		FromAddress: "127.0.0.1:1",
	})
	if err == nil {
		t.Fatal("Sync succeeded, want an error when the pod IP cannot be resolved")
	}
	if code := status.Code(err); code != codes.Internal {
		t.Fatalf("Sync error code = %v, want %v (error: %v)", code, codes.Internal, err)
	}
	if !strings.Contains(err.Error(), resolverErr.Error()) {
		t.Fatalf("Sync error = %v, want it to contain %q", err, resolverErr)
	}
	if got := syncServer.receiveRequests.Load(); got != 0 {
		t.Fatalf("receive requests = %d, want 0", got)
	}

	// The only port in the range must be free at once: Sync must not
	// allocate it when the resolution fails.
	start, end, err := manager.allocatePorts(1)
	if err != nil {
		t.Fatalf("port is not free after resolver failure: %v", err)
	}
	t.Cleanup(func() {
		if err := manager.releasePorts(start, end); err != nil {
			t.Error(err)
		}
	})
	if start != 39011 || end != 39011 {
		t.Fatalf("allocated range = %d-%d, want 39011-39011", start, end)
	}
}

type failingSyncSender struct {
	rpc.UnimplementedBackingImageManagerServiceServer
	called chan struct{}
}

func (s *failingSyncSender) Send(context.Context, *rpc.SendRequest) (*emptypb.Empty, error) {
	close(s.called)
	return nil, status.Error(codes.Unavailable, "sender is not available")
}

func TestSyncSenderFailureKeepsPortUntilEndingState(t *testing.T) {
	const (
		biName = "sync-sender-failure"
		biUUID = "sync-sender-failure-uuid"
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	diskPath := t.TempDir()
	syncServer := startStubSyncServer(t, types.GetBackingImageFilePath(diskPath, biName, biUUID), biUUID)
	sender := &failingSyncSender{called: make(chan struct{})}
	senderAddress := startSyncSender(t, sender)

	// The stub starts no receiver, so the release does not wait for one.
	_, portRange := freeReceiverPortRange(t)
	manager, err := NewManager(ctx, syncServer.Listener.Addr().String(), commonnet.IPFamilyIPv4,
		"sync-sender-failure-disk", diskPath, portRange,
		func(commonnet.IPFamily) (string, error) { return "127.0.0.1", nil })
	if err != nil {
		t.Fatal(err)
	}

	if _, err := manager.Sync(ctx, &rpc.SyncRequest{
		Spec: &rpc.BackingImageSpec{
			Name: biName,
			Uuid: biUUID,
			Size: MockFileSize,
		},
		FromAddress: senderAddress,
	}); err != nil {
		t.Fatal(err)
	}
	endSyncAtCleanup(t, syncServer, manager, types.StateFailed)
	select {
	case <-sender.called:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Sync to request the sender")
	}

	// An early release takes about one second after the sender error. The
	// receiver port must stay allocated while the file is not in an ending
	// state.
	time.Sleep(3 * time.Second)
	if start, end, err := manager.allocatePorts(2); err == nil {
		if err := manager.releasePorts(start, end); err != nil {
			t.Error(err)
		}
		t.Fatal("Sync released the receiver port before the file reached an ending state")
	}

	syncServer.setFileState(types.StateFailed)
	waitForPortRelease(t, manager, 15*time.Second)
}
