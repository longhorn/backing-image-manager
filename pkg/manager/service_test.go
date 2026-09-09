package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	commonnet "github.com/longhorn/go-common-libs/net"
	rpc "github.com/longhorn/types/pkg/generated/bimrpc"

	"github.com/longhorn/backing-image-manager/api"
	"github.com/longhorn/backing-image-manager/pkg/client"
	"github.com/longhorn/backing-image-manager/pkg/types"
	"github.com/longhorn/backing-image-manager/pkg/util"

	filesync "github.com/longhorn/backing-image-manager/pkg/sync"
)

type sourceSyncSender struct {
	rpc.UnimplementedBackingImageManagerServiceServer
	syncClient *client.SyncClient
	filePath   string
}

func (s *sourceSyncSender) Send(_ context.Context, req *rpc.SendRequest) (*emptypb.Empty, error) {
	if err := s.syncClient.Send(s.filePath, req.ToAddress); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func TestSyncUsesConfiguredIPFamily(t *testing.T) {
	const (
		biName = "sync-configured-ip-family"
		biUUID = "sync-configured-ip-family-uuid"
	)

	ipv6Listener, err := net.Listen("tcp6", "[::1]:0")
	if errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EAFNOSUPPORT) {
		t.Skipf("IPv6 loopback is not available: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := ipv6Listener.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	diskPath := t.TempDir()
	if err := os.MkdirAll(filepath.Join(diskPath, types.BackingImageManagerDirectoryName), 0o700); err != nil {
		t.Fatal(err)
	}
	destinationSyncServer := httptest.NewUnstartedServer(nil)
	destinationSyncService, err := filesync.InitService(ctx, destinationSyncServer.Listener.Addr().String(), &filesync.HTTPHandler{})
	if err != nil {
		destinationSyncServer.Close()
		t.Fatal(err)
	}
	destinationSyncServer.Config.Handler = filesync.NewRouter(destinationSyncService)
	destinationSyncServer.Start()
	t.Cleanup(destinationSyncServer.Close)

	sourceSyncServer := httptest.NewUnstartedServer(nil)
	sourceSyncService, err := filesync.InitService(ctx, sourceSyncServer.Listener.Addr().String(), &filesync.HTTPHandler{})
	if err != nil {
		sourceSyncServer.Close()
		t.Fatal(err)
	}
	sourceSyncServer.Config.Handler = filesync.NewRouter(sourceSyncService)
	sourceSyncServer.Start()
	t.Cleanup(sourceSyncServer.Close)

	sourceDiskPath := t.TempDir()
	sourceFilePath := types.GetBackingImageFilePath(sourceDiskPath, biName, biUUID)
	if err := os.MkdirAll(filepath.Dir(sourceFilePath), 0o700); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 512)
	for i := range data {
		data[i] = byte(i % 251)
	}
	if err := os.WriteFile(sourceFilePath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	sourceSyncClient := &client.SyncClient{Remote: sourceSyncServer.Listener.Addr().String()}
	checksum, err := util.GetFileChecksum(sourceFilePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := sourceSyncClient.Fetch(sourceFilePath, sourceFilePath, biUUID, "source-disk", checksum, int64(len(data))); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	sourceReady := false
	for time.Now().Before(deadline) {
		info, err := sourceSyncClient.Get(sourceFilePath)
		if err == nil && info.State == string(types.StateReady) {
			sourceReady = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !sourceReady {
		t.Fatal("timed out waiting for source file to become ready")
	}

	sourceListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sourceServer := grpc.NewServer()
	rpc.RegisterBackingImageManagerServiceServer(sourceServer, &sourceSyncSender{
		syncClient: sourceSyncClient,
		filePath:   sourceFilePath,
	})
	go func() {
		_ = sourceServer.Serve(sourceListener)
	}()
	defer sourceServer.Stop()

	// The release after a sync also frees the next port, so the range holds
	// both ports.
	receiverListener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	receiverPort := receiverListener.Addr().(*net.TCPAddr).Port
	if err := receiverListener.Close(); err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(ctx, destinationSyncServer.Listener.Addr().String(), commonnet.IPFamilyIPv6,
		"sync-configured-ip-family-disk", diskPath, fmt.Sprintf("%d-%d", receiverPort, receiverPort+1),
		func(family commonnet.IPFamily) (string, error) {
			if family == commonnet.IPFamilyIPv6 {
				return "::1", nil
			}
			return "", errors.New("IPv6 family is required")
		})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(types.GetBackingImageDirectory(diskPath, biName, biUUID), 0o700); err != nil {
		t.Fatal(err)
	}

	_, err = manager.Sync(ctx, &rpc.SyncRequest{
		Spec: &rpc.BackingImageSpec{
			Name:     biName,
			Uuid:     biUUID,
			Size:     int64(len(data)),
			Checksum: checksum,
		},
		FromAddress: sourceListener.Addr().String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		info, err := manager.Get(ctx, &rpc.GetRequest{Name: biName, Uuid: biUUID})
		if err == nil && info.Status.State == string(types.StateReady) {
			ready = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatal("timed out waiting for IPv6 Sync transfer")
	}
	received, err := os.ReadFile(types.GetBackingImageFilePath(diskPath, biName, biUUID))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(received, data) {
		t.Fatalf("synced content = %v, want %v", received, data)
	}

	// Both ports are free again only after Sync releases the receiver port.
	// Wait for this, so no goroutine of Sync runs after the test.
	deadline = time.Now().Add(30 * time.Second)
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

func TestSyncResolverFailureStartsNoReceiver(t *testing.T) {
	const (
		biName = "sync-resolver-failure"
		biUUID = "sync-resolver-failure-uuid"
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	diskPath := t.TempDir()
	var receiveRequests atomic.Int32
	syncServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			receiveRequests.Add(1)
			writer.WriteHeader(http.StatusOK)
			return
		}
		_ = json.NewEncoder(writer).Encode(&api.FileInfo{
			FilePath: types.GetBackingImageFilePath(diskPath, biName, biUUID),
			UUID:     biUUID,
			State:    string(types.StateStarting),
		})
	}))
	t.Cleanup(syncServer.Close)

	resolverErr := errors.New("no usable IPv6 address")
	manager, err := NewManager(ctx, syncServer.Listener.Addr().String(), commonnet.IPFamilyIPv6,
		"sync-resolver-failure-disk", diskPath, "39011-39011",
		func(family commonnet.IPFamily) (string, error) {
			if family != commonnet.IPFamilyIPv6 {
				return "", errors.New("IPv6 family is required")
			}
			return "", resolverErr
		})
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
	if got := receiveRequests.Load(); got != 0 {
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
	var fileState atomic.Value
	fileState.Store(string(types.StateStarting))
	syncServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			writer.WriteHeader(http.StatusOK)
			return
		}
		_ = json.NewEncoder(writer).Encode(&api.FileInfo{
			FilePath: types.GetBackingImageFilePath(diskPath, biName, biUUID),
			UUID:     biUUID,
			State:    fileState.Load().(string),
		})
	}))
	t.Cleanup(syncServer.Close)

	sender := &failingSyncSender{called: make(chan struct{})}
	senderListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	senderServer := grpc.NewServer()
	rpc.RegisterBackingImageManagerServiceServer(senderServer, sender)
	go func() {
		_ = senderServer.Serve(senderListener)
	}()
	defer senderServer.Stop()

	// The stub starts no receiver, so the release does not wait for one. The
	// release after a sync also frees the next port, so the range holds both
	// ports.
	receiverListener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	receiverPort := receiverListener.Addr().(*net.TCPAddr).Port
	if err := receiverListener.Close(); err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(ctx, syncServer.Listener.Addr().String(), commonnet.IPFamilyIPv4,
		"sync-sender-failure-disk", diskPath, fmt.Sprintf("%d-%d", receiverPort, receiverPort+1),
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
		FromAddress: senderListener.Addr().String(),
	}); err != nil {
		t.Fatal(err)
	}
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
		_ = manager.releasePorts(start, end)
		t.Fatal("Sync released the receiver port before the file reached an ending state")
	}

	fileState.Store(string(types.StateFailed))
	deadline := time.Now().Add(15 * time.Second)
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
