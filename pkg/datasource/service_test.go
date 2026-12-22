package datasource

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	commonnet "github.com/longhorn/go-common-libs/net"
	enginerpc "github.com/longhorn/types/pkg/generated/enginerpc"

	"github.com/longhorn/backing-image-manager/pkg/client"
	"github.com/longhorn/backing-image-manager/pkg/types"
	"github.com/longhorn/backing-image-manager/pkg/util"
)

func TestLaunchServiceRejectsNilPodIPResolver(t *testing.T) {
	_, err := LaunchService(context.Background(), nil, "", commonnet.IPFamilyUnspecified, "", "", "", "", "", nil, nil, nil)
	if err == nil {
		t.Fatal("expected a nil pod IP resolver to be rejected")
	}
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

// exportFromVolumeParameters returns the export-from-volume parameters for
// the replica at senderAddress.
func exportFromVolumeParameters(t *testing.T, senderAddress string) map[string]string {
	t.Helper()
	return map[string]string{
		types.DataSourceTypeExportFromVolumeParameterSnapshotName:              "snapshot",
		types.DataSourceTypeExportFromVolumeParameterSenderAddress:             senderAddress,
		types.DataSourceTypeExportFromVolumeParameterVolumeSize:                "0",
		types.DataSourceTypeExportFromVolumeParameterFileSyncHTTPClientTimeout: "60",
		types.DataSourceTypeParameterDataEngine:                                types.DataEnginev1,
	}
}

type recordingVolumeExportSender struct {
	enginerpc.UnimplementedSyncAgentServiceServer
	requests chan *enginerpc.VolumeExportRequest
}

func (s *recordingVolumeExportSender) VolumeExport(_ context.Context, req *enginerpc.VolumeExportRequest) (*emptypb.Empty, error) {
	select {
	case s.requests <- req:
	default:
	}
	return &emptypb.Empty{}, nil
}

func TestExportFromVolumeUsesConfiguredIPFamily(t *testing.T) {
	const (
		receiverPort = 30001
		// A documentation address: the stub sender records it and never
		// dials it.
		podIP = "2001:db8::10"
	)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// The sync server stub accepts the receive request and starts no
	// receiver.
	receivePorts := make(chan string, 1)
	syncServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost {
			select {
			case receivePorts <- request.URL.Query().Get("port"):
			default:
			}
		}
		writer.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(syncServer.Close)

	// The replica client sends the export request to the sync agent port,
	// which is the replica port + 2.
	syncAgentListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	syncAgentPort := syncAgentListener.Addr().(*net.TCPAddr).Port
	sender := &recordingVolumeExportSender{requests: make(chan *enginerpc.VolumeExportRequest, 1)}
	syncAgentServer := grpc.NewServer()
	enginerpc.RegisterSyncAgentServiceServer(syncAgentServer, sender)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- syncAgentServer.Serve(syncAgentListener)
	}()
	// GracefulStop lets the volume export request return before the server
	// stops.
	t.Cleanup(func() {
		syncAgentServer.GracefulStop()
		if err := <-serveErr; err != nil {
			t.Errorf("sync agent server failed: %v", err)
		}
	})

	service := &Service{
		ctx:          ctx,
		filePath:     filepath.Join(t.TempDir(), "received"),
		uuid:         "export-from-volume-uuid",
		diskUUID:     "export-from-volume-disk",
		log:          logrus.New(),
		ipFamily:     commonnet.IPFamilyIPv6,
		resolvePodIP: ipv6PodIPResolver(t, podIP, nil),
		syncClient:   client.SyncClient{Remote: syncServer.Listener.Addr().String()},
	}
	parameters := exportFromVolumeParameters(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(syncAgentPort-2)))

	if err := service.exportFromVolume(parameters, receiverPort); err != nil {
		t.Fatal(err)
	}
	select {
	case port := <-receivePorts:
		if port != strconv.Itoa(receiverPort) {
			t.Errorf("receiver port = %q, want %d", port, receiverPort)
		}
	default:
		t.Error("exportFromVolume sent no receive request")
	}

	var req *enginerpc.VolumeExportRequest
	select {
	case req = <-sender.requests:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the volume export request")
	}
	if req.Host != podIP || req.Port != receiverPort {
		t.Errorf("volume export address = %q port %d, want %q port %d", req.Host, req.Port, podIP, receiverPort)
	}
}

func TestExportFromVolumePreservesResolverError(t *testing.T) {
	resolverErr := errors.New("no usable IPv6 address")
	service := &Service{
		ipFamily:     commonnet.IPFamilyIPv6,
		resolvePodIP: ipv6PodIPResolver(t, "", resolverErr),
	}
	parameters := exportFromVolumeParameters(t, "127.0.0.1:9502")

	err := service.exportFromVolume(parameters, types.DefaultVolumeExportReceiverPort)
	if !errors.Is(err, resolverErr) {
		t.Fatalf("expected resolver error to be preserved, got %v", err)
	}
}
