package blockdevice_test

import (
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/sqlite"
	"go.temporal.io/server/common/testing/freeport"
	"go.temporal.io/server/temporal"
	"go.temporal.io/server/tests/testutils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestCreateVolumeIntegration(t *testing.T) {
	cfg := loadSQLiteConfig(t)
	setTestPorts(cfg)

	server, err := temporal.NewServer(
		temporal.ForServices(temporal.DefaultServices),
		temporal.WithConfig(cfg),
		temporal.WithLogger(log.NewNoopLogger()),
	)
	require.NoError(t, err)

	require.NoError(t, server.Start())
	t.Cleanup(func() {
		require.NoError(t, server.Stop())
	})

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	frontendConn, err := grpc.NewClient(
		fmt.Sprintf("127.0.0.1:%d", cfg.Services["frontend"].RPC.GRPCPort),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, frontendConn.Close())
	})

	workflowClient := workflowservice.NewWorkflowServiceClient(frontendConn)

	namespace := "blockdevice-it-" + common.GenerateRandomString(8)
	_, err = workflowClient.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	require.NoError(t, err)

	describeResp, err := workflowClient.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{
		Namespace: namespace,
	})
	require.NoError(t, err)
	namespaceID := describeResp.GetNamespaceInfo().GetId()
	require.NotEmpty(t, namespaceID)

	historyConn, err := grpc.NewClient(
		fmt.Sprintf("127.0.0.1:%d", cfg.Services["history"].RPC.GRPCPort),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, historyConn.Close())
	})

	client := blockdevicepb.NewBlockDeviceServiceClient(historyConn)

	volumeID := "volume-" + common.GenerateRandomString(8)
	createReq := &blockdevicepb.CreateVolumeRequest{
		NamespaceId: namespaceID,
		VolumeId:    volumeID,
		SizeBytes:   1 << 30,
		RequestId:   "req-" + common.GenerateRandomString(8),
	}

	createResp, err := client.CreateVolume(ctx, createReq)
	require.NoError(t, err)
	require.Equal(t, volumeID, createResp.GetVolumeId())
	require.NotEmpty(t, createResp.GetRunId())

	_, err = client.CreateVolume(ctx, &blockdevicepb.CreateVolumeRequest{
		NamespaceId: namespaceID,
		VolumeId:    volumeID,
		SizeBytes:   1 << 30,
		RequestId:   "req-" + common.GenerateRandomString(8),
	})
	require.Error(t, err)
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}

func loadSQLiteConfig(t *testing.T) *config.Config {
	t.Helper()

	configDir := path.Join(testutils.GetRepoRootDirectory(), "config")
	cfg, err := config.Load(
		config.WithEnv("development-sqlite"),
		config.WithConfigDir(configDir),
	)
	require.NoError(t, err)

	cfg.DynamicConfigClient.Filepath = path.Join(configDir, "dynamicconfig", "development-sql.yaml")
	return cfg
}

func setTestPorts(cfg *config.Config) {
	for name, svc := range cfg.Services {
		svc.RPC.GRPCPort = freeport.MustGetFreePort()
		svc.RPC.MembershipPort = freeport.MustGetFreePort()
		svc.RPC.HTTPPort = freeport.MustGetFreePort()
		cfg.Services[name] = svc
	}
	cfg.Global.PProf.Port = freeport.MustGetFreePort()
	cfg.Global.Metrics.Prometheus.ListenAddress = ":0"
}
