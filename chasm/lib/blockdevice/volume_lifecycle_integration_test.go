package blockdevice_test

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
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

const testBlockSizeBytes = 4096

func TestVolumeLifecycleIntegration(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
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

	volumeID := "volume-" + common.GenerateRandomString(8)
	createReq := &workflowservice.CreateVolumeRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		SizeBytes: 1 << 30,
		RequestId: "req-" + common.GenerateRandomString(8),
	}

	createResp, err := workflowClient.CreateVolume(ctx, createReq)
	require.NoError(t, err)
	require.Equal(t, volumeID, createResp.GetVolumeId())
	require.NotEmpty(t, createResp.GetRunId())

	retryCreateResp, err := workflowClient.CreateVolume(ctx, createReq)
	require.NoError(t, err)
	require.Equal(t, createResp.GetVolumeId(), retryCreateResp.GetVolumeId())
	require.Equal(t, createResp.GetRunId(), retryCreateResp.GetRunId())

	openResp, err := workflowClient.OpenVolume(ctx, &workflowservice.OpenVolumeRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
	})
	require.NoError(t, err)
	require.Equal(t, volumeID, openResp.GetVolumeId())
	require.Equal(t, int64(1<<30), openResp.GetSizeBytes())
	require.Equal(t, int32(testBlockSizeBytes), openResp.GetBlockSizeBytes())

	firstBlock := bytes.Repeat([]byte{0xAA}, testBlockSizeBytes)
	secondBlock := bytes.Repeat([]byte{0xBB}, testBlockSizeBytes)
	thirdBlock := bytes.Repeat([]byte{0xCC}, testBlockSizeBytes)
	zeroBlock := make([]byte, testBlockSizeBytes)

	writeResp, err := workflowClient.WriteBatch(ctx, &workflowservice.WriteBatchRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  1,
				Data: firstBlock,
			},
			{
				Lba:  1,
				Data: secondBlock,
			},
			{
				Lba:  3,
				Data: thirdBlock,
			},
		},
	})
	require.NoError(t, err)
	require.Equal(t, uint32(3), writeResp.GetWritesApplied())

	readResp, err := workflowClient.ReadBlocks(ctx, &workflowservice.ReadBlocksRequest{
		Namespace:  namespace,
		VolumeId:   volumeID,
		StartLba:   1,
		BlockCount: 3,
	})
	require.NoError(t, err)
	require.Equal(
		t,
		append(append(secondBlock, zeroBlock...), thirdBlock...),
		readResp.GetData(),
	)

	maxLBA := uint64(openResp.GetSizeBytes())/uint64(openResp.GetBlockSizeBytes()) - 1
	_, err = workflowClient.ReadBlocks(ctx, &workflowservice.ReadBlocksRequest{
		Namespace:  namespace,
		VolumeId:   volumeID,
		StartLba:   maxLBA + 1,
		BlockCount: 1,
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = workflowClient.ReadBlocks(ctx, &workflowservice.ReadBlocksRequest{
		Namespace:  namespace,
		VolumeId:   volumeID,
		StartLba:   0,
		BlockCount: 513,
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = workflowClient.WriteBatch(ctx, &workflowservice.WriteBatchRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  maxLBA + 1,
				Data: firstBlock,
			},
		},
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = workflowClient.WriteBatch(ctx, &workflowservice.WriteBatchRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  0,
				Data: make([]byte, testBlockSizeBytes-1),
			},
		},
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	tooManyWrites := make([]*workflowservice.BlockWrite, 513)
	for i := range tooManyWrites {
		tooManyWrites[i] = &workflowservice.BlockWrite{
			Lba:  uint64(i),
			Data: firstBlock,
		}
	}
	_, err = workflowClient.WriteBatch(ctx, &workflowservice.WriteBatchRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		Writes:    tooManyWrites,
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = workflowClient.WriteBatch(ctx, &workflowservice.WriteBatchRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  10,
				Data: firstBlock,
			},
			{
				Lba:  maxLBA + 1,
				Data: secondBlock,
			},
		},
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	atomicityReadResp, err := workflowClient.ReadBlocks(ctx, &workflowservice.ReadBlocksRequest{
		Namespace:  namespace,
		VolumeId:   volumeID,
		StartLba:   10,
		BlockCount: 1,
	})
	require.NoError(t, err)
	require.Equal(t, zeroBlock, atomicityReadResp.GetData())

	missingVolumeID := "missing-" + common.GenerateRandomString(8)
	_, err = workflowClient.OpenVolume(ctx, &workflowservice.OpenVolumeRequest{
		Namespace: namespace,
		VolumeId:  missingVolumeID,
	})
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = workflowClient.ReadBlocks(ctx, &workflowservice.ReadBlocksRequest{
		Namespace:  namespace,
		VolumeId:   missingVolumeID,
		StartLba:   0,
		BlockCount: 1,
	})
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = workflowClient.WriteBatch(ctx, &workflowservice.WriteBatchRequest{
		Namespace: namespace,
		VolumeId:  missingVolumeID,
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  0,
				Data: firstBlock,
			},
		},
	})
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = workflowClient.CreateVolume(ctx, &workflowservice.CreateVolumeRequest{
		Namespace: namespace,
		VolumeId:  volumeID,
		SizeBytes: 1 << 30,
		RequestId: "req-" + common.GenerateRandomString(8),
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
