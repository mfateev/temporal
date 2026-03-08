package blockdevice

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

type testBlockDeviceServiceClient struct {
	createVolumeFn func(context.Context, *blockdevicepb.CreateVolumeRequest, ...grpc.CallOption) (*blockdevicepb.CreateVolumeResponse, error)
	openVolumeFn   func(context.Context, *blockdevicepb.OpenVolumeRequest, ...grpc.CallOption) (*blockdevicepb.OpenVolumeResponse, error)
	readBlocksFn   func(context.Context, *blockdevicepb.ReadBlocksRequest, ...grpc.CallOption) (*blockdevicepb.ReadBlocksResponse, error)
	writeBatchFn   func(context.Context, *blockdevicepb.WriteBatchRequest, ...grpc.CallOption) (*blockdevicepb.WriteBatchResponse, error)
}

func (c *testBlockDeviceServiceClient) CreateVolume(
	ctx context.Context,
	req *blockdevicepb.CreateVolumeRequest,
	opts ...grpc.CallOption,
) (*blockdevicepb.CreateVolumeResponse, error) {
	if c.createVolumeFn == nil {
		return nil, errors.New("unexpected CreateVolume call")
	}
	return c.createVolumeFn(ctx, req, opts...)
}

func (c *testBlockDeviceServiceClient) OpenVolume(
	ctx context.Context,
	req *blockdevicepb.OpenVolumeRequest,
	opts ...grpc.CallOption,
) (*blockdevicepb.OpenVolumeResponse, error) {
	if c.openVolumeFn == nil {
		return nil, errors.New("unexpected OpenVolume call")
	}
	return c.openVolumeFn(ctx, req, opts...)
}

func (c *testBlockDeviceServiceClient) ReadBlocks(
	ctx context.Context,
	req *blockdevicepb.ReadBlocksRequest,
	opts ...grpc.CallOption,
) (*blockdevicepb.ReadBlocksResponse, error) {
	if c.readBlocksFn == nil {
		return nil, errors.New("unexpected ReadBlocks call")
	}
	return c.readBlocksFn(ctx, req, opts...)
}

func (c *testBlockDeviceServiceClient) WriteBatch(
	ctx context.Context,
	req *blockdevicepb.WriteBatchRequest,
	opts ...grpc.CallOption,
) (*blockdevicepb.WriteBatchResponse, error) {
	if c.writeBatchFn == nil {
		return nil, errors.New("unexpected WriteBatch call")
	}
	return c.writeBatchFn(ctx, req, opts...)
}

func TestFrontendHandlerNilRequest(t *testing.T) {
	handler := NewFrontendHandler(&testBlockDeviceServiceClient{}, nil)

	_, err := handler.CreateVolume(context.Background(), nil)
	require.Error(t, err)
	requireInvalidArgument(t, err)

	_, err = handler.OpenVolume(context.Background(), nil)
	require.Error(t, err)
	requireInvalidArgument(t, err)

	_, err = handler.ReadBlocks(context.Background(), nil)
	require.Error(t, err)
	requireInvalidArgument(t, err)

	_, err = handler.WriteBatch(context.Background(), nil)
	require.Error(t, err)
	requireInvalidArgument(t, err)
}

func TestFrontendHandlerCreateVolume(t *testing.T) {
	req := &workflowservice.CreateVolumeRequest{
		Namespace: "test-namespace",
		VolumeId:  "volume-1",
		SizeBytes: defaultBlockSizeBytes,
		RequestId: "request-1",
	}

	t.Run("success", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			createVolumeFn: func(
				_ context.Context,
				createReq *blockdevicepb.CreateVolumeRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.CreateVolumeResponse, error) {
				require.Equal(t, "namespace-id", createReq.GetNamespaceId())
				require.Same(t, req, createReq.GetFrontendRequest())
				return &blockdevicepb.CreateVolumeResponse{
					FrontendResponse: &workflowservice.CreateVolumeResponse{
						VolumeId: req.GetVolumeId(),
						RunId:    "run-id-1",
					},
				}, nil
			},
		}, namespaceRegistry)

		resp, err := handler.CreateVolume(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, req.GetVolumeId(), resp.GetVolumeId())
		require.Equal(t, "run-id-1", resp.GetRunId())
	})

	t.Run("namespace lookup error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceErr := errors.New("namespace lookup failed")
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID(""), namespaceErr)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{}, namespaceRegistry)
		_, err := handler.CreateVolume(context.Background(), req)
		require.ErrorIs(t, err, namespaceErr)
	})

	t.Run("service client error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)
		clientErr := errors.New("service create failed")

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			createVolumeFn: func(
				_ context.Context,
				_ *blockdevicepb.CreateVolumeRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.CreateVolumeResponse, error) {
				return nil, clientErr
			},
		}, namespaceRegistry)

		_, err := handler.CreateVolume(context.Background(), req)
		require.ErrorIs(t, err, clientErr)
	})
}

func TestFrontendHandlerOpenVolume(t *testing.T) {
	req := &workflowservice.OpenVolumeRequest{
		Namespace: "test-namespace",
		VolumeId:  "volume-1",
	}

	t.Run("success", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			openVolumeFn: func(
				_ context.Context,
				openReq *blockdevicepb.OpenVolumeRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.OpenVolumeResponse, error) {
				require.Equal(t, "namespace-id", openReq.GetNamespaceId())
				require.Same(t, req, openReq.GetFrontendRequest())
				return &blockdevicepb.OpenVolumeResponse{
					FrontendResponse: &workflowservice.OpenVolumeResponse{
						VolumeId:       req.GetVolumeId(),
						SizeBytes:      2 * defaultBlockSizeBytes,
						BlockSizeBytes: defaultBlockSizeBytes,
					},
				}, nil
			},
		}, namespaceRegistry)

		resp, err := handler.OpenVolume(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, req.GetVolumeId(), resp.GetVolumeId())
		require.Equal(t, int64(2*defaultBlockSizeBytes), resp.GetSizeBytes())
		require.Equal(t, int32(defaultBlockSizeBytes), resp.GetBlockSizeBytes())
	})

	t.Run("namespace lookup error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceErr := errors.New("namespace lookup failed")
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID(""), namespaceErr)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{}, namespaceRegistry)
		_, err := handler.OpenVolume(context.Background(), req)
		require.ErrorIs(t, err, namespaceErr)
	})

	t.Run("service client error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)
		clientErr := errors.New("service open failed")

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			openVolumeFn: func(
				_ context.Context,
				_ *blockdevicepb.OpenVolumeRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.OpenVolumeResponse, error) {
				return nil, clientErr
			},
		}, namespaceRegistry)

		_, err := handler.OpenVolume(context.Background(), req)
		require.ErrorIs(t, err, clientErr)
	})
}

func TestFrontendHandlerReadBlocks(t *testing.T) {
	req := &workflowservice.ReadBlocksRequest{
		Namespace:  "test-namespace",
		VolumeId:   "volume-1",
		StartLba:   1,
		BlockCount: 2,
	}

	t.Run("success", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)
		expectedData := []byte{1, 2, 3}

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			readBlocksFn: func(
				_ context.Context,
				readReq *blockdevicepb.ReadBlocksRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.ReadBlocksResponse, error) {
				require.Equal(t, "namespace-id", readReq.GetNamespaceId())
				require.Same(t, req, readReq.GetFrontendRequest())
				return &blockdevicepb.ReadBlocksResponse{
					FrontendResponse: &workflowservice.ReadBlocksResponse{
						Data: expectedData,
					},
				}, nil
			},
		}, namespaceRegistry)

		resp, err := handler.ReadBlocks(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, expectedData, resp.GetData())
	})

	t.Run("namespace lookup error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceErr := errors.New("namespace lookup failed")
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID(""), namespaceErr)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{}, namespaceRegistry)
		_, err := handler.ReadBlocks(context.Background(), req)
		require.ErrorIs(t, err, namespaceErr)
	})

	t.Run("service client error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)
		clientErr := errors.New("service read failed")

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			readBlocksFn: func(
				_ context.Context,
				_ *blockdevicepb.ReadBlocksRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.ReadBlocksResponse, error) {
				return nil, clientErr
			},
		}, namespaceRegistry)

		_, err := handler.ReadBlocks(context.Background(), req)
		require.ErrorIs(t, err, clientErr)
	})
}

func TestFrontendHandlerWriteBatch(t *testing.T) {
	req := &workflowservice.WriteBatchRequest{
		Namespace: "test-namespace",
		VolumeId:  "volume-1",
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  1,
				Data: []byte{1, 2, 3},
			},
		},
	}

	t.Run("success", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			writeBatchFn: func(
				_ context.Context,
				writeReq *blockdevicepb.WriteBatchRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.WriteBatchResponse, error) {
				require.Equal(t, "namespace-id", writeReq.GetNamespaceId())
				require.Same(t, req, writeReq.GetFrontendRequest())
				return &blockdevicepb.WriteBatchResponse{
					FrontendResponse: &workflowservice.WriteBatchResponse{
						WritesApplied: uint32(len(req.GetWrites())),
					},
				}, nil
			},
		}, namespaceRegistry)

		resp, err := handler.WriteBatch(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, uint32(1), resp.GetWritesApplied())
	})

	t.Run("namespace lookup error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceErr := errors.New("namespace lookup failed")
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID(""), namespaceErr)

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{}, namespaceRegistry)
		_, err := handler.WriteBatch(context.Background(), req)
		require.ErrorIs(t, err, namespaceErr)
	})

	t.Run("service client error", func(t *testing.T) {
		controller := gomock.NewController(t)
		namespaceRegistry := namespace.NewMockRegistry(controller)
		namespaceRegistry.EXPECT().GetNamespaceID(namespace.Name(req.GetNamespace())).Return(namespace.ID("namespace-id"), nil)
		clientErr := errors.New("service write failed")

		handler := NewFrontendHandler(&testBlockDeviceServiceClient{
			writeBatchFn: func(
				_ context.Context,
				_ *blockdevicepb.WriteBatchRequest,
				_ ...grpc.CallOption,
			) (*blockdevicepb.WriteBatchResponse, error) {
				return nil, clientErr
			},
		}, namespaceRegistry)

		_, err := handler.WriteBatch(context.Background(), req)
		require.ErrorIs(t, err, clientErr)
	})
}
