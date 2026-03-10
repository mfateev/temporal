package blockdevice

import (
	"context"
	"errors"
	"math"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

const maxBlocksPerRequest = 512

type handler struct {
	blockdevicepb.UnimplementedBlockDeviceServiceServer
}

func newHandler() *handler {
	return &handler{}
}

func (h *handler) CreateVolume(
	ctx context.Context,
	req *blockdevicepb.CreateVolumeRequest,
) (*blockdevicepb.CreateVolumeResponse, error) {
	frontendReq, err := validateCreateVolumeRequest(req)
	if err != nil {
		return nil, err
	}

	result, err := chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  frontendReq.GetVolumeId(),
		},
		func(mutableCtx chasm.MutableContext, request *blockdevicepb.CreateVolumeRequest) (*Volume, error) {
			volume, err := NewVolume(mutableCtx, request.GetFrontendRequest())
			if err != nil {
				return nil, err
			}
			if err := TransitionActivate.Apply(volume, mutableCtx, nil); err != nil {
				return nil, err
			}
			return volume, nil
		},
		req,
		chasm.WithRequestID(frontendReq.GetRequestId()),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyRejectDuplicate,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	if err != nil {
		var alreadyStartedErr *chasm.ExecutionAlreadyStartedError
		if errors.As(err, &alreadyStartedErr) {
			return nil, serviceerror.NewAlreadyExistsf("volume %q already exists", frontendReq.GetVolumeId())
		}
		return nil, err
	}
	return &blockdevicepb.CreateVolumeResponse{
		FrontendResponse: &workflowservice.CreateVolumeResponse{
			VolumeId: frontendReq.GetVolumeId(),
			RunId:    result.ExecutionKey.RunID,
		},
	}, nil
}

func (h *handler) OpenVolume(
	ctx context.Context,
	req *blockdevicepb.OpenVolumeRequest,
) (*blockdevicepb.OpenVolumeResponse, error) {
	frontendReq, err := validateOpenVolumeRequest(req)
	if err != nil {
		return nil, err
	}

	resp, err := chasm.ReadComponent(
		ctx,
		newVolumeRef(req.GetNamespaceId(), frontendReq.GetVolumeId()),
		func(volume *Volume, _ chasm.Context, _ *blockdevicepb.OpenVolumeRequest) (*blockdevicepb.OpenVolumeResponse, error) {
			sizeBytes, err := convertVolumeSizeBytes(volume.GetSizeBytes())
			if err != nil {
				return nil, err
			}
			// OpenVolume is metadata-only and intentionally does not require an active volume.
			return &blockdevicepb.OpenVolumeResponse{
				FrontendResponse: &workflowservice.OpenVolumeResponse{
					VolumeId:       frontendReq.GetVolumeId(),
					SizeBytes:      sizeBytes,
					BlockSizeBytes: int32(volume.GetBlockSizeBytes()),
				},
			}, nil
		},
		req,
	)
	if err != nil {
		return nil, mapVolumeNotFoundError(err, frontendReq.GetVolumeId())
	}
	return resp, nil
}

func (h *handler) ReadBlocks(
	ctx context.Context,
	req *blockdevicepb.ReadBlocksRequest,
) (*blockdevicepb.ReadBlocksResponse, error) {
	frontendReq, err := validateReadBlocksRequest(req)
	if err != nil {
		return nil, err
	}

	resp, err := chasm.ReadComponent(
		ctx,
		newVolumeRef(req.GetNamespaceId(), frontendReq.GetVolumeId()),
		func(volume *Volume, readCtx chasm.Context, _ *blockdevicepb.ReadBlocksRequest) (*blockdevicepb.ReadBlocksResponse, error) {
			if err := validateVolumeActive(volume); err != nil {
				return nil, err
			}
			if err := validateReadBlockRange(frontendReq, volume); err != nil {
				return nil, err
			}
			data, err := volume.ReadBlocks(readCtx, frontendReq.GetStartLba(), frontendReq.GetBlockCount())
			if err != nil {
				return nil, serviceerror.NewInternalf("failed to read blocks: %v", err)
			}
			return &blockdevicepb.ReadBlocksResponse{
				FrontendResponse: &workflowservice.ReadBlocksResponse{
					Data: data,
				},
			}, nil
		},
		req,
	)
	if err != nil {
		return nil, mapVolumeNotFoundError(err, frontendReq.GetVolumeId())
	}
	return resp, nil
}

func (h *handler) WriteBatch(
	ctx context.Context,
	req *blockdevicepb.WriteBatchRequest,
) (*blockdevicepb.WriteBatchResponse, error) {
	frontendReq, err := validateWriteBatchRequest(req)
	if err != nil {
		return nil, err
	}

	resp, _, err := chasm.UpdateComponent(
		ctx,
		newVolumeRef(req.GetNamespaceId(), frontendReq.GetVolumeId()),
		func(volume *Volume, updateCtx chasm.MutableContext, _ *blockdevicepb.WriteBatchRequest) (*blockdevicepb.WriteBatchResponse, error) {
			if err := validateVolumeActive(volume); err != nil {
				return nil, err
			}
			if err := validateBlockWrites(frontendReq, volume); err != nil {
				return nil, err
			}

			for _, write := range frontendReq.GetWrites() {
				volume.WriteBlock(updateCtx, write.GetLba(), write.GetData())
			}

			return &blockdevicepb.WriteBatchResponse{
				FrontendResponse: &workflowservice.WriteBatchResponse{
					WritesApplied: uint32(len(frontendReq.GetWrites())),
				},
			}, nil
		},
		req,
	)
	if err != nil {
		return nil, mapVolumeNotFoundError(err, frontendReq.GetVolumeId())
	}
	return resp, nil
}

func newVolumeRef(namespaceID, volumeID string) chasm.ComponentRef {
	return chasm.NewComponentRef[*Volume](chasm.ExecutionKey{
		NamespaceID: namespaceID,
		BusinessID:  volumeID,
	})
}

func validateNamespaceID(namespaceID string) error {
	if namespaceID == "" {
		return serviceerror.NewInvalidArgument("namespace_id is required")
	}
	return nil
}

func validateCreateVolumeRequest(
	req *blockdevicepb.CreateVolumeRequest,
) (*workflowservice.CreateVolumeRequest, error) {
	if err := validateNamespaceID(req.GetNamespaceId()); err != nil {
		return nil, err
	}
	frontendReq := req.GetFrontendRequest()
	if frontendReq == nil {
		return nil, serviceerror.NewInvalidArgument("frontend_request is required")
	}
	if frontendReq.GetVolumeId() == "" {
		return nil, serviceerror.NewInvalidArgument("volume_id is required")
	}
	if frontendReq.GetRequestId() == "" {
		return nil, serviceerror.NewInvalidArgument("request_id is required")
	}
	blockSizeBytes, err := resolveBlockSizeBytes(frontendReq.GetBlockSizeBytes())
	if err != nil {
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	if err := validateVolumeGeometry(frontendReq.GetSizeBytes(), blockSizeBytes); err != nil {
		return nil, serviceerror.NewInvalidArgument(err.Error())
	}
	return frontendReq, nil
}

func validateOpenVolumeRequest(
	req *blockdevicepb.OpenVolumeRequest,
) (*workflowservice.OpenVolumeRequest, error) {
	if err := validateNamespaceID(req.GetNamespaceId()); err != nil {
		return nil, err
	}
	frontendReq := req.GetFrontendRequest()
	if frontendReq == nil {
		return nil, serviceerror.NewInvalidArgument("frontend_request is required")
	}
	if frontendReq.GetVolumeId() == "" {
		return nil, serviceerror.NewInvalidArgument("volume_id is required")
	}
	return frontendReq, nil
}

func validateReadBlocksRequest(
	req *blockdevicepb.ReadBlocksRequest,
) (*workflowservice.ReadBlocksRequest, error) {
	if err := validateNamespaceID(req.GetNamespaceId()); err != nil {
		return nil, err
	}
	frontendReq := req.GetFrontendRequest()
	if frontendReq == nil {
		return nil, serviceerror.NewInvalidArgument("frontend_request is required")
	}
	if frontendReq.GetVolumeId() == "" {
		return nil, serviceerror.NewInvalidArgument("volume_id is required")
	}
	blockCount := frontendReq.GetBlockCount()
	if blockCount == 0 {
		return nil, serviceerror.NewInvalidArgument("block_count must be > 0")
	}
	if blockCount > maxBlocksPerRequest {
		return nil, serviceerror.NewInvalidArgumentf("block_count exceeds limit of %d", maxBlocksPerRequest)
	}
	if _, overflow := rangeEnd(frontendReq.GetStartLba(), blockCount); overflow {
		return nil, serviceerror.NewInvalidArgument("read block range overflows")
	}
	return frontendReq, nil
}

func validateWriteBatchRequest(
	req *blockdevicepb.WriteBatchRequest,
) (*workflowservice.WriteBatchRequest, error) {
	if err := validateNamespaceID(req.GetNamespaceId()); err != nil {
		return nil, err
	}
	frontendReq := req.GetFrontendRequest()
	if frontendReq == nil {
		return nil, serviceerror.NewInvalidArgument("frontend_request is required")
	}
	if frontendReq.GetVolumeId() == "" {
		return nil, serviceerror.NewInvalidArgument("volume_id is required")
	}

	writes := frontendReq.GetWrites()
	if len(writes) == 0 {
		return nil, serviceerror.NewInvalidArgument("writes must be non-empty")
	}
	if len(writes) > maxBlocksPerRequest {
		return nil, serviceerror.NewInvalidArgumentf("writes exceeds limit of %d", maxBlocksPerRequest)
	}
	return frontendReq, nil
}

func validateVolumeActive(volume *Volume) error {
	if volume.GetStatus() != blockdevicepb.VOLUME_STATUS_ACTIVE {
		return serviceerror.NewInvalidArgument("volume is not active")
	}
	return nil
}

func validateReadBlockRange(
	req *workflowservice.ReadBlocksRequest,
	volume *Volume,
) error {
	maxLBA, ok := volume.maxLBA()
	if !ok {
		return serviceerror.NewInvalidArgument("volume has no addressable blocks")
	}

	startLBA := req.GetStartLba()
	endLBA, overflow := rangeEnd(startLBA, req.GetBlockCount())
	if overflow {
		return serviceerror.NewInvalidArgument("read block range overflows")
	}
	if startLBA > maxLBA || endLBA > maxLBA {
		return serviceerror.NewInvalidArgumentf("read block range [%d,%d] exceeds max lba %d", startLBA, endLBA, maxLBA)
	}
	return nil
}

func validateBlockWrites(
	req *workflowservice.WriteBatchRequest,
	volume *Volume,
) error {
	maxLBA, ok := volume.maxLBA()
	if !ok {
		return serviceerror.NewInvalidArgument("volume has no addressable blocks")
	}

	blockSize := int(volume.GetBlockSizeBytes())
	for i, write := range req.GetWrites() {
		if write.GetLba() > maxLBA {
			return serviceerror.NewInvalidArgumentf("writes[%d].lba %d exceeds max lba %d", i, write.GetLba(), maxLBA)
		}
		if len(write.GetData()) != blockSize {
			return serviceerror.NewInvalidArgumentf("writes[%d].data must be %d bytes", i, blockSize)
		}
	}
	return nil
}

func rangeEnd(startLBA uint64, blockCount uint32) (uint64, bool) {
	if blockCount == 0 {
		// Defensive guard: callers validate blockCount > 0 before invoking rangeEnd.
		return 0, true
	}
	endLBA := startLBA + uint64(blockCount) - 1
	if endLBA < startLBA {
		return 0, true
	}
	return endLBA, false
}

func mapVolumeNotFoundError(err error, volumeID string) error {
	var notFoundErr *serviceerror.NotFound
	if errors.As(err, &notFoundErr) {
		return serviceerror.NewNotFoundf("volume %q not found", volumeID)
	}
	return err
}

func convertVolumeSizeBytes(sizeBytes uint64) (int64, error) {
	if sizeBytes > math.MaxInt64 {
		return 0, serviceerror.NewInternalf(
			"stored size_bytes %d exceeds public API signed range",
			sizeBytes,
		)
	}
	return int64(sizeBytes), nil
}
