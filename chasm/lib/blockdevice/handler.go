package blockdevice

import (
	"context"
	"errors"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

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
	if req.GetNamespaceId() == "" {
		return nil, serviceerror.NewInvalidArgument("namespace_id is required")
	}
	if req.GetVolumeId() == "" {
		return nil, serviceerror.NewInvalidArgument("volume_id is required")
	}
	if req.GetSizeBytes() == 0 {
		return nil, serviceerror.NewInvalidArgument("size_bytes must be > 0")
	}
	if req.GetBlockSizeBytes() != 0 && req.GetBlockSizeBytes() != defaultBlockSizeBytes {
		return nil, serviceerror.NewInvalidArgumentf("block_size_bytes must be 0 or %d", defaultBlockSizeBytes)
	}

	result, err := chasm.StartExecution(
		ctx,
		chasm.ExecutionKey{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  req.GetVolumeId(),
		},
		func(mutableCtx chasm.MutableContext, request *blockdevicepb.CreateVolumeRequest) (*Volume, error) {
			volume, err := NewVolume(mutableCtx, request)
			if err != nil {
				return nil, err
			}
			if err := TransitionActivate.Apply(volume, mutableCtx, nil); err != nil {
				return nil, err
			}
			return volume, nil
		},
		req,
		chasm.WithRequestID(req.GetRequestId()),
		chasm.WithBusinessIDPolicy(
			chasm.BusinessIDReusePolicyRejectDuplicate,
			chasm.BusinessIDConflictPolicyFail,
		),
	)
	if err != nil {
		var alreadyStartedErr *chasm.ExecutionAlreadyStartedError
		if errors.As(err, &alreadyStartedErr) {
			return nil, serviceerror.NewAlreadyExistsf("volume %q already exists", req.GetVolumeId())
		}
		return nil, err
	}
	return &blockdevicepb.CreateVolumeResponse{
		VolumeId: req.GetVolumeId(),
		RunId:    result.ExecutionKey.RunID,
	}, nil
}
