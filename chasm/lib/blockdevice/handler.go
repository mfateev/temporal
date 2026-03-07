package blockdevice

import (
	"context"
	"errors"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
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
	frontendReq := req.GetFrontendRequest()
	if frontendReq == nil {
		return nil, serviceerror.NewInvalidArgument("frontend_request is required")
	}
	if frontendReq.GetVolumeId() == "" {
		return nil, serviceerror.NewInvalidArgument("volume_id is required")
	}
	if frontendReq.GetSizeBytes() <= 0 {
		return nil, serviceerror.NewInvalidArgument("size_bytes must be > 0")
	}
	if frontendReq.GetBlockSizeBytes() != 0 && frontendReq.GetBlockSizeBytes() != int32(defaultBlockSizeBytes) {
		return nil, serviceerror.NewInvalidArgumentf("block_size_bytes must be 0 or %d", defaultBlockSizeBytes)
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
