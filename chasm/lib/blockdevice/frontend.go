package blockdevice

import (
	"context"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
	"go.temporal.io/server/common/namespace"
)

type WorkflowServiceFrontendHandler interface {
	CreateVolume(ctx context.Context, req *workflowservice.CreateVolumeRequest) (*workflowservice.CreateVolumeResponse, error)
}

type frontendHandler struct {
	client            blockdevicepb.BlockDeviceServiceClient
	namespaceRegistry namespace.Registry
}

func NewFrontendHandler(
	client blockdevicepb.BlockDeviceServiceClient,
	namespaceRegistry namespace.Registry,
) WorkflowServiceFrontendHandler {
	return &frontendHandler{
		client:            client,
		namespaceRegistry: namespaceRegistry,
	}
}

func (h *frontendHandler) CreateVolume(
	ctx context.Context,
	req *workflowservice.CreateVolumeRequest,
) (*workflowservice.CreateVolumeResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("Request is nil.")
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := h.client.CreateVolume(ctx, &blockdevicepb.CreateVolumeRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetFrontendResponse(), nil
}
