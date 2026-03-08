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
	OpenVolume(ctx context.Context, req *workflowservice.OpenVolumeRequest) (*workflowservice.OpenVolumeResponse, error)
	ReadBlocks(ctx context.Context, req *workflowservice.ReadBlocksRequest) (*workflowservice.ReadBlocksResponse, error)
	WriteBatch(ctx context.Context, req *workflowservice.WriteBatchRequest) (*workflowservice.WriteBatchResponse, error)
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

func (h *frontendHandler) OpenVolume(
	ctx context.Context,
	req *workflowservice.OpenVolumeRequest,
) (*workflowservice.OpenVolumeResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("Request is nil.")
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := h.client.OpenVolume(ctx, &blockdevicepb.OpenVolumeRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetFrontendResponse(), nil
}

func (h *frontendHandler) ReadBlocks(
	ctx context.Context,
	req *workflowservice.ReadBlocksRequest,
) (*workflowservice.ReadBlocksResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("Request is nil.")
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := h.client.ReadBlocks(ctx, &blockdevicepb.ReadBlocksRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetFrontendResponse(), nil
}

func (h *frontendHandler) WriteBatch(
	ctx context.Context,
	req *workflowservice.WriteBatchRequest,
) (*workflowservice.WriteBatchResponse, error) {
	if req == nil {
		return nil, serviceerror.NewInvalidArgument("Request is nil.")
	}

	namespaceID, err := h.namespaceRegistry.GetNamespaceID(namespace.Name(req.GetNamespace()))
	if err != nil {
		return nil, err
	}

	resp, err := h.client.WriteBatch(ctx, &blockdevicepb.WriteBatchRequest{
		NamespaceId:     namespaceID.String(),
		FrontendRequest: req,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetFrontendResponse(), nil
}
