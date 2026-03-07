package blockdevice

import (
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

const defaultBlockSizeBytes = 4096

type Volume struct {
	chasm.UnimplementedComponent
	*blockdevicepb.VolumeState
}

var _ chasm.RootComponent = (*Volume)(nil)
var _ chasm.StateMachine[blockdevicepb.VolumeStatus] = (*Volume)(nil)

func (v *Volume) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	switch v.Status {
	case blockdevicepb.VOLUME_STATUS_ACTIVE:
		return chasm.LifecycleStateRunning
	case blockdevicepb.VOLUME_STATUS_TERMINATED:
		return chasm.LifecycleStateFailed
	default:
		return chasm.LifecycleStateRunning
	}
}

func (v *Volume) Terminate(
	ctx chasm.MutableContext,
	_ chasm.TerminateComponentRequest,
) (chasm.TerminateComponentResponse, error) {
	if err := TransitionTerminate.Apply(v, ctx, nil); err != nil {
		return chasm.TerminateComponentResponse{}, err
	}
	return chasm.TerminateComponentResponse{}, nil
}

func (v *Volume) StateMachineState() blockdevicepb.VolumeStatus {
	if v.VolumeState == nil {
		return blockdevicepb.VOLUME_STATUS_UNSPECIFIED
	}
	return v.Status
}

func (v *Volume) SetStateMachineState(state blockdevicepb.VolumeStatus) {
	if v.VolumeState == nil {
		v.VolumeState = &blockdevicepb.VolumeState{}
	}
	v.Status = state
}

func NewVolume(
	_ chasm.MutableContext,
	req *workflowservice.CreateVolumeRequest,
) (*Volume, error) {
	blockSize := uint32(req.GetBlockSizeBytes())
	if blockSize == 0 {
		blockSize = defaultBlockSizeBytes
	}
	return &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			BlockSizeBytes: blockSize,
			SizeBytes:      uint64(req.GetSizeBytes()),
		},
	}, nil
}
