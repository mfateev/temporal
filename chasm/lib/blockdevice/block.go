package blockdevice

import (
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

type Block struct {
	chasm.UnimplementedComponent
	*blockdevicepb.BlockState
	Volume chasm.ParentPtr[*Volume]
}

func (b *Block) LifecycleState(ctx chasm.Context) chasm.LifecycleState {
	if v, ok := b.Volume.TryGet(ctx); ok && v != nil && v.GetStatus() == blockdevicepb.VOLUME_STATUS_TERMINATED {
		return chasm.LifecycleStateFailed
	}
	return chasm.LifecycleStateRunning
}
