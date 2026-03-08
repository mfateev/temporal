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

func (b *Block) LifecycleState(_ chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}
