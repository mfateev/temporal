package blockdevice

import (
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

var TransitionActivate = chasm.NewTransition(
	[]blockdevicepb.VolumeStatus{
		blockdevicepb.VOLUME_STATUS_UNSPECIFIED,
	},
	blockdevicepb.VOLUME_STATUS_ACTIVE,
	func(_ *Volume, _ chasm.MutableContext, _ any) error {
		return nil
	},
)

var TransitionTerminate = chasm.NewTransition(
	[]blockdevicepb.VolumeStatus{
		blockdevicepb.VOLUME_STATUS_ACTIVE,
	},
	blockdevicepb.VOLUME_STATUS_TERMINATED,
	func(v *Volume, _ chasm.MutableContext, _ any) error {
		// Drop child block map on termination so block components are deleted from tree state.
		v.Blocks = nil
		return nil
	},
)
