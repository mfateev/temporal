package blockdevice

import (
	"errors"
	"fmt"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

const defaultBlockSizeBytes = 4096
const maxVolumeSizeBytes = int64(1 << 50) // 1 PiB

type Volume struct {
	chasm.UnimplementedComponent
	*blockdevicepb.VolumeState
	Blocks chasm.Map[uint64, *Block]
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
		return chasm.LifecycleStateFailed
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
	blockSize, err := resolveBlockSizeBytes(req.GetBlockSizeBytes())
	if err != nil {
		return nil, err
	}
	if err := validateVolumeGeometry(req.GetSizeBytes(), blockSize); err != nil {
		return nil, err
	}
	return &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			BlockSizeBytes: blockSize,
			SizeBytes:      uint64(req.GetSizeBytes()),
		},
		Blocks: make(chasm.Map[uint64, *Block]),
	}, nil
}

func validateVolumeGeometry(sizeBytes int64, blockSizeBytes uint32) error {
	if sizeBytes <= 0 {
		return errors.New("size_bytes must be > 0")
	}
	if sizeBytes > maxVolumeSizeBytes {
		return fmt.Errorf("size_bytes exceeds maximum supported value %d", maxVolumeSizeBytes)
	}
	if blockSizeBytes == 0 {
		return errors.New("block_size_bytes must be > 0")
	}
	if sizeBytes%int64(blockSizeBytes) != 0 {
		return fmt.Errorf("size_bytes must be a multiple of block_size_bytes (%d)", blockSizeBytes)
	}
	return nil
}

func (v *Volume) maxLBA() (uint64, bool) {
	blockSize := v.GetBlockSizeBytes()
	if blockSize == 0 {
		return 0, false
	}

	blockCount := v.GetSizeBytes() / uint64(blockSize)
	if blockCount == 0 {
		return 0, false
	}
	return blockCount - 1, true
}

func (v *Volume) ReadBlocks(ctx chasm.Context, startLBA uint64, blockCount uint32) ([]byte, error) {
	blockSize := int(v.GetBlockSizeBytes())
	buf := make([]byte, int(blockCount)*blockSize)

	for i := uint32(0); i < blockCount; i++ {
		lba := startLBA + uint64(i)
		blockField, ok := v.Blocks[lba]
		if !ok {
			continue
		}
		block, ok := blockField.TryGet(ctx)
		if !ok || block == nil {
			continue
		}
		if len(block.GetData()) != blockSize {
			return nil, fmt.Errorf(
				"block data length mismatch at lba %d: got %d bytes want %d",
				lba,
				len(block.GetData()),
				blockSize,
			)
		}

		offset := int(i) * blockSize
		copy(buf[offset:offset+blockSize], block.GetData())
	}

	return buf, nil
}

func (v *Volume) WriteBlock(ctx chasm.MutableContext, lba uint64, data []byte) {
	if v.Blocks == nil {
		v.Blocks = make(chasm.Map[uint64, *Block])
	}

	clonedData := append([]byte(nil), data...)

	if blockField, ok := v.Blocks[lba]; ok {
		if block, ok := blockField.TryGet(ctx); ok && block != nil {
			if block.BlockState == nil {
				block.BlockState = &blockdevicepb.BlockState{}
			}
			block.Data = clonedData
			return
		}
	}

	v.Blocks[lba] = chasm.NewComponentField(ctx, &Block{
		BlockState: &blockdevicepb.BlockState{
			Data: clonedData,
		},
	})
}
