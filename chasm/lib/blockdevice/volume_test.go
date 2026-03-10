package blockdevice

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

func TestNewVolume(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time {
				return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			},
		},
	}

	t.Run("creates volume with specified block size", func(t *testing.T) {
		req := &workflowservice.CreateVolumeRequest{
			VolumeId:       "test-volume",
			SizeBytes:      1 << 30, // 1 GiB
			BlockSizeBytes: 4096,
		}
		volume, err := NewVolume(ctx, req)
		require.NoError(t, err)
		require.Equal(t, uint32(4096), volume.BlockSizeBytes)
		require.Equal(t, uint64(1<<30), volume.SizeBytes)
		require.Equal(t, blockdevicepb.VOLUME_STATUS_UNSPECIFIED, volume.Status)
	})

	t.Run("defaults block size to 4096", func(t *testing.T) {
		req := &workflowservice.CreateVolumeRequest{
			VolumeId:  "test-volume",
			SizeBytes: 1 << 20,
		}
		volume, err := NewVolume(ctx, req)
		require.NoError(t, err)
		require.Equal(t, uint32(4096), volume.BlockSizeBytes)
	})

	t.Run("rejects unsupported block size", func(t *testing.T) {
		req := &workflowservice.CreateVolumeRequest{
			VolumeId:       "test-volume",
			SizeBytes:      1 << 20,
			BlockSizeBytes: 8192,
		}
		_, err := NewVolume(ctx, req)
		require.Error(t, err)
	})

	t.Run("rejects non-aligned size", func(t *testing.T) {
		req := &workflowservice.CreateVolumeRequest{
			VolumeId:  "test-volume",
			SizeBytes: defaultBlockSizeBytes + 1,
		}
		_, err := NewVolume(ctx, req)
		require.Error(t, err)
	})
}

func TestVolumeLifecycleState(t *testing.T) {
	ctx := &chasm.MockContext{}
	cases := []struct {
		status   blockdevicepb.VolumeStatus
		expected chasm.LifecycleState
	}{
		{blockdevicepb.VOLUME_STATUS_UNSPECIFIED, chasm.LifecycleStateFailed},
		{blockdevicepb.VOLUME_STATUS_ACTIVE, chasm.LifecycleStateRunning},
		{blockdevicepb.VOLUME_STATUS_TERMINATED, chasm.LifecycleStateFailed},
	}
	for _, tc := range cases {
		volume := &Volume{VolumeState: &blockdevicepb.VolumeState{Status: tc.status}}
		require.Equal(t, tc.expected, volume.LifecycleState(ctx))
	}
}

func TestVolumeTransitions(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time {
				return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			},
		},
	}

	t.Run("activate from unspecified", func(t *testing.T) {
		v := &Volume{VolumeState: &blockdevicepb.VolumeState{}}
		require.NoError(t, TransitionActivate.Apply(v, ctx, nil))
		require.Equal(t, blockdevicepb.VOLUME_STATUS_ACTIVE, v.Status)
	})

	t.Run("terminate from active", func(t *testing.T) {
		v := &Volume{VolumeState: &blockdevicepb.VolumeState{Status: blockdevicepb.VOLUME_STATUS_ACTIVE}}
		require.NoError(t, TransitionTerminate.Apply(v, ctx, nil))
		require.Equal(t, blockdevicepb.VOLUME_STATUS_TERMINATED, v.Status)
	})

	t.Run("activate rejects already active", func(t *testing.T) {
		v := &Volume{VolumeState: &blockdevicepb.VolumeState{Status: blockdevicepb.VOLUME_STATUS_ACTIVE}}
		require.Error(t, TransitionActivate.Apply(v, ctx, nil))
	})

	t.Run("terminate rejects unspecified", func(t *testing.T) {
		v := &Volume{VolumeState: &blockdevicepb.VolumeState{}}
		require.Error(t, TransitionTerminate.Apply(v, ctx, nil))
	})
}

func TestVolumeTerminate(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time {
				return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			},
		},
	}
	v := &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			Status:         blockdevicepb.VOLUME_STATUS_ACTIVE,
			BlockSizeBytes: defaultBlockSizeBytes,
			SizeBytes:      2 * defaultBlockSizeBytes,
		},
		Blocks: make(chasm.Map[uint64, *Block]),
	}
	v.WriteBlock(ctx, 0, bytes.Repeat([]byte{0xAB}, defaultBlockSizeBytes))
	require.NotNil(t, v.Blocks)
	_, err := v.Terminate(ctx, chasm.TerminateComponentRequest{})
	require.NoError(t, err)
	require.Equal(t, blockdevicepb.VOLUME_STATUS_TERMINATED, v.Status)
	require.Nil(t, v.Blocks)
}

func TestVolumeReadWriteBlocks(t *testing.T) {
	ctx := &chasm.MockMutableContext{
		MockContext: chasm.MockContext{
			HandleNow: func(chasm.Component) time.Time {
				return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			},
		},
	}
	readCtx := &chasm.MockContext{}

	volume, err := NewVolume(ctx, &workflowservice.CreateVolumeRequest{
		VolumeId:       "vol-1",
		SizeBytes:      4 * defaultBlockSizeBytes,
		BlockSizeBytes: defaultBlockSizeBytes,
	})
	require.NoError(t, err)

	t.Run("unwritten blocks return zeros", func(t *testing.T) {
		got, err := volume.ReadBlocks(readCtx, 0, 2)
		require.NoError(t, err)
		require.Len(t, got, 2*defaultBlockSizeBytes)
		require.Equal(t, make([]byte, 2*defaultBlockSizeBytes), got)
	})

	t.Run("write and read round-trip", func(t *testing.T) {
		firstBlock := bytes.Repeat([]byte{0x11}, defaultBlockSizeBytes)
		secondBlock := bytes.Repeat([]byte{0x22}, defaultBlockSizeBytes)
		volume.WriteBlock(ctx, 1, firstBlock)
		volume.WriteBlock(ctx, 2, secondBlock)

		got, err := volume.ReadBlocks(readCtx, 1, 2)
		require.NoError(t, err)
		require.Equal(t, append(firstBlock, secondBlock...), got)
	})

	t.Run("latest overwrite wins", func(t *testing.T) {
		earlier := bytes.Repeat([]byte{0x41}, defaultBlockSizeBytes)
		latest := bytes.Repeat([]byte{0x42}, defaultBlockSizeBytes)
		volume.WriteBlock(ctx, 1, earlier)
		volume.WriteBlock(ctx, 1, latest)

		got, err := volume.ReadBlocks(readCtx, 1, 1)
		require.NoError(t, err)
		require.Equal(t, latest, got)
	})

	t.Run("sparse reads zero-fill unwritten blocks", func(t *testing.T) {
		sparseVolume, err := NewVolume(ctx, &workflowservice.CreateVolumeRequest{
			VolumeId:       "vol-sparse",
			SizeBytes:      4 * defaultBlockSizeBytes,
			BlockSizeBytes: defaultBlockSizeBytes,
		})
		require.NoError(t, err)

		written := bytes.Repeat([]byte{0x53}, defaultBlockSizeBytes)
		zeroBlock := make([]byte, defaultBlockSizeBytes)
		sparseVolume.WriteBlock(ctx, 2, written)

		got, err := sparseVolume.ReadBlocks(readCtx, 1, 2)
		require.NoError(t, err)
		require.Equal(t, append(zeroBlock, written...), got)
	})

	t.Run("write clones input bytes", func(t *testing.T) {
		input := bytes.Repeat([]byte{0x33}, defaultBlockSizeBytes)
		volume.WriteBlock(ctx, 3, input)
		input[0] = 0x44

		got, err := volume.ReadBlocks(readCtx, 3, 1)
		require.NoError(t, err)
		require.Equal(t, byte(0x33), got[0])
	})

	t.Run("write heals missing block field value", func(t *testing.T) {
		healingVolume, err := NewVolume(ctx, &workflowservice.CreateVolumeRequest{
			VolumeId:       "vol-heal",
			SizeBytes:      2 * defaultBlockSizeBytes,
			BlockSizeBytes: defaultBlockSizeBytes,
		})
		require.NoError(t, err)
		healingVolume.Blocks[0] = chasm.NewEmptyField[*Block]()

		payload := bytes.Repeat([]byte{0x5A}, defaultBlockSizeBytes)
		require.NotPanics(t, func() {
			healingVolume.WriteBlock(ctx, 0, payload)
		})

		got, err := healingVolume.ReadBlocks(readCtx, 0, 1)
		require.NoError(t, err)
		require.Equal(t, payload, got)
	})

	t.Run("read fails on corrupted block length", func(t *testing.T) {
		corruptedVolume, err := NewVolume(ctx, &workflowservice.CreateVolumeRequest{
			VolumeId:       "vol-corrupt",
			SizeBytes:      2 * defaultBlockSizeBytes,
			BlockSizeBytes: defaultBlockSizeBytes,
		})
		require.NoError(t, err)
		corruptedVolume.Blocks[0] = chasm.NewComponentField(ctx, &Block{
			BlockState: &blockdevicepb.BlockState{
				Data: []byte{0x01, 0x02},
			},
		})

		_, err = corruptedVolume.ReadBlocks(readCtx, 0, 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "block data length mismatch")
	})
}

func TestVolumeMaxLBA(t *testing.T) {
	t.Run("exact size volume has inclusive max lba", func(t *testing.T) {
		volume := &Volume{
			VolumeState: &blockdevicepb.VolumeState{
				BlockSizeBytes: defaultBlockSizeBytes,
				SizeBytes:      4 * defaultBlockSizeBytes,
			},
		}

		maxLBA, ok := volume.maxLBA()
		require.True(t, ok)
		require.Equal(t, uint64(3), maxLBA)
	})

	t.Run("zero sized volume has no addressable lba", func(t *testing.T) {
		volume := &Volume{
			VolumeState: &blockdevicepb.VolumeState{
				BlockSizeBytes: defaultBlockSizeBytes,
				SizeBytes:      0,
			},
		}

		_, ok := volume.maxLBA()
		require.False(t, ok)
	})
}
