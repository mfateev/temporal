package blockdevice

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

func TestValidateReadBlocksRequest(t *testing.T) {
	t.Run("missing namespace", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			FrontendRequest: &workflowservice.ReadBlocksRequest{
				VolumeId:   "volume-1",
				BlockCount: 1,
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("missing frontend request", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId: "namespace-id",
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("missing volume id", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId:     "namespace-id",
			FrontendRequest: &workflowservice.ReadBlocksRequest{BlockCount: 1},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("block count must be positive", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.ReadBlocksRequest{
				VolumeId: "volume-1",
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("block count capped", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.ReadBlocksRequest{
				VolumeId:   "volume-1",
				BlockCount: maxBlocksPerRequest + 1,
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("read range overflows", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.ReadBlocksRequest{
				VolumeId:   "volume-1",
				StartLba:   math.MaxUint64,
				BlockCount: 2,
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})
}

func TestValidateOpenVolumeRequest(t *testing.T) {
	t.Run("missing namespace", func(t *testing.T) {
		_, err := validateOpenVolumeRequest(&blockdevicepb.OpenVolumeRequest{
			FrontendRequest: &workflowservice.OpenVolumeRequest{
				VolumeId: "volume-1",
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("missing frontend request", func(t *testing.T) {
		_, err := validateOpenVolumeRequest(&blockdevicepb.OpenVolumeRequest{
			NamespaceId: "namespace-id",
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("missing volume id", func(t *testing.T) {
		_, err := validateOpenVolumeRequest(&blockdevicepb.OpenVolumeRequest{
			NamespaceId:     "namespace-id",
			FrontendRequest: &workflowservice.OpenVolumeRequest{},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("valid request", func(t *testing.T) {
		req, err := validateOpenVolumeRequest(&blockdevicepb.OpenVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.OpenVolumeRequest{
				VolumeId: "volume-1",
			},
		})
		require.NoError(t, err)
		require.Equal(t, "volume-1", req.GetVolumeId())
	})
}

func TestValidateWriteBatchRequest(t *testing.T) {
	t.Run("writes must be non-empty", func(t *testing.T) {
		_, err := validateWriteBatchRequest(&blockdevicepb.WriteBatchRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.WriteBatchRequest{
				VolumeId: "volume-1",
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})

	t.Run("writes capped", func(t *testing.T) {
		writes := make([]*workflowservice.BlockWrite, maxBlocksPerRequest+1)
		for i := range writes {
			writes[i] = &workflowservice.BlockWrite{Lba: uint64(i), Data: []byte{1}}
		}

		_, err := validateWriteBatchRequest(&blockdevicepb.WriteBatchRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.WriteBatchRequest{
				VolumeId: "volume-1",
				Writes:   writes,
			},
		})
		require.Error(t, err)
		require.IsType(t, &serviceerror.InvalidArgument{}, err)
	})
}

func TestValidateReadBlockRange(t *testing.T) {
	volume := &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			Status:         blockdevicepb.VOLUME_STATUS_ACTIVE,
			BlockSizeBytes: defaultBlockSizeBytes,
			SizeBytes:      2 * defaultBlockSizeBytes,
		},
	}

	require.NoError(t, validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   0,
		BlockCount: 2,
	}, volume))

	err := validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   2,
		BlockCount: 1,
	}, volume)
	require.Error(t, err)
	require.IsType(t, &serviceerror.InvalidArgument{}, err)

	err = validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   math.MaxUint64,
		BlockCount: 2,
	}, volume)
	require.Error(t, err)
	require.IsType(t, &serviceerror.InvalidArgument{}, err)
}

func TestValidateBlockWrites(t *testing.T) {
	volume := &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			Status:         blockdevicepb.VOLUME_STATUS_ACTIVE,
			BlockSizeBytes: defaultBlockSizeBytes,
			SizeBytes:      2 * defaultBlockSizeBytes,
		},
	}

	require.NoError(t, validateBlockWrites(&workflowservice.WriteBatchRequest{
		VolumeId: "volume-1",
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  1,
				Data: make([]byte, defaultBlockSizeBytes),
			},
		},
	}, volume))

	err := validateBlockWrites(&workflowservice.WriteBatchRequest{
		VolumeId: "volume-1",
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  1,
				Data: make([]byte, defaultBlockSizeBytes-1),
			},
		},
	}, volume)
	require.Error(t, err)
	require.IsType(t, &serviceerror.InvalidArgument{}, err)

	err = validateBlockWrites(&workflowservice.WriteBatchRequest{
		VolumeId: "volume-1",
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  2,
				Data: make([]byte, defaultBlockSizeBytes),
			},
		},
	}, volume)
	require.Error(t, err)
	require.IsType(t, &serviceerror.InvalidArgument{}, err)
}

func TestMapVolumeNotFoundError(t *testing.T) {
	err := mapVolumeNotFoundError(serviceerror.NewNotFound("missing"), "volume-1")
	require.Error(t, err)
	require.IsType(t, &serviceerror.NotFound{}, err)
	require.Equal(t, `volume "volume-1" not found`, err.Error())

	other := serviceerror.NewInvalidArgument("bad request")
	require.Same(t, other, mapVolumeNotFoundError(other, "volume-1"))
}
