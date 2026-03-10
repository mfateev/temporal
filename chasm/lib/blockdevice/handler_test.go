package blockdevice

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
)

func requireInvalidArgument(t *testing.T, err error) {
	t.Helper()

	var invalidArgument *serviceerror.InvalidArgument
	require.ErrorAs(t, err, &invalidArgument)
}

func requireNotFound(t *testing.T, err error) {
	t.Helper()

	var notFound *serviceerror.NotFound
	require.ErrorAs(t, err, &notFound)
}

func TestValidateCreateVolumeRequest(t *testing.T) {
	t.Run("missing namespace", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:  "volume-1",
				SizeBytes: defaultBlockSizeBytes,
				RequestId: "request-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing frontend request", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing volume id", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				SizeBytes: defaultBlockSizeBytes,
				RequestId: "request-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing request id", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:  "volume-1",
				SizeBytes: defaultBlockSizeBytes,
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("size must be positive", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:  "volume-1",
				SizeBytes: 0,
				RequestId: "request-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("invalid block size", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:       "volume-1",
				SizeBytes:      defaultBlockSizeBytes,
				BlockSizeBytes: 8192,
				RequestId:      "request-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("size must align with block size", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:  "volume-1",
				SizeBytes: defaultBlockSizeBytes + 1,
				RequestId: "request-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("size must not exceed max", func(t *testing.T) {
		_, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:  "volume-1",
				SizeBytes: maxVolumeSizeBytes + int64(defaultBlockSizeBytes),
				RequestId: "request-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("valid request", func(t *testing.T) {
		req, err := validateCreateVolumeRequest(&blockdevicepb.CreateVolumeRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.CreateVolumeRequest{
				VolumeId:  "volume-1",
				SizeBytes: defaultBlockSizeBytes,
				RequestId: "request-1",
			},
		})
		require.NoError(t, err)
		require.Equal(t, "volume-1", req.GetVolumeId())
	})
}

func TestValidateReadBlocksRequest(t *testing.T) {
	t.Run("missing namespace", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			FrontendRequest: &workflowservice.ReadBlocksRequest{
				VolumeId:   "volume-1",
				BlockCount: 1,
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing frontend request", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId: "namespace-id",
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing volume id", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId:     "namespace-id",
			FrontendRequest: &workflowservice.ReadBlocksRequest{BlockCount: 1},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("block count must be positive", func(t *testing.T) {
		_, err := validateReadBlocksRequest(&blockdevicepb.ReadBlocksRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.ReadBlocksRequest{
				VolumeId: "volume-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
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
		requireInvalidArgument(t, err)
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
		requireInvalidArgument(t, err)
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
		requireInvalidArgument(t, err)
	})

	t.Run("missing frontend request", func(t *testing.T) {
		_, err := validateOpenVolumeRequest(&blockdevicepb.OpenVolumeRequest{
			NamespaceId: "namespace-id",
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing volume id", func(t *testing.T) {
		_, err := validateOpenVolumeRequest(&blockdevicepb.OpenVolumeRequest{
			NamespaceId:     "namespace-id",
			FrontendRequest: &workflowservice.OpenVolumeRequest{},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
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
	t.Run("missing namespace", func(t *testing.T) {
		_, err := validateWriteBatchRequest(&blockdevicepb.WriteBatchRequest{
			FrontendRequest: &workflowservice.WriteBatchRequest{
				VolumeId: "volume-1",
				Writes: []*workflowservice.BlockWrite{
					{
						Lba:  0,
						Data: []byte{1},
					},
				},
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing frontend request", func(t *testing.T) {
		_, err := validateWriteBatchRequest(&blockdevicepb.WriteBatchRequest{
			NamespaceId: "namespace-id",
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("missing volume id", func(t *testing.T) {
		_, err := validateWriteBatchRequest(&blockdevicepb.WriteBatchRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.WriteBatchRequest{
				Writes: []*workflowservice.BlockWrite{
					{
						Lba:  0,
						Data: []byte{1},
					},
				},
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
	})

	t.Run("writes must be non-empty", func(t *testing.T) {
		_, err := validateWriteBatchRequest(&blockdevicepb.WriteBatchRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.WriteBatchRequest{
				VolumeId: "volume-1",
			},
		})
		require.Error(t, err)
		requireInvalidArgument(t, err)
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
		requireInvalidArgument(t, err)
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

	require.NoError(t, validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   1,
		BlockCount: 1,
	}, volume))

	err := validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   2,
		BlockCount: 1,
	}, volume)
	require.Error(t, err)
	requireInvalidArgument(t, err)

	err = validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   math.MaxUint64,
		BlockCount: 2,
	}, volume)
	require.Error(t, err)
	requireInvalidArgument(t, err)

	emptyGeometryVolume := &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			Status:         blockdevicepb.VOLUME_STATUS_ACTIVE,
			BlockSizeBytes: defaultBlockSizeBytes,
			SizeBytes:      0,
		},
	}
	err = validateReadBlockRange(&workflowservice.ReadBlocksRequest{
		VolumeId:   "volume-1",
		StartLba:   0,
		BlockCount: 1,
	}, emptyGeometryVolume)
	require.Error(t, err)
	requireInvalidArgument(t, err)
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
	requireInvalidArgument(t, err)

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
	requireInvalidArgument(t, err)

	emptyGeometryVolume := &Volume{
		VolumeState: &blockdevicepb.VolumeState{
			Status:         blockdevicepb.VOLUME_STATUS_ACTIVE,
			BlockSizeBytes: defaultBlockSizeBytes,
			SizeBytes:      0,
		},
	}
	err = validateBlockWrites(&workflowservice.WriteBatchRequest{
		VolumeId: "volume-1",
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  0,
				Data: make([]byte, defaultBlockSizeBytes),
			},
		},
	}, emptyGeometryVolume)
	require.Error(t, err)
	requireInvalidArgument(t, err)

	err = validateBlockWrites(&workflowservice.WriteBatchRequest{
		VolumeId: "volume-1",
		Writes: []*workflowservice.BlockWrite{
			{
				Lba:  0,
				Data: make([]byte, defaultBlockSizeBytes),
			},
			{
				Lba:  0,
				Data: make([]byte, defaultBlockSizeBytes),
			},
		},
	}, volume)
	require.NoError(t, err)
}

func TestMapVolumeNotFoundError(t *testing.T) {
	err := mapVolumeNotFoundError(serviceerror.NewNotFound("missing"), "volume-1")
	require.Error(t, err)
	requireNotFound(t, err)
	require.Equal(t, `volume "volume-1" not found`, err.Error())

	other := serviceerror.NewInvalidArgument("bad request")
	require.Same(t, other, mapVolumeNotFoundError(other, "volume-1"))
}

func TestConvertVolumeSizeBytes(t *testing.T) {
	size, err := convertVolumeSizeBytes(1024)
	require.NoError(t, err)
	require.Equal(t, int64(1024), size)

	_, err = convertVolumeSizeBytes(math.MaxInt64 + 1)
	require.Error(t, err)
	var internalErr *serviceerror.Internal
	require.ErrorAs(t, err, &internalErr)
}
