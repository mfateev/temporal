package blockdevice

import "fmt"

func resolveBlockSizeBytes(blockSizeBytes int32) (uint32, error) {
	switch blockSizeBytes {
	case 0, int32(defaultBlockSizeBytes):
		return defaultBlockSizeBytes, nil
	default:
		return 0, fmt.Errorf("block_size_bytes must be 0 or %d", defaultBlockSizeBytes)
	}
}
