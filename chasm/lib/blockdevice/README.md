# Blockdevice Phase A Contract

This package implements the server-side contract for:

- `CreateVolume`
- `OpenVolume`
- `ReadBlocks`
- `WriteBatch`

## CreateVolume

- Requires: `namespace`, `volume_id`, `request_id`, `size_bytes`.
- `size_bytes` must be `> 0` and a multiple of `block_size_bytes`.
- Maximum supported `size_bytes` is `1 PiB` (`1125899906842624`).
- Supported block size values are `0` (default to 4096) and `4096`.
- Same `volume_id` + same `request_id` is treated as an idempotent retry.
- Same `volume_id` + different `request_id` returns `AlreadyExists`.

## OpenVolume

- Returns `size_bytes` and `block_size_bytes` metadata for an existing volume.
- Unknown volume returns `NotFound`.

## ReadBlocks

- `block_count` must be in `(0, 512]`.
- Out-of-range or overflowing block ranges return `InvalidArgument`.
- Unknown volume returns `NotFound`.
- Unwritten blocks are returned as zero-filled bytes.

## WriteBatch

- Request must include `1..512` writes.
- Each write payload must be exactly `block_size_bytes`.
- Duplicate LBAs in a single batch are allowed; writes are applied in request order and later entries win.
- Any out-of-range write returns `InvalidArgument`.
- Unknown volume returns `NotFound`.
- Writes are applied atomically per request: if any write in the batch is invalid, no writes are persisted.
