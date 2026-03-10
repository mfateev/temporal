# Phase 1 Code Review Issues

## Issue 1: uint64-to-int64 overflow on SizeBytes [HIGH]

**File:** `handler.go:88`

`VolumeState.SizeBytes` is `uint64` in the proto but the public API response uses `int64`. The cast `int64(volume.GetSizeBytes())` silently produces a negative number if `SizeBytes > math.MaxInt64`. `validateVolumeGeometry` only checks `> 0` and alignment — no upper bound. Client receives a negative size, breaking all LBA calculations.

**Fix:** Add `sizeBytes > math.MaxInt64` check in `validateVolumeGeometry`.

## Issue 2: Blocks not terminated with volume — storage leak [HIGH]

**File:** `block.go:14-16`, `volume.go:30-38`

`Block.LifecycleState` always returns `LifecycleStateRunning`. When a volume is terminated, `Volume.Terminate` only transitions the volume status — it does not propagate termination to child block components. CHASM will never GC these blocks because they are perpetually "running." Every terminated volume leaks all its block data.

**Fix:** Either iterate and terminate all blocks in `Volume.Terminate`, or have `Block.LifecycleState` check its parent volume status, or rely on CHASM parent-child lifecycle propagation if the framework supports it.

## Issue 3: `Get` panics instead of `TryGet` in WriteBlock [MEDIUM]

**File:** `volume.go:130`

`blockField.Get(ctx)` panics if the value is not resolvable (per `field.go:156-162`). The code only reaches this when `v.Blocks[lba]` exists in the map, but if the underlying CHASM node is deleted or inconsistent, this panics and crashes the handler goroutine. The read path correctly uses `TryGet` (line 110) but the write path does not.

**Fix:** Use `TryGet` and handle the not-found case, or at minimum `recover` the panic.

## Issue 4: No block data length assertion on read [MEDIUM]

**File:** `volume.go:115-116`

```go
copy(buf[offset:offset+blockSize], block.GetData())
```

If `block.GetData()` is shorter than `blockSize` (storage corruption, proto truncation), `copy` silently copies fewer bytes and leaves zeroes in the remainder. No integrity check that `len(block.GetData()) == blockSize`. The write path validates data length, but corruption after write goes undetected on read.

**Fix:** Assert `len(block.GetData()) == blockSize` and return an error on mismatch.

## Issue 5: No maximum volume size validation [MEDIUM]

**File:** `volume.go:74-85`

`validateVolumeGeometry` accepts any positive, aligned `sizeBytes` with no upper bound. A volume could be created with exabyte-scale size. While reads are capped at 512 blocks, the CHASM layer must track an unbounded LBA space. Additionally, `int(blockCount)*blockSize` in `ReadBlocks` could overflow on 32-bit platforms (Go `int` is platform-dependent).

**Fix:** Add a reasonable maximum volume size constant and validate against it.

## Issue 6: UNSPECIFIED volume status reports as Running [LOW]

**File:** `volume.go:23-28`

A freshly constructed volume (before `TransitionActivate`) has `VOLUME_STATUS_UNSPECIFIED` but `LifecycleState` reports `Running`. Currently safe because `CreateVolume` applies `TransitionActivate` immediately after construction, but if any future path creates a volume without activating it, CHASM will treat an uninitialized volume as fully operational.

**Fix:** Return a non-running state for `VOLUME_STATUS_UNSPECIFIED`, or add an explicit `VOLUME_STATUS_ACTIVE` check.

## Issue 7: No duplicate LBA detection in WriteBatch [LOW]

**File:** `handler.go:305-323`

`validateBlockWrites` validates each write individually but does not detect duplicate LBAs in the same batch. Last-write-wins is the implicit semantic (depends on slice iteration order), but a client accidentally sending duplicates gets no warning. This is an undocumented contract.

**Fix:** Either detect and reject duplicate LBAs, or explicitly document last-write-wins as intentional.

## Issue 8: Redundant validation with inconsistent error types [LOW]

**File:** `volume.go:54-72`

`NewVolume` re-validates geometry (already validated in handler's `validateCreateVolumeRequest`). The handler returns `serviceerror.InvalidArgument` but `NewVolume` returns a plain `error`. If `NewVolume` is called from a non-handler path (migration, test), the error type won't match gRPC conventions.

**Fix:** Either remove validation from `NewVolume` (trust the caller) or wrap errors consistently.
