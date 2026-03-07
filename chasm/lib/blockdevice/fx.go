package blockdevice

import (
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
	"go.uber.org/fx"
)

var HistoryModule = fx.Module(
	"chasm.lib.blockdevice",
	fx.Provide(newHandler, newLibrary),
	fx.Invoke(func(l *library, registry *chasm.Registry) error {
		return registry.Register(l)
	}),
)

var FrontendModule = fx.Module(
	"chasm.lib.blockdevice.frontend",
	fx.Provide(blockdevicepb.NewBlockDeviceServiceLayeredClient),
	fx.Provide(NewFrontendHandler),
	fx.Invoke(func(registry *chasm.Registry) error {
		// Frontend needs the component registration for ComponentRef serialization,
		// but does not need task executors.
		return registry.Register(newComponentOnlyLibrary())
	}),
)
