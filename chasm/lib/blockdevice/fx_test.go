package blockdevice

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
)

func TestFrontendModuleRegistersVolumeComponent(t *testing.T) {
	registry := chasm.NewRegistry(log.NewNoopLogger())

	app := fxtest.New(
		t,
		FrontendModule,
		fx.Supply(registry),
	)

	app.RequireStart()
	t.Cleanup(app.RequireStop)

	_, ok := registry.ComponentIDByFqn(chasm.FullyQualifiedName(libraryName, componentName))
	require.True(t, ok, "blockdevice frontend module must register volume component for ComponentRef serialization")

	_, ok = registry.ComponentIDByFqn(chasm.FullyQualifiedName(libraryName, blockComponentName))
	require.True(t, ok, "blockdevice frontend module must register block component for ComponentRef serialization")
}
