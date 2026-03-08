package blockdevice

import (
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
	"google.golang.org/grpc"
)

const (
	libraryName        = "blockdevice"
	componentName      = "volume"
	blockComponentName = "block"
)

type componentOnlyLibrary struct {
	chasm.UnimplementedLibrary
}

func newComponentOnlyLibrary() *componentOnlyLibrary {
	return &componentOnlyLibrary{}
}

func (l *componentOnlyLibrary) Name() string { return libraryName }

func (l *componentOnlyLibrary) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Volume](componentName),
		chasm.NewRegistrableComponent[*Block](blockComponentName),
	}
}

type library struct {
	componentOnlyLibrary
	handler *handler
}

func newLibrary(handler *handler) *library {
	return &library{handler: handler}
}

func (l *library) RegisterServices(server *grpc.Server) {
	server.RegisterService(&blockdevicepb.BlockDeviceService_ServiceDesc, l.handler)
}

func (l *library) Tasks() []*chasm.RegistrableTask { return nil }
