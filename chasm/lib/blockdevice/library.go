package blockdevice

import (
	"go.temporal.io/server/chasm"
	blockdevicepb "go.temporal.io/server/chasm/lib/blockdevice/gen/blockdevicepb/v1"
	"google.golang.org/grpc"
)

const (
	libraryName   = "blockdevice"
	componentName = "volume"
)

type library struct {
	chasm.UnimplementedLibrary
	handler *handler
}

func newLibrary(handler *handler) *library {
	return &library{handler: handler}
}

func (l *library) Name() string { return libraryName }

func (l *library) Components() []*chasm.RegistrableComponent {
	return []*chasm.RegistrableComponent{
		chasm.NewRegistrableComponent[*Volume](componentName),
	}
}

func (l *library) RegisterServices(server *grpc.Server) {
	server.RegisterService(&blockdevicepb.BlockDeviceService_ServiceDesc, l.handler)
}

func (l *library) Tasks() []*chasm.RegistrableTask { return nil }
