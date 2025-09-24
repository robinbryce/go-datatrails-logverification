package integrationsupport

import (
	"context"

	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/datatrails/go-datatrails-merklelog/massifs/storage"
)

type objectGetter interface {
	GetStorageOptions() massifs.StorageOptions
	GetMassifContext(ctx context.Context, massifIndex uint32) (*massifs.MassifContext, error)
	GetCheckpoint(ctx context.Context, massifIndex uint32) (*massifs.Checkpoint, error)
	Put(ctx context.Context, massifIndex uint32, ty storage.ObjectType, data []byte, failIfExists bool) error
}
