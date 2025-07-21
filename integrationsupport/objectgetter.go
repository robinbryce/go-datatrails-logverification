package integrationsupport

import (
	"context"

	"github.com/datatrails/go-datatrails-merklelog/massifs"
)

type objectGetter interface {
	GetMassifContext(ctx context.Context, massifIndex uint32) (*massifs.MassifContext, error)
	GetCheckpoint(ctx context.Context, massifIndex uint32) (*massifs.Checkpoint, error)
	GetStorageOptions() massifs.StorageOptions
}
