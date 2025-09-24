//go:build integration && azurite

package integrationsupport

import (
	"context"
	"crypto/sha256"
	"errors"

	"github.com/datatrails/go-datatrails-common-api-gen/assets/v2/assets"
	v2assets "github.com/datatrails/go-datatrails-common-api-gen/assets/v2/assets"
	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/datatrails/go-datatrails-simplehash/simplehash"
	"github.com/stretchr/testify/require"
)

const (
	resourceChangedProperty            = "resource_changed"
	resourceChangeMerkleLogStoredEvent = "assetsv2merklelogeventstored"
)

type leafHasher interface {
	Reset()
	Sum(b []byte) []byte
	HashEvent(event *v2assets.EventResponse, opts ...simplehash.HashOption) error
}

// GenerateTenantLog populates the tenants blob storage with deterministically generated
//
// datatrails merklelog events as leaf nodes, and populates the rest of the mmr
// from these leaf nodes.
//
// Returns the list of generated events with the correct merklelog data.
//
// NOTE: Will only populate the first massif.
// NOTE: No Range checks are performed if you go out of the first massif.

func (tc *TestContext[E, F]) GenerateTenantLog(eventTotal int) []*assets.EventResponse {
	// Set the current log ID for the path provider
	tc.PathProvider.SelectLog(context.TODO(), tc.Opts.LogID)

	c, err := tc.Factory.NewMassifCommitter(
		massifs.StorageOptions{
			LogID:           tc.Opts.LogID,
			MassifHeight:    tc.Opts.MassifHeight,
			CommitmentEpoch: tc.Opts.CommitmentEpoch,
		},
	)

	require.Nil(tc.T, err)
	t := tc.T

	mc, err := c.GetAppendContext(context.Background())
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	batch := tc.GenerateEventBatch(eventTotal)

	events := []*assets.EventResponse{}
	for _, a := range batch {
		ev := a.(*assets.EventResponse)

		addArgs := tc.EncodeLeafForAddition(ev)

		// mmrIndex is equal to the count of all nodes
		mmrIndex := mc.RangeCount()

		// add the generated event to the mmr
		_, err1 := mc.AddHashedLeaf(
			sha256.New(),
			addArgs.ID, nil, addArgs.LogID, addArgs.AppID, addArgs.Value,
		)
		if err1 != nil {
			if errors.Is(err1, massifs.ErrMassifFull) {
				var err2 error
				err2 = c.CommitContext(context.Background(), mc)
				require.Nil(t, err2)

				// We've filled the current massif. GetAppendContext handles creating new massifs.
				mc, err2 = c.GetAppendContext(context.Background())
				if err2 != nil {
					tc.T.Fatalf("unexpected err: %v", err)
				}

				_, err1 = mc.AddHashedLeaf(
					sha256.New(),
					addArgs.ID, nil, addArgs.LogID, addArgs.AppID, addArgs.Value,
				)

			}

			require.Nil(tc.T, err1)
		}

		// set the events merklelog entry correctly
		ev.MerklelogEntry = &assets.MerkleLogEntry{
			Commit: &assets.MerkleLogCommit{
				Index:       mmrIndex,
				Idtimestamp: massifs.IDTimestampToHex(addArgs.ID, uint8(mc.Start.CommitmentEpoch)),
			},
		}

		events = append(events, ev)
	}

	err = c.CommitContext(context.Background(), mc)
	require.Nil(t, err)

	return events
}
