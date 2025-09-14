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

func (tc *TestContext) GenerateTenantLog(eventTotal int) []*assets.EventResponse {
	// Set the current log ID for the path provider
	tc.PathProvider.CurrentLogID = tc.Opts.LogID
	
	c, err := tc.NewMassifCommitter(
		massifs.StorageOptions{
			LogID:           tc.Opts.LogID,
			MassifHeight:    tc.Opts.MassifHeight,
			CommitmentEpoch: tc.Opts.CommitmentEpoch,
		},
	)
	leafType := tc.Opts.LeafType

	require.Nil(tc.GetT(), err)
	t := tc.GetT()
	g := tc

	mc, err := c.GetAppendContext(context.Background())
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}

	tc.LeafHasher.Reset()

	batch := tc.GenerateEventBatch(eventTotal)

	events := []*assets.EventResponse{}
	for _, ev := range batch {

		// get next timestamp id
		idTimestamp, err1 := g.NextID()
		require.Nil(tc.T, err1)

		// now hash the generated event
		hasher := simplehash.NewHasherV3()

		// hash the generated event
		err1 = hasher.HashEvent(
			ev,
			simplehash.WithPrefix([]byte{leafType}),
			simplehash.WithIDCommitted(idTimestamp))
		require.Nil(t, err1)

		// get the leaf value (hash of event)
		leafValue := hasher.Sum(nil)

		// mmrIndex is equal to the count of all nodes
		mmrIndex := mc.RangeCount()

		// add the generated event to the mmr
		_, err1 = mc.AddHashedLeaf(sha256.New(), idTimestamp, nil, []byte(ev.TenantIdentity), []byte(ev.GetIdentity()), leafValue)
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

				_, err1 = mc.AddHashedLeaf(sha256.New(), idTimestamp, nil, []byte(ev.TenantIdentity), []byte(ev.GetIdentity()), leafValue)
			}

			require.Nil(tc.T, err1)
		}

		// set the events merklelog entry correctly
		ev.MerklelogEntry = &assets.MerkleLogEntry{
			Commit: &assets.MerkleLogCommit{
				Index:       mmrIndex,
				Idtimestamp: massifs.IDTimestampToHex(idTimestamp, uint8(mc.Start.CommitmentEpoch)),
			},
		}

		events = append(events, ev)
	}

	err = c.CommitContext(context.Background(), mc)
	require.Nil(t, err)

	return events
}
