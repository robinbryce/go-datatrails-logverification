//go:build integration && azurite

package integrationsupport

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	// "github.com/fxamacker/cbor/v2"
	"github.com/datatrails/go-datatrails-common-api-gen/assets/v2/assets"
	"github.com/datatrails/go-datatrails-common-api-gen/attribute/v2/attribute"
	commoncose "github.com/datatrails/go-datatrails-common/cose"
	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/datatrails/go-datatrails-merklelog/massifs/snowflakeid"
	"github.com/datatrails/go-datatrails-merklelog/massifs/storage"
	"github.com/datatrails/go-datatrails-merklelog/mmr"
	"github.com/robinbryce/go-merklelog-azure/datatrails"
	azstorage "github.com/robinbryce/go-merklelog-azure/storage"
	aztestsstorage "github.com/robinbryce/go-merklelog-azure/tests/storage"
	"github.com/robinbryce/go-merklelog-provider-testing/mmrtesting"
	"github.com/stretchr/testify/require"
	"github.com/veraison/go-cose"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// resourceChangedProperty            = "resource_changed"
	// resourceChangeMerkleLogStoredEvent = "assetsv2merklelogeventstored"
	millisecondMultiplier = int64(1000)
	names                 = 2
	assetAttributeWords   = 4
	eventAttributeWords   = 6
)

// type leafHasher interface {
// 	Reset()
// 	Sum(b []byte) []byte
// 	HashEvent(event *assets.EventResponse, opts ...simplehash.HashOption) error
// }

type TestOptions struct {
	aztestsstorage.TestOptions
	LeafHasher leafHasher
}

// Create random values of various sorts for testing. Seeded so that from run to
// run the values are the same. Intended for white box tests that benefit from a
// large volume of synthetic data.
type TestContext struct {
	aztestsstorage.TestContext
	numEventsGenerated int
	IDState            *snowflakeid.IDState
	LeafHasher         leafHasher
}

func WithLeafHasher(hasher leafHasher) massifs.Option {
	return func(o any) {
		options, ok := o.(*TestOptions)
		if !ok {
			return
		}
		options.LeafHasher = hasher
	}
}

func NewDefaultTestContext(t *testing.T, opts ...massifs.Option) *TestContext {
	opts = append([]massifs.Option{mmrtesting.WithDefaults()}, opts...)
	return NewTestContext(t, nil, opts...)
}

// NewTestContext creates a deterministic, but random looking, test data generator.
// Given the same seed, the series of data generated on different runs is identical.
// This means that we generate valid values for things like uuid based
// identities and simulated time stamps, but the log telemetry from successive runs will
// be usefuly stable.
func NewTestContext(
	t *testing.T, cfg *TestOptions, opts ...massifs.Option) *TestContext {
	if cfg == nil {
		cfg = &TestOptions{}
	}

	for _, opt := range opts {
		opt(&cfg.TestOptions.TestOptions)
		opt(&cfg.TestOptions)
		opt(cfg)
	}
	c := TestContext{}
	if cfg.LeafGenerator == nil {
		cfg.LeafGenerator = c.GenerateLeaf
	}
	if cfg.LeafHasher == nil {
		cfg.LeafHasher = NewLeafHasher()
	}
	c.TestContext.Init(t, &cfg.TestOptions)
	c.LeafHasher = cfg.LeafHasher

	return &c
}

func (tc *TestContext) CreateLog(ctx context.Context, logID storage.LogID, massifHeight uint8, massifCount uint32, opts ...massifs.Option) error {

	options := azstorage.Options{
		StorageOptions: massifs.StorageOptions{
			LogID:           logID,
			MassifHeight:    massifHeight,
			CommitmentEpoch: 1, /* good until 2038 for real. irrelevant for tests as long as everyone uses the same value */
		},
		Store: tc.Storer,
	}
	for _, opt := range opts {
		opt(&options.StorageOptions)
		opt(&options)
	}

	tenantId0 := datatrails.Log2TenantID(logID)
	tc.DeleteBlobsByPrefix(datatrails.TenantMassifPrefix(tenantId0))
	committer, err := azstorage.NewMassifCommitter(options)
	require.NoError(tc.T, err)

	leavesPerMassif := mmr.HeightIndexLeafCount(uint64(massifHeight) - 1)
	count := leavesPerMassif + uint64(massifCount)

	return tc.AddLeaves(ctx, tc.GenerateLeaf, committer, count)
}

func (tc *TestContext) AddLeavesToLog(
	ctx context.Context,
	logID storage.LogID, massifHeight uint8, count int,
	opts ...massifs.Option,
) error {
	options := azstorage.Options{
		StorageOptions: massifs.StorageOptions{
			LogID:           logID,
			MassifHeight:    massifHeight,
			CommitmentEpoch: 1, /* good until 2038 for real. irrelevant for tests as long as everyone uses the same value */
		},
		Store: tc.Storer,
	}
	for _, opt := range opts {
		opt(&options.StorageOptions)
		opt(&options)
	}
	committer, err := azstorage.NewMassifCommitter(options)
	require.NoError(tc.T, err)

	return tc.AddLeaves(ctx, tc.GenerateLeaf, committer, uint64(count))
}

func (tc *TestContext) AddLeaves(
	ctx context.Context,
	leafGenerator mmrtesting.LeafGenerator,
	committer massifs.MassifCommitter,
	count uint64,
) error {
	if count <= 0 {
		return nil
	}
	t := tc.GetT()
	mc, err := committer.GetAppendContext(ctx)
	require.NoError(t, err)
	batch := tc.GenerateLeafBatch(0, count, leafGenerator)

	for _, args := range batch {

		_, err = mc.AddHashedLeaf(
			sha256.New(), args.ID, args.LogID, args.AppID, nil, args.Value)
		if errors.Is(err, massifs.ErrMassifFull) {
			err = committer.CommitContext(ctx, mc)
			if err != nil {
				return err
			}
			mc, err = committer.GetAppendContext(ctx)
			if err != nil {
				return err
			}

			// Remember to add the leaf we failed to add above
			_, err = mc.AddHashedLeaf(
				sha256.New(), args.ID, args.LogID, args.AppID, nil, args.Value)
			if err != nil {
				return err
			}

			err = nil
		}
		if err != nil {
			return err
		}
	}
	err = committer.CommitContext(ctx, mc)
	if err != nil {
		return err
	}

	return nil
}

func (c *TestContext) GenerateLeaf(base, i uint64) mmrtesting.AddLeafArgs {
	ev := c.GenerateNextEvent(c.Cfg.LogID)

	id, err := c.NextID()
	require.NoError(c.T, err)
	c.LeafHasher.Reset()
	err = c.LeafHasher.HashEvent(ev)
	require.Nil(c.T, err)

	return mmrtesting.AddLeafArgs{
		ID:    id,
		AppID: []byte(ev.GetIdentity()),
		Value: c.LeafHasher.Sum(nil),
		LogID: c.Cfg.LogID,
	}
}

func (c *TestContext) GenerateEventBatch(count int) []*assets.EventResponse {
	events := make([]*assets.EventResponse, 0, count)
	for range count {
		events = append(events, c.GenerateNextEvent(c.Cfg.LogID))
	}
	return events
}

func (c *TestContext) GenerateNextEvent(logID storage.LogID) *assets.EventResponse {

	tenantIdentity := datatrails.Log2TenantID(logID)
	assetIdentity := c.NewAssetIdentity()
	assetUUID := strings.Split(assetIdentity, "/")[1]

	name := strings.Join(c.WordList(names), "")
	email := fmt.Sprintf("%s@datatrails.com", name)
	subject := strconv.Itoa(c.Intn(math.MaxInt))

	// Use the desired event rate as the upper bound, and generate a time stamp at lastTime + rand(0, upper-bound * 2)
	// So the generated event stream will be around the target rate.
	ts := c.SinceLastJitter()

	event := &assets.EventResponse{
		Identity:      c.NewEventIdentity(assetUUID),
		AssetIdentity: assetIdentity,
		EventAttributes: map[string]*attribute.Attribute{
			"forestrie.testGenerator-sequence-number": {
				Value: &attribute.Attribute_StrVal{
					StrVal: strconv.Itoa(c.numEventsGenerated),
				},
			},
			"forestrie.testGenerator-label": {
				Value: &attribute.Attribute_StrVal{
					StrVal: fmt.Sprintf("%s%s", c.Cfg.TestLabelPrefix, "GenerateNextEvent"),
				},
			},

			"event-attribute-0": {
				Value: &attribute.Attribute_StrVal{
					StrVal: c.MultiWordString(eventAttributeWords),
				},
			},
		},
		AssetAttributes: map[string]*attribute.Attribute{
			"asset-attribute-0": {
				Value: &attribute.Attribute_StrVal{
					StrVal: c.MultiWordString(assetAttributeWords),
				},
			},
		},
		Operation:          "Record",
		Behaviour:          "RecordEvidence",
		TimestampDeclared:  timestamppb.New(ts),
		TimestampAccepted:  timestamppb.New(ts),
		TimestampCommitted: nil,
		PrincipalDeclared: &assets.Principal{
			Issuer:      "https://rkvt.com",
			Subject:     subject,
			DisplayName: name,
			Email:       email,
		},
		PrincipalAccepted: &assets.Principal{
			Issuer:      "https://rkvt.com",
			Subject:     subject,
			DisplayName: name,
			Email:       email,
		},
		ConfirmationStatus: assets.ConfirmationStatus_PENDING,
		From:               "0xf8dfc073650503aeD429E414bE7e972f8F095e70",
		// TenantIdentity:     "tenant/0684984b-654d-4301-ad10-a508126e187d",
		TenantIdentity: tenantIdentity,
	}
	c.LastTime = ts
	c.numEventsGenerated++

	return event
}

func (c *TestContext) NewEventIdentity(assetUUID string) string {
	return assets.EventIdentityFromUuid(assetUUID, c.NewRandomUUIDString(c.T))
}

func (c *TestContext) NewAssetIdentity() string {
	return assets.AssetIdentityFromUuid(c.NewRandomUUIDString(c.T))
}

// PadWithLeafEntries pads the given mmr (data) with the given number of leaves (n).
//
//	Each leaf is a hash of a deterministically generated event.
func (c *TestContext) PadWithLeafEntries(data []byte, n int) []byte {
	if n == 0 {
		return data
	}
	c.LeafHasher.Reset()
	c.LeafHasher.Reset()

	batch := c.GenerateEventBatch(n)
	for _, ev := range batch {
		err := c.LeafHasher.HashEvent(ev)
		require.NoError(c.T, err)
		v := c.LeafHasher.Sum(nil)
		data = append(data, v...)
	}
	return data
}

func NewCoseSignerForECPrivateKey(t *testing.T, key ecdsa.PrivateKey) *cose.Signer {
	alg, err := commoncose.CoseAlgForEC(key.PublicKey)
	require.NoError(t, err)

	signer, err := cose.NewSigner(alg, &key)
	require.NoError(t, err)

	return &signer
}
