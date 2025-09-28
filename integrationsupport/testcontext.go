//go:build integration && azurite

package integrationsupport

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	// "github.com/fxamacker/cbor/v2"
	"github.com/datatrails/go-datatrails-common-api-gen/assets/v2/assets"
	"github.com/datatrails/go-datatrails-common-api-gen/attribute/v2/attribute"
	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/datatrails/go-datatrails-merklelog/massifs/storage"
	"github.com/datatrails/go-datatrails-simplehash/simplehash"
	"github.com/robinbryce/go-merklelog-azure/datatrails"
	fsstorage "github.com/robinbryce/go-merklelog-fs/storage"
	"github.com/robinbryce/go-merklelog-provider-testing/mmrtesting"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// resourceChangedProperty            = "resource_changed"
	// resourceChangeMerkleLogStoredEvent = "assetsv2merklelogeventstored"
	millisecondMultiplier   = int64(1000)
	names                   = 2
	assetAttributeWords     = 4
	eventAttributeWords     = 6
	DefaultCheckpointIssuer = "https://github.com/robinbryce/testing/checkpoint-issuer/default"
)

// type leafHasher interface {
// 	Reset()
// 	Sum(b []byte) []byte
// 	HashEvent(event *assets.EventResponse, opts ...simplehash.HashOption) error
// }

type TestOptions struct {
	mmrtesting.TestOptions
}

// Create random values of various sorts for testing. Seeded so that from run to
// run the values are the same. Intended for white box tests that benefit from a
// large volume of synthetic data.
type TestContext[E mmrtesting.MassifStorageEmulator, F mmrtesting.TestContextFactory] struct {
	Opts *TestOptions
	mmrtesting.TestContext[E, F]
	FSDir              storage.PrefixProvider
	LastTime           time.Time
	numEventsGenerated int
}

func NewDefaultTestContext[E mmrtesting.MassifStorageEmulator, F mmrtesting.TestContextFactory](
	t *testing.T, opts ...massifs.Option) *TestContext[E, F] {
	opts = append([]massifs.Option{mmrtesting.WithDefaults()}, opts...)
	return NewTestContext[E, F](t, nil, opts...)
}

// NewTestContext creates a deterministic, but random looking, test data generator.
// Given the same seed, the series of data generated on different runs is identical.
// This means that we generate valid values for things like uuid based
// identities and simulated time stamps, but the log telemetry from successive runs will
// be usefuly stable.
func NewTestContext[E mmrtesting.MassifStorageEmulator, F mmrtesting.TestContextFactory](
	t *testing.T, opts *TestOptions, vopts ...massifs.Option) *TestContext[E, F] {

	c := TestContext[E, F]{
		TestContext: mmrtesting.TestContext[E, F]{},
	}

	c.TestContext.Init(t, &opts.TestOptions)

	c.FSDir = &fsstorage.PrefixProvider{
		Dir: c.Cfg.FSRootDir,
	}

	c.Opts = opts

	return &c
}

// func (c *TestContext[E, F]) GenerateLeaf(
//
//		base, i uint64) mmrtesting.AddLeafArgs {
//		ev := c.GenerateLeafContent(c.Opts.LogID)
//
//		id, err := c.G.NextID()
//		require.NoError(c.T, err)
//		c.Cfg.LeafHasher.Reset()
//		err = c.Cfg.LeafHasher.HashLeafContent(ev)
//		require.Nil(c.T, err)
//
//		return mmrtesting.AddLeafArgs{
//			ID:    id,
//			AppID: []byte(ev.GetIdentity()),
//			Value: c.Cfg.LeafHasher.Sum(nil),
//			LogID: c.Opts.LogID,
//		}
//	}
func (c *TestContext[E, F]) EncodeLeafForAddition(a any) mmrtesting.AddLeafArgs {

	event, ok := a.(*assets.EventResponse)
	require.True(c.T, ok)
	// ID TIMSTAMP COMMITMENT
	id, err := c.G.NextID()
	require.NoError(c.T, err)

	hasher := simplehash.NewHasherV3()
	hasher.HashEvent(
		event,
		// domain separation, default is LeafTypePlain (0)
		simplehash.WithPrefix([]byte{uint8(LeafTypePlain)}),
		simplehash.WithIDCommitted(id),
	)

	return mmrtesting.AddLeafArgs{
		ID:    id,
		AppID: []byte(event.GetIdentity()),
		Value: hasher.Sum(nil),
		LogID: c.Cfg.LogID,
	}
}

func (c *TestContext[E, F]) GenerateLeafContent(logID storage.LogID) any {

	tenantIdentity := datatrails.Log2TenantID(logID)
	assetIdentity := c.NewAssetIdentity()
	assetUUID := strings.Split(assetIdentity, "/")[1]

	name := strings.Join(c.G.WordList(names), "")
	email := fmt.Sprintf("%s@datatrails.com", name)
	subject := strconv.Itoa(c.G.Intn(math.MaxInt))

	// Use the desired event rate as the upper bound, and generate a time stamp at lastTime + rand(0, upper-bound * 2)
	// So the generated event stream will be around the target rate.
	ts := c.G.SinceLastJitter()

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
					StrVal: fmt.Sprintf("%s%s", c.Opts.TestLabelPrefix, "GenerateNextEvent"),
				},
			},

			"event-attribute-0": {
				Value: &attribute.Attribute_StrVal{
					StrVal: c.G.MultiWordString(eventAttributeWords),
				},
			},
		},
		AssetAttributes: map[string]*attribute.Attribute{
			"asset-attribute-0": {
				Value: &attribute.Attribute_StrVal{
					StrVal: c.G.MultiWordString(assetAttributeWords),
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

func (c *TestContext[E, F]) NewEventIdentity(assetUUID string) string {
	return assets.EventIdentityFromUuid(assetUUID, c.G.NewRandomUUIDString(c.T))
}

func (c *TestContext[E, F]) NewAssetIdentity() string {
	return assets.AssetIdentityFromUuid(c.G.NewRandomUUIDString(c.T))
}
