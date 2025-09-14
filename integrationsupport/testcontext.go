//go:build integration && azurite

package integrationsupport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	// "github.com/fxamacker/cbor/v2"
	"github.com/datatrails/go-datatrails-common/azblob"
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
	fsstorage "github.com/robinbryce/go-merklelog-fs/storage"
	"github.com/robinbryce/go-merklelog-provider-testing/mmrtesting"
	"github.com/stretchr/testify/require"
	"github.com/veraison/go-cose"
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

type objectPutter interface {
	// Put writes the data without regard to whether the object already exists or any consideration of consistency.
	Put(ctx context.Context, massifIndex uint32, data []byte, otype storage.ObjectType) error
}

type objectWriter interface {

	// Create writes the data to the appropriate storage.
	// Implementations MUST require that the object is new
	Create(ctx context.Context, massifIndex uint, data []byte, otype storage.ObjectType) error

	// Updates existing data in storage.
	// Implementations require that the object exists *and* that it currently has the same data.
	// Typically this is done via ETag like optimistic concurrency.
	// File system based implementations may elect to use file status or other heuristics.
	Replace(ctx context.Context, massifIndex uint, data []byte, otype storage.ObjectType) error
}

// committerReaderFollower combines committer and reader capabilities for Azure storage
type committerReaderFollower interface {
	// Committer methods - compatible with Azure MassifCommitter
	GetAppendContext(ctx context.Context) (*massifs.MassifContext, error)
	CommitContext(ctx context.Context, mc *massifs.MassifContext) error
	
	// Reader methods - for following massif updates
	HeadIndex(ctx context.Context, otype storage.ObjectType) (uint32, error)
	GetCheckpoint(ctx context.Context, massifIndex uint32) (*massifs.Checkpoint, error)
	GetMassifContext(ctx context.Context, massifIndex uint32) (*massifs.MassifContext, error)
}

type massifFollower interface {
	HeadIndex(ctx context.Context, otype storage.ObjectType) (uint32, error)
	GetMassifContext(ctx context.Context, massifIndex uint32) (*massifs.MassifContext, error)
	GetCheckpoint(ctx context.Context, massifIndex uint32) (*massifs.Checkpoint, error)
}

// type leafHasher interface {
// 	Reset()
// 	Sum(b []byte) []byte
// 	HashEvent(event *assets.EventResponse, opts ...simplehash.HashOption) error
// }

type TestOptions struct {
	aztestsstorage.TestOptions
	massifs.SignerOptions
	LeafHasher       leafHasher
	CheckpointIssuer string
	DisableSigning   bool // if true, the signer will not sign anything
	FSDir            string
}

// Create random values of various sorts for testing. Seeded so that from run to
// run the values are the same. Intended for white box tests that benefit from a
// large volume of synthetic data.
type TestContext struct {
	Opts *TestOptions
	aztestsstorage.TestContext
	CheckpointIssuer   string
	numEventsGenerated int
	IDState            *snowflakeid.IDState
	LeafHasher         leafHasher
	PathProvider       *storage.StoragePaths
	FSDir              *fsstorage.PrefixProvider
}

func WithFSDir(dir string) massifs.Option {
	return func(o any) {
		options, ok := o.(*TestOptions)
		if !ok {
			return
		}
		options.FSDir = dir
	}
}

func WithNoSigning() massifs.Option {
	return func(o any) {
		options, ok := o.(*TestOptions)
		if !ok {
			return
		}
		options.DisableSigning = true
	}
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

func WithDefaultCheckpointIssuer(issuer string) massifs.Option {
	return func(o any) {
		options, ok := o.(*TestOptions)
		if !ok {
			return
		}
		options.CheckpointIssuer = issuer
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
	t *testing.T, opts *TestOptions, vopts ...massifs.Option) *TestContext {

	var err error

	if opts == nil {
		opts = &TestOptions{}
	}

	for _, opt := range vopts {
		opt(&opts.TestOptions.TestOptions)
		opt(&opts.SignerOptions)
		opt(&opts.TestOptions)
		opt(opts)
	}

	c := TestContext{}
	if opts.LeafGenerator == nil {
		opts.LeafGenerator = c.GenerateLeaf
	}
	if opts.LeafHasher == nil {
		opts.LeafHasher = NewLeafHasher()
	}
	c.TestContext.Init(t, &opts.TestOptions)
	c.LeafHasher = opts.LeafHasher
	if opts.CheckpointIssuer == "" {
		opts.CheckpointIssuer = DefaultCheckpointIssuer
	}
	c.CheckpointIssuer = opts.CheckpointIssuer

	pathPrefixProvider := &datatrails.DatatrailsPathPrefixProvider{}
	c.PathProvider = &storage.StoragePaths{PrefixProvider: pathPrefixProvider, CurrentLogID: nil}

	if !opts.DisableSigning && opts.Signer == nil {
		if opts.Key == nil {
			privateKey, err := ecdsa.GenerateKey(elliptic.P256(), c.TestGenerator.Cfg.Rand)
			require.NoError(c.T, err)
			opts.Key = privateKey
			opts.PubKey = &privateKey.PublicKey
			opts.Signer, err = cose.NewSigner(cose.AlgorithmES256, opts.Key)
			require.NoError(c.T, err)
		} else {
			opts.PubKey = &opts.Key.PublicKey
			opts.Signer, err = cose.NewSigner(opts.Alg, opts.Key)
			require.NoError(c.T, err)
		}
	}
	require.True(t, opts.DisableSigning || opts.Signer != nil, "unless signing is disabled we must have a putter")

	if opts.FSDir != "" {
		c.FSDir = &fsstorage.PrefixProvider{
			Dir: opts.FSDir,
		}
	}

	c.Opts = opts

	return &c
}

func (c *TestContext) DeleteLog(logID storage.LogID) {
	if logID == nil {
		return
	}
	prefix, err := c.PathProvider.PrefixProvider.Prefix(logID, storage.ObjectMassifData)
	require.NoError(c.T, err)
	c.DeleteBlobsByPrefix(prefix)
	prefix, err = c.PathProvider.PrefixProvider.Prefix(logID, storage.ObjectCheckpoint)
	require.NoError(c.T, err)
	c.DeleteBlobsByPrefix(prefix)
}

func (c *TestContext) DeleteCurrentLog() {
	if c.Cfg.LogID == nil {
		return
	}
	c.DeleteLog(c.Cfg.LogID)
}

// NewMassifCommitter creates an Azure MassifCommitter with the given storage options
func (tc *TestContext) NewMassifCommitter(storageOpts massifs.StorageOptions, opts ...massifs.Option) (*azstorage.MassifCommitter, error) {
	// Ensure PathProvider is set from the test context
	if storageOpts.PathProvider == nil {
		storageOpts.PathProvider = tc.PathProvider
	}
	
	options := azstorage.Options{
		StorageOptions: storageOpts,
		Store:          tc.Storer,
		StoreWriter:    tc.Storer,
	}
	
	// Apply any additional options
	for _, opt := range opts {
		opt(&options.StorageOptions)
		opt(&options)
	}
	
	return azstorage.NewMassifCommitter(context.Background(), options)
}

func (tc *TestContext) CreateLog(ctx context.Context, logID storage.LogID, massifHeight uint8, massifCount uint32, opts ...massifs.Option) error {

	options := azstorage.Options{
		StorageOptions: massifs.StorageOptions{
			LogID:        logID,
			MassifHeight: massifHeight,
		},
		Store:       tc.Storer,
		StoreWriter: tc.Storer,
	}
	for _, opt := range opts {
		opt(&options.StorageOptions)
		opt(&options)
	}

	tc.DeleteLog(logID)

	tc.PathProvider.CurrentLogID = logID

	committer, err := azstorage.NewMassifCommitter(ctx, options)
	require.NoError(tc.T, err)

	leavesPerMassif := mmr.HeightIndexLeafCount(uint64(massifHeight) - 1)
	count := leavesPerMassif * uint64(massifCount)

	err = tc.AddLeaves(ctx, tc.GenerateLeaf, committer, count)
	require.NoError(tc.T, err)
	return nil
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
		Store:       tc.Storer,
		StoreWriter: tc.Storer,
	}
	for _, opt := range opts {
		opt(&options.StorageOptions)
		opt(&options)
	}
	committer, err := azstorage.NewMassifCommitter(ctx, options)
	require.NoError(tc.T, err)

	tc.PathProvider.CurrentLogID = logID
	return tc.AddLeaves(ctx, tc.GenerateLeaf, committer, uint64(count))
}

func (tc *TestContext) SealHead(ctx context.Context, f massifFollower) (*massifs.Checkpoint, error) {

	massifIndex, err := f.HeadIndex(ctx, storage.ObjectMassifData)
	require.NoError(tc.T, err)
	mc, err := f.GetMassifContext(ctx, massifIndex)
	require.NoError(tc.T, err)
	err = mc.CreatePeakStackMap()
	require.NoError(tc.T, err)

	var chk *massifs.Checkpoint

	// Note: we seal the head massif, if there are higher seals we ignore them.
	chkIndex, err := f.HeadIndex(ctx, storage.ObjectCheckpoint)
	if err != nil {
		if errors.Is(err, storage.ErrDoesNotExist) || errors.Is(err, storage.ErrLogEmpty) {
			chk = nil
			err = nil
		}
	} else {
		// we  require that the caller is building and signing a log incrementally and so the head seal is always
		// the current massif or the one before it.
		require.GreaterOrEqual(
			tc.T, chkIndex+1, massifIndex,
			"you must build and seal the log incrementally. the seal cannot be more than one massif behind")

		chk, err = f.GetCheckpoint(ctx, chkIndex)
		if err != nil {
			return nil, fmt.Errorf("failed to get checkpoint: %w", err)
		}
	}

	require.NoError(tc.T, err)
	chk, err = tc.SealContext(ctx, mc, chk)
	require.NoError(tc.T, err)
	return chk, nil
}

func (tc *TestContext) SealContext(ctx context.Context, mc *massifs.MassifContext, chk *massifs.Checkpoint) (*massifs.Checkpoint, error) {

	var err error
	var peaksB [][]byte

	mmrSizeNew := mc.RangeCount()

	if false && chk != nil {
		var ok bool
		mmrFromIndex := uint64(0)
		mmrFromIndex = chk.MMRState.MMRSize - 1
		cp, err := mmr.IndexConsistencyProof(mc, mmrFromIndex, mmrSizeNew-1)
		if err != nil {
			require.NoError(tc.T, err)
		}

		// a := massifs.TreeCount(mc.Start.MassifHeight)
		// b := massifs.MassifIndexFromMMRIndex(mc.Start.MassifHeight, mmrFromIndex)
		// c := massifs.MassifIndexFromMMRIndex(mc.Start.MassifHeight, mmrSizeNew-1)
		// fmt.Printf("a %d, b %d, c %d\n", a, b, c)

		chkPeaks, err := mmr.PeakHashes(mc, chk.MMRState.MMRSize-1)
		require.NoError(tc.T, err)

		ok, peaksB, err = mmr.CheckConsistency(
			mc, sha256.New(),
			cp.MMRSizeA, cp.MMRSizeB, chkPeaks)

		require.NoError(tc.T, err)
		require.True(tc.T, ok, "consistency check failed: verify failed")
	} else {
		// Just sign the peaks as is. Clearly this is unsafe unless the caller knows what they are doing.
		peaksB, err = mmr.PeakHashes(mc, mmrSizeNew-1)
		require.NoError(tc.T, err)
	}
	lastIDTimestamp := mc.GetLastIDTimestamp()

	state := massifs.MMRState{
		Version:         int(massifs.MMRStateVersionCurrent),
		MMRSize:         mmrSizeNew,
		Peaks:           peaksB,
		Timestamp:       time.Now().UnixMilli(),
		CommitmentEpoch: mc.Start.CommitmentEpoch,
		IDTimestamp:     lastIDTimestamp,
	}
	cborCodec, err := massifs.NewRootSignerCodec()
	require.NoError(tc.T, err)

	rootSigner := massifs.NewRootSigner("https://github.com/robinbryce/veracity", cborCodec)

	data, err := rootSigner.Sign1(
		tc.Opts.Signer,
		"https://github.com/robinbryce/go-datatrails-logverification/test-signer",
		tc.Opts.PubKey,
		"test-log-checkpoint",
		state, nil,
	)
	require.NoError(tc.T, err)

	// Write checkpoint directly using Azure blob storage
	storagePath, err := tc.PathProvider.GetStoragePath(mc.Start.MassifIndex, storage.ObjectCheckpoint)
	require.NoError(tc.T, err)
	_, err = tc.Storer.Put(ctx, storagePath, azblob.NewBytesReaderCloser(data))
	require.NoError(tc.T, err)

	// make the checkpoint for the next call to base itself off of

	msg, state2, err := massifs.DecodeSignedRoot(cborCodec, data)
	require.NoError(tc.T, err)
	return &massifs.Checkpoint{
		Sign1Message: *msg,
		MMRState:     state2,
	}, nil
}

func (tc *TestContext) AddLeaves(
	ctx context.Context,
	leafGenerator mmrtesting.LeafGenerator,
	committer committerReaderFollower,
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
			if !tc.Opts.DisableSigning {
				_, err = tc.SealHead(ctx, committer)
				require.NoError(tc.T, err)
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
	if !tc.Opts.DisableSigning {
		_, err = tc.SealHead(ctx, committer)
		require.NoError(tc.T, err)
	}

	return nil
}

func (c *TestContext) GenerateLeaf(base, i uint64) mmrtesting.AddLeafArgs {
	ev := c.GenerateNextEvent(c.Opts.LogID)

	id, err := c.NextID()
	require.NoError(c.T, err)
	c.LeafHasher.Reset()
	err = c.LeafHasher.HashEvent(ev)
	require.Nil(c.T, err)

	return mmrtesting.AddLeafArgs{
		ID:    id,
		AppID: []byte(ev.GetIdentity()),
		Value: c.LeafHasher.Sum(nil),
		LogID: c.Opts.LogID,
	}
}

func (c *TestContext) GenerateEventBatch(count int) []*assets.EventResponse {
	events := make([]*assets.EventResponse, 0, count)
	for range count {
		events = append(events, c.GenerateNextEvent(c.Opts.LogID))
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
					StrVal: fmt.Sprintf("%s%s", c.Opts.TestLabelPrefix, "GenerateNextEvent"),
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
