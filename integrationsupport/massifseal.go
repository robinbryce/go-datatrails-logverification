package integrationsupport

import (
	"context"
	"crypto/ecdsa"
	"testing"

	"github.com/datatrails/go-datatrails-common-api-gen/assets/v2/assets"
	"github.com/datatrails/go-datatrails-common/azblob"
	"github.com/datatrails/go-datatrails-common/cose"
	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/datatrails/go-datatrails-merklelog/massifs/storage"
	"github.com/datatrails/go-datatrails-merklelog/mmr"

	azstorage "github.com/robinbryce/go-merklelog-azure/storage"
	"github.com/stretchr/testify/require"
)

// GenerateMassifSeal is a test helper that generates a massif seal for testing purposes, using
// the test context.
func GenerateMassifSeal(t *testing.T, objectGetter objectGetter, lastEvent *assets.EventResponse, signingKey ecdsa.PrivateKey) {

	// Just handle a single massif for now
	massifContext, err := objectGetter.GetMassifContext(context.TODO(), 0)
	require.Nil(t, err)

	mmrSize := massifContext.RangeCount()
	peaks, err := mmr.PeakHashes(massifContext, mmrSize-1)
	require.Nil(t, err)
	id, epoch, err := massifs.SplitIDTimestampHex(lastEvent.MerklelogEntry.Commit.Idtimestamp)
	require.Nil(t, err)

	mmrState := massifs.MMRState{
		Version:         1,
		MMRSize:         mmrSize,
		Peaks:           peaks,
		CommitmentEpoch: uint32(epoch),
		IDTimestamp:     id,
	}

	codec, err := massifs.NewRootSignerCodec()
	require.Nil(t, err)

	signer := massifs.NewRootSigner("foobar", codec)
	coseSigner := cose.NewTestCoseSigner(t, signingKey)

	pubKey, err := coseSigner.LatestPublicKey()
	require.NoError(t, err)

	signedRootState, err := signer.Sign1(coseSigner, coseSigner.KeyIdentifier(), pubKey, "subject", mmrState, nil)
	require.Nil(t, err)
	blobPath, err := objectGetter.GetStorageOptions().PathProvider.GetStoragePath(0, storage.ObjectCheckpoint)
	require.Nil(t, err)

	az, ok := objectGetter.(*azstorage.ObjectReader)
	require.True(t, ok)

	_, err = az.Opts.StoreWriter.Put(context.TODO(), blobPath, azblob.NewBytesReaderCloser(signedRootState))
	require.Nil(t, err)
}
