//go:build integration && azurite

package integrationsupport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"

	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/robinbryce/go-merklelog-provider-testing/mmrtesting"
	"github.com/stretchr/testify/require"
)

// SetupTest creates some test data used to demonstrate how we verify consistency between a previous
// and current log state. It returns (public verification key, previous massif context,
// current massif context.)
func SetupTest(tc *TestContext) (ecdsa.PublicKey, massifs.MassifContext, massifs.MassifContext) {

	t := tc.GetT()

	// Things we'll need
	signingKey := mmrtesting.TestGenerateECKey(t, elliptic.P256())
	verificationKey := signingKey.PublicKey

	// Generate an initial batch of events. These are the last known backed-up events by the user.
	eventsToAppend := 7
	tc.GenerateTenantLog(eventsToAppend, TestMassifHeight, uint8(LeafTypePlain))

	objectGetter, err := tc.NewNativeObjectReader(massifs.StorageOptions{})
	oldMassifContext, err := objectGetter.GetMassifContext(context.TODO(), 0)

	expectedRangeCount := 11
	require.Nil(t, err)
	require.Equal(t, uint64(expectedRangeCount), oldMassifContext.RangeCount())

	// Append 4 leaves to the existing Merkle log.
	eventsToAppend = 4
	appendedEvents := tc.GenerateTenantLog(eventsToAppend, TestMassifHeight, uint8(LeafTypePlain))
	massifContext, err := objectGetter.GetMassifContext(context.TODO(), 0)
	require.Nil(t, err)

	// Check that our test generation code actually appended it. Confirm that the old massif context
	// hasn't been updated, as it represents the customer's cache of the data.
	expectedRangeCount = 19
	require.Equal(t, uint64(expectedRangeCount), massifContext.RangeCount())

	expectedRangeCount = 11
	require.Equal(t, uint64(expectedRangeCount), oldMassifContext.RangeCount())

	// New log is old log plus these appended events
	lastLogBEvent := appendedEvents[len(appendedEvents)-1]

	// Upload to emulated blob storage
	GenerateMassifSeal(t, objectGetter, lastLogBEvent, signingKey)
	return verificationKey, *oldMassifContext, *massifContext
}
