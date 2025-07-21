package logverification

import (
	"context"
	"fmt"
	"hash"

	"github.com/datatrails/go-datatrails-common/cbor"
	"github.com/datatrails/go-datatrails-common/cose"
	"github.com/datatrails/go-datatrails-merklelog/massifs"
	"github.com/datatrails/go-datatrails-merklelog/mmr"
)

/**
 * log signed root (seal) utilities.
 */

// SignedLogState gets the signed state of the log for the massif at the given massif Index.
func SignedLogState(
	ctx context.Context,
	objectGetter objectGetter,
	hasher hash.Hash,
	massifIndex uint64,
) (*cose.CoseSign1Message, error) {

	// Fetch the signed and unsigned state of the log
	//  at the massif given the massif index.

	checkpt, err := objectGetter.GetCheckpoint(ctx, uint32(massifIndex))
	if err != nil {
		return nil, fmt.Errorf("SignedLogState failed: unable to get checkpoint: %w", err)
	}

	signedState, logState := checkpt.Sign1Message, checkpt.MMRState

	massifContext, err := objectGetter.GetMassifContext(ctx, uint32(massifIndex))
	if err != nil {
		return nil, fmt.Errorf("SignedLogState failed: unable to get massif from storage for massif index: %v, err: %w",
			massifIndex, err)
	}

	// The log state at time of sealing is the Payload. It included the peaks, but this is removed
	// from the stored log state. This forces a verifier to recompute the merkle peaks from their view
	// of the data. If verification succeeds when this computed root is added to signedStateNow, then
	// we can be confident that DataTrails signed this state, and that the root matches your data.

	codec := objectGetter.GetStorageOptions().CBORCodec
	logState.Peaks, err = mmr.PeakHashes(massifContext, logState.MMRSize-1)
	if err != nil {
		return nil, fmt.Errorf("SignedLogState failed: unable to get root for massifContextNow: %w", err)
	}

	signedState.Payload, err = codec.MarshalCBOR(logState)
	if err != nil {
		return nil, fmt.Errorf("SignedLogState failed: unable to cbor encode log state: %w", err)
	}

	return &signedState, nil
}

// LogState returns the unsigned state of the log, given a signed state.
func LogState(signedState *cose.CoseSign1Message, codec cbor.CBORCodec) (*massifs.MMRState, error) {

	unsignedState := &massifs.MMRState{}
	err := codec.UnmarshalInto(signedState.Payload, unsignedState)
	if err != nil {
		return nil, err
	}

	return unsignedState, nil
}
