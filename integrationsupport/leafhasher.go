package integrationsupport

import (
	"fmt"

	"github.com/datatrails/go-datatrails-common-api-gen/assets/v2/assets"
	"github.com/datatrails/go-datatrails-simplehash/simplehash"
	"github.com/robinbryce/go-merklelog-provider-testing/mmrtesting"
)

// LeafType provides domain separation for the different kinds of tree leaves we require.
type LeafType uint8

const (
	// LeafTypePlain is used for committing to plain values.
	LeafTypePlain LeafType = iota
	// LeafTypePeriodSentinel is entered into the MMR once per period. By
	// forcing a heartbeat entry, we guarantee a liveness indicator - their will
	// be a definable lower bound on how often the MMR root changes
	LeafTypePeriodSentinel
	// LeafTypeEpochTombstone is always the last leave in an epoch MMR. This is
	// used to provide crash fault tolerance on the epoch as whole
	LeafTypeEpochTombStone
)

type LeafHasher struct {
	simplehash.HasherV3
	AppID []byte
}

func NewLeafHasher() *LeafHasher {
	h := LeafHasher{
		HasherV3: simplehash.NewHasherV3(),
	}
	return &h
}

func (h *LeafHasher) GetAppID() []byte {
	return h.AppID
}
func (h *LeafHasher) HashLeafContent(a any, vopts ...mmrtesting.HashOption) error {

	opts := mmrtesting.HashOptions{}
	for _, opt := range vopts {
		opt(&opts)
	}

	event, ok := a.(*assets.EventResponse)
	if !ok {
		return fmt.Errorf("invalid event type")
	}

	h.AppID = []byte(event.Identity)
	var sopts []simplehash.HashOption
	if opts.AccumulateHash {
		sopts = append(sopts, simplehash.WithAccumulate())
	}
	if opts.IDCommitted != nil {
		sopts = append(sopts, simplehash.WithIDCommitted(opts.Committed))
	}
	if opts.Prefix != nil {
		sopts = append(sopts, simplehash.WithPrefix(opts.Prefix))
	}
	// Domain separation for leaf types
	sopts = append(sopts, simplehash.WithPrefix([]byte{byte(LeafTypePlain)}))

	// fmt.Printf("Hashing event %s with opts: %+v\n", event.Identity, opts)

	return h.HasherV3.HashEvent(event, sopts...)
}
