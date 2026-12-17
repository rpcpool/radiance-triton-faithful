package createcar

import (
	"testing"

	"github.com/rpcpool/yellowstone-faithful/third_party/solana_proto/confirmed_block"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// A vote account has a Voting and a VATDebit reward in the epoch's first block.
func voteAccountRewards() []*confirmed_block.Reward {
	return []*confirmed_block.Reward{
		{Pubkey: "B", Lamports: 10, PostBalance: 100, RewardType: confirmed_block.RewardType_Voting},
		{Pubkey: "A", Lamports: -800000000, PostBalance: 4140255732, RewardType: confirmed_block.RewardType_VATDebit},
		{Pubkey: "A", PostBalance: 1774655616, RewardType: confirmed_block.RewardType_Voting},
		{Pubkey: "B", Lamports: -800000000, PostBalance: 90, RewardType: confirmed_block.RewardType_VATDebit},
	}
}

func encodeSorted(t *testing.T, in []*confirmed_block.Reward) []byte {
	t.Helper()
	rewards := &confirmed_block.Rewards{Rewards: in}
	sortRewardsByPubkey(rewards)
	out, err := proto.Marshal(rewards)
	require.NoError(t, err)
	return out
}

func TestSortRewardsByPubkeyIgnoresInputOrder(t *testing.T) {
	forward := voteAccountRewards()
	reversed := voteAccountRewards()
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}
	require.Equal(t, encodeSorted(t, forward), encodeSorted(t, reversed))

	sorted := &confirmed_block.Rewards{Rewards: voteAccountRewards()}
	sortRewardsByPubkey(sorted)
	for i, want := range []string{"A", "A", "B", "B"} {
		require.Equal(t, want, sorted.Rewards[i].Pubkey)
	}
}

func TestSortRewardsByPubkeyUsesUnknownFields(t *testing.T) {
	// Field 6 (commission_bps) is unknown to this proto version but is in the data.
	withBps := func(bps uint64) *confirmed_block.Reward {
		r := &confirmed_block.Reward{Pubkey: "A", RewardType: confirmed_block.RewardType_Staking}
		r.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 6, protowire.VarintType), bps))
		return r
	}
	a := encodeSorted(t, []*confirmed_block.Reward{withBps(600), withBps(500)})
	b := encodeSorted(t, []*confirmed_block.Reward{withBps(500), withBps(600)})
	require.Equal(t, a, b)
}
