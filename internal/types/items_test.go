package types_test

import (
	"testing"

	"github.com/kapetan-io/querator/internal/types"
	"github.com/kapetan-io/tackle/clock"
	"github.com/stretchr/testify/assert"
)

func TestItemIsExpired(t *testing.T) {
	now := clock.Now().UTC()

	for _, tc := range []struct {
		Name           string
		ExpireDeadline clock.Time
		Want           bool
	}{
		{Name: "NoDeadline"},
		{Name: "FutureDeadline", ExpireDeadline: now.Add(clock.Minute)},
		{Name: "DeadlineNow", ExpireDeadline: now, Want: true},
		{Name: "PastDeadline", ExpireDeadline: now.Add(-clock.Minute), Want: true},
	} {
		t.Run(tc.Name, func(t *testing.T) {
			item := types.Item{ExpireDeadline: tc.ExpireDeadline}
			assert.Equal(t, tc.Want, item.IsExpired(now))
		})
	}
}

func TestLifeCycleScanEarliestIgnoresZeroDeadline(t *testing.T) {
	deadline := clock.Now().UTC().Add(clock.Minute)

	var scan types.LifeCycleScan
	scan.SeeExpireDeadline(deadline)
	scan.SeeExpireDeadline(clock.Time{})

	assert.Equal(t, deadline, scan.EarliestExpireDeadline)
}
