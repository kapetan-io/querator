package types

import (
	"github.com/kapetan-io/tackle/clock"
)

type PartitionState struct {
	Failures           int
	UnLeased           int
	NumLeased          int
	Scheduled          int
	MostRecentDeadline clock.Time
}

func (s *PartitionState) LeasesExpired(expired int) {
	released := min(expired, max(0, s.NumLeased))
	CountDelta{NumLeased: -released, UnLeased: released}.Apply(s)
}

func (s *PartitionState) SetFromStats(stats PartitionStats) {
	s.UnLeased = stats.Total - stats.NumLeased
	s.NumLeased = stats.NumLeased
	s.Scheduled = stats.Scheduled
}

type PartitionCount struct {
	Partition int
	State     PartitionState
}

type CountDelta struct {
	UnLeased  int
	NumLeased int
	Scheduled int
}

func (d CountDelta) Add(other CountDelta) CountDelta {
	return CountDelta{
		UnLeased:  d.UnLeased + other.UnLeased,
		NumLeased: d.NumLeased + other.NumLeased,
		Scheduled: d.Scheduled + other.Scheduled,
	}
}

func (i *Item) CountDelta(count int) CountDelta {
	if !i.EnqueueAt.IsZero() {
		return CountDelta{Scheduled: count}
	}
	if i.IsLeased {
		return CountDelta{NumLeased: count}
	}
	return CountDelta{UnLeased: count}
}

func ScheduledToUnleased() CountDelta {
	return CountDelta{Scheduled: -1, UnLeased: 1}
}

func (d CountDelta) Apply(state *PartitionState) {
	state.UnLeased = max(0, state.UnLeased+d.UnLeased)
	state.NumLeased = max(0, state.NumLeased+d.NumLeased)
	state.Scheduled = max(0, state.Scheduled+d.Scheduled)
}
