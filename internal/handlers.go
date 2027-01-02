package internal

import (
	"context"
	"errors"
	"fmt"
	"github.com/kapetan-io/querator/internal/store"
	"github.com/kapetan-io/querator/internal/types"
	"github.com/kapetan-io/querator/transport/reply"
	"github.com/kapetan-io/tiger/assert"
	"log/slog"
)

func (l *Logical) handleColdRequests(state *QueueState, req *Request) {
	switch req.Method {
	case MethodStorageItemsList, MethodStorageItemsImport, MethodStorageItemsDelete:
		l.handleStorageRequests(state, req)
	case MethodQueueStats:
		l.handleStats(state, req)
	case MethodPartitionCounts:
		l.handlePartitionCounts(state, req)
	case MethodQueuePause:
		l.handlePause(state, req)
	case MethodQueueClear:
		l.handleClear(state, req)
	case MethodUpdateInfo:
		l.adoptRecord(state, req.Request.(types.QueueInfo))
		close(req.ReadyCh)
	case MethodReload:
		l.handleReload(state, req)
	default:
		assert.Unreachable(fmt.Sprintf("undefined request method '%d'", req.Method))
	}
}

func (l *Logical) storagePartition(number int) store.Partition {
	for _, p := range l.conf.StoragePartitions {
		if p.Info().PartitionNum == number {
			return p
		}
	}
	return nil
}

func (l *Logical) handleStorageRequests(state *QueueState, req *Request) {
	sr := req.Request.(StorageRequest)
	partition := l.storagePartition(sr.Partition)
	if partition == nil {
		req.Err = reply.NewInvalidOption("partition is invalid; '%d' is not a valid partition", sr.Partition)
		close(req.ReadyCh)
		return
	}

	switch req.Method {
	case MethodStorageItemsList:
		switch sr.ListKind {
		case types.ListItems:
			if err := partition.List(req.Context, sr.Items, sr.Options); err != nil {
				req.Err = err
			}
		case types.ListScheduled:
			if err := partition.ListScheduled(req.Context, sr.Items, sr.Options); err != nil {
				req.Err = err
			}
		default:
			assert.Unreachable(fmt.Sprintf("undefined list kind '%d'", sr.ListKind))
		}
	case MethodStorageItemsImport:
		delta, err := partition.Add(req.Context, *sr.Items, l.conf.Clock.Now().UTC())
		if err != nil {
			req.Err = err
			l.refreshCounts(state, state.GetPartition(sr.Partition))
			break
		}
		if p := state.GetPartition(sr.Partition); p != nil {
			delta.Apply(&p.State)
		}
	case MethodStorageItemsDelete:
		if err := partition.Delete(req.Context, sr.IDs); err != nil {
			req.Err = err
			break
		}
		l.refreshCounts(state, state.GetPartition(sr.Partition))
	default:
		assert.Unreachable(fmt.Sprintf("undefined request method '%d'", req.Method))
	}
	close(req.ReadyCh)
}

func (l *Logical) handleStats(state *QueueState, r *Request) {
	qs := r.Request.(*types.LogicalStats)
	qs.LeaseWaiting = len(state.Leases.Requests)
	qs.ProduceWaiting = len(state.Producers.Requests)
	qs.CompleteWaiting = len(state.Completes.Requests)
	qs.InFlight = int(l.inFlight.Load())

	now := l.conf.Clock.Now().UTC()
	for _, p := range l.conf.StoragePartitions {
		var ps types.PartitionStats
		if err := p.Stats(r.Context, &ps, now); err != nil && !errors.Is(err, store.ErrBackendNotConfigured) {
			r.Err = err
		}
		ps.Partition = p.Info().PartitionNum
		s := state.GetPartition(p.Info().PartitionNum)
		if s != nil {
			ps.Failures = s.State.Failures
			ps.NumLeased = s.State.NumLeased
			ps.UnLeased = s.State.UnLeased
			ps.NextLifecycleRun = s.Lifecycle.NextLifecycleRun.Sub(now)
		}
		qs.Partitions = append(qs.Partitions, ps)
	}

	close(r.ReadyCh)
}

func (l *Logical) handlePause(state *QueueState, r *Request) {
	pr := r.Request.(*types.PauseRequest)
	close(r.ReadyCh)

	if pr.Pause == state.Paused {
		return
	}
	state.Paused = pr.Pause

	if state.Paused {
		l.log.Debug("paused", "logical", l.instanceID)
		return
	}
	l.log.Debug("un-paused", "logical", l.instanceID)
	l.handleHotRequests(state, nil)
}

func (l *Logical) handleClear(state *QueueState, req *Request) {
	cr := req.Request.(*types.ClearRequest)

	if cr.Queue || cr.Scheduled {
		for _, p := range l.conf.StoragePartitions {
			err := p.Clear(l.untilShutdown, *cr)
			if err == nil {
				l.refreshCounts(state, state.GetPartition(p.Info().PartitionNum))
				continue
			}
			if l.untilShutdown.Err() != nil {
				req.Err = ErrQueueShutdown
				break
			}
			if req.Err == nil {
				req.Err = err
				continue
			}
			l.log.Warn("partition clear failed",
				"partition", p.Info().PartitionNum,
				"error", err)
		}
	}
	close(req.ReadyCh)
}

func (l *Logical) handleReload(state *QueueState, req *Request) {
	for _, partition := range state.Partitions {
		ctx, cancel := context.WithTimeout(req.Context, l.conf.ReadTimeout)
		err := partition.recount(ctx, l.conf.Clock.Now().UTC())
		cancel()

		if err != nil {
			l.log.Warn("partition unavailable during reload",
				"partition", partition.Info.PartitionNum,
				"error", err)
			partition.State.Failures = 1
		} else {
			partition.State.Failures = 0
		}
		partition.Lifecycle.RestartPasses(l.conf.Clock.Now().UTC())
	}
	state.LifecycleTimer.Reset(l.minNextLifecycleRun(state))
	state.ScheduledTimer.Reset(l.minNextScheduledRun(state))

	close(req.ReadyCh)
}

func (l *Logical) handleShutdown(state *QueueState, req *types.ShutdownRequest) {
	for _, r := range state.Leases.Requests {
		if r != nil {
			r.Err = ErrQueueShutdown
			close(r.ReadyCh)
		}
	}

	for _, r := range state.Producers.Requests {
		if r != nil {
			r.Err = ErrQueueShutdown
			close(r.ReadyCh)
		}
	}
	for _, r := range state.Completes.Requests {
		if r != nil {
			r.Err = ErrQueueShutdown
			close(r.ReadyCh)
		}
	}
	for _, r := range state.Retries.Requests {
		if r != nil {
			r.Err = ErrQueueShutdown
			close(r.ReadyCh)
		}
	}

	if err := l.rejectInFlight(req.Context); err != nil {
		l.log.Warn("shutdown context ended before in-flight requests drained", "error", err)
		req.Err = err
	}
	l.rejectQueued()

	state.LifecycleTimer.Stop()
	state.ScheduledTimer.Stop()

	for _, p := range l.conf.StoragePartitions {
		l.log.LogAttrs(req.Context, LevelDebugAll, "close partition",
			slog.Int("partition", p.Info().PartitionNum))
		if err := p.Close(req.Context); err != nil {
			l.log.Error("during partition close", "error", err)
			req.Err = err
		}
	}
	close(req.ReadyCh)
}

func (l *Logical) rejectInFlight(ctx context.Context) error {
	for {
		if l.inFlight.Load()+l.inFlightCold.Load() == 0 {
			return nil
		}
		select {
		case r := <-l.requestCh:
			rejectWithShutdown(r)
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
}

func (l *Logical) rejectQueued() {
	for {
		select {
		case r := <-l.requestCh:
			rejectWithShutdown(r)
		default:
			return
		}
	}
}

func rejectWithShutdown(r *Request) {
	switch r.Method {
	case MethodProduce, MethodProduceInternal:
		o := r.Request.(*types.ProduceRequest)
		o.Err = ErrQueueShutdown
		close(o.ReadyCh)
	case MethodLease:
		o := r.Request.(*types.LeaseRequest)
		o.Err = ErrQueueShutdown
		close(o.ReadyCh)
	case MethodComplete:
		o := r.Request.(*types.CompleteRequest)
		o.Err = ErrQueueShutdown
		close(o.ReadyCh)
	case MethodRetry:
		o := r.Request.(*types.RetryRequest)
		o.Err = ErrQueueShutdown
		close(o.ReadyCh)
	case MethodStorageItemsList, MethodStorageItemsImport, MethodStorageItemsDelete,
		MethodQueueStats, MethodQueuePause, MethodQueueClear, MethodUpdateInfo,
		MethodReload, MethodPartitionCounts:
		r.Err = ErrQueueShutdown
		close(r.ReadyCh)
	default:
		assert.Unreachable(fmt.Sprintf("undefined request method '%d'", r.Method))
	}
}

func (l *Logical) handlePartitionCounts(state *QueueState, req *Request) {
	counts := req.Request.(*[]types.PartitionCount)
	for _, p := range state.Partitions {
		*counts = append(*counts, types.PartitionCount{Partition: p.Info.PartitionNum, State: p.State})
	}
	close(req.ReadyCh)
}

func (l *Logical) refreshCounts(state *QueueState, partition *Partition) {
	if partition == nil {
		return
	}
	ctx, cancel := context.WithTimeout(l.untilShutdown, l.conf.ReadTimeout)
	defer cancel()

	if err := partition.recount(ctx, l.conf.Clock.Now().UTC()); err != nil {
		partition.State.Failures = max(1, partition.State.Failures)
		partition.Lifecycle.Failures = max(1, partition.Lifecycle.Failures)
		partition.Lifecycle.NextLifecycleRun = l.conf.Clock.Now().UTC()
		l.log.Warn("cannot refresh partition counts", "partition", partition.Info.PartitionNum, "error", err)
		state.LifecycleTimer.Reset(l.minNextLifecycleRun(state))
		return
	}

	if l.scheduleRemovalCheck(partition, l.conf.Clock.Now().UTC()) {
		state.LifecycleTimer.Reset(l.minNextLifecycleRun(state))
	}
}
