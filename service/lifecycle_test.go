package service_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/duh-rpc/duh-go"
	"github.com/kapetan-io/querator"
	"github.com/kapetan-io/querator/internal/store"
	pb "github.com/kapetan-io/querator/proto"
	svc "github.com/kapetan-io/querator/service"
	"github.com/kapetan-io/tackle/clock"
	"github.com/kapetan-io/tackle/random"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestLifecycle(t *testing.T) {
	badgerdb := badgerTestSetup{Dir: t.TempDir()}
	postgres := postgresTestSetup{}
	mongo := mongoTestSetup{}

	for _, tc := range []struct {
		Setup    NewStorageFunc
		TearDown func()
		Name     string
		Lifetime storageLifetime
	}{
		{
			Name: "InMemory",
			Setup: func() store.Config {
				return setupMemoryStorage(store.Config{})
			},
			TearDown: func() {},
		},
		{
			Name: "BadgerDB",
			Setup: func() store.Config {
				return badgerdb.Setup(store.BadgerConfig{})
			},
			TearDown: func() {
				badgerdb.Teardown()
			},
			Lifetime: outlivesDaemon,
		},
		{
			Name: "PostgreSQL",
			Setup: func() store.Config {
				return postgres.Setup(store.PostgresConfig{})
			},
			TearDown: func() {
				postgres.Teardown()
			},
			Lifetime: outlivesDaemon,
		},
		{
			Name: "MongoDB",
			Setup: func() store.Config {
				return mongo.Setup(store.MongoConfig{})
			},
			TearDown: func() {
				mongo.Teardown()
			},
			Lifetime: outlivesDaemon,
		},
	} {
		t.Run(tc.Name, func(t *testing.T) {
			testLifecycle(t, tc.Setup, tc.TearDown, tc.Lifetime)
		})
	}
}

// pageSize is the most items one lifecycle store call reads. A partition larger than this
// takes more than one page to read.
const pageSize = 1_000

// largePartition holds one and a half pages of items, so a lifecycle pass over it reads two pages.
const largePartition = pageSize + pageSize/2

// requestSettle is how long a test waits for a request it started to reach the queue.
const requestSettle = 200 * clock.Millisecond

// pageWriteTimeout is the real time a lifecycle write gets. A page of 1,000 requeued items on
// MongoDB or PostgreSQL can take longer than the 3s default under -race on a busy machine, and a
// write that times out backs off on the frozen clock, which never moves to retry it.
const pageWriteTimeout = 30 * clock.Second

// waitForPageWritten waits, for as long as a page write may take, until the next lifecycle run of
// the queue's only partition is in the future again, which happens only after a due run has
// finished and rescheduled itself.
func waitForPageWritten(t *testing.T, ctx context.Context, c *querator.Client, queueName string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var stats pb.QueueStatsResponse
		if err := c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats); err != nil {
			return false
		}
		if len(stats.LogicalQueues) != 1 || len(stats.LogicalQueues[0].Partitions) != 1 {
			return false
		}
		next, err := clock.ParseDuration(stats.LogicalQueues[0].Partitions[0].NextLifecycleRun)
		return err == nil && next > 0
	}, pageWriteTimeout, 20*clock.Millisecond)
}

func testLifecycle(t *testing.T, setup NewStorageFunc, tearDown func(), lifetime storageLifetime) {
	defer goleak.VerifyNone(t, goleakOptions...)

	t.Run("LargePartition", func(t *testing.T) {
		t.Run("ExpiredLeasesAreRequeued", func(t *testing.T) {
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
			defer func() {
				d.Shutdown(t)
				tearDown()
			}()
			c, ctx := d.MustClient(), d.Context()

			queueName := random.String("queue-", 10)
			createOnePartitionQueue(t, ctx, c, queueName)
			produceInOrder(t, ctx, c, queueName, largePartition)
			require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

			now.Advance(clock.Minute + clock.Second)
			waitForPageWritten(t, ctx, c, queueName)
			assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
		})

		t.Run("ExpiredItemsAreRemoved", func(t *testing.T) {
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
			defer func() {
				d.Shutdown(t)
				tearDown()
			}()
			c, ctx := d.MustClient(), d.Context()

			queueName := random.String("queue-", 10)
			createOnePartitionQueue(t, ctx, c, queueName)
			produceInOrder(t, ctx, c, queueName, largePartition)
			require.Equal(t, int32(largePartition), partitionTotal(t, ctx, c, queueName))

			now.Advance(24*clock.Hour + clock.Second)
			require.Eventually(t, func() bool {
				return partitionTotal(t, ctx, c, queueName) == 0
			}, 10*clock.Second, 50*clock.Millisecond)
		})

		t.Run("MaxAttemptsMoveToDeadLetter", func(t *testing.T) {
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
			defer func() {
				d.Shutdown(t)
				tearDown()
			}()
			c, ctx := d.MustClient(), d.Context()

			queueName := random.String("queue-", 10)
			dlqName := random.String("dlq-", 10)
			createOnePartitionQueue(t, ctx, c, dlqName)
			createQueueAndWait(t, ctx, c, &pb.QueueInfo{
				QueueName:           queueName,
				LeaseTimeout:        "1m0s",
				ExpireTimeout:       "24h0m0s",
				MaxAttempts:         1,
				DeadQueue:           dlqName,
				RequestedPartitions: 1,
			})
			produceInOrder(t, ctx, c, queueName, largePartition)
			require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

			now.Advance(clock.Minute + clock.Second)
			require.Eventually(t, func() bool {
				return partitionTotal(t, ctx, c, dlqName) == largePartition
			}, 10*clock.Second, 50*clock.Millisecond)
			assert.Equal(t, int32(0), partitionTotal(t, ctx, c, queueName))
		})

		t.Run("ScheduledItemsAreEnqueued", func(t *testing.T) {
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
			defer func() {
				d.Shutdown(t)
				tearDown()
			}()
			c, ctx := d.MustClient(), d.Context()

			queueName := random.String("queue-", 10)
			createOnePartitionQueue(t, ctx, c, queueName)
			enqueueAt := timestamppb.New(now.Now().Add(clock.Minute))
			for done := 0; done < largePartition; done += pageSize {
				items := make([]*pb.QueueProduceItem, min(pageSize, largePartition-done))
				for i := range items {
					items[i] = &pb.QueueProduceItem{
						Reference: fmt.Sprintf("item-%05d", done+i),
						Bytes:     []byte("x"),
						EnqueueAt: enqueueAt,
					}
				}
				require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
					QueueName:      queueName,
					RequestTimeout: "5s",
					Items:          items,
				}))
			}

			now.Advance(clock.Minute + clock.Second)
			require.Eventually(t, func() bool {
				var stats pb.QueueStatsResponse
				if err := c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats); err != nil {
					return false
				}
				return stats.LogicalQueues[0].Partitions[0].Scheduled == 0
			}, 10*clock.Second, 50*clock.Millisecond)
			assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
		})
	})

	t.Run("LeaseAndExpiryBothPassed", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, 1)
		require.Equal(t, "item-00000", leaseOne(t, ctx, c, queueName).Reference)

		// Both deadlines pass before the lifecycle runs, so the run that gives the lease back finds
		// an item that has already expired.
		now.Advance(24*clock.Hour + clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)
	})

	t.Run("ExpireDeadlineDoesNotInvalidateActiveLease", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)

		queueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "5m0s",
			ExpireTimeout:       "10m0s",
			RequestedPartitions: 1,
		})
		deadQueueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           deadQueueName,
			LeaseTimeout:        "5m0s",
			ExpireTimeout:       "10m0s",
			RequestedPartitions: 1,
			DeadQueue:           dlqName,
		})

		// Every item is produced at 0m and expires at 10m. They are leased at 8m, so
		// their leases (until 13m) outlive their expire deadlines.
		for _, produce := range []struct {
			Queue string
			Refs  []string
		}{
			{Queue: queueName, Refs: []string{"completed", "expires"}},
			{Queue: deadQueueName, Refs: []string{"dead-lettered"}},
		} {
			items := make([]*pb.QueueProduceItem, len(produce.Refs))
			for i, ref := range produce.Refs {
				items[i] = &pb.QueueProduceItem{Reference: ref, Bytes: []byte("x")}
			}
			require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
				QueueName:      produce.Queue,
				RequestTimeout: "5s",
				Items:          items,
			}))
		}

		now.Advance(8 * clock.Minute)
		var plainLease, deadLease pb.QueueLeaseResponse
		require.NoError(t, c.QueueLease(ctx, &pb.QueueLeaseRequest{
			ClientId:       random.String("client-", 10),
			RequestTimeout: "3s",
			QueueName:      queueName,
			BatchSize:      2,
		}, &plainLease))
		require.Len(t, plainLease.Items, 2)
		require.NoError(t, c.QueueLease(ctx, &pb.QueueLeaseRequest{
			ClientId:       random.String("client-", 10),
			RequestTimeout: "3s",
			QueueName:      deadQueueName,
			BatchSize:      1,
		}, &deadLease))
		require.Len(t, deadLease.Items, 1)

		// The expire deadlines pass while the consumers still hold valid leases.
		now.Advance(3 * clock.Minute)
		waitForLifecycleRun(t, ctx, c, queueName)
		waitForLifecycleRun(t, ctx, c, deadQueueName)

		for _, tc := range []struct {
			Queue string
			Ref   string
		}{
			{Queue: queueName, Ref: "completed"},
			{Queue: queueName, Ref: "expires"},
			{Queue: deadQueueName, Ref: "dead-lettered"},
		} {
			var list pb.StorageItemsListResponse
			require.NoError(t, c.StorageItemsList(ctx, tc.Queue, 0, &list, nil))
			item := findInStorageList(tc.Ref, &list)
			require.NotNil(t, item, tc.Ref)
			assert.True(t, item.IsLeased, tc.Ref)
			assert.True(t, item.ExpireDeadline.AsTime().Before(now.Now()), tc.Ref)
			assert.True(t, item.LeaseDeadline.AsTime().After(now.Now()), tc.Ref)
		}

		// The consumer still owns "completed", so it can complete it.
		completed := findInLeaseResp("completed", &plainLease)
		require.NotNil(t, completed)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      plainLease.Partition,
			RequestTimeout: "5s",
			Ids:            []string{completed.Id},
		}))

		// Only after the leases themselves expire does the lifecycle expire the
		// items: "expires" is deleted and "dead-lettered" moves to the dead queue.
		now.Advance(4 * clock.Minute)
		require.Eventually(t, func() bool {
			var plain, dead, dlq pb.StorageItemsListResponse
			if err := c.StorageItemsList(ctx, queueName, 0, &plain, nil); err != nil {
				return false
			}
			if err := c.StorageItemsList(ctx, deadQueueName, 0, &dead, nil); err != nil {
				return false
			}
			if err := c.StorageItemsList(ctx, dlqName, 0, &dlq, nil); err != nil {
				return false
			}
			return findInStorageList("completed", &plain) == nil &&
				findInStorageList("expires", &plain) == nil &&
				findInStorageList("dead-lettered", &dead) == nil &&
				findInStorageList("dead-lettered", &dlq) != nil
		}, 10*clock.Second, 20*clock.Millisecond)
	})

	t.Run("ItemWithoutExpireTimeoutIsNeverExpired", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			RequestedPartitions: 1,
		})

		// Produce always assigns the queue expire timeout, so an item with no
		// expire deadline enters through an import that leaves it unset. The
		// produced item is the control: the lifecycle does expire it.
		var imported pb.StorageItemsImportResponse
		require.NoError(t, c.StorageItemsImport(ctx, &pb.StorageItemsImportRequest{
			QueueName: queueName,
			Items:     []*pb.StorageItem{{Reference: "no-deadline"}},
		}, &imported))
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "deadline", Bytes: []byte("x")}},
		}))

		// Past the produced item deadline, the lifecycle deletes it and leaves
		// the item with no deadline untouched, however far the clock goes.
		now.Advance(24*clock.Hour + clock.Minute)
		require.Eventually(t, func() bool {
			var list pb.StorageItemsListResponse
			if err := c.StorageItemsList(ctx, queueName, 0, &list, nil); err != nil {
				return false
			}
			return findInStorageList("deadline", &list) == nil &&
				findInStorageList("no-deadline", &list) != nil
		}, 10*clock.Second, 20*clock.Millisecond)

		var list pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &list, nil))
		item := findInStorageList("no-deadline", &list)
		require.NotNil(t, item)
		assert.True(t, item.ExpireDeadline.AsTime().IsZero())

		// And it can still be leased.
		lease := leaseOne(t, ctx, c, queueName)
		assert.Equal(t, "no-deadline", lease.Reference)
	})

	t.Run("UnansweredDeadLetterMoveHidesItems", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{
			StorageConfig: setup(),
			Clock:         now,
			WriteTimeout:  200 * clock.Millisecond,
		})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		// The paused dead letter queue cannot answer a move, so every move below
		// stays unanswered until it is resumed at the end of the test.
		require.NoError(t, d.Service().PauseQueue(ctx, dlqName))

		queueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		expQueueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           expQueueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "2m0s",
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})

		produce := func(queue string, ref string) {
			require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
				QueueName:      queue,
				RequestTimeout: "5s",
				Items:          []*pb.QueueProduceItem{{Reference: ref, Bytes: []byte("x")}},
			}))
		}
		produce(queueName, "move-item")
		produce(expQueueName, "expiring-item")

		var lease pb.QueueLeaseResponse
		require.NoError(t, c.QueueLease(ctx, &pb.QueueLeaseRequest{
			ClientId:       random.String("client-", 10),
			RequestTimeout: "3s",
			QueueName:      queueName,
			BatchSize:      1,
		}, &lease))
		require.Len(t, lease.Items, 1)

		// The lease on "move-item" reaches max attempts and expired lease so it expires, and
		// "expiring-item" passes its expire deadline. Both moves go unanswered.
		now.Advance(3 * clock.Minute)
		waitForLifecycleRun(t, ctx, c, queueName)
		waitForLifecycleRun(t, ctx, c, expQueueName)

		var list pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &list, nil))
		require.NotNil(t, findInStorageList("move-item", &list))
		require.NoError(t, c.StorageItemsList(ctx, expQueueName, 0, &list, nil))
		require.NotNil(t, findInStorageList("expiring-item", &list))

		assertMoveRejected := func(err error) {
			require.Error(t, err)
			var e duh.Error
			require.True(t, errors.As(err, &e))
			assert.Equal(t, duh.CodeBadRequest, e.Code())
			assert.Contains(t, e.Message(), "dead letter")
		}

		// While the move is unanswered, the consumer cannot retry or complete
		// "move-item", even though its lease has expired.
		assertMoveRejected(c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items:     []*pb.QueueRetryItem{{Id: lease.Items[0].Id}},
		}))
		assertMoveRejected(c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{{
				Id:      lease.Items[0].Id,
				RetryAt: timestamppb.New(now.Now().Add(clock.Minute)),
			}},
		}))
		assertMoveRejected(c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            []string{lease.Items[0].Id},
		}))

		// Nor can a consumer lease "expiring-item" out of its unanswered move.
		var nextLease pb.QueueLeaseResponse
		var leaseErr error
		backgroundCall{
			Call: func() {
				leaseErr = c.QueueLease(ctx, &pb.QueueLeaseRequest{
					ClientId:       random.String("client-", 10),
					RequestTimeout: "10s",
					QueueName:      expQueueName,
					BatchSize:      1,
				}, &nextLease)
			},
			While: func() {
				require.NoError(t, untilLeaseClientWaiting(t, c, expQueueName, 1))
				now.Advance(11 * clock.Second)
			},
		}.run()
		require.Error(t, leaseErr)
		require.Empty(t, nextLease.Items)

		// The rejected calls changed nothing in the source queues.
		require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &list, nil))
		require.NotNil(t, findInStorageList("move-item", &list))
		require.NoError(t, c.StorageItemsList(ctx, expQueueName, 0, &list, nil))
		require.NotNil(t, findInStorageList("expiring-item", &list))

		// Once the dead letter queue answers, each move settles exactly once:
		// the source copies are deleted and one copy of each item is stored.
		require.NoError(t, d.Service().ResumeQueue(ctx, dlqName))
		require.Eventually(t, func() bool {
			var source, expSource, dlq pb.StorageItemsListResponse
			if err := c.StorageItemsList(ctx, queueName, 0, &source, nil); err != nil {
				return false
			}
			if err := c.StorageItemsList(ctx, expQueueName, 0, &expSource, nil); err != nil {
				return false
			}
			if err := c.StorageItemsList(ctx, dlqName, 0, &dlq, nil); err != nil {
				return false
			}
			return findInStorageList("move-item", &source) == nil &&
				findInStorageList("expiring-item", &expSource) == nil &&
				len(dlq.Items) == 2 &&
				findInStorageList("move-item", &dlq) != nil &&
				findInStorageList("expiring-item", &dlq) != nil
		}, 10*clock.Second, 20*clock.Millisecond)
	})

	t.Run("ScheduledWriteFailingPartwayRemovesExpiredItem", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		// Both items are scheduled for enqueue at 48 hours, so their expiration
		// deadlines are 24 hours after they are enqueued. No lifecycle pass sees them while they are scheduled.
		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceScheduled(t, ctx, c, queueName, 2, now.Now().UTC().Add(48*clock.Hour))
		now.Advance(24*clock.Hour + clock.Second)
		waitForPageWritten(t, ctx, c, queueName)

		// The scheduled write enqueues item-00000 and then fails, leaving item-00001 scheduled.
		// Only a lifecycle pass removes item-00000 once its deadline (48h + 24h) passes.
		spy.FailScheduledWritesAfterFirstItem()
		now.Advance(24*clock.Hour + clock.Second)
		require.Eventually(t, func() bool {
			return scheduledCount(ctx, c, queueName) == 1
		}, 5*clock.Second, 20*clock.Millisecond)
		now.Advance(24 * clock.Hour)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 10*clock.Second, 20*clock.Millisecond)
	})

	t.Run("ScheduledItemExpiresAfterEnqueue", func(t *testing.T) {
		// verifies that a scheduled item’s expiration timer starts when it is actually enqueued,
		// not when it is first produced
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "2h0m0s",
			RequestedPartitions: 1,
		})

		start := now.Now().UTC()
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items: []*pb.QueueProduceItem{
				{Reference: "scheduled", Bytes: []byte("x"), EnqueueAt: timestamppb.New(start.Add(10 * clock.Minute))},
				{Reference: "later", Bytes: []byte("x"), EnqueueAt: timestamppb.New(start.Add(30 * clock.Minute))},
			},
		}))
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "sacrificial", Bytes: []byte("x")}},
		}))

		// A scheduled item is not in the queue yet, so its expire clock starts at EnqueueAt:
		// the deadlines are EnqueueAt + ExpireTimeout, not produce time + ExpireTimeout.
		var scheduled pb.StorageItemsListResponse
		require.NoError(t, c.StorageScheduledList(ctx, queueName, 0, &scheduled, &querator.ListOptions{Limit: 10}))
		require.Len(t, scheduled.Items, 2)
		assert.WithinDuration(t, start.Add(2*clock.Hour+10*clock.Minute),
			findInStorageList("scheduled", &scheduled).ExpireDeadline.AsTime(), clock.Microsecond)
		assert.WithinDuration(t, start.Add(2*clock.Hour+30*clock.Minute),
			findInStorageList("later", &scheduled).ExpireDeadline.AsTime(), clock.Microsecond)

		// Leasing and completing the sacrificial item arms a lease deadline. The lifecycle run
		// for it, while both scheduled items are still waiting, is what used to forget their
		// expire deadlines and leave the next lifecycle run decades away.
		sacrificial := leaseOne(t, ctx, c, queueName)
		require.Equal(t, "sacrificial", sacrificial.Reference)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      0,
			RequestTimeout: "5s",
			Ids:            []string{sacrificial.Id},
		}))

		now.Advance(clock.Minute + clock.Second)
		waitForLifecycleRun(t, ctx, c, queueName)

		now.Advance(9*clock.Minute - clock.Second)
		untilEnqueued(t, ctx, c, queueName, "scheduled")

		// Enqueueing re-arms the lifecycle at the enqueued item's expire deadline. The poll
		// only waits for the re-armed run to be due within the deadline window; the precise
		// check below allows the microsecond truncation of the PostgreSQL and MongoDB stores.
		require.Eventually(t, func() bool {
			var stats pb.QueueStatsResponse
			if err := c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats); err != nil {
				return false
			}
			if len(stats.LogicalQueues) != 1 || len(stats.LogicalQueues[0].Partitions) != 1 {
				return false
			}
			next, err := clock.ParseDuration(stats.LogicalQueues[0].Partitions[0].NextLifecycleRun)
			return err == nil && next > 0 && next <= 2*clock.Hour
		}, 5*clock.Second, 20*clock.Millisecond)
		assert.WithinDuration(t, start.Add(2*clock.Hour+10*clock.Minute),
			now.Now().Add(nextLifecycleRun(t, ctx, c, queueName)), clock.Microsecond)

		// At produced+2h the scheduled item has not reached its deadline (EnqueueAt+2h), so
		// it is still waiting to be leased, and so is "later", enqueued at +30m.
		now.Advance(110 * clock.Minute)
		var items pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &items, nil))
		require.NotNil(t, findInStorageList("scheduled", &items))
		require.NotNil(t, findInStorageList("later", &items))

		now.Advance(10*clock.Minute + clock.Second)
		require.Eventually(t, func() bool {
			var list pb.StorageItemsListResponse
			if err := c.StorageItemsList(ctx, queueName, 0, &list, nil); err != nil {
				return false
			}
			return findInStorageList("scheduled", &list) == nil &&
				findInStorageList("later", &list) != nil
		}, 10*clock.Second, 20*clock.Millisecond)

		now.Advance(20 * clock.Minute)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 10*clock.Second, 20*clock.Millisecond)
	})

	t.Run("RetryPastDeadlineExpiresAtRetryAt", func(t *testing.T) {
		// verifies that retrying an item does not reset its original expiration deadline
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "10m0s",
			RequestedPartitions: 1,
		})

		start := now.Now().UTC()
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "retried", Bytes: []byte("x")}},
		}))
		leased := leaseOne(t, ctx, c, queueName)
		var leasedList pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &leasedList, nil))
		leasedItem := findInStorageList("retried", &leasedList)
		require.NotNil(t, leasedItem)
		deadline := leasedItem.ExpireDeadline.AsTime()
		assert.WithinDuration(t, start.Add(10*clock.Minute), deadline, clock.Microsecond)

		// A retry for after the deadline keeps the original deadline: a consumer already
		// had this item, so the retry does not restart its expire clock.
		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: 0,
			Items: []*pb.QueueRetryItem{{
				Id:      leased.Id,
				RetryAt: timestamppb.New(start.Add(20 * clock.Minute)),
			}},
		}))

		var scheduled pb.StorageItemsListResponse
		require.NoError(t, c.StorageScheduledList(ctx, queueName, 0, &scheduled, &querator.ListOptions{Limit: 10}))
		require.Len(t, scheduled.Items, 1)
		assert.WithinDuration(t, deadline, scheduled.Items[0].ExpireDeadline.AsTime(), clock.Microsecond)

		// Past the original deadline but before RetryAt, the item is still scheduled: expiry
		// is not checked while it waits.
		now.Advance(11 * clock.Minute)
		require.Eventually(t, func() bool {
			var list pb.StorageItemsListResponse
			if err := c.StorageScheduledList(ctx, queueName, 0, &list, nil); err != nil {
				return false
			}
			return findInStorageList("retried", &list) != nil
		}, 5*clock.Second, 20*clock.Millisecond)
		var items pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &items, nil))
		assert.Nil(t, findInStorageList("retried", &items))

		// At RetryAt it enqueues already expired, so the lifecycle removes it at once and
		// no consumer can lease it.
		now.Advance(9*clock.Minute + clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0 && scheduledCount(ctx, c, queueName) == 0
		}, 10*clock.Second, 20*clock.Millisecond)
	})

	t.Run("RequestsAreServedBetweenPages", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, largePartition)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

		// A produce reaches the queue while the pass reads its first page, and must be served before
		// the second. It adds a full page of items, and the pass still ends at the item that was last when it began.
		var produceErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(clock.Minute + clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			produceErr = c.QueueProduce(ctx, &pb.QueueProduceRequest{
				QueueName:      queueName,
				RequestTimeout: "5s",
				Items:          produceRandomItems(pageSize),
			})
		})
		waitForPageWritten(t, ctx, c, queueName)
		require.NoError(t, produceErr)

		events := spy.Events()
		require.GreaterOrEqual(t, len(events), 3)
		assert.Equal(t, []string{"page:start", "produce", "page:resume"}, events[:3])
		assert.Equal(t, 2, spy.Pages())
		for _, n := range spy.ActionCounts() {
			assert.LessOrEqual(t, n, pageSize)
		}
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition+pageSize), largePartition+pageSize)
	})

	t.Run("LeaseGrantedDuringPassExpires", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, largePartition)
		require.Equal(t, "item-00000", leaseOne(t, ctx, c, queueName).Reference)

		// The expired lease on item-00000 starts a pass. Between its two pages, item-00001 is
		// leased. It sits behind the pass's pivot, so the pass never reads its lease deadline.
		var leased pb.QueueLeaseResponse
		var leaseErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(clock.Minute + clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			leaseErr = c.QueueLease(ctx, &pb.QueueLeaseRequest{
				ClientId:       random.String("client-", 10),
				RequestTimeout: "5s",
				QueueName:      queueName,
				BatchSize:      1,
			}, &leased)
		})
		waitForPageWritten(t, ctx, c, queueName)
		require.NoError(t, leaseErr)
		require.Len(t, leased.Items, 1)
		require.Equal(t, "item-00001", leased.Items[0].Reference)
		require.Equal(t, 2, spy.Pages())
		// The next run is due when item-00001's lease expires, not later.
		require.LessOrEqual(t, nextLifecycleRun(t, ctx, c, queueName), clock.Minute)

		now.Advance(clock.Minute + clock.Second)
		waitForPageWritten(t, ctx, c, queueName)
		assert.Contains(t, leaseUpTo(t, ctx, c, queueName, largePartition), "item-00001")
	})

	t.Run("PauseDuringPassLosesNoWork", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, largePartition)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

		var pauseErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(clock.Minute + clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			pauseErr = d.Service().PauseQueue(ctx, queueName)
		})
		require.NoError(t, pauseErr)

		// While paused, the pass stops after its first page. The stats reply comes from the
		// request loop, which would run the next page first if the pause did not hold it.
		nextLifecycleRun(t, ctx, c, queueName)
		assert.Equal(t, 1, spy.Pages())

		require.NoError(t, d.Service().ResumeQueue(ctx, queueName))
		waitForPageWritten(t, ctx, c, queueName)
		assert.Equal(t, []string{"page:start", "page:resume"}, spy.Events())
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
	})

	// Only storage that outlives the daemon can show what a restart finds.
	if lifetime == outlivesDaemon {
		t.Run("ShutdownDuringPassLosesNoWork", func(t *testing.T) {
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			conf := setup()
			defer tearDown()
			spy := &lifecycleSpy{}
			first := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(conf), Clock: now, WriteTimeout: pageWriteTimeout})
			stopped := false
			defer func() {
				if !stopped {
					first.Shutdown(t)
				}
			}()
			c, ctx := first.MustClient(), first.Context()

			queueName := random.String("queue-", 10)
			createOnePartitionQueue(t, ctx, c, queueName)
			produceInOrder(t, ctx, c, queueName, largePartition)
			require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

			// A pause that reaches the queue during the first page stops the pass after it, so the
			// shutdown lands in the middle of the pass.
			var pauseErr error
			spy.HoldFirstPage()
			defer spy.Release()
			now.Advance(clock.Minute + clock.Second)
			spy.WhileFirstPageHeld(t, ctx, func() {
				pauseErr = first.Service().PauseQueue(ctx, queueName)
			})
			require.NoError(t, pauseErr)
			require.Equal(t, 1, spy.Pages())
			first.Shutdown(t)
			stopped = true

			second := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: conf, Clock: now, WriteTimeout: pageWriteTimeout})
			defer second.Shutdown(t)
			c, ctx = second.MustClient(), second.Context()

			// The restarted queue loads on its first request, and its first lifecycle run waits for
			// the clock to move.
			nextLifecycleRun(t, ctx, c, queueName)
			now.Advance(clock.Millisecond)
			assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
		})
	}

	t.Run("ReloadDuringPassStartsAgain", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, largePartition)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

		var reloadErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(clock.Minute + clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			reloadErr = c.QueueReload(ctx, &pb.QueueReloadRequest{QueueName: queueName})
		})
		waitForPageWritten(t, ctx, c, queueName)
		require.NoError(t, reloadErr)

		// The reload ends the pass after its first page, and the next page starts at the first item.
		events := spy.Events()
		require.GreaterOrEqual(t, len(events), 2)
		assert.Equal(t, []string{"page:start", "page:start"}, events[:2])
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
	})

	t.Run("FailingScanBacksOff", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "leased", Bytes: []byte("x")}},
		}))
		require.Equal(t, "leased", leaseOne(t, ctx, c, queueName).Reference)

		// Every scan fails while Stats keeps working, so each run recovers the partition and
		// fails again. The wait between runs grows to the 5s cap.
		spy.FailScans()
		now.Advance(clock.Minute + clock.Second)
		var waits []clock.Duration
		for range 7 {
			waitForPageWritten(t, ctx, c, queueName)
			waits = append(waits, nextLifecycleRun(t, ctx, c, queueName))
			if len(waits) < 7 {
				now.Advance(waits[len(waits)-1])
			}
		}
		for i := 1; i < len(waits); i++ {
			assert.GreaterOrEqual(t, waits[i], waits[i-1])
		}
		assert.Greater(t, waits[len(waits)-1], 3*clock.Second)
		assert.LessOrEqual(t, waits[len(waits)-1], 5*clock.Second)

		// The first scan that works gives the lease back and the waits return to normal. Scans
		// stop failing before the clock reaches the next run, so that run is the one that works.
		spy.StopFailingScans()
		now.Advance(waits[len(waits)-1])
		waitForPageWritten(t, ctx, c, queueName)
		assert.Eventually(t, func() bool {
			return isUnLeased(ctx, c, queueName, "leased")
		}, 5*clock.Second, 20*clock.Millisecond)
		assert.Greater(t, nextLifecycleRun(t, ctx, c, queueName), clock.Hour)
	})

	t.Run("RecoveryOnlyServesLiveLeaseRequests", func(t *testing.T) {
		const shortTimeout = 10 * clock.Second

		now := clock.NewProvider()
		now.Freeze(clock.Now().UTC())
		defer now.UnFreeze()
		var spy lifecycleSpy
		conf := spy.Wrap(setup())
		defer tearDown()
		d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: conf, Clock: now})
		defer d.Shutdown(t)
		c, ctx := d.MustClient(), d.Context()
		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, 3)

		spy.FailScans()
		now.Advance(clock.Millisecond)
		waitForLifecycleRun(t, ctx, c, queueName)
		require.Equal(t, int32(1), partitionStats(t, ctx, c, queueName).Failures)
		spy.StopFailingScans()
		spy.HoldFirstPage()
		defer spy.Release()

		lease := func(ctx context.Context, timeout string, res *pb.QueueLeaseResponse) error {
			return c.QueueLease(ctx, &pb.QueueLeaseRequest{
				QueueName: queueName, ClientId: random.String("client-", 10),
				BatchSize: 1, RequestTimeout: timeout,
			}, res)
		}
		callCtx, stop := context.WithTimeout(ctx, 5*clock.Second)
		defer stop()
		cancelCtx, cancel := context.WithCancel(callCtx)
		defer cancel()
		var expiredErr, cancelledErr, liveErr error
		var live pb.QueueLeaseResponse
		duringCalls(stop, func() {
			require.NoError(t, untilLeaseClientWaiting(t, c, queueName, 3))
			cancel()
			// Wait for the server to observe the cancellation before recovery.
			require.Eventually(t, func() bool {
				var stats pb.QueueStatsResponse
				return c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats) == nil &&
					stats.LogicalQueues[0].InFlight == 2
			}, 3*clock.Second, 10*clock.Millisecond)

			retryIn := nextLifecycleRun(t, ctx, c, queueName) + clock.Millisecond
			now.Advance(retryIn)
			spy.WaitForFirstPage(t, ctx)
			// Reach the short request's deadline while recovery holds the queue loop.
			now.Advance(shortTimeout - retryIn)
			spy.Release()
		}, func() {
			expiredErr = lease(callCtx, shortTimeout.String(), &pb.QueueLeaseResponse{})
		}, func() {
			cancelledErr = lease(cancelCtx, "1m", &pb.QueueLeaseResponse{})
		}, func() {
			liveErr = lease(callCtx, "1m", &live)
		})

		require.ErrorContains(t, cancelledErr, "context canceled")
		require.NoError(t, liveErr)
		require.Len(t, live.Items, 1)
		assert.Equal(t, "item-00000", live.Items[0].Reference)
		assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 1}, storagePartitionLeaseCounts(t, ctx, c, queueName, 0))
		var failure duh.Error
		require.ErrorAs(t, expiredErr, &failure)
		assert.Equal(t, duh.CodeRetryRequest, failure.Code())
		assert.Equal(t, querator.MsgRequestTimeout, failure.Message())
	})

	t.Run("CompleteIsServedBetweenPages", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceInOrder(t, ctx, c, queueName, largePartition)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)

		// The lease on "held" outlives the leases that start the pass, so it can be completed
		// while the pass is between its two pages.
		now.Advance(10 * clock.Second)
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "held", Bytes: []byte("x")}},
		}))
		held := leaseOne(t, ctx, c, queueName)
		require.Equal(t, "held", held.Reference)

		var completeErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(55 * clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			completeErr = c.QueueComplete(ctx, &pb.QueueCompleteRequest{
				QueueName:      queueName,
				RequestTimeout: "5s",
				Ids:            []string{held.Id},
			})
		})
		waitForPageWritten(t, ctx, c, queueName)
		require.NoError(t, completeErr)

		events := spy.Events()
		require.GreaterOrEqual(t, len(events), 3)
		assert.Equal(t, []string{"page:start", "complete", "page:resume"}, events[:3])
		assert.Equal(t, int32(largePartition), partitionTotal(t, ctx, c, queueName))
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
	})

	t.Run("RetryDuringPassIsNotMissed", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "10m0s",
			RequestedPartitions: 1,
		})

		// "retried" expires a second before the page of items produced after it. A retry moves
		// it to the tail, behind that page, so the pass below reaches it on its second page.
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "retried", Bytes: []byte("x")}},
		}))
		now.Advance(clock.Second)
		produceInOrder(t, ctx, c, queueName, pageSize)
		first := leaseOne(t, ctx, c, queueName)
		require.Equal(t, "retried", first.Reference)
		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Items:     []*pb.QueueRetryItem{{Id: first.Id}},
		}))
		leased := leaseUpTo(t, ctx, c, queueName, pageSize)
		require.Len(t, leased, pageSize)
		require.NotContains(t, leased, "retried")

		now.Advance(10 * clock.Second)
		second := leaseOne(t, ctx, c, queueName)
		require.Equal(t, "retried", second.Reference)

		// The expired leases on the page start a pass. Between its pages "retried" is retried
		// again, which moves it past the item the pass ends at, so the pass never reads it.
		var retryErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(55 * clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			retryErr = c.QueueRetry(ctx, &pb.QueueRetryRequest{
				QueueName: queueName,
				Items:     []*pb.QueueRetryItem{{Id: second.Id}},
			})
		})
		waitForPageWritten(t, ctx, c, queueName)
		require.NoError(t, retryErr)

		events := spy.Events()
		require.GreaterOrEqual(t, len(events), 3)
		assert.Equal(t, []string{"page:start", "retry", "page:resume"}, events[:3])

		// "retried" is removed when its own expire deadline arrives, before the page's.
		now.Advance(8*clock.Minute + 54*clock.Second)
		assert.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == pageSize
		}, 5*clock.Second, 20*clock.Millisecond)
	})

	t.Run("PauseDuringScheduledPassLosesNoWork", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{watchScheduled: true}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceScheduled(t, ctx, c, queueName, largePartition, now.Now().Add(clock.Minute))

		var pauseErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(clock.Minute + clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			pauseErr = d.Service().PauseQueue(ctx, queueName)
		})
		require.NoError(t, pauseErr)

		// While paused, the scheduled pass stops after its first page. The stats reply comes from
		// the request loop, which would run the next page first if the pause did not hold it.
		nextLifecycleRun(t, ctx, c, queueName)
		assert.Equal(t, 1, spy.Pages())

		require.NoError(t, d.Service().ResumeQueue(ctx, queueName))
		require.Eventually(t, func() bool {
			return scheduledCount(ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)
		assert.Equal(t, []string{"page:start", "page:resume"}, spy.Events())
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
	})

	t.Run("ReloadDuringScheduledPassStartsAgain", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{watchScheduled: true}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)
		produceScheduled(t, ctx, c, queueName, largePartition, now.Now().Add(clock.Minute))

		var reloadErr error
		spy.HoldFirstPage()
		defer spy.Release()
		now.Advance(clock.Minute + clock.Second)
		spy.WhileFirstPageHeld(t, ctx, func() {
			reloadErr = c.QueueReload(ctx, &pb.QueueReloadRequest{QueueName: queueName})
		})
		require.NoError(t, reloadErr)
		require.Eventually(t, func() bool {
			return scheduledCount(ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)

		// The reload ends the scheduled pass after its first page, and the next page starts at
		// the first item.
		events := spy.Events()
		require.GreaterOrEqual(t, len(events), 2)
		assert.Equal(t, []string{"page:start", "page:start"}, events[:2])
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, largePartition), largePartition)
	})

	t.Run("LargePayloadsAreRequeued", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		createOnePartitionQueue(t, ctx, c, queueName)

		// BadgerDB keeps a value under 1 MiB in the transaction that writes it, and one
		// transaction holds about 10 MiB, so 16 of these do not fit in one write.
		const count, perRequest, payload = 16, 4, 1_000_000
		for done := 0; done < count; done += perRequest {
			items := make([]*pb.QueueProduceItem, perRequest)
			for i := range items {
				items[i] = &pb.QueueProduceItem{
					Reference: fmt.Sprintf("item-%05d", done+i),
					Bytes:     []byte(strings.Repeat("x", payload)),
				}
			}
			require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
				QueueName:      queueName,
				RequestTimeout: "5s",
				Items:          items,
			}))
		}
		require.Len(t, leaseUpTo(t, ctx, c, queueName, count), count)

		now.Advance(clock.Minute + clock.Second)
		waitForPageWritten(t, ctx, c, queueName)
		assert.Len(t, leaseUpTo(t, ctx, c, queueName, count), count)
	})

	t.Run("DeadLetterWriteFailingPartwayMovesEachItemOnce", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: pageWriteTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		const count = 10
		produceInOrder(t, ctx, c, queueName, count)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, count), count)

		// The first move stores item-00000 in the dead letter queue, says so, and then fails. The
		// source deletes only item-00000, so a consumer that completes it before the next pass does
		// not see it moved again.
		spy.FailNextDeadLetterWriteAfterFirstItem()
		now.Advance(clock.Minute + clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == count-1
		}, 5*clock.Second, 20*clock.Millisecond)
		assert.Equal(t, int32(1), partitionTotal(t, ctx, c, dlqName))

		moved := leaseOne(t, ctx, c, dlqName)
		require.Equal(t, "item-00000", moved.Reference)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      dlqName,
			RequestTimeout: "5s",
			Ids:            []string{moved.Id},
		}))

		now.Advance(10 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)

		var list pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, dlqName, 0, &list, &querator.ListOptions{Limit: 2 * count}))
		references := make([]string, 0, len(list.Items))
		for _, item := range list.Items {
			references = append(references, item.Reference)
		}
		assert.ElementsMatch(t, []string{
			"item-00001", "item-00002", "item-00003", "item-00004",
			"item-00005", "item-00006", "item-00007", "item-00008", "item-00009",
		}, references)
	})

	t.Run("DeadLetterWriteOutlastingSourceWaitStoresItemOnce", func(t *testing.T) {
		const writeTimeout = 500 * clock.Millisecond
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: writeTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceInOrder(t, ctx, c, queueName, 1)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)

		// The dead letter queue's write of the move is held until the source has stopped waiting
		// for it, and then stores the item. The source still holds the item at that point.
		spy.HoldNextProducePastDeadline()
		now.Advance(clock.Minute + clock.Second)
		spy.WaitForProduceHeld(t, ctx)
		clock.Sleep(writeTimeout + requestSettle)
		spy.ReleaseProduce()
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, dlqName) == 1
		}, 5*clock.Second, 20*clock.Millisecond)

		moved := leaseOne(t, ctx, c, dlqName)
		require.Equal(t, "item-00000", moved.Reference)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      dlqName,
			RequestTimeout: "5s",
			Ids:            []string{moved.Id},
		}))

		now.Advance(10 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)
		clock.Sleep(requestSettle)
		assert.Equal(t, int32(0), partitionTotal(t, ctx, c, dlqName))
	})

	t.Run("AnsweredMoveSettlesBeforeSourceScansAgain", func(t *testing.T) {
		const writeTimeout = 500 * clock.Millisecond
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: writeTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceInOrder(t, ctx, c, queueName, 1)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)

		spy.HoldNextProducePastDeadline()
		now.Advance(clock.Minute + clock.Second)
		spy.WaitForProduceHeld(t, ctx)
		clock.Sleep(writeTimeout + requestSettle)

		// The source is paused, so the answer waits until its next pass, and the consumer has
		// completed the stored copy by then. That pass must delete the item from the source before
		// it scans, or the scan finds the item dead again and moves it a second time.
		require.NoError(t, d.Service().PauseQueue(ctx, queueName))
		spy.ReleaseProduce()
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, dlqName) == 1
		}, 5*clock.Second, 20*clock.Millisecond)
		moved := leaseOne(t, ctx, c, dlqName)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      dlqName,
			RequestTimeout: "5s",
			Ids:            []string{moved.Id},
		}))

		// The answer set the source's next run to now while it was paused. A millisecond is far
		// shorter than the lifecycle back-off, so only that answer makes the run due on resume.
		require.NoError(t, d.Service().ResumeQueue(ctx, queueName))
		now.Advance(clock.Millisecond)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)
		clock.Sleep(requestSettle)
		assert.Equal(t, int32(0), partitionTotal(t, ctx, c, dlqName))
	})

	t.Run("FailedSourceDeleteAfterMoveSendsNoSecondCopy", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceInOrder(t, ctx, c, queueName, 1)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)

		// The dead letter queue stores the item, but the source fails to delete it, so the source
		// still holds the item while a consumer completes the stored copy. A later pass must retry
		// the delete, not move the item again.
		spy.FailNextItemDelete()
		now.Advance(clock.Minute + clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, dlqName) == 1
		}, 5*clock.Second, 20*clock.Millisecond)
		moved := leaseOne(t, ctx, c, dlqName)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      dlqName,
			RequestTimeout: "5s",
			Ids:            []string{moved.Id},
		}))

		now.Advance(10 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)
		clock.Sleep(requestSettle)
		assert.Equal(t, int32(0), partitionTotal(t, ctx, c, dlqName))
	})

	t.Run("FailedSourceDeleteAfterLateAnswerSendsNoSecondCopy", func(t *testing.T) {
		const writeTimeout = 200 * clock.Millisecond
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: writeTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceInOrder(t, ctx, c, queueName, 1)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)

		// The dead letter queue answers after the source stopped waiting, and the source then fails
		// to delete the stored item. A consumer completes the stored copy, so a later pass must retry
		// the delete, not move the item again.
		spy.HoldNextProducePastDeadline()
		now.Advance(clock.Minute + clock.Second)
		spy.WaitForProduceHeld(t, ctx)
		clock.Sleep(writeTimeout + requestSettle)
		spy.FailNextItemDelete()
		spy.ReleaseProduce()
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, dlqName) == 1
		}, 5*clock.Second, 20*clock.Millisecond)
		clock.Sleep(requestSettle)
		moved := leaseOne(t, ctx, c, dlqName)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      dlqName,
			RequestTimeout: "5s",
			Ids:            []string{moved.Id},
		}))

		now.Advance(10 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)
		clock.Sleep(requestSettle)
		assert.Equal(t, int32(0), partitionTotal(t, ctx, c, dlqName))
	})

	t.Run("SourceShutsDownWithMoveUnanswered", func(t *testing.T) {
		const writeTimeout = 200 * clock.Millisecond
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		d := newDaemon(t, 10*clock.Second, svc.Config{StorageConfig: setup(), Clock: now, WriteTimeout: writeTimeout})
		defer tearDown()
		c, ctx := d.MustClient(), d.Context()

		// Queues shut down in name order, so the source shuts down while the paused dead letter
		// queue still holds the move unanswered.
		queueName := random.String("a-queue-", 10)
		dlqName := random.String("z-dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceInOrder(t, ctx, c, queueName, 1)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)
		require.NoError(t, d.Service().PauseQueue(ctx, dlqName))

		now.Advance(clock.Minute + clock.Second)
		require.Eventually(t, func() bool {
			var stats pb.QueueStatsResponse
			if err := c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: dlqName}, &stats); err != nil {
				return false
			}
			return len(stats.LogicalQueues) == 1 && stats.LogicalQueues[0].ProduceWaiting == 1
		}, 5*clock.Second, 20*clock.Millisecond)
		clock.Sleep(writeTimeout + requestSettle)

		d.Shutdown(t)
	})

	t.Run("DeadLetterWriteFailingAfterSourceWaitMovesEachItemOnce", func(t *testing.T) {
		const writeTimeout = 500 * clock.Millisecond
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: writeTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		const count = 2
		produceInOrder(t, ctx, c, queueName, count)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, count), count)

		// The move's write is held until the source has stopped waiting for it, then stores only
		// item-00000 and fails. The source deletes item-00000 alone when the answer arrives.
		spy.HoldNextProducePastDeadline()
		spy.FailNextDeadLetterWriteAfterFirstItem()
		now.Advance(clock.Minute + clock.Second)
		spy.WaitForProduceHeld(t, ctx)
		clock.Sleep(writeTimeout + requestSettle)
		spy.ReleaseProduce()
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == count-1
		}, 5*clock.Second, 20*clock.Millisecond)
		assert.Equal(t, int32(1), partitionTotal(t, ctx, c, dlqName))

		moved := leaseOne(t, ctx, c, dlqName)
		require.Equal(t, "item-00000", moved.Reference)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      dlqName,
			RequestTimeout: "5s",
			Ids:            []string{moved.Id},
		}))

		now.Advance(10 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 0
		}, 5*clock.Second, 20*clock.Millisecond)

		var list pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(ctx, dlqName, 0, &list, &querator.ListOptions{Limit: 2 * count}))
		references := make([]string, 0, len(list.Items))
		for _, item := range list.Items {
			references = append(references, item.Reference)
		}
		assert.Equal(t, []string{"item-00001"}, references)
	})

	t.Run("SourceServesRequestsWhileDeadLetterMoveIsUnanswered", func(t *testing.T) {
		const writeTimeout = 500 * clock.Millisecond
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		spy := &lifecycleSpy{}
		d := newDaemon(t, 60*clock.Second, svc.Config{StorageConfig: spy.Wrap(setup()), Clock: now, WriteTimeout: writeTimeout})
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		c, ctx := d.MustClient(), d.Context()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "1m0s",
			ExpireTimeout:       "24h0m0s",
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceInOrder(t, ctx, c, queueName, 1)
		require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)

		spy.HoldNextProducePastDeadline()
		now.Advance(clock.Minute + clock.Second)
		spy.WaitForProduceHeld(t, ctx)
		clock.Sleep(writeTimeout + requestSettle)

		// The dead letter queue has not answered the move, and the source still answers its own
		// clients well before the held write could end. A lease is left out because a leased item
		// at MaxAttempts is itself moved on the next pass.
		served, cancel := context.WithTimeout(ctx, 2*clock.Second)
		defer cancel()
		require.NoError(t, c.QueueProduce(served, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Reference: "live", Bytes: []byte("x")}},
		}))
		var list pb.StorageItemsListResponse
		require.NoError(t, c.StorageItemsList(served, queueName, 0, &list, nil))
		require.Len(t, list.Items, 2)

		spy.ReleaseProduce()
		require.Eventually(t, func() bool {
			return partitionTotal(t, ctx, c, queueName) == 1
		}, 5*clock.Second, 20*clock.Millisecond)
		assert.Equal(t, int32(1), partitionTotal(t, ctx, c, dlqName))
	})

	// A restart on the same storage shows what the source kept, so only backends whose storage
	// outlives the daemon run it.
	if lifetime == outlivesDaemon {
		t.Run("DeadLetterMoveUnansweredAtShutdownStaysInSource", func(t *testing.T) {
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			conf := setup()
			defer tearDown()
			queueName := random.String("queue-", 10)
			dlqName := random.String("dlq-", 10)

			first := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: conf, Clock: now, WriteTimeout: 200 * clock.Millisecond})
			stopped := false
			defer func() {
				if !stopped {
					first.Shutdown(t)
				}
			}()
			c, ctx := first.MustClient(), first.Context()
			createOnePartitionQueue(t, ctx, c, dlqName)
			createQueueAndWait(t, ctx, c, &pb.QueueInfo{
				QueueName:           queueName,
				LeaseTimeout:        "1m0s",
				ExpireTimeout:       "24h0m0s",
				MaxAttempts:         1,
				DeadQueue:           dlqName,
				RequestedPartitions: 1,
			})
			produceInOrder(t, ctx, c, queueName, 1)
			require.Len(t, leaseUpTo(t, ctx, c, queueName, 1), 1)

			// The move waits in the paused dead letter queue after the source stops waiting for it,
			// and the daemon shuts down before the dead letter queue answers.
			require.NoError(t, first.Service().PauseQueue(ctx, dlqName))
			now.Advance(2 * clock.Minute)
			waitForLifecycleRun(t, ctx, c, queueName)
			first.Shutdown(t)
			stopped = true

			second := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: conf, Clock: now})
			defer second.Shutdown(t)
			c, ctx = second.MustClient(), second.Context()

			assert.Equal(t, int32(0), partitionTotal(t, ctx, c, dlqName))
			require.Eventually(t, func() bool {
				now.Advance(clock.Second)
				return partitionTotal(t, ctx, c, queueName) == 0
			}, 10*clock.Second, 50*clock.Millisecond)

			var list pb.StorageItemsListResponse
			require.NoError(t, c.StorageItemsList(ctx, dlqName, 0, &list, nil))
			require.Len(t, list.Items, 1)
			assert.Equal(t, "item-00000", list.Items[0].Reference)
		})

		t.Run("RepeatedCompleteAfterRestartPreservesNewLease", func(t *testing.T) {
			conf := setup()
			defer tearDown()
			queueName := random.String("queue-", 10)
			const restarts = 2
			var oldestID string
			var completedIDs []string

			now := clock.NewProvider()
			now.Freeze(clock.Now().UTC())
			defer now.UnFreeze()

			run := func(start int) {
				d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: conf, Clock: now})
				defer d.Shutdown(t)
				c, ctx := d.MustClient(), d.Context()
				complete := func(id string) error {
					return c.QueueComplete(ctx, &pb.QueueCompleteRequest{
						QueueName: queueName, RequestTimeout: "3s", Ids: []string{id},
					})
				}

				// Leave the same older lease as the largest stored ID at every restart.
				if start == 0 {
					createOnePartitionQueue(t, ctx, c, queueName)
					produceOne(t, ctx, c, queueName, &pb.QueueProduceItem{Reference: "oldest"})
					oldestID = leaseOne(t, ctx, c, queueName).Id
				}

				ref := fmt.Sprintf("item-%d", start)
				produceOne(t, ctx, c, queueName, &pb.QueueProduceItem{Reference: ref})
				fresh := leaseOne(t, ctx, c, queueName)
				require.Equal(t, ref, fresh.Reference)

				for _, id := range completedIDs {
					assert.NotEqual(t, id, fresh.Id)
					var failure duh.Error
					require.ErrorAs(t, complete(id), &failure)
					assert.Equal(t, 400, failure.Code())
					assert.Contains(t, failure.Message(), "does not exist")
				}
				require.NoError(t, complete(fresh.Id))
				completedIDs = append(completedIDs, fresh.Id)
				if start == restarts {
					require.NoError(t, complete(oldestID))
				}
			}
			run(0)

			// Both restarts must generate IDs newer than the stored lease despite the clock rollback.
			now.Freeze(now.Now().Add(-clock.Second))
			for start := 1; start <= restarts; start++ {
				run(start)
			}
		})

		t.Run("ProduceAfterRestartStaysBehindWaitingItems", func(t *testing.T) {
			// checks that FIFO order survives daemon restarts
			now := clock.NewProvider()
			now.Freeze(clock.Now())
			defer now.UnFreeze()

			conf := setup()
			defer tearDown()

			queueName := random.String("queue-", 10)
			const restarts = 10

			// Starts a daemon against persistent storage (conf), with a frozen clock, and creates a one-partition queue.
			d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: conf, Clock: now})
			stopped := false
			defer func() {
				if !stopped {
					d.Shutdown(t)
				}
			}()
			c, ctx := d.MustClient(), d.Context()
			createOnePartitionQueue(t, ctx, c, queueName)

			produce := func(ref string) {
				require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
					QueueName:      queueName,
					RequestTimeout: "5s",
					Items:          []*pb.QueueProduceItem{{Reference: ref, Bytes: []byte("x")}},
				}))
			}

			// produce items, each time shut the daemon down, and start a fresh daemon on the same storage.
			// Nothing is leased meanwhile, so all items sit waiting in the queue across the restarts.
			for i := 0; i < restarts; i++ {
				produce(fmt.Sprintf("item-%02d", i))
				d.Shutdown(t)
				stopped = true
				d = newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: conf, Clock: now})
				stopped = false
				c, ctx = d.MustClient(), d.Context()
			}
			// After the final restart, produce one more item, item-10
			produce(fmt.Sprintf("item-%02d", restarts))

			// leases all items in one batch and assert the lease returns them in exact produce order
			var lease pb.QueueLeaseResponse
			require.NoError(t, c.QueueLease(ctx, &pb.QueueLeaseRequest{
				ClientId:       random.String("client-", 10),
				RequestTimeout: "5s",
				QueueName:      queueName,
				BatchSize:      restarts + 1,
			}, &lease))
			require.Len(t, lease.Items, restarts+1)
			for i, item := range lease.Items {
				assert.Equal(t, fmt.Sprintf("item-%02d", i), item.Reference)
			}
		})
	}
}

// produceInOrder produces count items named item-00000, item-00001 and so on, in that order.
func produceInOrder(t *testing.T, ctx context.Context, c *querator.Client, queueName string, count int) {
	t.Helper()
	for done := 0; done < count; done += pageSize {
		items := make([]*pb.QueueProduceItem, min(pageSize, count-done))
		for i := range items {
			items[i] = &pb.QueueProduceItem{
				Reference: fmt.Sprintf("item-%05d", done+i),
				Bytes:     []byte("x"),
			}
		}
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          items,
		}))
	}
}

// produceScheduled produces count items named item-00000, item-00001 and so on, each to be
// enqueued at enqueueAt.
func produceScheduled(t *testing.T, ctx context.Context, c *querator.Client, queueName string, count int, enqueueAt clock.Time) {
	t.Helper()
	for done := 0; done < count; done += pageSize {
		items := make([]*pb.QueueProduceItem, min(pageSize, count-done))
		for i := range items {
			items[i] = &pb.QueueProduceItem{
				Reference: fmt.Sprintf("item-%05d", done+i),
				Bytes:     []byte("x"),
				EnqueueAt: timestamppb.New(enqueueAt),
			}
		}
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          items,
		}))
	}
}

// scheduledCount returns how many scheduled items wait in the queue's only partition. It takes
// no t and returns -1 on any error so it can be polled from require.Eventually.
func scheduledCount(ctx context.Context, c *querator.Client, queueName string) int32 {
	var stats pb.QueueStatsResponse
	if err := c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats); err != nil {
		return -1
	}
	if len(stats.LogicalQueues) != 1 || len(stats.LogicalQueues[0].Partitions) != 1 {
		return -1
	}
	return stats.LogicalQueues[0].Partitions[0].Scheduled
}

// leaseUpTo leases until it holds want items or a lease request comes back empty, and returns
// the references it leased.
func leaseUpTo(t *testing.T, ctx context.Context, c *querator.Client, queueName string, want int) []string {
	t.Helper()
	var leased []string
	for range want {
		if len(leased) >= want {
			return leased
		}
		var resp pb.QueueLeaseResponse
		err := c.QueueLease(ctx, &pb.QueueLeaseRequest{
			ClientId:       random.String("client-", 10),
			RequestTimeout: "2s",
			QueueName:      queueName,
			BatchSize:      int32(min(pageSize, want-len(leased))),
		}, &resp)
		if err != nil && strings.Contains(err.Error(), "no items are in the queue") {
			return leased
		}
		require.NoError(t, err)
		if len(resp.Items) == 0 {
			return leased
		}
		for _, item := range resp.Items {
			leased = append(leased, item.Reference)
		}
	}
	return leased
}

func partitionTotal(t *testing.T, ctx context.Context, c *querator.Client, queueName string) int32 {
	t.Helper()
	var stats pb.QueueStatsResponse
	require.NoError(t, c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats))
	require.Len(t, stats.LogicalQueues, 1)
	require.Len(t, stats.LogicalQueues[0].Partitions, 1)
	return stats.LogicalQueues[0].Partitions[0].Total
}
