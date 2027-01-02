package service_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/duh-rpc/duh-go"
	"github.com/duh-rpc/duh-go/retry"
	"github.com/jackc/pgx/v5"
	"github.com/kapetan-io/querator"
	"github.com/kapetan-io/querator/internal/store"
	pb "github.com/kapetan-io/querator/proto"
	svc "github.com/kapetan-io/querator/service"
	"github.com/kapetan-io/tackle/clock"
	"github.com/kapetan-io/tackle/random"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	mongoopts "go.mongodb.org/mongo-driver/mongo/options"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestLeaseCounts(t *testing.T) {
	badgerdb := badgerTestSetup{Dir: t.TempDir()}
	postgres := postgresTestSetup{}
	mongo := mongoTestSetup{}

	for _, tc := range []struct {
		Setup    NewStorageFunc
		TearDown func()
		Name     string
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
		},
		{
			Name: "PostgreSQL",
			Setup: func() store.Config {
				return postgres.Setup(store.PostgresConfig{})
			},
			TearDown: func() {
				postgres.Teardown()
			},
		},
		{
			Name: "MongoDB",
			Setup: func() store.Config {
				return mongo.Setup(store.MongoConfig{})
			},
			TearDown: func() {
				mongo.Teardown()
			},
		},
	} {
		t.Run(tc.Name, func(t *testing.T) {
			testLeaseCounts(t, tc.Setup, tc.TearDown)
		})
	}
}

func testLeaseCounts(t *testing.T, setup NewStorageFunc, tearDown func()) {
	defer goleak.VerifyNone(t, goleakOptions...)

	t.Run("Complete", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 3)
		lease := leaseItems(t, ctx, c, queueName, 3)
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 3}, partitionLeaseCounts(t, ctx, c, queueName))

		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            querator.CollectIDs(lease.Items),
		}))
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("CompleteSome", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 5)
		lease := leaseItems(t, ctx, c, queueName, 3)

		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            querator.CollectIDs(lease.Items[:2]),
		}))
		assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 1}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("CompleteRefusedPartway", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 3)
		lease := leaseItems(t, ctx, c, queueName, 2)

		// The second ID is an item that was never leased, so storage refuses the request
		// there. Whatever storage applied before the refusal, the counts follow storage.
		err := c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            []string{lease.Items[0].Id, unleasedItemID(t, ctx, c, queueName)},
		})
		var e duh.Error
		require.True(t, errors.As(err, &e))
		assert.Equal(t, duh.CodeBadRequest, e.Code())
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("Retry", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 3)
		lease := leaseItems(t, ctx, c, queueName, 3)

		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{
				{Id: lease.Items[0].Id},
				{Id: lease.Items[1].Id},
				{Id: lease.Items[2].Id},
			},
		}))
		assert.Equal(t, leaseCounts{UnLeased: 3, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("RetryDead", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 2)
		lease := leaseItems(t, ctx, c, queueName, 2)

		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{
				{Id: lease.Items[0].Id, Dead: true},
				{Id: lease.Items[1].Id, Dead: true},
			},
		}))
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("RetryScheduled", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 2)
		lease := leaseItems(t, ctx, c, queueName, 2)

		// A scheduled item is not waiting to be leased until it is due, so it leaves the
		// leased count without joining the unleased count.
		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{
				{Id: lease.Items[0].Id, RetryAt: timestamppb.New(clock.Now().UTC().Add(clock.Hour))},
				{Id: lease.Items[1].Id},
			},
		}))
		assert.Equal(t, leaseCounts{UnLeased: 1, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("ScheduledRetryLeasedAndCompleted", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{Clock: now}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 1)
		lease := leaseItems(t, ctx, c, queueName, 1)
		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{
				{Id: lease.Items[0].Id, RetryAt: timestamppb.New(now.Now().UTC().Add(clock.Minute))},
			},
		}))

		now.Advance(2 * clock.Minute)
		require.NoError(t, retry.On(ctx, RetryTenTimes, func(ctx context.Context, i int) error {
			if waiting := storagePartitionLeaseCounts(t, ctx, c, queueName, 0).UnLeased; waiting != 1 {
				return fmt.Errorf("storage has %d items waiting, want the retried item", waiting)
			}
			return nil
		}))

		// Storage has returned the scheduled retry to the queue. Wait for the logical
		// partition's unleased count to reflect that transition before leasing it again.
		require.Eventually(t, func() bool {
			return partitionLeaseCounts(t, ctx, c, queueName) == leaseCounts{UnLeased: 1, TotalLeased: 0}
		}, 5*clock.Second, 50*clock.Millisecond)
		lease = leaseItems(t, ctx, c, queueName, 1)
		assert.Equal(t, int32(1), partitionLeaseCounts(t, ctx, c, queueName).TotalLeased)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            querator.CollectIDs(lease.Items),
		}))
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("RetryRefusedPartway", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 3)
		lease := leaseItems(t, ctx, c, queueName, 2)

		err := c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{
				{Id: lease.Items[0].Id},
				{Id: unleasedItemID(t, ctx, c, queueName)},
			},
		})
		var e duh.Error
		require.True(t, errors.As(err, &e))
		assert.Equal(t, duh.CodeBadRequest, e.Code())
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("LeaseExpires", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{Clock: now}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: "300ms"})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 3)
		leaseItems(t, ctx, c, queueName, 3)
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 3}, partitionLeaseCounts(t, ctx, c, queueName))

		now.Advance(2 * clock.Second)
		require.NoError(t, retry.On(ctx, RetryTenTimes, func(ctx context.Context, i int) error {
			if leased := storagePartitionLeaseCounts(t, ctx, c, queueName, 0).TotalLeased; leased != 0 {
				return fmt.Errorf("storage still has %d leased items", leased)
			}
			return nil
		}))
		assert.Equal(t, leaseCounts{UnLeased: 3, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("RetryDeadScheduledAndImmediate", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 4)
		lease := leaseItems(t, ctx, c, queueName, 3)

		// Only the immediate retry goes back to waiting; the dead item leaves the partition
		// and the scheduled item is not waiting until it is due.
		require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
			QueueName: queueName,
			Partition: lease.Partition,
			Items: []*pb.QueueRetryItem{
				{Id: lease.Items[0].Id, Dead: true},
				{Id: lease.Items[1].Id, RetryAt: timestamppb.New(clock.Now().UTC().Add(clock.Hour))},
				{Id: lease.Items[2].Id},
			},
		}))
		assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("CompleteConcurrentWithOneRefused", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 6)
		lease := leaseItems(t, ctx, c, queueName, 5)
		unleased := unleasedItemID(t, ctx, c, queueName)

		// Concurrent requests open extra connections, some of which never carry a request.
		// The server's shutdown waits 5s on such a connection unless the client closes it.
		conf := querator.WithNoTLS(d.d.Listener.Addr().String())
		defer conf.Client.CloseIdleConnections()
		concurrent, err := querator.NewClient(conf)
		require.NoError(t, err)

		// Requests sent together may land in one complete batch; the refused request must not
		// change what the others count.
		requests := [][]string{
			{lease.Items[0].Id},
			{lease.Items[1].Id},
			{lease.Items[2].Id},
			{lease.Items[3].Id},
			{lease.Items[4].Id, unleased},
		}
		errs := make([]error, len(requests))
		var wg sync.WaitGroup
		for i, ids := range requests {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = concurrent.QueueComplete(ctx, &pb.QueueCompleteRequest{
					QueueName:      queueName,
					Partition:      lease.Partition,
					RequestTimeout: "5s",
					Ids:            ids,
				})
			}()
		}
		wg.Wait()
		for _, err := range errs[:4] {
			require.NoError(t, err)
		}
		var e duh.Error
		require.True(t, errors.As(errs[4], &e))
		assert.Equal(t, duh.CodeBadRequest, e.Code())
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("LeaseExpiresAfterSomeCompleted", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{Clock: now}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: "300ms"})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		produceItems(t, ctx, c, queueName, 4)
		lease := leaseItems(t, ctx, c, queueName, 3)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            []string{lease.Items[0].Id},
		}))

		now.Advance(2 * clock.Second)
		require.NoError(t, retry.On(ctx, RetryTenTimes, func(ctx context.Context, i int) error {
			if leased := storagePartitionLeaseCounts(t, ctx, c, queueName, 0).TotalLeased; leased != 0 {
				return fmt.Errorf("storage still has %d leased items", leased)
			}
			return nil
		}))
		assert.Equal(t, leaseCounts{UnLeased: 3, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))

		lease = leaseItems(t, ctx, c, queueName, 3)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            querator.CollectIDs(lease.Items),
		}))
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("LeaseWriteTimeoutCounts", func(t *testing.T) {
		// Exercise both a successful initial recount and lifecycle recovery when that recount fails.
		for _, test := range []struct {
			Name        string
			FailRecount bool
		}{
			{Name: "RecountsAfterWriteTimeout"},
			{Name: "RecoversAfterRecountFails", FailRecount: true},
		} {
			t.Run(test.Name, func(t *testing.T) {
				var fault partitionFault
				queueName := random.String("queue-", 10)
				d := startLeaseCountsQueue(t, func() store.Config { return fault.Wrap(setup()) },
					svc.Config{WriteTimeout: 300 * clock.Millisecond}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: "1m"})
				c, ctx := d.MustClient(), d.Context()
				defer func() {
					d.Shutdown(t)
					tearDown()
				}()
				produceItems(t, ctx, c, queueName, 3)

				// All three leases are saved in storage, but the write times out before its
				// result reaches the logical queue. The client also has a shorter request timeout.
				fault.leaseOutcomeUnknown.Store(true)
				fault.statsFailing.Store(test.FailRecount)
				var lease pb.QueueLeaseResponse
				err := c.QueueLease(ctx, &pb.QueueLeaseRequest{
					ClientId: random.String("client-", 10), QueueName: queueName,
					RequestTimeout: "100ms", BatchSize: 3,
				}, &lease)
				var e duh.Error
				require.True(t, errors.As(err, &e))
				assert.Equal(t, querator.MsgRequestTimeout, e.Message())
				assert.Empty(t, lease.Items)

				// Restore access to storage statistics and verify the leases were committed.
				fault.statsFailing.Store(false)
				assert.Equal(t, leaseCounts{TotalLeased: 3}, storagePartitionLeaseCounts(t, ctx, c, queueName, 0))
				// The successful recount corrects the cached counts immediately. A failed
				// recount requires the lifecycle to recover the partition asynchronously.
				if test.FailRecount {
					require.Eventually(t, func() bool {
						return partitionLeaseCounts(t, ctx, c, queueName) == (leaseCounts{TotalLeased: 3})
					}, 10*clock.Second, 50*clock.Millisecond)
				} else {
					assert.Equal(t, leaseCounts{TotalLeased: 3}, partitionLeaseCounts(t, ctx, c, queueName))
				}
			})
		}
	})

	t.Run("ProduceWriteTimeoutCounts", func(t *testing.T) {
		// Verify both immediate reconciliation and recovery after an unsuccessful recount.
		for _, test := range []struct {
			Name        string
			FailRecount bool
		}{
			{Name: "RecountsAfterWriteTimeout"},
			{Name: "RecoversAfterRecountFails", FailRecount: true},
		} {
			t.Run(test.Name, func(t *testing.T) {
				var fault partitionFault
				// Keep queue time fixed while checking the counts before the scheduled item is due.
				now := clock.NewProvider()
				now.Freeze(clock.Now())
				defer now.UnFreeze()
				queueName := random.String("queue-", 10)
				conf := setup()
				d := startLeaseCountsQueue(t, func() store.Config { return fault.Wrap(conf) },
					svc.Config{Clock: now, WriteTimeout: 300 * clock.Millisecond}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
				c, ctx := d.MustClient(), d.Context()
				defer func() {
					d.Shutdown(t)
					tearDown()
				}()
				// Start with one unleased item and one leased item so recovery must preserve both.
				produceItems(t, ctx, c, queueName, 2)
				leaseItems(t, ctx, c, queueName, 1)

				// Save one immediate and one scheduled item, then hide the successful write
				// result behind a timeout. The caller should receive a retry error.
				fault.produceOutcomeUnknown.Store(true)
				fault.statsFailing.Store(test.FailRecount)
				err := c.QueueProduce(ctx, &pb.QueueProduceRequest{
					QueueName: queueName, RequestTimeout: "5s",
					Items: []*pb.QueueProduceItem{
						{Bytes: []byte("ready")},
						{Bytes: []byte("later"), EnqueueAt: timestamppb.New(now.Now().UTC().Add(clock.Hour))},
					},
				})
				var e duh.Error
				require.True(t, errors.As(err, &e))
				assert.Equal(t, duh.CodeRetryRequest, e.Code())

				// Allow subsequent reads and writes to succeed. Storage now contains two
				// unleased items, one leased item and one scheduled item.
				fault.statsFailing.Store(false)
				fault.produceOutcomeUnknown.Store(false)
				assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 1}, storagePartitionLeaseCounts(t, ctx, c, queueName, 0))
				// The backends list exposes all three cached counts, including scheduled items.
				countsMatch := func() bool {
					partition := findBackend(t, listBackends(t, d), conf.PartitionStorage[0].Name).Partitions[0]
					return partition.GetUnleased() == 2 && partition.GetLeased() == 1 && partition.GetScheduled() == 1
				}
				if test.FailRecount {
					// Advance the frozen clock to let the lifecycle recovery run.
					now.Advance(clock.Second)
					require.Eventually(t, countsMatch, 10*clock.Second, 50*clock.Millisecond)
				} else {
					require.True(t, countsMatch())
				}
				// Advancing beyond both deadlines makes the scheduled item available and
				// expires the original lease, leaving all four items unleased.
				now.Advance(2 * clock.Hour)
				require.Eventually(t, func() bool {
					return partitionLeaseCounts(t, ctx, c, queueName) == (leaseCounts{UnLeased: 4})
				}, 10*clock.Second, 50*clock.Millisecond)
			})
		}
	})

	t.Run("ScheduledProduceCounts", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{Clock: now}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		// An enqueue time 50ms in the future falls within the immediate produce window.
		// Only the item scheduled an hour ahead should enter the scheduled count.
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items: []*pb.QueueProduceItem{
				{Bytes: []byte("ready")},
				{Bytes: []byte("soon"), EnqueueAt: timestamppb.New(now.Now().UTC().Add(50 * clock.Millisecond))},
				{Bytes: []byte("later"), EnqueueAt: timestamppb.New(now.Now().UTC().Add(clock.Hour))},
			},
		}))

		assert.Equal(t, leaseCounts{UnLeased: 2}, partitionLeaseCounts(t, ctx, c, queueName))
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))
		var scheduled pb.StorageItemsListResponse
		require.NoError(t, c.StorageScheduledList(ctx, queueName, 0, &scheduled, nil))
		require.Len(t, scheduled.Items, 1)

		// Let the lifecycle move the scheduled item into the unleased count exactly once.
		now.Advance(2 * clock.Hour)
		require.Eventually(t, func() bool {
			return partitionLeaseCounts(t, ctx, c, queueName) == (leaseCounts{UnLeased: 3})
		}, 10*clock.Second, 50*clock.Millisecond)
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))

		// All three items should now be leasable, and completing them should empty the queue.
		lease := leaseItems(t, ctx, c, queueName, 3)
		require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
			QueueName:      queueName,
			Partition:      lease.Partition,
			RequestTimeout: "5s",
			Ids:            querator.CollectIDs(lease.Items),
		}))
		assert.Equal(t, leaseCounts{}, partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("ScheduledProduceDistribution", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: setup(), Clock: now})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName: queueName, LeaseTimeout: LeaseTimeout, ExpireTimeout: ExpireTimeout, RequestedPartitions: 2,
		})
		// The first batch puts three available items in partition 0. Scheduled writes
		// balance independently using the scheduled item count in each partition.
		produceItems(t, ctx, c, queueName, 3)
		for range 2 {
			require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
				QueueName:      queueName,
				RequestTimeout: "5s",
				Items:          []*pb.QueueProduceItem{{Bytes: []byte("later"), EnqueueAt: timestamppb.New(now.Now().UTC().Add(clock.Hour))}},
			}))
		}
		// Each partition should have received one scheduled item despite the uneven ready backlog.
		for partition := range 2 {
			var scheduled pb.StorageItemsListResponse
			require.NoError(t, c.StorageScheduledList(ctx, queueName, partition, &scheduled, nil))
			assert.Len(t, scheduled.Items, 1)
		}
		// Lease placement should still favor partition 0, which holds all three available items.
		lease := leaseItems(t, ctx, c, queueName, 3)
		assert.Equal(t, int32(0), lease.Partition)
	})

	t.Run("ClearCounts", func(t *testing.T) {
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, setup, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		// Populate all three item states with two available, one leased and one scheduled item.
		produceItems(t, ctx, c, queueName, 3)
		leaseItems(t, ctx, c, queueName, 1)
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Bytes: []byte("later"), EnqueueAt: timestamppb.New(clock.Now().UTC().Add(clock.Hour))}},
		}))
		assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 1}, partitionLeaseCounts(t, ctx, c, queueName))

		// Clearing scheduled items should preserve the available and leased counts.
		require.NoError(t, c.QueueClear(ctx, &pb.QueueClearRequest{QueueName: queueName, Scheduled: true}))
		assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 1}, partitionLeaseCounts(t, ctx, c, queueName))
		var scheduled pb.StorageItemsListResponse
		require.NoError(t, c.StorageScheduledList(ctx, queueName, 0, &scheduled, nil))
		assert.Empty(t, scheduled.Items)

		// A normal queue clear removes available items while preserving outstanding leases.
		require.NoError(t, c.QueueClear(ctx, &pb.QueueClearRequest{QueueName: queueName, Queue: true}))
		assert.Equal(t, leaseCounts{TotalLeased: 1}, partitionLeaseCounts(t, ctx, c, queueName))
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))

		// A destructive clear also removes the remaining leased item.
		require.NoError(t, c.QueueClear(ctx, &pb.QueueClearRequest{QueueName: queueName, Queue: true, Scheduled: true, Destructive: true}))
		assert.Equal(t, leaseCounts{}, partitionLeaseCounts(t, ctx, c, queueName))
		assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))
	})

	t.Run("ImportCounts", func(t *testing.T) {
		var fault partitionFault
		queueName := random.String("queue-", 10)
		d := startLeaseCountsQueue(t, func() store.Config { return fault.Wrap(setup()) }, svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()

		// Keep an existing scheduled item to check that imports preserve its state.
		require.NoError(t, c.QueueProduce(ctx, &pb.QueueProduceRequest{
			QueueName:      queueName,
			RequestTimeout: "5s",
			Items:          []*pb.QueueProduceItem{{Bytes: []byte("later"), EnqueueAt: timestamppb.New(clock.Now().UTC().Add(clock.Hour))}},
		}))
		expire := timestamppb.New(clock.Now().UTC().Add(clock.Hour))
		sourceID := random.String("source-", 10)
		// The duplicate source ID should be inserted once. The item without a source ID
		// can be inserted on every import, and the leased item has a unique source ID.
		items := []*pb.StorageItem{
			{SourceId: sourceID, ExpireDeadline: expire, Payload: []byte("ready")},
			{SourceId: sourceID, ExpireDeadline: expire, Payload: []byte("duplicate")},
			{ExpireDeadline: expire, Payload: []byte("without source ID")},
			{SourceId: random.String("source-", 10), IsLeased: true, ExpireDeadline: expire,
				LeaseDeadline: timestamppb.New(clock.Now().UTC().Add(clock.Hour)), Payload: []byte("leased")},
		}
		// Track partition reads to verify successful imports update counts using write results.
		fault.itemReadsBelow.Store(1)
		for attempt := range 2 {
			fault.itemReads.Store(0)
			var resp pb.StorageItemsImportResponse
			require.NoError(t, c.StorageItemsImport(ctx, &pb.StorageItemsImportRequest{QueueName: queueName, Items: items}, &resp))
			assert.Zero(t, fault.itemReads.Load())
			// The first import adds two available items and one leased item. Repeating
			// the import adds only another copy of the item without a source ID.
			assert.Equal(t, leaseCounts{UnLeased: int32(2 + attempt), TotalLeased: 1}, partitionLeaseCounts(t, ctx, c, queueName))
			assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, 0), partitionLeaseCounts(t, ctx, c, queueName))
		}
		// The original scheduled item remains stored and all three imported ready items can be leased.
		var scheduled pb.StorageItemsListResponse
		require.NoError(t, c.StorageScheduledList(ctx, queueName, 0, &scheduled, nil))
		assert.Len(t, scheduled.Items, 1)
		leaseItems(t, ctx, c, queueName, 3)
	})

	t.Run("ExpiredItemsRemovedCounts", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: setup(), Clock: now})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "100ms",
			ExpireTimeout:       "300ms",
			RequestedPartitions: 1,
		})
		// These items are never leased. Their short expiry deadline causes the lifecycle to delete them.
		produceItems(t, ctx, c, queueName, 2)
		assert.Equal(t, leaseCounts{UnLeased: 2, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))

		now.Advance(2 * clock.Second)
		// Both the logical queue and storage must report zero items after expiry processing.
		require.Eventually(t, func() bool {
			return partitionLeaseCounts(t, ctx, c, queueName) == leaseCounts{UnLeased: 0, TotalLeased: 0} &&
				storagePartitionLeaseCounts(t, ctx, c, queueName, 0) == leaseCounts{}
		}, 10*clock.Second, 50*clock.Millisecond)
	})

	t.Run("MaxAttemptsCounts", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: setup(), Clock: now})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "300ms",
			ExpireTimeout:       ExpireTimeout,
			MaxAttempts:         1,
			RequestedPartitions: 1,
		})
		produceItems(t, ctx, c, queueName, 1)
		leaseItems(t, ctx, c, queueName, 1)
		assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 1}, partitionLeaseCounts(t, ctx, c, queueName))

		// The only permitted lease has expired, so the lifecycle deletes the item
		// at max attempts. Both the cached counts and storage counts must reach zero.
		now.Advance(2 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionLeaseCounts(t, ctx, c, queueName) == leaseCounts{} &&
				storagePartitionLeaseCounts(t, ctx, c, queueName, 0) == leaseCounts{}
		}, 10*clock.Second, 50*clock.Millisecond)
	})

	t.Run("DeadLetterMoveCounts", func(t *testing.T) {
		now := clock.NewProvider()
		now.Freeze(clock.Now())
		defer now.UnFreeze()

		queueName := random.String("queue-", 10)
		dlqName := random.String("dlq-", 10)
		d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: setup(), Clock: now})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		createOnePartitionQueue(t, ctx, c, dlqName)
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			QueueName:           queueName,
			LeaseTimeout:        "300ms",
			ExpireTimeout:       ExpireTimeout,
			MaxAttempts:         1,
			DeadQueue:           dlqName,
			RequestedPartitions: 1,
		})
		produceItems(t, ctx, c, queueName, 2)
		lease := leaseItems(t, ctx, c, queueName, 2)
		// Simulate an earlier dead-letter transfer that saved the destination item but
		// left the source item in place. Its source ID allows the next transfer to deduplicate it.
		require.NoError(t, c.StorageItemsImport(ctx, &pb.StorageItemsImportRequest{
			QueueName: dlqName,
			Items: []*pb.StorageItem{{
				SourceId:       lease.Items[0].Id,
				Payload:        []byte("already moved"),
				ExpireDeadline: timestamppb.New(now.Now().UTC().Add(clock.Hour)),
			}},
		}, &pb.StorageItemsImportResponse{}))

		// Both expired leases reach max attempts. The lifecycle should remove both source
		// items and insert only the missing destination item, leaving two items in the dead queue.
		now.Advance(2 * clock.Second)
		require.Eventually(t, func() bool {
			return partitionLeaseCounts(t, ctx, c, queueName) == leaseCounts{} &&
				storagePartitionLeaseCounts(t, ctx, c, queueName, 0) == leaseCounts{} &&
				storagePartitionLeaseCounts(t, ctx, c, dlqName, 0) == leaseCounts{UnLeased: 2} &&
				partitionLeaseCounts(t, ctx, c, dlqName) == leaseCounts{UnLeased: 2}
		}, 10*clock.Second, 50*clock.Millisecond)
	})

	t.Run("CompleteAndRetryAcrossPartitions", func(t *testing.T) {
		const partitions = 2
		queueName := random.String("queue-", 10)
		d := newDaemon(t, 30*clock.Second, svc.Config{StorageConfig: setup()})
		c, ctx := d.MustClient(), d.Context()
		defer func() {
			d.Shutdown(t)
			tearDown()
		}()
		createQueueAndWait(t, ctx, c, &pb.QueueInfo{
			LeaseTimeout:        LeaseTimeout,
			ExpireTimeout:       ExpireTimeout,
			QueueName:           queueName,
			RequestedPartitions: partitions,
		})
		for range 4 {
			produceItems(t, ctx, c, queueName, 2)
		}
		stats := queueLeaseCounts(t, ctx, c, queueName)
		require.Len(t, stats, partitions)
		for _, counts := range stats {
			require.NotZero(t, counts.UnLeased)
		}

		var leases []*pb.QueueLeaseResponse
		var leased int
		for range 8 {
			if leased == 8 {
				break
			}
			var lease pb.QueueLeaseResponse
			require.NoError(t, c.QueueLease(ctx, &pb.QueueLeaseRequest{
				ClientId:       random.String("client-", 10),
				RequestTimeout: "5s",
				QueueName:      queueName,
				BatchSize:      3,
			}, &lease))
			require.NotEmpty(t, lease.Items)
			leases = append(leases, &lease)
			leased += len(lease.Items)
		}
		for partition, counts := range queueLeaseCounts(t, ctx, c, queueName) {
			assert.Equal(t, storagePartitionLeaseCounts(t, ctx, c, queueName, partition), counts)
		}

		for i, lease := range leases {
			if i%2 == 0 {
				require.NoError(t, c.QueueComplete(ctx, &pb.QueueCompleteRequest{
					QueueName:      queueName,
					Partition:      lease.Partition,
					RequestTimeout: "5s",
					Ids:            querator.CollectIDs(lease.Items),
				}))
				continue
			}
			var items []*pb.QueueRetryItem
			for _, item := range lease.Items {
				items = append(items, &pb.QueueRetryItem{Id: item.Id})
			}
			require.NoError(t, c.QueueRetry(ctx, &pb.QueueRetryRequest{
				QueueName: queueName,
				Partition: lease.Partition,
				Items:     items,
			}))
		}
		for partition, counts := range queueLeaseCounts(t, ctx, c, queueName) {
			storage := storagePartitionLeaseCounts(t, ctx, c, queueName, partition)
			assert.Equal(t, int32(0), counts.TotalLeased)
			assert.Equal(t, storage.UnLeased, counts.UnLeased)
		}
	})
}

// startLeaseCountsQueue starts a daemon with a one-partition queue, so the lease counts
// read from /queue.stats all belong to that partition.
func startLeaseCountsQueue(t *testing.T, setup NewStorageFunc, conf svc.Config, info *pb.QueueInfo) *testDaemon {
	t.Helper()
	conf.StorageConfig = setup()
	d := newDaemon(t, 30*clock.Second, conf)
	info.ExpireTimeout = ExpireTimeout
	info.RequestedPartitions = 1
	createQueueAndWait(t, d.Context(), d.MustClient(), info)
	return d
}

func leaseItems(t *testing.T, ctx context.Context, c *querator.Client, queueName string,
	count int) *pb.QueueLeaseResponse {
	t.Helper()
	var lease pb.QueueLeaseResponse
	require.NoError(t, c.QueueLease(ctx, &pb.QueueLeaseRequest{
		ClientId:       random.String("client-", 10),
		RequestTimeout: "5s",
		QueueName:      queueName,
		BatchSize:      int32(count),
	}, &lease))
	require.Len(t, lease.Items, count)
	return &lease
}

func unleasedItemID(t *testing.T, ctx context.Context, c *querator.Client, queueName string) string {
	t.Helper()
	var list pb.StorageItemsListResponse
	require.NoError(t, c.StorageItemsList(ctx, queueName, 0, &list, &querator.ListOptions{Limit: 100}))
	for _, item := range list.Items {
		if !item.IsLeased {
			return item.Id
		}
	}
	require.Fail(t, "no unleased item in storage")
	return ""
}

func queueLeaseCounts(t *testing.T, ctx context.Context, c *querator.Client, queueName string) []leaseCounts {
	t.Helper()
	var stats pb.QueueStatsResponse
	require.NoError(t, c.QueueStats(ctx, &pb.QueueStatsRequest{QueueName: queueName}, &stats))
	require.Len(t, stats.LogicalQueues, 1)
	counts := make([]leaseCounts, len(stats.LogicalQueues[0].Partitions))
	for _, p := range stats.LogicalQueues[0].Partitions {
		require.Less(t, int(p.Partition), len(counts))
		counts[p.Partition] = leaseCounts{UnLeased: p.UnLeased, TotalLeased: p.TotalLeased}
	}
	return counts
}

// storagePartitionLeaseCounts recounts a partition's items from storage, the numbers the
// in-memory lease counts in /queue.stats must match.
func storagePartitionLeaseCounts(t *testing.T, ctx context.Context, c *querator.Client, queueName string,
	partition int) leaseCounts {
	t.Helper()
	var list pb.StorageItemsListResponse
	require.NoError(t, c.StorageItemsList(ctx, queueName, partition, &list, &querator.ListOptions{Limit: 100}))
	var counts leaseCounts
	for _, item := range list.Items {
		if item.IsLeased {
			counts.TotalLeased++
		} else {
			counts.UnLeased++
		}
	}
	return counts
}

// TestLeaseCountsAfterWriteFailure checks the lease counts after a storage write fails. The
// database itself must fail the write, so the tests run only against PostgreSQL and MongoDB,
// where a test can add a rule to the table or turn on a MongoDB failpoint.
func TestLeaseCountsAfterWriteFailure(t *testing.T) {
	defer goleak.VerifyNone(t, goleakOptions...)

	t.Run("MongoDB", func(t *testing.T) {
		t.Run("LeaseOutcomeUnknownThenExpires", func(t *testing.T) {
			mongoSetup := mongoTestSetup{}
			queueName := random.String("queue-", 10)
			d := startLeaseCountsQueue(t, func() store.Config { return mongoSetup.Setup(store.MongoConfig{}) },
				svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: "300ms"})
			defer func() {
				d.Shutdown(t)
				mongoSetup.Teardown()
			}()
			c, ctx := d.MustClient(), d.Context()
			produceItems(t, ctx, c, queueName, 3)

			// The failpoint lets the lease update apply and then reports a write concern error,
			// so the backend cannot tell whether the leases saved and takes every item back.
			failNextUpdate(t, ctx, `{"writeConcernError": {"code": 64, "errmsg": "lease outcome unknown"}}`)
			var lease pb.QueueLeaseResponse
			err := c.QueueLease(ctx, &pb.QueueLeaseRequest{
				ClientId:       random.String("client-", 10),
				RequestTimeout: "100ms",
				QueueName:      queueName,
				BatchSize:      3,
			}, &lease)
			var e duh.Error
			require.True(t, errors.As(err, &e))
			assert.Equal(t, querator.MsgRequestTimeout, e.Message())
			require.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 3}, storagePartitionLeaseCounts(t, ctx, c, queueName, 0))
			// The write concern error hides the successful update, so the logical
			// counts must be reconciled from storage.
			assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 3}, partitionLeaseCounts(t, ctx, c, queueName))

			// The leases nobody holds expire and the lifecycle gives the items back.
			require.NoError(t, retry.On(ctx, RetryTenTimes, func(ctx context.Context, i int) error {
				if leased := storagePartitionLeaseCounts(t, ctx, c, queueName, 0).TotalLeased; leased != 0 {
					return fmt.Errorf("storage still has %d leased items", leased)
				}
				return nil
			}))
			assert.Equal(t, leaseCounts{UnLeased: 3, TotalLeased: 0}, partitionLeaseCounts(t, ctx, c, queueName))
		})
	})

	t.Run("PostgreSQL", func(t *testing.T) {
		for _, test := range []struct {
			Name   string
			Settle func(t *testing.T, ctx context.Context, c *querator.Client, queueName string,
				lease *pb.QueueLeaseResponse) error
		}{
			{
				Name: "CompleteCommitFails",
				Settle: func(t *testing.T, ctx context.Context, c *querator.Client, queueName string,
					lease *pb.QueueLeaseResponse) error {
					return c.QueueComplete(ctx, &pb.QueueCompleteRequest{
						QueueName:      queueName,
						Partition:      lease.Partition,
						RequestTimeout: "5s",
						Ids:            querator.CollectIDs(lease.Items),
					})
				},
			},
			{
				Name: "RetryCommitFails",
				Settle: func(t *testing.T, ctx context.Context, c *querator.Client, queueName string,
					lease *pb.QueueLeaseResponse) error {
					return c.QueueRetry(ctx, &pb.QueueRetryRequest{
						QueueName: queueName,
						Partition: lease.Partition,
						Items:     []*pb.QueueRetryItem{{Id: lease.Items[0].Id}, {Id: lease.Items[1].Id}},
					})
				},
			},
		} {
			t.Run(test.Name, func(t *testing.T) {
				postgres := postgresTestSetup{}
				queueName := random.String("queue-", 10)
				d := startLeaseCountsQueue(t, func() store.Config { return postgres.Setup(store.PostgresConfig{}) },
					svc.Config{}, &pb.QueueInfo{QueueName: queueName, LeaseTimeout: LeaseTimeout})
				defer func() {
					d.Shutdown(t)
					postgres.Teardown()
				}()
				c, ctx := d.MustClient(), d.Context()
				produceItems(t, ctx, c, queueName, 2)
				lease := leaseItems(t, ctx, c, queueName, 2)

				// Complete and an immediate retry both delete the leased row. A deferred
				// constraint trigger refuses that delete only when the transaction commits, so
				// the commit fails after storage counted each item it applied.
				conn, err := pgx.Connect(ctx, postgres.dsn)
				require.NoError(t, err)
				defer func() { _ = conn.Close(ctx) }()
				var table string
				require.NoError(t, conn.QueryRow(ctx,
					`SELECT tablename FROM pg_tables WHERE tablename LIKE 'items\_%'`).Scan(&table))
				_, err = conn.Exec(ctx, `CREATE FUNCTION refuse_delete() RETURNS trigger AS $$
					BEGIN
						RAISE EXCEPTION 'delete refused';
					END $$ LANGUAGE plpgsql`)
				require.NoError(t, err)
				_, err = conn.Exec(ctx, `CREATE CONSTRAINT TRIGGER refuse_delete AFTER DELETE ON `+
					pgx.Identifier{table}.Sanitize()+
					` DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_delete()`)
				require.NoError(t, err)

				var e duh.Error
				require.True(t, errors.As(test.Settle(t, ctx, c, queueName, lease), &e))
				assert.Equal(t, duh.CodeRetryRequest, e.Code())
				require.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 2}, storagePartitionLeaseCounts(t, ctx, c, queueName, 0))
				assert.Equal(t, leaseCounts{UnLeased: 0, TotalLeased: 2}, partitionLeaseCounts(t, ctx, c, queueName))
			})
		}
	})
}

// failNextUpdate turns on MongoDB's failCommand failpoint for the next update command, with
// the given failure as the failpoint's data.
func failNextUpdate(t *testing.T, ctx context.Context, failure string) {
	t.Helper()
	container, err := getSharedMongoContainer()
	require.NoError(t, err)
	client, err := mongo.Connect(ctx, mongoopts.Client().ApplyURI(container.uri))
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Disconnect(ctx)) }()

	var data bson.M
	require.NoError(t, bson.UnmarshalExtJSON([]byte(failure), false, &data))
	data["failCommands"] = bson.A{"update"}
	require.NoError(t, client.Database("admin").RunCommand(ctx, bson.D{
		{Key: "configureFailPoint", Value: "failCommand"},
		{Key: "mode", Value: bson.M{"times": 1}},
		{Key: "data", Value: data},
	}).Err())
}
