package store

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kapetan-io/errors"
	"github.com/kapetan-io/querator/internal/types"
	"github.com/kapetan-io/querator/transport/auth"
	"github.com/kapetan-io/querator/transport/reply"
	"github.com/kapetan-io/tackle/clock"
	"github.com/kapetan-io/tackle/set"
	"github.com/kapetan-io/tiger/assert"
	"github.com/segmentio/ksuid"
)

type postgresPoolManager struct {
	pool     *pgxpool.Pool
	refCount atomic.Int32
}

var (
	globalPoolMu sync.Mutex
	globalPools  = make(map[string]*postgresPoolManager)
)

func acquirePoolLocked(connString string, maxConns int32, log *slog.Logger) (*pgxpool.Pool, error) {
	if manager, exists := globalPools[connString]; exists {
		manager.refCount.Add(1)
		return manager.pool, nil
	}

	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, errors.Errorf("parse connection string: %w", err)
	}

	if maxConns > 0 {
		config.MaxConns = maxConns
	}

	var pool *pgxpool.Pool
	delays := []time.Duration{0, 100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond}

	for attempt, delay := range delays {
		if delay > 0 {
			time.Sleep(delay)
		}

		pool, err = pgxpool.NewWithConfig(context.Background(), config)
		if err == nil {
			break
		}

		if attempt < len(delays)-1 && log != nil {
			log.Warn("failed to create pool, retrying",
				"attempt", attempt+1,
				"error", err,
				"next_delay", delays[attempt+1])
		}
	}

	if err != nil {
		return nil, errors.Errorf("create pool after retries: %w", err)
	}

	manager := &postgresPoolManager{pool: pool}
	manager.refCount.Store(1)
	globalPools[connString] = manager

	return pool, nil
}

func releasePoolLocked(connString string) {
	manager, exists := globalPools[connString]
	if !exists {
		return
	}

	if manager.refCount.Add(-1) == 0 {
		manager.pool.Close()
		delete(globalPools, connString)
	}
}

type PostgresConfig struct {
	ConnectionString string
	MaxConns         int32
	ScanBatchSize    int
	Log              *slog.Logger
	OnQueryComplete  func(operation string, duration time.Duration, err error)
	connString       string
	poolAcquired     bool
}

func (c *PostgresConfig) getOrCreatePool(_ context.Context) (*pgxpool.Pool, error) {
	if c.ConnectionString == "" {
		return nil, errors.New("connection string is required")
	}

	globalPoolMu.Lock()
	defer globalPoolMu.Unlock()

	if c.connString == "" {
		c.connString = c.ConnectionString
	}

	if !c.poolAcquired {
		pool, err := acquirePoolLocked(c.ConnectionString, c.MaxConns, c.Log)
		if err != nil {
			return nil, err
		}
		c.poolAcquired = true
		return pool, nil
	}

	manager, exists := globalPools[c.connString]
	if !exists {
		return nil, errors.New("pool was released")
	}

	return manager.pool, nil
}

func (c *PostgresConfig) Close() {
	globalPoolMu.Lock()
	defer globalPoolMu.Unlock()

	if c.connString != "" && c.poolAcquired {
		releasePoolLocked(c.connString)
		c.poolAcquired = false
	}
}

func (c *PostgresConfig) Ping(ctx context.Context) error {
	pool, err := c.getOrCreatePool(ctx)
	if err != nil {
		return err
	}
	return pool.Ping(ctx)
}

type PostgresQueues struct {
	QueuesValidation
	conf PostgresConfig
}

var _ Queues = &PostgresQueues{}

func NewPostgresQueues(conf PostgresConfig) *PostgresQueues {
	set.Default(&conf.Log, slog.Default())
	set.Default(&conf.ScanBatchSize, 1000)
	return &PostgresQueues{conf: conf}
}

func (p *PostgresQueues) Config() PostgresConfig {
	return p.conf
}

func isCreateTableRace(code string) bool {
	return code == "23505" || code == "42P07" || code == "42710"
}

func (p *PostgresQueues) ensureTable(_ context.Context, pool *pgxpool.Pool) error {
	bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	query := `
		CREATE TABLE IF NOT EXISTS queues (
			name TEXT PRIMARY KEY,
			namespace TEXT NOT NULL DEFAULT '',
			lease_timeout_ns BIGINT NOT NULL,
			expire_timeout_ns BIGINT NOT NULL,
			dead_queue TEXT NOT NULL DEFAULT '',
			max_attempts INTEGER NOT NULL DEFAULT 0,
			reference TEXT NOT NULL DEFAULT '',
			requested_partitions INTEGER NOT NULL,
			next_partition INTEGER NOT NULL DEFAULT 0,
			revision BIGINT NOT NULL DEFAULT 0,
			creation_id TEXT NOT NULL DEFAULT '',
			partition_info JSONB NOT NULL DEFAULT '[]'::jsonb,
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL
		)`

	_, err := pool.Exec(bgCtx, query)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && isCreateTableRace(pgErr.Code) {
		_, err = pool.Exec(bgCtx, query)
	}
	if err != nil {
		return errors.Errorf("create queues table: %w", err)
	}
	return nil
}

func (p *PostgresQueues) Get(ctx context.Context, name string, queue *types.QueueInfo) error {
	if err := p.validateGet(name); err != nil {
		return err
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	query := `SELECT name, namespace, lease_timeout_ns, expire_timeout_ns, dead_queue, max_attempts,
	                 reference, requested_partitions, next_partition, revision, creation_id, partition_info,
	                 created_at, updated_at
	          FROM queues WHERE name = $1`

	var leaseNs, expireNs int64
	var partitionInfoJSON []byte
	err = pool.QueryRow(ctx, query, name).Scan(
		&queue.Name,
		&queue.Namespace,
		&leaseNs,
		&expireNs,
		&queue.DeadQueue,
		&queue.MaxAttempts,
		&queue.Reference,
		&queue.RequestedPartitions,
		&queue.NextPartition,
		&queue.Revision,
		&queue.CreationID,
		&partitionInfoJSON,
		&queue.CreatedAt,
		&queue.UpdatedAt,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrQueueNotExist
		}
		return errors.Errorf("query queue: %w", err)
	}

	queue.Namespace = systemIfEmpty(queue.Namespace)
	queue.LeaseTimeout = clock.Duration(leaseNs)
	queue.ExpireTimeout = clock.Duration(expireNs)

	if len(partitionInfoJSON) > 0 {
		if err := json.Unmarshal(partitionInfoJSON, &queue.PartitionInfo); err != nil {
			return errors.Errorf("unmarshal partition_info: %w", err)
		}
	}

	return nil
}

func (p *PostgresQueues) Add(ctx context.Context, info types.QueueInfo) error {
	if err := p.validateAdd(info); err != nil {
		return err
	}
	info.Namespace = systemIfEmpty(info.Namespace)
	info.CreationID = ksuid.New().String()

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	partitionInfoJSON, err := json.Marshal(info.PartitionInfo)
	if err != nil {
		return errors.Errorf("marshal partition_info: %w", err)
	}

	query := `INSERT INTO queues (name, namespace, lease_timeout_ns, expire_timeout_ns, dead_queue, max_attempts,
	                              reference, requested_partitions, next_partition, partition_info,
	                              created_at, updated_at, creation_id)
	          VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`

	_, err = pool.Exec(ctx, query,
		info.Name,
		info.Namespace,
		info.LeaseTimeout.Nanoseconds(),
		info.ExpireTimeout.Nanoseconds(),
		info.DeadQueue,
		info.MaxAttempts,
		info.Reference,
		info.RequestedPartitions,
		info.NextPartition,
		partitionInfoJSON,
		timeToMicroseconds(info.CreatedAt),
		timeToMicroseconds(info.UpdatedAt),
		info.CreationID,
	)

	if err != nil {
		if pgErr, ok := err.(*pgconn.PgError); ok && pgErr.Code == "23505" {
			return reply.NewInvalidOptionKind(types.KindQueueAlreadyExists, "queue '%s' already exists", info.Name)
		}
		return errors.Errorf("insert queue: %w", err)
	}

	return nil
}

func (p *PostgresQueues) Update(ctx context.Context, info types.QueueInfo) error {
	if err := p.validateQueueName(info); err != nil {
		return err
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	var found types.QueueInfo
	if err := p.Get(ctx, info.Name, &found); err != nil {
		return err
	}

	if err := p.validateTimeoutChange(timeoutChange{Stored: found, Proposed: info}); err != nil {
		return err
	}

	found.Update(info)

	if err := p.validateUpdate(found); err != nil {
		return err
	}

	query := `UPDATE queues SET lease_timeout_ns = $1, expire_timeout_ns = $2, dead_queue = $3,
	                           max_attempts = $4, reference = $5, requested_partitions = $6,
	                           updated_at = $7, revision = revision + 1
	          WHERE name = $8 AND revision = $9`

	tag, err := pool.Exec(ctx, query,
		found.LeaseTimeout.Nanoseconds(),
		found.ExpireTimeout.Nanoseconds(),
		found.DeadQueue,
		found.MaxAttempts,
		found.Reference,
		found.RequestedPartitions,
		timeToMicroseconds(found.UpdatedAt),
		found.Name,
		found.Revision,
	)

	if err != nil {
		return errors.Errorf("update queue: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrQueueChanged
	}

	return nil
}

func (p *PostgresQueues) SavePartitions(ctx context.Context, list types.PartitionList) error {
	if err := p.validateQueueName(types.QueueInfo{Name: list.QueueName}); err != nil {
		return err
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	var found types.QueueInfo
	if err := p.Get(ctx, list.QueueName, &found); err != nil {
		return err
	}

	change := partitionChange{Stored: found, Proposed: list}
	if change.Stale() {
		return ErrQueueChanged
	}
	if err := p.validatePartitionChange(change); err != nil {
		return err
	}

	partitionInfoJSON, err := json.Marshal(list.PartitionInfo)
	if err != nil {
		return errors.Errorf("marshal partition_info: %w", err)
	}

	tag, err := pool.Exec(ctx, `UPDATE queues SET partition_info = $1, next_partition = $2, updated_at = $3,
	                                   revision = revision + 1
	                            WHERE name = $4 AND revision = $5 AND (NOT $7 OR creation_id = $6)`,
		partitionInfoJSON,
		list.NextPartition,
		timeToMicroseconds(list.UpdatedAt),
		list.QueueName,
		list.Revision,
		list.CreationID,
		list.CompareCreationID,
	)
	if err != nil {
		return errors.Errorf("save queue partitions: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrQueueChanged
	}
	return nil
}

func (p *PostgresQueues) List(ctx context.Context, queues *[]types.QueueInfo, opts types.ListOptions) error {
	if err := p.validateList(opts); err != nil {
		return err
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	pivot := ""
	if opts.Pivot != nil {
		pivot = string(opts.Pivot)
	}

	query := `SELECT name, namespace, lease_timeout_ns, expire_timeout_ns, dead_queue, max_attempts,
	                 reference, requested_partitions, next_partition, revision, creation_id, partition_info,
	                 created_at, updated_at
	          FROM queues WHERE name >= $1 AND ($3 = '' OR namespace = $3 OR ($3 = $4 AND namespace = ''))
	          ORDER BY name LIMIT $2`

	rows, err := pool.Query(ctx, query, pivot, opts.Limit, opts.Namespace, auth.SystemNamespace)
	if err != nil {
		return errors.Errorf("query queues: %w", err)
	}
	defer rows.Close()

	for ctx.Err() == nil && rows.Next() {
		var info types.QueueInfo
		var leaseNs, expireNs int64
		var partitionInfoJSON []byte

		err := rows.Scan(
			&info.Name,
			&info.Namespace,
			&leaseNs,
			&expireNs,
			&info.DeadQueue,
			&info.MaxAttempts,
			&info.Reference,
			&info.RequestedPartitions,
			&info.NextPartition,
			&info.Revision,
			&info.CreationID,
			&partitionInfoJSON,
			&info.CreatedAt,
			&info.UpdatedAt,
		)

		if err != nil {
			return errors.Errorf("scan queue row: %w", err)
		}

		info.Namespace = systemIfEmpty(info.Namespace)
		info.LeaseTimeout = clock.Duration(leaseNs)
		info.ExpireTimeout = clock.Duration(expireNs)

		if len(partitionInfoJSON) > 0 {
			if err := json.Unmarshal(partitionInfoJSON, &info.PartitionInfo); err != nil {
				return errors.Errorf("unmarshal partition_info: %w", err)
			}
		}

		*queues = append(*queues, info)
	}

	if err := rows.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func (p *PostgresQueues) Delete(ctx context.Context, name string) error {
	if err := p.validateDelete(name); err != nil {
		return err
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	query := `DELETE FROM queues WHERE name = $1`

	_, err = pool.Exec(ctx, query, name)
	if err != nil {
		return errors.Errorf("delete queue: %w", err)
	}

	return nil
}

func (p *PostgresQueues) backendsPool(ctx context.Context) (*pgxpool.Pool, error) {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return nil, err
	}

	bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	query := `
		CREATE TABLE IF NOT EXISTS storage_backends (
			name TEXT PRIMARY KEY,
			affinity DOUBLE PRECISION NOT NULL
		)`

	_, err = pool.Exec(bgCtx, query)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && isCreateTableRace(pgErr.Code) {
		_, err = pool.Exec(bgCtx, query)
	}
	if err != nil {
		return nil, errors.Errorf("create storage_backends table: %w", err)
	}
	return pool, nil
}

func (p *PostgresQueues) AddBackend(ctx context.Context, backend types.Backend) error {
	if err := p.validateBackend(backend); err != nil {
		return err
	}

	pool, err := p.backendsPool(ctx)
	if err != nil {
		return err
	}

	_, err = pool.Exec(ctx, `INSERT INTO storage_backends (name, affinity) VALUES ($1, $2)`,
		backend.Name, backend.Affinity)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return types.ErrBackendAlreadyExists
	}
	if err != nil {
		return errors.Errorf("insert storage backend: %w", err)
	}
	return nil
}

func (p *PostgresQueues) UpdateBackend(ctx context.Context, backend types.Backend) error {
	if err := p.validateBackend(backend); err != nil {
		return err
	}

	pool, err := p.backendsPool(ctx)
	if err != nil {
		return err
	}

	tag, err := pool.Exec(ctx, `UPDATE storage_backends SET affinity = $2 WHERE name = $1`,
		backend.Name, backend.Affinity)
	if err != nil {
		return errors.Errorf("update storage backend: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return types.ErrBackendNotExist
	}
	return nil
}

func (p *PostgresQueues) ListBackends(ctx context.Context, backends *[]types.Backend) error {
	pool, err := p.backendsPool(ctx)
	if err != nil {
		return err
	}

	rows, err := pool.Query(ctx, `SELECT name, affinity FROM storage_backends ORDER BY name`)
	if err != nil {
		return errors.Errorf("list storage backends: %w", err)
	}
	defer rows.Close()

	for ctx.Err() == nil && rows.Next() {
		var backend types.Backend
		if err := rows.Scan(&backend.Name, &backend.Affinity); err != nil {
			return errors.Errorf("scan storage backend: %w", err)
		}
		*backends = append(*backends, backend)
	}
	if err := rows.Err(); err != nil {
		return errors.Errorf("list storage backends: %w", err)
	}
	return ctx.Err()
}

func (p *PostgresQueues) Close(ctx context.Context) error {
	p.conf.Close()
	return nil
}

type PostgresPartitionStore struct {
	conf PostgresConfig
}

var _ PartitionStore = &PostgresPartitionStore{}

func NewPostgresPartitionStore(conf PostgresConfig) *PostgresPartitionStore {
	set.Default(&conf.Log, slog.Default())
	set.Default(&conf.ScanBatchSize, 1000)
	return &PostgresPartitionStore{conf: conf}
}

func (p *PostgresPartitionStore) Config() PostgresConfig {
	return p.conf
}

func (p *PostgresPartitionStore) Get(info types.PartitionInfo) Partition {
	return &PostgresPartition{
		uid:  ksuid.New(),
		conf: p.conf,
		info: info,
	}
}

type PostgresPartition struct {
	info      types.PartitionInfo
	conf      PostgresConfig
	mu        sync.RWMutex
	uid       ksuid.KSUID
	tableOnce sync.Once
	tableErr  error
}

var _ Partition = &PostgresPartition{}

func hashQueueName(name string) string {
	h := md5.Sum([]byte(name))

	var num uint64
	for i := 0; i < 8; i++ {
		num = (num << 8) | uint64(h[i])
	}

	const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

	var digits [11]byte
	for i := len(digits) - 1; i >= 0; i-- {
		digits[i] = alphabet[num%62]
		num /= 62
	}

	if digits[0] == '0' {
		return string(digits[1:])
	}
	return string(digits[:10])
}

func (p *PostgresPartition) tableName() string {
	hash := hashQueueName(p.info.Queue.Name)
	name := fmt.Sprintf("items_%s_%d", hash, p.info.PartitionNum)
	return pgx.Identifier{name}.Sanitize()
}

func (p *PostgresPartition) ensureTable(_ context.Context, pool *pgxpool.Pool) error {
	p.tableOnce.Do(func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		p.tableErr = p.createTableAndIndexes(bgCtx, pool)
		if p.tableErr == nil {
			p.tableErr = p.seedUID(bgCtx, pool)
		}
	})
	return p.tableErr
}

func (p *PostgresPartition) seedUID(ctx context.Context, pool *pgxpool.Pool) error {
	var maxID string
	err := pool.QueryRow(ctx, `SELECT COALESCE(MAX(id), '') FROM `+p.tableName()).Scan(&maxID)
	if err != nil {
		return errors.Errorf("finding largest item id: %w", err)
	}
	if maxID == "" {
		return nil
	}
	id, err := ksuid.Parse(maxID)
	if err != nil {
		return errors.Errorf("parsing largest item id '%s': %w", maxID, err)
	}
	p.mu.Lock()
	if ksuid.Compare(id, p.uid) > 0 {
		p.uid = id
	}
	p.mu.Unlock()
	return nil
}

func (p *PostgresPartition) createTableAndIndexes(ctx context.Context, pool *pgxpool.Pool) error {
	table := p.tableName()
	hash := hashQueueName(p.info.Queue.Name)
	leaseName := pgx.Identifier{fmt.Sprintf("idx_%s_%d_lse", hash, p.info.PartitionNum)}.Sanitize()
	schedName := pgx.Identifier{fmt.Sprintf("idx_%s_%d_sch", hash, p.info.PartitionNum)}.Sanitize()
	deadlineName := pgx.Identifier{fmt.Sprintf("idx_%s_%d_dln", hash, p.info.PartitionNum)}.Sanitize()
	expireName := pgx.Identifier{fmt.Sprintf("idx_%s_%d_exp", hash, p.info.PartitionNum)}.Sanitize()

	if p.conf.Log != nil {
		p.conf.Log.Debug("Creating PostgreSQL table and indexes", "table", table, "queue", p.info.Queue.Name, "partition", p.info.PartitionNum)
	}

	_, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id TEXT COLLATE "C" PRIMARY KEY,
			source_id TEXT,
			is_leased BOOLEAN NOT NULL DEFAULT false,
			lease_deadline TIMESTAMPTZ,
			expire_deadline TIMESTAMPTZ NOT NULL,
			enqueue_at TIMESTAMPTZ,
			created_at TIMESTAMPTZ NOT NULL,
			attempts INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 0,
			reference TEXT NOT NULL DEFAULT '',
			encoding TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL DEFAULT '',
			payload BYTEA
		)`, table))
	if err != nil {
		if p.conf.Log != nil {
			p.conf.Log.Error("Failed to create PostgreSQL table", "error", err, "table", table)
		}
		return errors.Errorf("create table: %w", err)
	}

	sourceIdxName := pgx.Identifier{fmt.Sprintf("idx_%s_%d_src", hash, p.info.PartitionNum)}.Sanitize()
	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE UNIQUE INDEX IF NOT EXISTS %s ON %s (source_id) WHERE source_id IS NOT NULL`, sourceIdxName, table))
	if err != nil {
		return errors.Errorf("create source_id index: %w", err)
	}

	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE INDEX IF NOT EXISTS %s ON %s(is_leased, enqueue_at)
		WHERE is_leased = false AND enqueue_at IS NULL`, leaseName, table))
	if err != nil {
		return errors.Errorf("create lease index: %w", err)
	}

	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE INDEX IF NOT EXISTS %s ON %s(enqueue_at)
		WHERE enqueue_at IS NOT NULL`, schedName, table))
	if err != nil {
		return errors.Errorf("create scheduled index: %w", err)
	}

	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE INDEX IF NOT EXISTS %s ON %s(lease_deadline)
		WHERE is_leased = true`, deadlineName, table))
	if err != nil {
		return errors.Errorf("create deadline index: %w", err)
	}

	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE INDEX IF NOT EXISTS %s ON %s(expire_deadline)`, expireName, table))
	if err != nil {
		return errors.Errorf("create expire index: %w", err)
	}

	return nil
}

func (p *PostgresPartition) validateID(id []byte) error {
	_, err := ksuid.Parse(string(id))
	return err
}

func timeToNullable(t time.Time) interface{} {
	if t.IsZero() {
		return nil
	}
	return t.Truncate(time.Microsecond)
}

func timeToMicroseconds(t time.Time) time.Time {
	return t.Truncate(time.Microsecond)
}

func (p *PostgresPartition) Produce(ctx context.Context, batch types.ProduceBatch, now clock.Time) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	pgxBatch := &pgx.Batch{}

	p.mu.Lock()
	for _, req := range batch.Requests {
		for _, item := range req.Items {
			p.uid = p.uid.Next()
			item.ID = []byte(p.uid.String())
			item.CreatedAt = now

			item.ExpireDeadline = timeToMicroseconds(item.ExpireDeadline)
			item.CreatedAt = timeToMicroseconds(item.CreatedAt)
			if !item.LeaseDeadline.IsZero() {
				item.LeaseDeadline = timeToMicroseconds(item.LeaseDeadline)
			}
			if !item.EnqueueAt.IsZero() {
				item.EnqueueAt = timeToMicroseconds(item.EnqueueAt)
			}

			var sourceID interface{}
			if item.SourceID != nil {
				sourceID = string(item.SourceID)
			}

			var query string
			if sourceID != nil {
				query = `
					INSERT INTO ` + p.tableName() + ` (
						id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
						attempts, max_attempts, reference, encoding, kind, payload
					) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
					ON CONFLICT (source_id) WHERE source_id IS NOT NULL DO NOTHING`
			} else {
				query = `
					INSERT INTO ` + p.tableName() + ` (
						id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
						attempts, max_attempts, reference, encoding, kind, payload
					) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`
			}

			insert := pgxBatch.Queue(query,
				string(item.ID),
				sourceID,
				item.IsLeased,
				timeToNullable(item.LeaseDeadline),
				item.ExpireDeadline,
				timeToNullable(item.EnqueueAt),
				item.CreatedAt,
				item.Attempts,
				item.MaxAttempts,
				item.Reference,
				item.Encoding,
				item.Kind,
				item.Payload,
			)
			if item.SourceID != nil {
				insert.Exec(func(tag pgconn.CommandTag) error {
					if tag.RowsAffected() == 0 {
						req.SkipDuplicate(item)
					}
					return nil
				})
			}
		}
	}
	p.mu.Unlock()

	if err := pool.SendBatch(ctx, pgxBatch).Close(); err != nil {
		return errors.Errorf("insert items: %w", err)
	}
	return nil
}

func (p *PostgresPartition) Lease(ctx context.Context, batch types.LeaseBatch, opts LeaseOptions) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return errors.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	query := `
		SELECT id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
		       attempts, max_attempts, reference, encoding, kind, payload
		FROM ` + p.tableName() + `
		WHERE is_leased = false AND enqueue_at IS NULL
		  AND (expire_deadline > $2 OR expire_deadline = $3)
		  AND ($4 = 0 OR attempts < $4)
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`

	limit := batch.TotalRequested

	rows, err := tx.Query(ctx, query, limit, timeToMicroseconds(opts.Now), time.Time{},
		p.info.Queue.MaxAttempts)
	if err != nil {
		return errors.Errorf("query items for lease: %w", err)
	}
	defer rows.Close()

	var items []types.Item
	for ctx.Err() == nil && rows.Next() {
		var item types.Item
		var leaseDeadline, enqueueAt sql.NullTime
		var sourceID sql.NullString

		err := rows.Scan(
			&item.ID,
			&sourceID,
			&item.IsLeased,
			&leaseDeadline,
			&item.ExpireDeadline,
			&enqueueAt,
			&item.CreatedAt,
			&item.Attempts,
			&item.MaxAttempts,
			&item.Reference,
			&item.Encoding,
			&item.Kind,
			&item.Payload,
		)
		if err != nil {
			return errors.Errorf("scan item: %w", err)
		}

		if sourceID.Valid {
			item.SourceID = []byte(sourceID.String)
		}
		if leaseDeadline.Valid {
			item.LeaseDeadline = leaseDeadline.Time
		}
		if enqueueAt.Valid {
			item.EnqueueAt = enqueueAt.Time
		}

		items = append(items, item)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return errors.Errorf("read items for lease: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if len(items) == 0 {
		return tx.Commit(ctx)
	}

	batchIter := batch.Iterator()
	pgxBatch := &pgx.Batch{}
	var placed []*types.Item

	for _, item := range items {
		item.LeaseDeadline = opts.LeaseDeadline
		item.IsLeased = true
		item.Attempts++

		itemPtr := new(types.Item)
		*itemPtr = item

		if !batchIter.Next(itemPtr) {
			break
		}
		placed = append(placed, itemPtr)

		pgxBatch.Queue(`
			UPDATE `+p.tableName()+`
			SET is_leased = true,
				lease_deadline = $1,
				attempts = attempts + 1
			WHERE id = $2`,
			timeToMicroseconds(opts.LeaseDeadline),
			string(item.ID),
		)
	}

	if err := tx.SendBatch(ctx, pgxBatch).Close(); err != nil {
		batch.Unassign(placed)
		return errors.Errorf("update leased item: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		batch.Unassign(placed)
		return errors.Errorf("commit leased items: %w", err)
	}
	return nil
}

func (p *PostgresPartition) Complete(ctx context.Context, batch types.CompleteBatch) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return errors.Errorf("postgres partition %s/%d: begin transaction: %w",
			p.info.Queue.Name, p.info.PartitionNum, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, req := range batch.Requests {
		if err := p.completeItems(ctx, tx, req); err != nil {
			batch.MarkRolledBack()
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		batch.MarkRolledBack()
		return errors.Errorf("postgres partition %s/%d: commit transaction: %w",
			p.info.Queue.Name, p.info.PartitionNum, err)
	}

	return nil
}

func (p *PostgresPartition) Retry(ctx context.Context, batch types.RetryBatch) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return errors.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, req := range batch.Requests {
		if err := p.retryItems(ctx, tx, req); err != nil {
			batch.MarkRolledBack()
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		batch.MarkRolledBack()
		return errors.Errorf("commit transaction: %w", err)
	}

	return nil
}

func (p *PostgresPartition) completeItems(ctx context.Context, tx pgx.Tx, req *types.CompleteRequest) error {
	for _, id := range req.Ids {
		if err := p.validateID(id); err != nil {
			req.Err = reply.NewInvalidOption("invalid storage id; '%s': %s", id, err)
			return nil
		}

		var isLeased bool
		err := tx.QueryRow(ctx,
			`SELECT is_leased FROM `+p.tableName()+` WHERE id = $1 FOR UPDATE`,
			string(id)).Scan(&isLeased)

		if err == pgx.ErrNoRows {
			req.Err = reply.NewInvalidOption("invalid storage id; '%s' does not exist", id)
			return nil
		}
		if err != nil {
			return errors.Errorf("postgres partition %s/%d: failed to check item: %w",
				p.info.Queue.Name, p.info.PartitionNum, err)
		}

		if !isLeased {
			req.Err = reply.NewConflict("item(s) cannot be completed; '%s' is not marked as leased", id)
			return nil
		}

		_, err = tx.Exec(ctx, `DELETE FROM `+p.tableName()+` WHERE id = $1`, string(id))
		if err != nil {
			return errors.Errorf("postgres partition %s/%d: failed to delete item: %w",
				p.info.Queue.Name, p.info.PartitionNum, err)
		}
		req.Completed++
	}
	return nil
}

func (p *PostgresPartition) retryItems(ctx context.Context, tx pgx.Tx, req *types.RetryRequest) error {
	for _, retryItem := range req.Items {
		if err := p.validateID(retryItem.ID); err != nil {
			req.Err = reply.NewInvalidOption("invalid storage id; '%s': %s", retryItem.ID, err)
			return nil
		}

		item := new(types.Item)
		var enqueueAt, leaseDeadline sql.NullTime
		var sourceID sql.NullString
		err := tx.QueryRow(ctx,
			`SELECT id, source_id, is_leased, lease_deadline, enqueue_at, created_at,
		        expire_deadline, attempts, max_attempts, reference, encoding, kind, payload
		 FROM `+p.tableName()+` WHERE id = $1 FOR UPDATE`,
			retryItem.ID).Scan(
			&item.ID,
			&sourceID,
			&item.IsLeased,
			&leaseDeadline,
			&enqueueAt,
			&item.CreatedAt,
			&item.ExpireDeadline,
			&item.Attempts,
			&item.MaxAttempts,
			&item.Reference,
			&item.Encoding,
			&item.Kind,
			&item.Payload,
		)

		if err == pgx.ErrNoRows {
			req.Err = reply.NewInvalidOption("invalid storage id; '%s' does not exist", retryItem.ID)
			return nil
		}
		if err != nil {
			return errors.Errorf("failed to check lease status: %w", err)
		}

		if sourceID.Valid {
			item.SourceID = []byte(sourceID.String)
		}
		if leaseDeadline.Valid {
			item.LeaseDeadline = leaseDeadline.Time
		}
		if enqueueAt.Valid {
			item.EnqueueAt = enqueueAt.Time
		}

		if !item.EnqueueAt.IsZero() {
			if p.conf.Log != nil {
				p.conf.Log.LogAttrs(ctx, slog.LevelWarn, "attempted to retry a scheduled item; reported does not exist",
					slog.String("id", string(retryItem.ID)))
			}
			req.Err = reply.NewInvalidOption("invalid storage id; '%s' does not exist", retryItem.ID)
			return nil
		}

		if !item.IsLeased {
			req.Err = reply.NewConflict("item(s) cannot be retried; '%s' is not marked as leased", retryItem.ID)
			return nil
		}

		var srcID interface{}
		if item.SourceID != nil {
			srcID = string(item.SourceID)
		}

		switch {
		case retryItem.Dead:
			_, err = tx.Exec(ctx, `DELETE FROM `+p.tableName()+` WHERE id = $1`, retryItem.ID)
			if err != nil {
				return errors.Errorf("during Retry() delete dead: %w", err)
			}
		case !retryItem.RetryAt.IsZero() && !retryItem.RetryAt.Before(clock.Now().UTC().Add(time.Millisecond*100)):
			_, err = tx.Exec(ctx, `
			UPDATE `+p.tableName()+`
			SET is_leased = false,
				lease_deadline = NULL,
				enqueue_at = $1
			WHERE id = $2`,
				timeToMicroseconds(retryItem.RetryAt), retryItem.ID)
			if err != nil {
				return errors.Errorf("during Retry() schedule: %w", err)
			}
		default:
			p.uid = p.uid.Next()
			newID := p.uid.String()
			_, err = tx.Exec(ctx, `DELETE FROM `+p.tableName()+` WHERE id = $1`, retryItem.ID)
			if err != nil {
				return errors.Errorf("during Retry() delete for tail placement: %w", err)
			}
			_, err = tx.Exec(ctx, `
			INSERT INTO `+p.tableName()+` (
				id, source_id, is_leased, lease_deadline, enqueue_at,
				created_at, expire_deadline, attempts, max_attempts,
				reference, encoding, kind, payload
			) VALUES ($1, $2, false, NULL, NULL, $3, $4, $5, $6, $7, $8, $9, $10)`,
				newID,
				srcID,
				timeToMicroseconds(item.CreatedAt),
				timeToMicroseconds(item.ExpireDeadline),
				item.Attempts,
				item.MaxAttempts,
				item.Reference,
				item.Encoding,
				item.Kind,
				item.Payload)
			if err != nil {
				return errors.Errorf("during Retry() insert at tail: %w", err)
			}
			req.UnLeased++
		}
		req.Retried++
	}
	return nil
}

func (p *PostgresPartition) List(ctx context.Context, items *[]*types.Item, opts types.ListOptions) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	pivot := ""
	if opts.Pivot != nil {
		if err := p.validateID(opts.Pivot); err != nil {
			return reply.NewInvalidOption("invalid storage id; '%s': %s", opts.Pivot, err)
		}
		pivot = string(opts.Pivot)
	}

	query := `
		SELECT id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
		       attempts, max_attempts, reference, encoding, kind, payload
		FROM ` + p.tableName() + `
		WHERE enqueue_at IS NULL AND id >= $1
		ORDER BY id
		LIMIT $2`

	rows, err := pool.Query(ctx, query, pivot, opts.Limit)
	if err != nil {
		return errors.Errorf("query items: %w", err)
	}
	defer rows.Close()

	for ctx.Err() == nil && rows.Next() {
		item := new(types.Item)
		var leaseDeadline, enqueueAt sql.NullTime
		var sourceID sql.NullString

		err := rows.Scan(
			&item.ID,
			&sourceID,
			&item.IsLeased,
			&leaseDeadline,
			&item.ExpireDeadline,
			&enqueueAt,
			&item.CreatedAt,
			&item.Attempts,
			&item.MaxAttempts,
			&item.Reference,
			&item.Encoding,
			&item.Kind,
			&item.Payload,
		)
		if err != nil {
			return errors.Errorf("scan item: %w", err)
		}

		if sourceID.Valid {
			item.SourceID = []byte(sourceID.String)
		}
		if leaseDeadline.Valid {
			item.LeaseDeadline = leaseDeadline.Time
		}
		if enqueueAt.Valid {
			item.EnqueueAt = enqueueAt.Time
		}

		*items = append(*items, item)
	}

	if err := rows.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func (p *PostgresPartition) ListScheduled(ctx context.Context, items *[]*types.Item, opts types.ListOptions) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	pivot := ""
	if opts.Pivot != nil {
		if err := p.validateID(opts.Pivot); err != nil {
			return reply.NewInvalidOption("invalid storage id; '%s': %s", opts.Pivot, err)
		}
		pivot = string(opts.Pivot)
	}

	query := `
		SELECT id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
		       attempts, max_attempts, reference, encoding, kind, payload
		FROM ` + p.tableName() + `
		WHERE enqueue_at IS NOT NULL AND id >= $1
		ORDER BY id
		LIMIT $2`

	rows, err := pool.Query(ctx, query, pivot, opts.Limit)
	if err != nil {
		return errors.Errorf("query scheduled items: %w", err)
	}
	defer rows.Close()

	for ctx.Err() == nil && rows.Next() {
		item := new(types.Item)
		var leaseDeadline, enqueueAt sql.NullTime
		var sourceID sql.NullString

		err := rows.Scan(
			&item.ID,
			&sourceID,
			&item.IsLeased,
			&leaseDeadline,
			&item.ExpireDeadline,
			&enqueueAt,
			&item.CreatedAt,
			&item.Attempts,
			&item.MaxAttempts,
			&item.Reference,
			&item.Encoding,
			&item.Kind,
			&item.Payload,
		)
		if err != nil {
			return errors.Errorf("scan item: %w", err)
		}

		if sourceID.Valid {
			item.SourceID = []byte(sourceID.String)
		}
		if leaseDeadline.Valid {
			item.LeaseDeadline = leaseDeadline.Time
		}
		if enqueueAt.Valid {
			item.EnqueueAt = enqueueAt.Time
		}

		*items = append(*items, item)
	}

	if err := rows.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func (p *PostgresPartition) Add(ctx context.Context, items []*types.Item, now clock.Time) (types.CountDelta, error) {
	if len(items) == 0 {
		return types.CountDelta{}, reply.NewInvalidOption("items is invalid; cannot be empty")
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return types.CountDelta{}, err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return types.CountDelta{}, err
	}

	pgxBatch := &pgx.Batch{}
	var delta types.CountDelta

	p.mu.Lock()
	for _, item := range items {
		p.uid = p.uid.Next()
		item.ID = []byte(p.uid.String())
		item.CreatedAt = now

		item.ExpireDeadline = timeToMicroseconds(item.ExpireDeadline)
		item.CreatedAt = timeToMicroseconds(item.CreatedAt)
		if !item.LeaseDeadline.IsZero() {
			item.LeaseDeadline = timeToMicroseconds(item.LeaseDeadline)
		}
		if !item.EnqueueAt.IsZero() {
			item.EnqueueAt = timeToMicroseconds(item.EnqueueAt)
		}

		var sourceID interface{}
		if item.SourceID != nil {
			sourceID = string(item.SourceID)
		}

		var query string
		if sourceID != nil {
			query = `
				INSERT INTO ` + p.tableName() + ` (
					id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
					attempts, max_attempts, reference, encoding, kind, payload
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
				ON CONFLICT (source_id) WHERE source_id IS NOT NULL DO NOTHING`
		} else {
			query = `
				INSERT INTO ` + p.tableName() + ` (
					id, source_id, is_leased, lease_deadline, expire_deadline, enqueue_at, created_at,
					attempts, max_attempts, reference, encoding, kind, payload
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`
		}

		pgxBatch.Queue(query,
			string(item.ID),
			sourceID,
			item.IsLeased,
			timeToNullable(item.LeaseDeadline),
			item.ExpireDeadline,
			timeToNullable(item.EnqueueAt),
			item.CreatedAt,
			item.Attempts,
			item.MaxAttempts,
			item.Reference,
			item.Encoding,
			item.Kind,
			item.Payload,
		).Exec(func(tag pgconn.CommandTag) error {
			delta = delta.Add(item.CountDelta(int(tag.RowsAffected())))
			return nil
		})
	}
	p.mu.Unlock()

	if err := pool.SendBatch(ctx, pgxBatch).Close(); err != nil {
		return types.CountDelta{}, errors.Errorf("insert items: %w", err)
	}
	return delta, nil
}

func (p *PostgresPartition) FindSourceIDs(ctx context.Context, sourceIDs []types.ItemID, found *[]types.ItemID) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	wanted := make([]string, 0, len(sourceIDs))
	for _, source := range sourceIDs {
		wanted = append(wanted, string(source))
	}

	rows, err := pool.Query(ctx, `SELECT source_id FROM `+p.tableName()+` WHERE source_id = ANY($1)`, wanted)
	if err != nil {
		return errors.Errorf("query source ids: %w", err)
	}
	defer rows.Close()

	for ctx.Err() == nil && rows.Next() {
		var source string
		if err := rows.Scan(&source); err != nil {
			return errors.Errorf("scan source id: %w", err)
		}
		*found = append(*found, types.ItemID(source))
	}
	if err := rows.Err(); err != nil {
		return errors.Errorf("read source ids: %w", err)
	}
	return ctx.Err()
}

func (p *PostgresPartition) Delete(ctx context.Context, ids []types.ItemID) error {
	if len(ids) == 0 {
		return reply.NewInvalidOption("ids is invalid; cannot be empty")
	}

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	pgxBatch := &pgx.Batch{}

	for _, id := range ids {
		if err := p.validateID(id); err != nil {
			return reply.NewInvalidOption("invalid storage id; '%s': %s", id, err)
		}

		pgxBatch.Queue(`DELETE FROM `+p.tableName()+` WHERE id = $1`, string(id))
	}

	if err := pool.SendBatch(ctx, pgxBatch).Close(); err != nil {
		return errors.Errorf("delete items: %w", err)
	}
	return nil
}

func (p *PostgresPartition) Clear(ctx context.Context, req types.ClearRequest) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	var conditions []string

	if req.Scheduled {
		conditions = append(conditions, `enqueue_at IS NOT NULL`)
	}

	if req.Queue {
		if req.Destructive {
			conditions = append(conditions, `enqueue_at IS NULL`)
		} else {
			conditions = append(conditions, `enqueue_at IS NULL AND is_leased = false`)
		}
	}

	if len(conditions) == 0 {
		return nil
	}

	query := `DELETE FROM ` + p.tableName() + ` WHERE ` + conditions[0]
	for i := 1; i < len(conditions); i++ {
		query += ` OR ` + conditions[i]
	}

	_, err = pool.Exec(ctx, query)
	if err != nil {
		return errors.Errorf("clear failed: %w", err)
	}
	return nil
}

func (p *PostgresPartition) Stats(ctx context.Context, stats *types.PartitionStats, now clock.Time) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	query := `
		SELECT
			COUNT(*) FILTER (WHERE enqueue_at IS NULL) as total,
			COUNT(*) FILTER (WHERE is_leased = true AND enqueue_at IS NULL) as num_leased,
			COUNT(*) FILTER (WHERE enqueue_at IS NOT NULL) as scheduled,
			COALESCE(AVG(EXTRACT(EPOCH FROM ($1 - created_at))) FILTER (WHERE enqueue_at IS NULL), 0) as avg_age_seconds,
			COALESCE(AVG(EXTRACT(EPOCH FROM (lease_deadline - $1))) FILTER (WHERE is_leased = true), 0) as avg_leased_age_seconds
		FROM ` + p.tableName()

	var total, numLeased, scheduled int
	var avgAgeSeconds, avgLeasedAgeSeconds float64

	err = pool.QueryRow(ctx, query, now).Scan(&total, &numLeased, &scheduled, &avgAgeSeconds, &avgLeasedAgeSeconds)
	if err != nil {
		return errors.Errorf("query stats: %w", err)
	}

	stats.Total = total
	stats.NumLeased = numLeased
	stats.Scheduled = scheduled
	stats.AverageAge = clock.Duration(avgAgeSeconds * float64(time.Second))
	stats.AverageLeasedAge = clock.Duration(avgLeasedAgeSeconds * float64(time.Second))

	return nil
}

const (
	actionPageColumns = `id, source_id, is_leased, attempts, lease_deadline, expire_deadline,
		enqueue_at, created_at, max_attempts, reference, encoding, kind, payload`
	scheduledPageColumns = `id, NULL::text, false, attempts, lease_deadline, expire_deadline,
		enqueue_at, NULL::timestamptz, 0, '', '', '', NULL::bytea`
)

func (p *PostgresPartition) ScanForScheduled(ctx context.Context, scan *types.LifeCycleScan, now clock.Time) error {
	query := pageQuery{columns: scheduledPageColumns, filter: `enqueue_at IS NOT NULL`}
	return p.readLifeCyclePage(ctx, scan, query, func(item types.Item) {
		if item.EnqueueAt.After(now) {
			scan.SeeEnqueueAt(item.EnqueueAt)
			return
		}
		scan.Add(types.Action{
			Action:       types.ActionQueueScheduledItem,
			PartitionNum: p.info.PartitionNum,
			Queue:        p.info.Queue.Name,
			Item:         item,
		})
	})
}

func (p *PostgresPartition) ScanForActions(ctx context.Context, scan *types.LifeCycleScan, now clock.Time) error {
	query := pageQuery{
		columns:   actionPageColumns,
		filter:    `(enqueue_at IS NULL OR enqueue_at <= $4)`,
		filterArg: now,
	}
	return p.readLifeCyclePage(ctx, scan, query, func(item types.Item) {
		if item.IsLeased && !item.LeaseDeadline.After(now) {
			scan.Add(types.Action{
				Action:       types.ActionLeaseExpired,
				PartitionNum: p.info.PartitionNum,
				Queue:        p.info.Queue.Name,
				Item:         item,
			})
			return
		}

		if item.IsLeased {
			scan.SeeLeaseDeadline(item.LeaseDeadline)
			return
		}

		if item.EnqueueAt.IsZero() && item.AtMaxAttempts(p.info.Queue.MaxAttempts) {
			scan.Add(types.Action{
				Action:       types.ActionItemMaxAttempts,
				PartitionNum: p.info.PartitionNum,
				Queue:        p.info.Queue.Name,
				Item:         item,
			})
			return
		}

		if item.IsExpired(now) {
			scan.Add(types.Action{
				Action:       types.ActionItemExpired,
				PartitionNum: p.info.PartitionNum,
				Queue:        p.info.Queue.Name,
				Item:         item,
			})
			return
		}
		scan.SeeExpireDeadline(item.ExpireDeadline)
	})
}

type pageQuery struct {
	columns   string
	filter    string
	filterArg any
}

func (p *PostgresPartition) readLifeCyclePage(ctx context.Context, scan *types.LifeCycleScan, page pageQuery,
	visit func(types.Item)) error {

	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	tail := string(scan.Last)
	if !scan.MidPass() {
		err := pool.QueryRow(ctx, `SELECT id FROM `+p.tableName()+` ORDER BY id DESC LIMIT 1`).Scan(&tail)
		if errors.Is(err, pgx.ErrNoRows) {
			scan.EndPass()
			return nil
		}
		if err != nil {
			return errors.Errorf("query partition tail: %w", err)
		}
	}

	limit := min(LifeCyclePageSize, p.conf.ScanBatchSize)

	query := `
		SELECT ` + page.columns + `
		FROM ` + p.tableName() + `
		WHERE id > $1 AND id <= $2 AND ` + page.filter + `
		ORDER BY id
		LIMIT $3`
	args := []any{string(scan.Pivot), tail, limit}
	if page.filterArg != nil {
		args = append(args, page.filterArg)
	}

	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()

	var pivot string
	var read int
	for ctx.Err() == nil && rows.Next() {
		var item types.Item
		var leaseDeadline, expireDeadline, enqueueAt, createdAt sql.NullTime
		var sourceID sql.NullString

		err := rows.Scan(
			&item.ID,
			&sourceID,
			&item.IsLeased,
			&item.Attempts,
			&leaseDeadline,
			&expireDeadline,
			&enqueueAt,
			&createdAt,
			&item.MaxAttempts,
			&item.Reference,
			&item.Encoding,
			&item.Kind,
			&item.Payload,
		)
		if err != nil {
			return err
		}

		if sourceID.Valid {
			item.SourceID = []byte(sourceID.String)
		}
		if leaseDeadline.Valid {
			item.LeaseDeadline = leaseDeadline.Time
		}
		if expireDeadline.Valid {
			item.ExpireDeadline = expireDeadline.Time
		}
		if enqueueAt.Valid {
			item.EnqueueAt = enqueueAt.Time
		}
		if createdAt.Valid {
			item.CreatedAt = createdAt.Time
		}

		visit(item)
		pivot = string(item.ID)
		read++
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}

	if read < limit {
		scan.EndPass()
		return nil
	}
	scan.Pivot, scan.Last = types.ItemID(pivot), types.ItemID(tail)
	return nil
}

func (p *PostgresPartition) TakeAction(ctx context.Context, batch types.LifeCycleBatch, state *types.PartitionState) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}

	if err := p.ensureTable(ctx, pool); err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return errors.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var expired int
	var delta types.CountDelta
	p.mu.Lock()
	for i := range batch.Requests {
		for _, action := range batch.Requests[i].Actions {
			switch action.Action {
			case types.ActionLeaseExpired:
				var exists bool
				err := tx.QueryRow(ctx,
					`SELECT EXISTS(SELECT 1 FROM `+p.tableName()+` WHERE id = $1)`,
					string(action.Item.ID)).Scan(&exists)
				if err != nil {
					p.mu.Unlock()
					return errors.Errorf("check item existence: %w", err)
				}

				if !exists {
					if p.conf.Log != nil {
						p.conf.Log.Warn("unable to find item while processing action; ignoring action",
							"id", string(action.Item.ID), "action", types.ActionToString(action.Action))
					}
					continue
				}

				p.uid = p.uid.Next()
				newID := p.uid.String()

				createdAt := timeToMicroseconds(action.Item.CreatedAt)
				expireDeadline := timeToMicroseconds(action.Item.ExpireDeadline)
				enqueueAt := action.Item.EnqueueAt
				if !enqueueAt.IsZero() {
					enqueueAt = timeToMicroseconds(enqueueAt)
				}

				var sourceID interface{}
				if action.Item.SourceID != nil {
					sourceID = string(action.Item.SourceID)
				}

				_, err = tx.Exec(ctx, `DELETE FROM `+p.tableName()+` WHERE id = $1`, action.Item.ID)
				if err != nil {
					p.mu.Unlock()
					return errors.Errorf("delete expired item: %w", err)
				}

				_, err = tx.Exec(ctx, `
					INSERT INTO `+p.tableName()+` (
						id, source_id, is_leased, lease_deadline, enqueue_at,
						created_at, expire_deadline, attempts, max_attempts,
						reference, encoding, kind, payload
					)
					VALUES ($1, $2, false, NULL, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
					newID,
					sourceID,
					timeToNullable(enqueueAt),
					createdAt,
					expireDeadline,
					action.Item.Attempts,
					action.Item.MaxAttempts,
					action.Item.Reference,
					action.Item.Encoding,
					action.Item.Kind,
					action.Item.Payload)
				if err != nil {
					p.mu.Unlock()
					return errors.Errorf("insert requeued item: %w", err)
				}
				expired++

			case types.ActionItemExpired, types.ActionItemMaxAttempts, types.ActionDeleteItem:
				var deleted types.Item
				var enqueueAt sql.NullTime
				err = tx.QueryRow(ctx, `DELETE FROM `+p.tableName()+
					` WHERE id = $1 RETURNING is_leased, enqueue_at`, action.Item.ID).Scan(&deleted.IsLeased, &enqueueAt)
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				if err != nil {
					p.mu.Unlock()
					return errors.Errorf("delete item: %w", err)
				}
				deleted.EnqueueAt = enqueueAt.Time
				delta = delta.Add(deleted.CountDelta(-1))

			case types.ActionQueueScheduledItem:
				tag, err := tx.Exec(ctx, `UPDATE `+p.tableName()+` SET enqueue_at = NULL WHERE id = $1 AND enqueue_at IS NOT NULL`, action.Item.ID)
				if err != nil {
					p.mu.Unlock()
					return errors.Errorf("queue scheduled item: %w", err)
				}
				if tag.RowsAffected() == 1 {
					delta = delta.Add(types.ScheduledToUnleased())
				}

			default:
				assert.Unreachable(fmt.Sprintf("undefined action kind '0x%X'", int(action.Action)))
			}
		}
	}
	p.mu.Unlock()

	if err := tx.Commit(ctx); err != nil {
		return errors.Errorf("commit transaction: %w", err)
	}
	state.LeasesExpired(expired)
	delta.Apply(state)
	return nil
}

func (p *PostgresPartition) Info() types.PartitionInfo {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.info
}

func (p *PostgresPartition) UpdateQueueInfo(info types.QueueInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.info.Queue = info
}

func (p *PostgresPartition) DeleteStorage(ctx context.Context) error {
	pool, err := p.conf.getOrCreatePool(ctx)
	if err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS `+p.tableName()); err != nil {
		return errors.Errorf("drop table %s: %w", p.tableName(), err)
	}
	p.tableOnce = sync.Once{}
	p.tableErr = nil
	return nil
}

func (p *PostgresPartition) Close(ctx context.Context) error {
	p.conf.Close()
	return nil
}
