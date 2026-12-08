package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"

	_ "github.com/go-sql-driver/mysql"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/patterns"
)

// Dialect is the SQL flavour a projection talks to.
type Dialect string

const (
	DialectMySQL  Dialect = "mysql"
	DialectSQLite Dialect = "sqlite"
)

// SQLRunner is the minimal connection surface the projection needs. It is an
// interface so the query-building logic can be tested without a live database.
type SQLRunner interface {
	Exec(ctx context.Context, query string, args ...any) (int64, error)
	Query(ctx context.Context, query string, args ...any) ([]map[string]any, error)
}

// SQLRunnerDB adapts *sql.DB to SQLRunner.
type SQLRunnerDB struct {
	DB *sql.DB
}

func (r *SQLRunnerDB) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	result, err := r.DB.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// Query runs a select and returns column-name keyed rows.
func (r *SQLRunnerDB) Query(ctx context.Context, query string, args ...any) ([]map[string]any, error) {
	rows, err := r.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			switch value := values[i].(type) {
			case []byte:
				row[column] = string(value)
			default:
				row[column] = value
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// BuildMySQLDSN turns ORDERFLOW_DB_URL into a go-sql-driver DSN. A bare DSN is
// passed through untouched so a local profile can point at a Unix socket.
func BuildMySQLDSN(raw string) (string, error) {
	if !strings.Contains(raw, "://") {
		return raw, nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid database url: %w", err)
	}
	if parsed.Scheme != "mysql" {
		return "", fmt.Errorf("unsupported database scheme %q", parsed.Scheme)
	}
	user := ""
	password := ""
	if parsed.User != nil {
		user = parsed.User.Username()
		password, _ = parsed.User.Password()
	}
	database := strings.TrimPrefix(parsed.Path, "/")
	query := parsed.Query()
	query.Set("parseTime", "false")
	return fmt.Sprintf("%s:%s@tcp(%s)/%s?%s", user, password, parsed.Host, database, query.Encode()), nil
}

// OpenMySQL opens a small, recycled pool sized for RDS Proxy.
func OpenMySQL(dsn string, poolSize int, recycle time.Duration) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	if poolSize < 1 {
		poolSize = 5
	}
	db.SetMaxOpenConns(poolSize)
	db.SetMaxIdleConns(poolSize)
	db.SetConnMaxLifetime(recycle)
	return db, nil
}

const tsLayout = "2006-01-02 15:04:05.999999"

type statsKey struct {
	day      string
	currency string
}

type revenueAcc struct {
	amount decimal.Decimal
	orders int
}

// SQLProjection is the Aurora read model plus the aggregate stats store.
type SQLProjection struct {
	runner  SQLRunner
	dialect Dialect
	breaker *patterns.CircuitBreaker

	mu             sync.Mutex
	pendingRevenue map[statsKey]revenueAcc
	pendingSKUs    map[statsKey]int
}

// NewSQLProjection wires a projection over runner for dialect.
func NewSQLProjection(runner SQLRunner, dialect Dialect, breaker *patterns.CircuitBreaker) *SQLProjection {
	if breaker == nil {
		breaker = patterns.NewCircuitBreaker("aurora", patterns.DefaultBreakerConfig(), nil)
	}
	return &SQLProjection{
		runner:         runner,
		dialect:        dialect,
		breaker:        breaker,
		pendingRevenue: map[statsKey]revenueAcc{},
		pendingSKUs:    map[statsKey]int{},
	}
}

func (p *SQLProjection) exec(ctx context.Context, query string, args ...any) (int64, error) {
	rows, err := patterns.CallT(p.breaker, func() (int64, error) {
		return p.runner.Exec(ctx, query, args...)
	})
	if err != nil {
		return 0, mapDBError(err)
	}
	return rows, nil
}

func (p *SQLProjection) query(ctx context.Context, query string, args ...any) ([]map[string]any, error) {
	rows, err := patterns.CallT(p.breaker, func() ([]map[string]any, error) {
		return p.runner.Query(ctx, query, args...)
	})
	if err != nil {
		return nil, mapDBError(err)
	}
	return rows, nil
}

func mapDBError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := domain.AsDomainError(err); ok {
		return err
	}
	return domain.NewDependencyError("aurora query failed", domain.Field("reason", err.Error()))
}

// CreateSchema creates the projection tables for the configured dialect.
func (p *SQLProjection) CreateSchema(ctx context.Context) error {
	statements, err := schemaStatements(p.dialect)
	if err != nil {
		return err
	}
	for _, statement := range statements {
		if _, err := p.exec(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func schemaStatements(dialect Dialect) ([]string, error) {
	switch dialect {
	case DialectMySQL:
		return mysqlSchema, nil
	case DialectSQLite:
		return sqliteSchema, nil
	default:
		return nil, domain.NewDependencyError("unsupported dialect for schema", domain.Field("dialect", string(dialect)))
	}
}

// UpsertProjection writes the order, updating every mutable column on conflict.
func (p *SQLProjection) UpsertProjection(ctx context.Context, order *domain.Order) error {
	lines := make([]map[string]any, len(order.Lines))
	for i, line := range order.Lines {
		lines[i] = line.ToRecord()
	}
	linesJSON, err := json.Marshal(lines)
	if err != nil {
		return err
	}
	values := []any{
		order.OrderID.String(),
		order.CustomerID,
		string(order.Status),
		string(order.Currency),
		order.Total().String(),
		string(linesJSON),
		order.Version,
		order.CreatedAt.UTC().Format(tsLayout),
		order.UpdatedAt.UTC().Format(tsLayout),
	}
	query, err := p.upsertOrderStatement()
	if err != nil {
		return err
	}
	_, err = p.exec(ctx, query, values...)
	return err
}

func (p *SQLProjection) upsertOrderStatement() (string, error) {
	const columns = "(order_id, customer_id, status, currency, total_amount, lines_json, version, created_at, updated_at)"
	const placeholders = "(?, ?, ?, ?, ?, ?, ?, ?, ?)"
	switch p.dialect {
	case DialectMySQL:
		return "INSERT INTO orders " + columns + " VALUES " + placeholders +
			" ON DUPLICATE KEY UPDATE status = VALUES(status), total_amount = VALUES(total_amount)," +
			" lines_json = VALUES(lines_json), version = VALUES(version), updated_at = VALUES(updated_at)", nil
	case DialectSQLite:
		return "INSERT INTO orders " + columns + " VALUES " + placeholders +
			" ON CONFLICT(order_id) DO UPDATE SET status = excluded.status," +
			" total_amount = excluded.total_amount, lines_json = excluded.lines_json," +
			" version = excluded.version, updated_at = excluded.updated_at", nil
	default:
		return "", domain.NewDependencyError(fmt.Sprintf("unsupported dialect for upsert: %s", p.dialect))
	}
}

// ListByCustomer returns the customer's projection rows, newest first.
func (p *SQLProjection) ListByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]*domain.Order, error) {
	if limit < 1 {
		limit = 1
	}
	if limit > 200 {
		limit = 200
	}
	query := "SELECT order_id, customer_id, status, currency, total_amount, lines_json, version, created_at, updated_at FROM orders WHERE customer_id = ?"
	args := []any{customerID}
	if status != nil {
		query += " AND status = ?"
		args = append(args, string(*status))
	}
	query += " ORDER BY updated_at DESC LIMIT ?"
	args = append(args, limit)

	rows, err := p.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	orders := make([]*domain.Order, 0, len(rows))
	for _, row := range rows {
		order, err := rowToOrder(row)
		if err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	return orders, nil
}

// Get loads one projection row.
func (p *SQLProjection) Get(ctx context.Context, orderID domain.OrderID) (*domain.Order, error) {
	rows, err := p.query(ctx,
		"SELECT order_id, customer_id, status, currency, total_amount, lines_json, version, created_at, updated_at FROM orders WHERE order_id = ?",
		orderID.String())
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, domain.NewNotFound("order not found in read model", domain.Field("order_id", orderID.String()))
	}
	return rowToOrder(rows[0])
}

// CountByStatus groups orders created in the window by status.
func (p *SQLProjection) CountByStatus(ctx context.Context, sinceDays int) (map[string]int, error) {
	cutoff := time.Now().UTC().AddDate(0, 0, -sinceDays).Format(tsLayout)
	rows, err := p.query(ctx,
		"SELECT status, COUNT(*) AS total FROM orders WHERE created_at >= ? GROUP BY status", cutoff)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, row := range rows {
		counts[conv.String(row["status"])] = conv.Int(row["total"])
	}
	return counts, nil
}

// AddDailyStats adds one revenue row.
func (p *SQLProjection) AddDailyStats(ctx context.Context, day, currency string, ordersCount int, revenue domain.Money) error {
	query, err := p.dailyStatsStatement()
	if err != nil {
		return err
	}
	_, err = p.exec(ctx, query, day, currency, ordersCount, revenue.Amount.String())
	return err
}

func (p *SQLProjection) dailyStatsStatement() (string, error) {
	const columns = "(stat_day, currency, orders_count, revenue)"
	const placeholders = "(?, ?, ?, ?)"
	switch p.dialect {
	case DialectMySQL:
		return "INSERT INTO order_daily_stats " + columns + " VALUES " + placeholders +
			" ON DUPLICATE KEY UPDATE orders_count = orders_count + VALUES(orders_count)," +
			" revenue = revenue + VALUES(revenue)", nil
	case DialectSQLite:
		return "INSERT INTO order_daily_stats " + columns + " VALUES " + placeholders +
			" ON CONFLICT(stat_day, currency) DO UPDATE SET" +
			" orders_count = orders_count + excluded.orders_count," +
			" revenue = revenue + excluded.revenue", nil
	default:
		return "", domain.NewDependencyError(fmt.Sprintf("unsupported dialect for stats upsert: %s", p.dialect))
	}
}

// AddRevenue buffers a revenue increment until Flush.
func (p *SQLProjection) AddRevenue(ctx context.Context, currency string, amount domain.Money, day string, orders int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := statsKey{day: day, currency: currency}
	current := p.pendingRevenue[key]
	current.amount = current.amount.Add(amount.Amount)
	current.orders += orders
	p.pendingRevenue[key] = current
	return nil
}

// RecordSKUSales buffers a SKU increment until Flush.
func (p *SQLProjection) RecordSKUSales(ctx context.Context, day, sku string, quantity int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pendingSKUs[statsKey{day: day, currency: sku}] += quantity
	return nil
}

// TopSKUs returns the day's best sellers.
func (p *SQLProjection) TopSKUs(ctx context.Context, day string, limit int) ([]domain.SKUCount, error) {
	if limit < 1 {
		limit = 10
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := p.query(ctx,
		"SELECT sku, units FROM order_daily_skus WHERE stat_day = ? ORDER BY units DESC, sku ASC LIMIT ?",
		day, limit)
	if err != nil {
		return nil, err
	}
	out := make([]domain.SKUCount, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.SKUCount{SKU: conv.String(row["sku"]), Units: conv.Int(row["units"])})
	}
	return out, nil
}

// Revenue returns the accumulated revenue for a day/currency.
func (p *SQLProjection) Revenue(ctx context.Context, day, currency string) (domain.Money, error) {
	rows, err := p.query(ctx,
		"SELECT revenue FROM order_daily_stats WHERE stat_day = ? AND currency = ?", day, currency)
	if err != nil {
		return domain.Money{}, err
	}
	if len(rows) == 0 {
		return domain.ZeroMoney(domain.Currency(currency)), nil
	}
	return domain.ParseMoney(conv.String(rows[0]["revenue"]), domain.Currency(currency))
}

// OrderCount returns the accumulated order count for a day/currency.
func (p *SQLProjection) OrderCount(ctx context.Context, day, currency string) (int, error) {
	rows, err := p.query(ctx,
		"SELECT orders_count FROM order_daily_stats WHERE stat_day = ? AND currency = ?", day, currency)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	return conv.Int(rows[0]["orders_count"]), nil
}

// RecordStatusCounts adds status counts immediately (they are already grouped by
// the caller).
func (p *SQLProjection) RecordStatusCounts(ctx context.Context, day string, counts map[string]int) error {
	query, err := p.statusCountStatement()
	if err != nil {
		return err
	}
	for status, count := range counts {
		if _, err := p.exec(ctx, query, day, status, count); err != nil {
			return err
		}
	}
	return nil
}

func (p *SQLProjection) statusCountStatement() (string, error) {
	const columns = "(stat_day, status, orders)"
	const placeholders = "(?, ?, ?)"
	switch p.dialect {
	case DialectMySQL:
		return "INSERT INTO order_daily_status " + columns + " VALUES " + placeholders +
			" ON DUPLICATE KEY UPDATE orders = orders + VALUES(orders)", nil
	case DialectSQLite:
		return "INSERT INTO order_daily_status " + columns + " VALUES " + placeholders +
			" ON CONFLICT(stat_day, status) DO UPDATE SET orders = orders + excluded.orders", nil
	default:
		return "", domain.NewDependencyError(fmt.Sprintf("unsupported dialect for status upsert: %s", p.dialect))
	}
}

// StatusCountsForDay returns the aggregated counts for a day.
func (p *SQLProjection) StatusCountsForDay(ctx context.Context, day string) (map[string]int, error) {
	rows, err := p.query(ctx,
		"SELECT status, orders FROM order_daily_status WHERE stat_day = ?", day)
	if err != nil {
		return nil, err
	}
	out := map[string]int{}
	for _, row := range rows {
		out[conv.String(row["status"])] = conv.Int(row["orders"])
	}
	return out, nil
}

// Flush collapses buffered counters into one upsert per row.
func (p *SQLProjection) Flush(ctx context.Context) error {
	p.mu.Lock()
	revenue := p.pendingRevenue
	skus := p.pendingSKUs
	p.pendingRevenue = map[statsKey]revenueAcc{}
	p.pendingSKUs = map[statsKey]int{}
	p.mu.Unlock()

	for key, acc := range revenue {
		money, err := domain.NewMoney(acc.amount, domain.Currency(key.currency))
		if err != nil {
			return err
		}
		if err := p.AddDailyStats(ctx, key.day, key.currency, acc.orders, money); err != nil {
			return err
		}
	}
	skuQuery, err := p.skuStatement()
	if err != nil {
		return err
	}
	for key, units := range skus {
		if _, err := p.exec(ctx, skuQuery, key.day, key.currency, units); err != nil {
			return err
		}
	}
	return nil
}

func (p *SQLProjection) skuStatement() (string, error) {
	const columns = "(stat_day, sku, units)"
	const placeholders = "(?, ?, ?)"
	switch p.dialect {
	case DialectMySQL:
		return "INSERT INTO order_daily_skus " + columns + " VALUES " + placeholders +
			" ON DUPLICATE KEY UPDATE units = units + VALUES(units)", nil
	case DialectSQLite:
		return "INSERT INTO order_daily_skus " + columns + " VALUES " + placeholders +
			" ON CONFLICT(stat_day, sku) DO UPDATE SET units = units + excluded.units", nil
	default:
		return "", domain.NewDependencyError(fmt.Sprintf("unsupported dialect for sku upsert: %s", p.dialect))
	}
}

func rowToOrder(row map[string]any) (*domain.Order, error) {
	orderID, err := domain.ParseUUID(conv.String(row["order_id"]))
	if err != nil {
		return nil, err
	}
	currency, err := domain.ParseCurrency(conv.String(row["currency"]))
	if err != nil {
		return nil, err
	}
	status, err := domain.ParseOrderStatus(conv.String(row["status"]))
	if err != nil {
		return nil, err
	}
	createdAt, err := parseDBTime(conv.String(row["created_at"]))
	if err != nil {
		return nil, err
	}
	updatedAt, err := parseDBTime(conv.String(row["updated_at"]))
	if err != nil {
		return nil, err
	}
	order := &domain.Order{
		OrderID:    orderID,
		CustomerID: conv.String(row["customer_id"]),
		Currency:   currency,
		Status:     status,
		Version:    conv.Int(row["version"]),
		CreatedAt:  createdAt,
		UpdatedAt:  updatedAt,
	}
	var lines []map[string]any
	if err := json.Unmarshal([]byte(conv.String(row["lines_json"])), &lines); err != nil {
		return nil, domain.NewDependencyError("corrupt lines_json", domain.Field("order_id", orderID.String()))
	}
	for _, record := range lines {
		line, err := domain.OrderLineFromRecord(record)
		if err != nil {
			return nil, err
		}
		order.Lines = append(order.Lines, line)
	}
	return order, nil
}

func parseDBTime(raw string) (time.Time, error) {
	for _, layout := range []string{tsLayout, time.RFC3339Nano} {
		if parsed, err := time.Parse(layout, raw); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, domain.NewDependencyError("invalid timestamp in read model", domain.Field("value", raw))
}

var mysqlSchema = []string{
	`CREATE TABLE IF NOT EXISTS orders (
		order_id VARCHAR(36) PRIMARY KEY,
		customer_id VARCHAR(64) NOT NULL,
		status VARCHAR(16) NOT NULL,
		currency VARCHAR(3) NOT NULL,
		total_amount DECIMAL(18,2) NOT NULL,
		lines_json TEXT NOT NULL,
		version INT NOT NULL,
		created_at DATETIME(6) NOT NULL,
		updated_at DATETIME(6) NOT NULL,
		KEY ix_orders_customer_status (customer_id, status),
		KEY ix_orders_status_created (status, created_at)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	`CREATE TABLE IF NOT EXISTS order_daily_stats (
		stat_day VARCHAR(10) NOT NULL,
		currency VARCHAR(3) NOT NULL,
		orders_count INT NOT NULL,
		revenue DECIMAL(18,2) NOT NULL,
		PRIMARY KEY (stat_day, currency)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	`CREATE TABLE IF NOT EXISTS order_daily_status (
		stat_day VARCHAR(10) NOT NULL,
		status VARCHAR(16) NOT NULL,
		orders INT NOT NULL,
		PRIMARY KEY (stat_day, status)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	`CREATE TABLE IF NOT EXISTS order_daily_skus (
		stat_day VARCHAR(10) NOT NULL,
		sku VARCHAR(64) NOT NULL,
		units INT NOT NULL,
		PRIMARY KEY (stat_day, sku)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
}

var sqliteSchema = []string{
	`CREATE TABLE IF NOT EXISTS orders (
		order_id TEXT PRIMARY KEY,
		customer_id TEXT NOT NULL,
		status TEXT NOT NULL,
		currency TEXT NOT NULL,
		total_amount TEXT NOT NULL,
		lines_json TEXT NOT NULL,
		version INTEGER NOT NULL,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS ix_orders_customer_status ON orders (customer_id, status)`,
	`CREATE INDEX IF NOT EXISTS ix_orders_status_created ON orders (status, created_at)`,
	`CREATE TABLE IF NOT EXISTS order_daily_stats (
		stat_day TEXT NOT NULL,
		currency TEXT NOT NULL,
		orders_count INTEGER NOT NULL,
		revenue TEXT NOT NULL,
		PRIMARY KEY (stat_day, currency)
	)`,
	`CREATE TABLE IF NOT EXISTS order_daily_status (
		stat_day TEXT NOT NULL,
		status TEXT NOT NULL,
		orders INTEGER NOT NULL,
		PRIMARY KEY (stat_day, status)
	)`,
	`CREATE TABLE IF NOT EXISTS order_daily_skus (
		stat_day TEXT NOT NULL,
		sku TEXT NOT NULL,
		units INTEGER NOT NULL,
		PRIMARY KEY (stat_day, sku)
	)`,
}
