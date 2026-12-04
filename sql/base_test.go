package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/LYZR-OSS/cloudrift-go/core"
)

// fakeConnector is an in-process driver.Connector that counts physical
// connections, so the pool behaviour of dbBackend is observable without a
// database.
type fakeConnector struct {
	mu     sync.Mutex
	opened int
	closed int
	err    error
}

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	c.opened++
	return &fakeConn{c: c}, nil
}

func (c *fakeConnector) Driver() driver.Driver { return nil }

func (c *fakeConnector) counts() (opened, closed int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opened, c.closed
}

type fakeConn struct{ c *fakeConnector }

func (f *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (f *fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }
func (f *fakeConn) Close() error {
	f.c.mu.Lock()
	defer f.c.mu.Unlock()
	f.c.closed++
	return nil
}

// Ping makes PingContext reach the connector.
func (f *fakeConn) Ping(context.Context) error { return nil }

func TestWithoutPoolEveryConnectionIsFresh(t *testing.T) {
	ctx := context.Background()
	c := &fakeConnector{}
	b := newDBBackend("test", "test db", c, Config{})
	defer func() { _ = b.Close(ctx) }()

	for i := 0; i < 3; i++ {
		conn, err := b.Connect(ctx)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		if err := conn.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	// Python's non-pooled connect(): a new physical connection per call, and
	// release really closes it — that is what keeps token auth fresh.
	if opened, closed := c.counts(); opened != 3 || closed != 3 {
		t.Fatalf("opened/closed = %d/%d; want 3/3", opened, closed)
	}
}

func TestWithPoolConnectionsAreReused(t *testing.T) {
	ctx := context.Background()
	c := &fakeConnector{}
	b := newDBBackend("test", "test db", c, Config{Pool: true, PoolMaxSize: 4})
	defer func() { _ = b.Close(ctx) }()

	for i := 0; i < 3; i++ {
		conn, err := b.Connect(ctx)
		if err != nil {
			t.Fatalf("Connect: %v", err)
		}
		_ = conn.Close()
	}
	if opened, closed := c.counts(); opened != 1 || closed != 0 {
		t.Fatalf("opened/closed = %d/%d; want 1/0", opened, closed)
	}
	if got := b.DB().Stats().MaxOpenConnections; got != 4 {
		t.Fatalf("MaxOpenConnections = %d; want 4", got)
	}
}

func TestPoolMaxSizeDefaultsToTen(t *testing.T) {
	b := newDBBackend("test", "test db", &fakeConnector{}, Config{Pool: true})
	defer func() { _ = b.Close(context.Background()) }()
	if got := b.DB().Stats().MaxOpenConnections; got != 10 {
		t.Fatalf("MaxOpenConnections = %d; want 10 (Python's pool_max_size default)", got)
	}
}

func TestCloseClosesPooledConnections(t *testing.T) {
	ctx := context.Background()
	c := &fakeConnector{}
	b := newDBBackend("test", "test db", c, Config{Pool: true})
	conn, _ := b.Connect(ctx)
	_ = conn.Close()
	closedHook := false
	b.onClose = append(b.onClose, func() { closedHook = true })
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, closed := c.counts(); closed != 1 || !closedHook {
		t.Fatalf("closed = %d, hook = %v; want the idle connection and hooks closed", closed, closedHook)
	}
}

func TestConnectErrorTranslation(t *testing.T) {
	ctx := context.Background()

	// A driver failure becomes ErrSQLConnection.
	b := newDBBackend("test", "test db", &fakeConnector{err: errors.New("refused")}, Config{})
	defer func() { _ = b.Close(ctx) }()
	_, err := b.Connect(ctx)
	if !errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("err = %v; want core.ErrSQLConnection", err)
	}

	// A token failure stays ErrSQLAuth (Python re-raises SQLAuthError as is).
	authErr := fmt.Errorf("%w: token endpoint down", core.ErrSQLAuth)
	b2 := newDBBackend("test", "test db", &fakeConnector{err: authErr}, Config{})
	defer func() { _ = b2.Close(ctx) }()
	_, err = b2.Connect(ctx)
	if !errors.Is(err, core.ErrSQLAuth) || errors.Is(err, core.ErrSQLConnection) {
		t.Fatalf("err = %v; want core.ErrSQLAuth only", err)
	}
}

func TestHealthCheck(t *testing.T) {
	ctx := context.Background()
	up := newDBBackend("test", "test db", &fakeConnector{}, Config{})
	defer func() { _ = up.Close(ctx) }()
	if !up.HealthCheck(ctx) {
		t.Fatal("HealthCheck = false; want true")
	}
	down := newDBBackend("test", "test db", &fakeConnector{err: errors.New("refused")}, Config{})
	defer func() { _ = down.Close(ctx) }()
	if down.HealthCheck(ctx) {
		t.Fatal("HealthCheck = true; want false")
	}
}
