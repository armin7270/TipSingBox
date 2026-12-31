package cachefile

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sagernet/bbolt"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/htest"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"

	"github.com/stretchr/testify/require"
)

// A start given up while the cache database is locked by another instance (the start
// left behind by a stop) must return at once, not after the whole open loop: the loop
// that ignored cancellation held the next start for about ten seconds and then failed
// it with "initialize cache-file: timeout", even though nothing was wrong with the
// database itself.
func TestH_CacheOpenCancelledWhileLockedReturnsPromptly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	holder, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	require.NoError(t, err)
	defer holder.Close()

	c := New(context.Background(), log.NewNOPFactory().NewLogger("cache"), option.CacheFileOptions{Path: path})
	ctx, cancel := context.WithCancel(context.Background())
	scope := adapter.NewScope(ctx, log.NewNOPFactory().Logger())
	started := make(chan error, 1)
	go func() {
		started <- scope.Start("cache-file", c, adapter.StartStateInitialize)
	}()

	// let the open loop reach the locked database, then give the start up, as a stop does
	time.Sleep(300 * time.Millisecond)
	cancelledAt := time.Now()
	cancel()
	select {
	case err := <-started:
		require.ErrorIs(t, err, context.Canceled)
		require.Less(t, time.Since(cancelledAt), time.Second,
			"a cancelled cache open returns promptly, not after the open loop")
	case <-time.After(3 * time.Second):
		t.Fatal("the cancelled cache open did not return")
	}
	require.NoError(t, scope.Close())
	require.Nil(t, c.DB, "a cancelled open holds no database")

	// once the holder lets go, the same database opens: the cancelled attempt left
	// no lock of its own behind
	require.NoError(t, holder.Close())
	c = openTestCache(t, option.CacheFileOptions{Path: path})
	require.NotNil(t, c.DB)
}

// An unlocked cache database opens as before, and closing releases it for the next start.
func TestH_CacheOpenUnlockedOpensAndReleases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	c := openTestCache(t, option.CacheFileOptions{Path: path})
	require.NotNil(t, c.DB)
	require.NoError(t, c.SaveBinary("k", &adapter.SavedBinary{Content: []byte("v")}))
	// openTestCache's scope close is exercised by reopening the same path
	require.NoError(t, htest.Close(c))

	c = openTestCache(t, option.CacheFileOptions{Path: path})
	require.Equal(t, []byte("v"), c.LoadBinary("k").Content)
}

// A database locked only briefly still opens once the holder lets go: waiting for
// the lock, uncancelled, is what the loop always did.
func TestH_CacheOpenWaitsForLockRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	holder, err := bbolt.Open(path, 0o666, &bbolt.Options{Timeout: time.Second})
	require.NoError(t, err)
	go func() {
		time.Sleep(300 * time.Millisecond)
		holder.Close()
	}()
	c := openTestCache(t, option.CacheFileOptions{Path: path})
	require.NotNil(t, c.DB)
}

// A corrupted cache database is still reset and opened again.
func TestH_CacheOpenResetsCorruptedDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.db")
	require.NoError(t, os.WriteFile(path, []byte("not a bbolt database, just garbage bytes........"), 0o666))
	c := openTestCache(t, option.CacheFileOptions{Path: path})
	require.NotNil(t, c.DB)
	require.NoError(t, c.SaveBinary("k", &adapter.SavedBinary{Content: []byte("v")}))
	require.Equal(t, []byte("v"), c.LoadBinary("k").Content)
}
