package cachefile

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/sagernet/bbolt"
	bboltErrors "github.com/sagernet/bbolt/errors"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/service/filemanager"
)

// Opening the cache database waits for the file lock another instance may hold: the
// start a stop left behind, still closing. The open loop used to try ten times with a
// one-second timeout and never look at cancellation, so a start given up while it
// waited went on waiting for about ten seconds, then either failed the next start
// with "initialize cache-file: timeout" or took the lock itself after the stop, and
// the start after it timed out instead.
//
// The loop now waits in short slices and checks the start's context between them: a
// cancelled open returns within a slice, with the context's error, and never holds
// the lock after its start was given up. Uncancelled, it waits as long as before
// (cacheOpenBudget, the old ten one-second tries) and a corrupted database is reset
// as before. Variables for the tests.
var (
	cacheOpenBudget = 10 * time.Second
	cacheOpenSlice  = 100 * time.Millisecond
)

// openDatabase opens the cache database, waiting for its lock until ctx is done or
// cacheOpenBudget passes. The database it returns is checked; a corrupted one is
// removed and opened again, as the start always did.
func (c *CacheFile) openDatabase(ctx context.Context, fileMode os.FileMode) (*bbolt.DB, error) {
	deadline := time.Now().Add(cacheOpenBudget)
	resets, failures := 0, 0
	var err error
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if err == nil {
				err = bboltErrors.ErrTimeout
			}
			return nil, err
		}
		options := databaseOptions
		options.Timeout = min(cacheOpenSlice, remaining)
		var db *bbolt.DB
		db, err = bbolt.Open(c.path, fileMode, &options)
		if err == nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				// given up while the lock was taken: never hold it after the stop
				db.Close()
				return nil, ctxErr
			}
			err = checkDatabase(db)
			if err == nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					db.Close()
					return nil, ctxErr
				}
				return db, nil
			}
			db.Close()
		} else if errors.Is(err, bboltErrors.ErrTimeout) {
			continue // locked by another instance: check the context and try again
		} else if !E.IsMulti(err, bboltErrors.ErrInvalid, bboltErrors.ErrChecksum, bboltErrors.ErrVersionMismatch) {
			failures++
			if failures >= 10 {
				return nil, err
			}
			if ctxErr := sleepContext(ctx, 100*time.Millisecond); ctxErr != nil {
				return nil, ctxErr
			}
			continue
		}
		// corrupted: reset it and open again, as before
		c.logger.Error("database corrupted: ", err, ": resetting")
		if rmErr := filemanager.Remove(c.ctx, c.path); rmErr != nil {
			return nil, E.Errors(err, E.Cause(rmErr, "reset database"))
		}
		resets++
		if resets >= 10 {
			return nil, err
		}
	}
}

// sleepContext waits for d, returning the context's error if it ends first.
func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
