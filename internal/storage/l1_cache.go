package storage

import (
	"sync"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/obs"
)

// CachedPollEntry stores a poll snapshot in the local in-memory L1 cache.
type CachedPollEntry struct {
	Poll     domain.Poll
	StoredAt time.Time
}

// LocalPollCache implements the L1 In-Memory Cache on the Poll Read Service.
// In SIS #1 back-of-the-envelope calculations, 100,000 active polls take ~100 MB,
// which easily fits inside each application instance's RAM with a 1-second TTL.
//
// SIS #4 adds two things:
//   - stale-if-error: an entry is kept for staleFor after it stops being fresh. When Redis is
//     unavailable, GetStale still answers from it, marked as degraded.
//   - a janitor that deletes entries older than ttl+staleFor, so memory follows the polls that
//     are being read instead of every poll ever read (SIS #3 never deleted entries).
type LocalPollCache struct {
	name     string
	mu       sync.RWMutex
	entries  map[string]CachedPollEntry
	ttl      time.Duration
	staleFor time.Duration
	stop     chan struct{}
	once     sync.Once
}

// NewLocalPollCache creates an L1 cache with the configured time-to-live (e.g., 1 second).
// A ttl of 0 disables it: every Get misses and Set stores nothing.
func NewLocalPollCache(ttl time.Duration) *LocalPollCache {
	return NewNamedCache("l1", ttl, 0)
}

// NewNamedCache creates a cache whose entries can be served stale for staleFor after the ttl.
// Its metrics carry name. Call Close to stop the janitor.
func NewNamedCache(name string, ttl, staleFor time.Duration) *LocalPollCache {
	c := &LocalPollCache{name: name, entries: make(map[string]CachedPollEntry), ttl: ttl, staleFor: staleFor, stop: make(chan struct{})}
	if ttl > 0 {
		go c.janitor()
	}
	return c
}

// Close stops the janitor.
func (c *LocalPollCache) Close() { c.once.Do(func() { close(c.stop) }) }

func (c *LocalPollCache) janitor() {
	every := max((c.ttl+c.staleFor)/2, 100*time.Millisecond)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case now := <-ticker.C:
			c.mu.Lock()
			for id, e := range c.entries {
				if now.Sub(e.StoredAt) > c.ttl+c.staleFor {
					delete(c.entries, id)
				}
			}
			n := len(c.entries)
			c.mu.Unlock()
			obs.CacheEntries.WithLabelValues(c.name).Set(float64(n))
		}
	}
}

// Get retrieves a poll from L1 cache if present and not expired.
func (c *LocalPollCache) Get(pollID string) (domain.Poll, bool) {
	if c.ttl <= 0 {
		obs.Cache.WithLabelValues(c.name, "miss").Inc()
		return domain.Poll{}, false
	}
	c.mu.RLock()
	entry, found := c.entries[pollID]
	c.mu.RUnlock()

	if !found || time.Since(entry.StoredAt) >= c.ttl {
		obs.Cache.WithLabelValues(c.name, "miss").Inc()
		return domain.Poll{}, false
	}
	obs.Cache.WithLabelValues(c.name, "hit").Inc()
	return clonePoll(entry.Poll), true
}

// GetStale returns an entry that is no older than ttl+staleFor, with its age. It is the
// fallback used only when the source of truth cannot be reached.
func (c *LocalPollCache) GetStale(pollID string) (domain.Poll, time.Duration, bool) {
	c.mu.RLock()
	entry, found := c.entries[pollID]
	c.mu.RUnlock()
	age := time.Since(entry.StoredAt)
	if !found || age > c.ttl+c.staleFor {
		return domain.Poll{}, 0, false
	}
	obs.Cache.WithLabelValues(c.name, "stale").Inc()
	return clonePoll(entry.Poll), age, true
}

// Set stores a poll snapshot in the L1 cache for the configured TTL duration.
func (c *LocalPollCache) Set(poll domain.Poll) {
	if c.ttl <= 0 {
		return
	}
	c.mu.Lock()
	c.entries[poll.PollID] = CachedPollEntry{Poll: clonePoll(poll), StoredAt: time.Now()}
	c.mu.Unlock()
}

// Invalidate removes a poll from the L1 cache immediately (used on poll creation or manual close).
func (c *LocalPollCache) Invalidate(pollID string) {
	c.mu.Lock()
	delete(c.entries, pollID)
	c.mu.Unlock()
}

// Len returns the number of entries, fresh or stale.
func (c *LocalPollCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}

func clonePoll(src domain.Poll) domain.Poll {
	copiedOptions := make([]domain.PollOption, len(src.Options))
	copy(copiedOptions, src.Options)
	src.Options = copiedOptions
	return src
}
