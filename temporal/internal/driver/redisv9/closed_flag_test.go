package redisv9

import (
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TykTechnologies/storage/temporal/model"
)

// collected runs the garbage collector until the weak pointer is cleared.
func collected[T any](p weak.Pointer[T]) bool {
	for range 100 {
		runtime.GC()

		if p.Value() == nil {
			return true
		}

		time.Sleep(time.Millisecond)
	}

	return false
}

// registered reports whether the registry still has an entry for key; the
// entry is removed by a cleanup that runs after the client is collected.
func registered(key any) bool {
	for range 100 {
		closedFlagsMu.Lock()
		_, ok := closedFlags[key]
		closedFlagsMu.Unlock()

		if !ok {
			return false
		}

		runtime.GC()
		time.Sleep(time.Millisecond)
	}

	return true
}

// registerAndDrop builds a client, registers its closed flag and drops the
// client without closing it, returning a weak pointer to it.
func registerAndDrop[T any, P interface {
	*T
	redis.UniversalClient
}](newClient func() P) weak.Pointer[T] {
	c := newClient()
	closedFlagFor(c)

	return weak.Make((*T)(c))
}

// A client dropped without Disconnect must stay collectable: the closed-flag
// registry must not keep it, and the connections of its pool, alive.
func TestClosedFlagRegistry_DoesNotKeepClientsAlive(t *testing.T) {
	t.Run("client", func(t *testing.T) {
		p := registerAndDrop(func() *redis.Client {
			return redis.NewClient(&redis.Options{Addr: "localhost:6379"})
		})

		assert.True(t, collected(p), "the registry kept the client alive")
		assert.False(t, registered(any(p)), "the registry entry was not removed")
	})

	t.Run("cluster client", func(t *testing.T) {
		p := registerAndDrop(func() *redis.ClusterClient {
			return redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"localhost:6379"}})
		})

		assert.True(t, collected(p), "the registry kept the client alive")
		assert.False(t, registered(any(p)), "the registry entry was not removed")
	})

	t.Run("ring", func(t *testing.T) {
		p := registerAndDrop(func() *redis.Ring {
			return redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"a": "localhost:6379"}})
		})

		assert.True(t, collected(p), "the registry kept the client alive")
		assert.False(t, registered(any(p)), "the registry entry was not removed")
	})

	t.Run("driver dropped without Disconnect", func(t *testing.T) {
		p := registerAndDrop(func() *redis.Client {
			driver, err := NewRedisV9WithOpts(model.WithRedisConfig(&model.RedisOptions{Host: "localhost", Port: 6379}))
			require.NoError(t, err)

			c, ok := driver.client.(*redis.Client)
			require.True(t, ok)

			return c
		})

		assert.True(t, collected(p), "the registry kept the client alive")
	})
}

// Handlers on the same client still share one flag, and Disconnect still
// removes the entry.
func TestClosedFlagRegistry_SharedAndForgotten(t *testing.T) {
	c := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

	t.Cleanup(func() { _ = c.Close() })

	a, b := closedFlagFor(c), closedFlagFor(c)
	require.Same(t, a, b)

	forgetClosedFlag(c)
	assert.NotSame(t, a, closedFlagFor(c), "a new flag after the entry was removed")

	forgetClosedFlag(c)
}
