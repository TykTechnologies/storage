package redisv9

import (
	"context"
	"crypto/tls"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/TykTechnologies/storage/temporal/internal/helper"
	"github.com/TykTechnologies/storage/temporal/internal/tlsconfig"
	"github.com/TykTechnologies/storage/temporal/temperr"

	"github.com/redis/go-redis/v9"

	"github.com/TykTechnologies/storage/temporal/model"
)

type RedisV9 struct {
	connector model.Connector
	client    redis.UniversalClient

	cfg       *model.RedisOptions
	onConnect func(context.Context) error
	retryCfg  *model.RetryOptions

	// closed flips on Disconnect so PoolStats can error instead of reporting
	// counters for a closed pool (go-redis' PoolStats has no closed check).
	// The pointer comes from closedFlagFor, keyed by the client, so every
	// handler on the same client shares one flag no matter how it was
	// constructed — including through wrapper connectors that only surface
	// the client via As().
	closed *atomic.Bool
}

// closedFlags maps a live client to the closed flag shared by every handler
// built on it. It is keyed by the client — the resource whose lifecycle the
// flag tracks — rather than by connector identity, so a wrapper connector that
// delegates As() to an inner *RedisV9 still shares the inner flag.
//
// The keys are weak pointers: the registry must not keep a client alive. A
// client that is dropped without Disconnect is then garbage collected as before,
// and its connections closed with it; its entry is removed by a cleanup.
// Disconnect removes the entry too. Existing handlers hold the flag pointer
// directly and keep observing its value after removal.
var (
	closedFlagsMu sync.Mutex
	closedFlags   = map[any]*atomic.Bool{}
)

// closedFlagFor returns the shared closed flag for client, creating it on
// first use. Handlers built from an already-disconnected client get a fresh
// (open) flag; such handlers are misuse and fail on every command anyway.
// A client type other than the ones go-redis builds, and a nil client, get a
// new flag per handler, so a Disconnect through one handler is not seen by
// another.
func closedFlagFor(client redis.UniversalClient) *atomic.Bool {
	switch c := client.(type) {
	case *redis.Client:
		return registerClosedFlag(c)
	case *redis.ClusterClient:
		return registerClosedFlag(c)
	case *redis.Ring:
		return registerClosedFlag(c)
	default:
		return &atomic.Bool{}
	}
}

func registerClosedFlag[T any](client *T) *atomic.Bool {
	// runtime.AddCleanup panics on a nil pointer. A wrapper connector may hand
	// back a nil client; it then fails on its first command, as before.
	if client == nil {
		return &atomic.Bool{}
	}

	key := weak.Make(client)

	closedFlagsMu.Lock()
	defer closedFlagsMu.Unlock()

	if flag, ok := closedFlags[key]; ok {
		return flag
	}

	flag := &atomic.Bool{}
	closedFlags[key] = flag

	runtime.AddCleanup(client, forgetClosedFlagKey, any(key))

	return flag
}

// forgetClosedFlag drops the registry entry for client. Handlers keep their
// flag pointer and its value.
func forgetClosedFlag(client redis.UniversalClient) {
	switch c := client.(type) {
	case *redis.Client:
		forgetClosedFlagKey(weak.Make(c))
	case *redis.ClusterClient:
		forgetClosedFlagKey(weak.Make(c))
	case *redis.Ring:
		forgetClosedFlagKey(weak.Make(c))
	}
}

func forgetClosedFlagKey(key any) {
	closedFlagsMu.Lock()
	defer closedFlagsMu.Unlock()

	delete(closedFlags, key)
}

// NewList returns a new RedisV9 instance.
func NewRedisV9WithOpts(options ...model.Option) (*RedisV9, error) {
	baseConfig := &model.BaseConfig{}
	for _, opt := range options {
		opt.Apply(baseConfig)
	}

	universalOpts, err := buildUniversalOptions(baseConfig)
	if err != nil {
		return nil, err
	}

	opts := baseConfig.RedisConfig
	driver := &RedisV9{cfg: opts}

	if baseConfig.RetryConfig != nil {
		driver.retryCfg = baseConfig.RetryConfig
	}

	if baseConfig.OnConnect != nil {
		driver.onConnect = baseConfig.OnConnect
	}

	var client redis.UniversalClient

	switch {
	case opts.MasterName != "":
		client = redis.NewFailoverClient(universalOpts.Failover())
	case opts.EnableCluster:
		client = redis.NewClusterClient(universalOpts.Cluster())
	default:
		client = redis.NewClient(universalOpts.Simple())
	}

	driver.client = client
	driver.closed = closedFlagFor(client)

	return driver, nil
}

// buildUniversalOptions maps a BaseConfig into go-redis UniversalOptions. It is
// kept separate from client construction so the option mapping (in particular
// the credentials-provider wiring) can be unit tested without a live Redis.
func buildUniversalOptions(baseConfig *model.BaseConfig) (*redis.UniversalOptions, error) {
	opts := baseConfig.RedisConfig
	if opts == nil {
		return nil, temperr.InvalidOptionsType
	}

	// poolSize applies per cluster node and not for the whole cluster.
	poolSize := 500
	if opts.MaxActive > 0 {
		poolSize = opts.MaxActive
	}

	timeout := 5 * time.Second
	if opts.Timeout != 0 {
		timeout = time.Duration(opts.Timeout) * time.Second
	}

	var tlsConfig *tls.Config

	if baseConfig.TLS != nil && baseConfig.TLS.Enable {
		var err error
		tlsConfig, err = tlsconfig.HandleTLS(baseConfig.TLS)
		if err != nil {
			return nil, err
		}
	}

	universalOpts := &redis.UniversalOptions{
		Addrs:            helper.GetRedisAddrs(opts),
		MasterName:       opts.MasterName,
		SentinelPassword: opts.SentinelPassword,
		Username:         opts.Username,
		Password:         opts.Password,
		DB:               opts.Database,
		DialTimeout:      timeout,
		ReadTimeout:      timeout,
		WriteTimeout:     timeout,
		ConnMaxIdleTime:  240 * timeout,
		PoolSize:         poolSize,
		TLSConfig:        tlsConfig,
	}

	if baseConfig.RetryConfig != nil {
		universalOpts.MaxRetries = baseConfig.RetryConfig.MaxRetries
		universalOpts.MinRetryBackoff = baseConfig.RetryConfig.MinRetryBackoff
		universalOpts.MaxRetryBackoff = baseConfig.RetryConfig.MaxRetryBackoff
	}

	if baseConfig.OnConnect != nil {
		universalOpts.OnConnect = func(ctx context.Context, _ *redis.Conn) error {
			return baseConfig.OnConnect(ctx)
		}
	}

	// A credentials provider supplies rotating, short-lived credentials (e.g.
	// cloud IAM auth tokens) on each new connection. It takes precedence over
	// the static username/password, which are cleared to avoid ambiguity.
	if baseConfig.CredentialsProvider != nil {
		provider := baseConfig.CredentialsProvider
		universalOpts.CredentialsProviderContext = func(ctx context.Context) (string, string, error) {
			return provider(ctx)
		}
		universalOpts.Username = ""
		universalOpts.Password = ""
	}

	return universalOpts, nil
}

// NewRedisV9WithConnection returns a new redisv8List instance with a custom redis connection.
func NewRedisV9WithConnection(conn model.Connector) (*RedisV9, error) {
	var client redis.UniversalClient
	if conn == nil || !conn.As(&client) {
		return nil, temperr.InvalidConnector
	}

	// The flag is looked up by client, so it is shared with whichever
	// connector owns this client — even when conn is a wrapper and not a
	// *RedisV9 itself.
	return &RedisV9{connector: conn, client: client, closed: closedFlagFor(client)}, nil
}
