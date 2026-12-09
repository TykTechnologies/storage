package postgres

import (
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"

	"github.com/TykTechnologies/storage/persistent/internal/types"
)

// timeZoneMatcher is the expression gorm's PostgreSQL driver uses to take the
// time zone from the connection string.
var timeZoneMatcher = regexp.MustCompile("(time_zone|TimeZone)=(.*?)($|&| )")

// newDialector returns the gorm dialector for dsn. Without TLS cipher suites it is
// postgres.Open(dsn). With them, it parses dsn the way gorm's driver does and
// applies the cipher suites to every TLS config pgx builds from the connection
// string: the main one and each fallback (for example with sslmode=prefer).
func newDialector(dsn string, opts *types.ClientOpts) (gorm.Dialector, error) {
	if len(opts.TLSCipherSuites) == 0 {
		return postgres.Open(dsn), nil
	}

	config, err := connConfig(dsn, opts)
	if err != nil {
		return nil, err
	}

	return postgres.New(postgres.Config{Conn: stdlib.OpenDB(*config)}), nil
}

// connConfig parses dsn as gorm's PostgreSQL driver does and applies the TLS
// cipher suites of opts to each TLS config in it.
func connConfig(dsn string, opts *types.ClientOpts) (*pgx.ConnConfig, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse connection string: %w", err)
	}

	if result := timeZoneMatcher.FindStringSubmatch(dsn); len(result) > 2 {
		config.RuntimeParams["timezone"] = result[2]
	}

	opts.ApplyTLSCipherSuites(config.TLSConfig)

	for _, fallback := range config.Fallbacks {
		opts.ApplyTLSCipherSuites(fallback.TLSConfig)
	}

	return config, nil
}
