package mongo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/TykTechnologies/storage/persistent/internal/types"
)

func TestMongoOptsBuilderServerMonitoringMode(t *testing.T) {
	poll, stream := options.ServerMonitoringModePoll, options.ServerMonitoringModeStream

	tests := []struct {
		name    string
		url     string
		want    *string
		wantErr bool
	}{
		{
			name: "no options",
			url:  "mongodb://localhost:27017/db",
		},
		{
			name: "option not set",
			url:  "mongodb://localhost:27017/db?appName=x&maxPoolSize=8",
		},
		{
			name: "poll",
			url:  "mongodb://user:pass@h1:27017,h2:27017/db?appName=x&serverMonitoringMode=poll&tls=true",
			want: &poll,
		},
		{
			name: "stream",
			url:  "mongodb://localhost:27017/?serverMonitoringMode=stream",
			want: &stream,
		},
		{
			name: "option names are case insensitive",
			url:  "mongodb://localhost:27017/?servermonitoringmode=poll",
			want: &poll,
		},
		{
			name:    "invalid value is rejected",
			url:     "mongodb://localhost:27017/?serverMonitoringMode=nope",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mongoOptsBuilder(&types.ClientOpts{ConnectionString: tt.url})
			if tt.wantErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, tt.want, got.ServerMonitoringMode)
		})
	}
}
