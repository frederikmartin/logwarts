package output

import (
	"testing"
	"time"
)

func TestFormatValue(t *testing.T) {
	timestamp := time.Date(2018, 11, 30, 22, 24, 10, 186641000, time.UTC)
	tests := []struct {
		name         string
		value        any
		databaseType string
		want         string
	}{
		{"null", nil, "VARCHAR", "NULL"},
		{"text", "GET /", "VARCHAR", "GET /"},
		{"integer", int64(200), "INTEGER", "200"},
		{"double", 0.002, "DOUBLE", "0.002"},
		{"date", time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC), "DATE", "2024-01-02"},
		{"time", time.Date(1, 1, 1, 12, 34, 56, 500000000, time.UTC), "TIME", "12:34:56.5"},
		{"timestamp", timestamp, "TIMESTAMP", "2018-11-30 22:24:10.186641"},
		{"timestamp without fraction", timestamp.Truncate(time.Second), "TIMESTAMP", "2018-11-30 22:24:10"},
		{"timestamp in nanoseconds", timestamp.Add(123), "TIMESTAMP_NS", "2018-11-30 22:24:10.186641123"},
		{"timestamp with time zone", timestamp, "TIMESTAMPTZ", "2018-11-30 22:24:10.186641+00:00"},
		{"blob", []byte("a\x00\\"), "BLOB", `a\x00\x5C`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FormatValue(tt.value, tt.databaseType); got != tt.want {
				t.Errorf("FormatValue(%v, %q) = %q, want %q", tt.value, tt.databaseType, got, tt.want)
			}
		})
	}
}
