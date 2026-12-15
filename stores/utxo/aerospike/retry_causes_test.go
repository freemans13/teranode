package aerospike

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// TestRetryCauseLogger pins that only the client's retry line is counted, by cause, and that the
// warn log is held to one line a second with the count of the lines held back.
func TestRetryCauseLogger(t *testing.T) {
	InitPrometheusMetrics()

	cases := []struct {
		name   string
		format string
		args   []any
		cause  string // empty: dropped
	}{
		{"pool empty", retryCauseFormat, []any{"BB9 127.0.0.1:3000", "ResultCode: NO_AVAILABLE_CONNECTIONS_TO_NODE, Iteration: 0, InDoubt: false, Node: BB9: connection pool is empty. This happens when no connections were available"}, "pool_empty"},
		{"pool exhausted", retryCauseFormat, []any{"BB9 127.0.0.1:3000", "Connection pool is exhausted. This happens when all connection are in-use already"}, "pool_exhausted"},
		{"read timeout", retryCauseFormat, []any{"BB9 127.0.0.1:3000", "ResultCode: TIMEOUT, Iteration: 1: read tcp 127.0.0.1:51234->127.0.0.1:3000: i/o timeout"}, "timeout"},
		{"reset", retryCauseFormat, []any{"BB9 127.0.0.1:3000", "ResultCode: NETWORK_ERROR: read tcp 127.0.0.1:51234->127.0.0.1:3000: read: connection reset by peer"}, "reset"},
		{"refused", retryCauseFormat, []any{"BB9 127.0.0.1:3000", "dial tcp 127.0.0.1:3000: connect: connection refused"}, "connect"},
		{"other", retryCauseFormat, []any{"BB9 127.0.0.1:3000", "ResultCode: SERVER_NOT_AVAILABLE"}, "other"},
		{"received bytes", "Node %s: Received %d bytes, command type: %s", []any{"BB9 127.0.0.1:3000", 120, "batch"}, ""},
		{"tend", "Node %s refresh failed: %s", []any{"BB9 127.0.0.1:3000", "ResultCode: TIMEOUT"}, ""},
		{"tend partitions", "Node %s: partition generation changed from %d to %d", []any{"BB9 127.0.0.1:3000", 4, 5}, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var lines []string

			l := newRetryCauseLogger(func(format string, args ...interface{}) { lines = append(lines, fmt.Sprintf(format, args...)) }, time.Now)

			counted := func(cause string) float64 {
				return testutil.ToFloat64(prometheusClientRetryCauses.WithLabelValues(cause))
			}

			var before float64
			if tc.cause != "" {
				before = counted(tc.cause)
			}

			l.Printf(tc.format, tc.args...)

			if tc.cause == "" {
				require.Empty(t, lines)
				return
			}

			require.Equal(t, before+1, counted(tc.cause))
			require.Len(t, lines, 1)
			require.Contains(t, lines[0], "cause "+tc.cause)
		})
	}

	t.Run("one line a second", func(t *testing.T) {
		var lines []string

		now := time.Unix(1000, 0)
		l := newRetryCauseLogger(func(format string, args ...interface{}) { lines = append(lines, fmt.Sprintf(format, args...)) }, func() time.Time { return now })
		line := []any{"BB9 127.0.0.1:3000", "i/o timeout"}

		l.Printf(retryCauseFormat, line...)
		now = now.Add(400 * time.Millisecond)
		l.Printf(retryCauseFormat, line...)
		l.Printf(retryCauseFormat, line...)
		require.Len(t, lines, 1)

		now = now.Add(time.Second)
		l.Printf(retryCauseFormat, line...)
		require.Len(t, lines, 2)
		require.Contains(t, lines[1], "2 more since the last line")
	})
}
