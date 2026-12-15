package aerospike

import (
	"strings"
	"sync"
	"time"

	asl "github.com/bsv-blockchain/aerospike-client-go/v8/logger"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// retryCauseFormat is the format of the debug line the Aerospike client writes on each of the three
// paths of its command loop that retry a command: no connection from the pool, a failed write to the
// socket, and a network error or timeout reading the answer. The client writes it nowhere else.
const retryCauseFormat = "Node %s: %s"

// retryCauseLogInterval is the least time between two logged retry lines.
const retryCauseLogInterval = time.Second

var installRetryCauseLoggerOnce sync.Once

// installRetryCauseLogger makes the client's process-wide logger a retryCauseLogger and turns the
// client's debug lines on. The client's logger is not safe to change while commands run, so it is
// installed once, before the first client is made.
func installRetryCauseLogger(logger ulogger.Logger) {
	installRetryCauseLoggerOnce.Do(func() {
		asl.Logger.SetLogger(newRetryCauseLogger(logger.Warnf, time.Now))
		asl.Logger.SetLevel(asl.DEBUG)
	})
}

// retryCauseLogger keeps only the client's retry lines: it counts each by cause and logs at most one
// a second, with the number held back since the last.
type retryCauseLogger struct {
	warnf func(format string, args ...interface{})
	now   func() time.Time

	mu      sync.Mutex
	lastLog time.Time
	held    int
}

func newRetryCauseLogger(warnf func(format string, args ...interface{}), now func() time.Time) *retryCauseLogger {
	return &retryCauseLogger{warnf: warnf, now: now}
}

// Printf is called by the client for every line at its level; all but the retry lines are dropped.
func (l *retryCauseLogger) Printf(format string, v ...any) {
	if format != retryCauseFormat || len(v) != 2 {
		return
	}

	node, _ := v[0].(string)
	msg, _ := v[1].(string)
	cause := retryCause(msg)

	if prometheusClientRetryCauses != nil {
		prometheusClientRetryCauses.WithLabelValues(cause).Inc()
	}

	l.mu.Lock()

	now := l.now()
	if !l.lastLog.IsZero() && now.Sub(l.lastLog) < retryCauseLogInterval {
		l.held++
		l.mu.Unlock()

		return
	}

	held := l.held
	l.held = 0
	l.lastLog = now
	l.mu.Unlock()

	l.warnf("[aerospike] client retry on node %s, cause %s, %d more since the last line: %s", node, cause, held, msg)
}

// retryCause names the error of a retry line with one of a few fixed labels, so the counter's
// label set stays small.
func retryCause(msg string) string {
	m := strings.ToLower(msg)

	switch {
	case strings.Contains(m, "connection pool is empty"):
		return "pool_empty"
	case strings.Contains(m, "connection pool is exhausted"):
		return "pool_exhausted"
	case strings.Contains(m, "timeout") || strings.Contains(m, "timed out"):
		return "timeout"
	case strings.Contains(m, "connection refused") || strings.Contains(m, "no route to host"):
		return "connect"
	case strings.Contains(m, "connection reset") || strings.Contains(m, "broken pipe") || strings.Contains(m, "eof"):
		return "reset"
	default:
		return "other"
	}
}
