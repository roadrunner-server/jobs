package jobs

import (
	"context"
	stderr "errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/pool/v2/payload"
	staticPool "github.com/roadrunner-server/pool/v2/pool/static_pool"
	"github.com/roadrunner-server/pool/v2/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// testSpan starts a span on the plugin tracer, the way the listener does before
// it dispatches a job.
func testSpan(p *Plugin) trace.Span {
	_, span := p.tracer.Tracer(PluginName).Start(context.Background(), "test")
	return span
}

// A pool that refuses the job is a protocol level error: the job is negatively
// acknowledged and counted as failed.
func TestPluginExecutePoolError(t *testing.T) {
	p := newTestPlugin(t, &Config{})
	pool := &fakePool{execErr: stderr.New("no free workers")}
	jb := &fakeJob{id: "job-1", body: []byte("body")}

	p.Execute([]byte("ctx"), pool, jb, testSpan(p), time.Now().UTC())

	assert.Equal(t, 1, pool.execs)
	assert.Equal(t, 1, jb.nacks)
	assert.Zero(t, jb.acks)
	assert.Equal(t, uint64(1), p.metrics.jobsErr.Load())
	assert.Zero(t, p.metrics.jobsOk.Load())
}

// A worker that never writes a response leaves Execute on its own timer, which
// nacks the job rather than blocking the poller forever.
func TestPluginExecuteNoResponse(t *testing.T) {
	p := newTestPlugin(t, &Config{})
	pool := &fakePool{}
	jb := &fakeJob{id: "job-1", body: []byte("body")}

	requireReturns(t, func() {
		p.Execute([]byte("ctx"), pool, jb, testSpan(p), time.Now().UTC())
	})

	assert.Equal(t, 1, pool.execs)
	assert.Equal(t, 1, jb.nacks)
	assert.Zero(t, jb.acks)
	assert.Equal(t, uint64(1), p.metrics.jobsErr.Load())
	assert.Zero(t, p.metrics.jobsOk.Load())
}

type seqExecPool struct {
	errs   []error
	onCall func(call int)
	calls  int
}

func (s *seqExecPool) Workers() []*worker.Process         { return nil }
func (s *seqExecPool) AddWorker() error                   { return nil }
func (s *seqExecPool) RemoveWorker(context.Context) error { return nil }
func (s *seqExecPool) Reset(context.Context) error        { return nil }
func (s *seqExecPool) Destroy(context.Context)            {}

func (s *seqExecPool) Exec(_ context.Context, _ *payload.Payload, _ chan struct{}) (chan *staticPool.PExec, error) {
	s.calls++
	if s.onCall != nil {
		s.onCall(s.calls)
	}
	if s.calls <= len(s.errs) {
		return nil, s.errs[s.calls-1]
	}

	return nil, errors.E(errors.Op("test_pool"), errors.SoftJob)
}

func TestPluginExecuteNoFreeWorkers(t *testing.T) {
	noFreeErr := errors.E(errors.Op("static_pool_exec"), errors.NoFreeWorkers)
	softJobErr := errors.E(errors.Op("static_pool_exec"), errors.SoftJob)

	tests := []struct {
		name          string
		errs          []error
		stopOnCall    int
		cancelOnCall  int
		wantExecCalls int
		wantNacks     int
		wantJobErrs   uint64
	}{
		{
			name:          "retries NoFreeWorkers until non-allocation result",
			errs:          []error{noFreeErr, noFreeErr, softJobErr},
			wantExecCalls: 3,
			wantNacks:     1,
			wantJobErrs:   1,
		},
		{
			name:          "stops retrying NoFreeWorkers when plugin is stopping",
			errs:          []error{noFreeErr, noFreeErr},
			stopOnCall:    1,
			wantExecCalls: 1,
			wantNacks:     1,
			wantJobErrs:   1,
		},
		{
			name:          "stops retrying NoFreeWorkers when exec context is canceled",
			errs:          []error{noFreeErr, noFreeErr},
			cancelOnCall:  1,
			wantExecCalls: 1,
			wantNacks:     1,
			wantJobErrs:   1,
		},
		{
			name:          "does not retry non-NoFreeWorkers pool error",
			errs:          []error{softJobErr, softJobErr},
			wantExecCalls: 1,
			wantNacks:     1,
			wantJobErrs:   1,
		},
	}

	for i := range tests {
		tc := tests[i]
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t, &Config{})
			pool := &seqExecPool{
				errs: tc.errs,
				onCall: func(call int) {
					if tc.stopOnCall == call {
						p.stopping.Store(true)
					}
					if tc.cancelOnCall == call {
						p.execCancel()
					}
				},
			}
			jb := &fakeJob{id: "job-1", body: []byte("body")}

			p.Execute([]byte("ctx"), pool, jb, testSpan(p), time.Now().UTC())

			assert.Equal(t, tc.wantExecCalls, pool.calls)
			assert.Equal(t, tc.wantNacks, jb.nacks)
			assert.Zero(t, jb.acks)
			assert.Equal(t, tc.wantJobErrs, p.metrics.jobsErr.Load())
		})
	}
}

func dispatchThroughListener(t *testing.T, p *Plugin, jb *fakeJob) {
	t.Helper()

	jb.done = make(chan struct{}, 1)
	p.workersPool = &fakePool{execErr: stderr.New("stop")}
	p.listener()
	p.queue.Insert(jb)

	select {
	case <-jb.done:
	case <-time.After(callTimeout):
		require.FailNow(t, "listener did not dispatch job", "waited %s", callTimeout)
	}

	require.NoError(t, p.Stop(t.Context()))
}

func TestListenerTracePropagationActiveOTEL(t *testing.T) {
	const (
		incomingTraceID     = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		driverSpanID        = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		headers          map[string][]string
		wantParentSpanID string
		wantHeaders      map[string][]string
		wantNilHeaders   bool
	}{
		{
			name: "lowercase traceparent, tracestate, and baggage",
			headers: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + driverSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
			},
			wantParentSpanID: driverSpanID,
			wantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
			},
		},
		{
			name: "canonical Traceparent from un-updated driver",
			headers: map[string][]string{
				"Traceparent": {"00-" + incomingTraceID + "-" + driverSpanID + "-01"},
			},
			wantParentSpanID: driverSpanID,
		},
		{
			name: "canonical Traceparent preferred over stale lowercase traceparent",
			headers: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + staleProducerSpanID + "-01"},
				"Traceparent": {"00-" + incomingTraceID + "-" + driverSpanID + "-01"},
			},
			wantParentSpanID: driverSpanID,
		},
		{
			name:           "nil headers start root span without panicking",
			headers:        nil,
			wantNilHeaders: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			p := newTestPlugin(t, &Config{NumPollers: 1})
			p.tracer = tp

			jb := &fakeJob{
				id:      "job-1",
				body:    []byte("body"),
				headers: maps.Clone(tc.headers),
			}
			dispatchThroughListener(t, p, jb)

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "jobs_listener", sp.Name)

			sc := sp.SpanContext
			require.True(t, sc.IsValid())

			if tc.wantParentSpanID != "" {
				require.Equal(t, incomingTraceID, sc.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			if tc.wantNilHeaders {
				require.Nil(t, jb.contextHeaders)
				return
			}

			wantTraceparent := fmt.Sprintf("00-%s-%s-01", sc.TraceID().String(), sc.SpanID().String())
			wantJaeger := fmt.Sprintf("%s:%s:0:1", sc.TraceID().String(), sc.SpanID().String())

			expected := map[string][]string{
				"traceparent":   {wantTraceparent},
				"uber-trace-id": {wantJaeger},
			}
			maps.Copy(expected, tc.wantHeaders)

			require.Equal(t, expected, jb.contextHeaders)
		})
	}
}

func TestListenerTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		incomingSpanID  = "54c68ba15d8bc32d"
	)

	neverTP := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	tests := []struct {
		name        string
		tracer      trace.TracerProvider
		headers     map[string][]string
		wantHeaders map[string][]string
	}{
		{
			name:   "noop tracer preserves lowercase traceparent without adding canonical or jaeger headers",
			tracer: noop.NewTracerProvider(),
			headers: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + incomingSpanID + "-01"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + incomingSpanID + "-01"},
			},
		},
		{
			name:        "noop tracer leaves empty headers empty",
			tracer:      noop.NewTracerProvider(),
			headers:     map[string][]string{},
			wantHeaders: map[string][]string{},
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			headers: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + incomingSpanID + "-01"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + incomingSpanID + "-01"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t, &Config{NumPollers: 1})
			p.tracer = tc.tracer

			jb := &fakeJob{
				id:      "job-1",
				body:    []byte("body"),
				headers: maps.Clone(tc.headers),
			}
			dispatchThroughListener(t, p, jb)

			require.Equal(t, tc.wantHeaders, jb.contextHeaders)
		})
	}
}
