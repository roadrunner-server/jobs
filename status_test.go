package jobs

import (
	"errors"
	"log/slog"
	"net/http"
	"os/exec"
	"testing"

	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/pool/v2/fsm"
	"github.com/roadrunner-server/pool/v2/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newWorkerInState builds a worker process that is never started, then walks its
// fsm to the requested state. The fsm only accepts working after ready.
func newWorkerInState(t *testing.T, state int64) *worker.Process {
	t.Helper()

	w, err := worker.InitBaseWorker(exec.CommandContext(t.Context(), "php", "-v"), worker.WithLog(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)

	if state == fsm.StateWorking {
		w.State().Transition(fsm.StateReady)
	}
	w.State().Transition(state)
	require.True(t, w.State().Compare(state))

	return w
}

func TestPluginStatusAndReady(t *testing.T) {
	tests := []struct {
		name       string
		plugin     func(t *testing.T) *Plugin
		statusCode int
		readyCode  int
	}{
		{
			name:       "no pools",
			plugin:     func(*testing.T) *Plugin { return &Plugin{} },
			statusCode: http.StatusServiceUnavailable,
			readyCode:  http.StatusServiceUnavailable,
		},
		{
			name: "inactive worker",
			plugin: func(t *testing.T) *Plugin {
				return &Plugin{workersPool: &fakePool{workers: []*worker.Process{newWorkerInState(t, fsm.StateInactive)}}}
			},
			statusCode: http.StatusServiceUnavailable,
			readyCode:  http.StatusServiceUnavailable,
		},
		{
			name: "ready worker",
			plugin: func(t *testing.T) *Plugin {
				return &Plugin{workersPool: &fakePool{workers: []*worker.Process{newWorkerInState(t, fsm.StateReady)}}}
			},
			statusCode: http.StatusOK,
			readyCode:  http.StatusOK,
		},
		{
			// An active working worker satisfies both status and readiness.
			name: "working worker",
			plugin: func(t *testing.T) *Plugin {
				return &Plugin{workersPool: &fakePool{workers: []*worker.Process{newWorkerInState(t, fsm.StateWorking)}}}
			},
			statusCode: http.StatusOK,
			readyCode:  http.StatusOK,
		},
		{
			name: "named pools are walked as one",
			plugin: func(t *testing.T) *Plugin {
				return &Plugin{workersPools: map[string]Pool{
					"default": &fakePool{},
					"high":    &fakePool{workers: []*worker.Process{newWorkerInState(t, fsm.StateReady)}},
				}}
			},
			statusCode: http.StatusOK,
			readyCode:  http.StatusOK,
		},
		{
			name: "named pools with working worker",
			plugin: func(t *testing.T) *Plugin {
				return &Plugin{workersPools: map[string]Pool{
					"default": &fakePool{},
					"high":    &fakePool{workers: []*worker.Process{newWorkerInState(t, fsm.StateWorking)}},
				}}
			},
			statusCode: http.StatusOK,
			readyCode:  http.StatusOK,
		},
		{
			name: "named pools with nil entry",
			plugin: func(*testing.T) *Plugin {
				return &Plugin{workersPools: map[string]Pool{
					"default": nil,
				}}
			},
			statusCode: http.StatusServiceUnavailable,
			readyCode:  http.StatusServiceUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := tt.plugin(t)

			st, err := p.Status()
			require.NoError(t, err)
			assert.Equal(t, tt.statusCode, st.Code)

			rd, err := p.Ready()
			require.NoError(t, err)
			assert.Equal(t, tt.readyCode, rd.Code)
		})
	}
}

type fakeStatusDriver struct {
	*fakeDriver
	st  *status.Status
	err error
}

func (d *fakeStatusDriver) Status() (*status.Status, error) {
	return d.st, d.err
}

func TestPluginStatusChecksDrivers(t *testing.T) {
	tests := []struct {
		name      string
		workerSt  int64
		consumers map[string]any
		wantCode  int
		wantErr   string
	}{
		{
			name:     "driver without status checker stays healthy",
			workerSt: fsm.StateReady,
			consumers: map[string]any{
				"p1": &fakeDriver{},
			},
			wantCode: http.StatusOK,
		},
		{
			name:     "healthy status driver returns 200",
			workerSt: fsm.StateReady,
			consumers: map[string]any{
				"p1": &fakeStatusDriver{fakeDriver: &fakeDriver{}, st: &status.Status{Code: http.StatusOK}},
			},
			wantCode: http.StatusOK,
		},
		{
			name:     "stalled status driver returns 503 with error",
			workerSt: fsm.StateReady,
			consumers: map[string]any{
				"ok":      &fakeStatusDriver{fakeDriver: &fakeDriver{}, st: &status.Status{Code: http.StatusOK}},
				"stalled": &fakeStatusDriver{fakeDriver: &fakeDriver{}, st: &status.Status{Code: http.StatusServiceUnavailable}, err: errors.New(`kafka pipeline "stalled" consumer poll stalled`)},
			},
			wantCode: http.StatusServiceUnavailable,
			wantErr:  `kafka pipeline "stalled" consumer poll stalled`,
		},
		{
			name:     "status driver with 503 and nil error returns 503",
			workerSt: fsm.StateWorking,
			consumers: map[string]any{
				"broken": &fakeStatusDriver{fakeDriver: &fakeDriver{}, st: &status.Status{Code: http.StatusServiceUnavailable}},
			},
			wantCode: http.StatusServiceUnavailable,
			wantErr:  "jobs driver is unavailable",
		},
		{
			name:     "inactive worker fails even when status driver is healthy",
			workerSt: fsm.StateInactive,
			consumers: map[string]any{
				"ok": &fakeStatusDriver{fakeDriver: &fakeDriver{}, st: &status.Status{Code: http.StatusOK}},
			},
			wantCode: http.StatusServiceUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Plugin{
				workersPool: &fakePool{workers: []*worker.Process{newWorkerInState(t, tt.workerSt)}},
			}
			for name, drv := range tt.consumers {
				p.consumers.Store(name, drv)
			}

			st, err := p.Status()
			assert.Equal(t, tt.wantCode, st.Code)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			rd, err := p.Ready()
			assert.Equal(t, tt.wantCode, rd.Code)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
