package jobs

import (
	stderrors "errors"
	"net/http"
	"slices"

	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/pool/v2/fsm"
	"github.com/roadrunner-server/pool/v2/worker"
)

type driverStatusChecker interface {
	Status() (*status.Status, error)
}

// Status returns health status when at least one worker is active and all status-reporting drivers are healthy.
func (p *Plugin) Status() (*status.Status, error) {
	return p.checkStatus(func(w *worker.Process) bool {
		return w.State().IsActive()
	})
}

// Ready returns readiness status when at least one worker is ready and all status-reporting drivers are healthy.
func (p *Plugin) Ready() (*status.Status, error) {
	return p.checkStatus(func(w *worker.Process) bool {
		return w.State().Compare(fsm.StateReady)
	})
}

func (p *Plugin) checkStatus(match func(*worker.Process) bool) (*status.Status, error) {
	if !p.hasWorker(match) {
		return &status.Status{
			Code: http.StatusServiceUnavailable,
		}, nil
	}

	var errs []error
	p.consumers.Range(func(_, value any) bool {
		checker, ok := value.(driverStatusChecker)
		if !ok {
			return true
		}

		st, err := checker.Status()
		if err != nil {
			errs = append(errs, err)
			return true
		}
		if st == nil || st.Code >= http.StatusInternalServerError {
			errs = append(errs, errors.Str("jobs driver is unavailable"))
		}

		return true
	})

	if len(errs) > 0 {
		return &status.Status{
			Code: http.StatusServiceUnavailable,
		}, stderrors.Join(errs...)
	}

	return &status.Status{
		Code: http.StatusOK,
	}, nil
}

func (p *Plugin) hasWorker(match func(*worker.Process) bool) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return slices.ContainsFunc(p.allPoolWorkers(), match)
}

// allPoolWorkers returns workers from either the single pool or all named pools.
// Must be called under p.mu.RLock().
func (p *Plugin) allPoolWorkers() []*worker.Process {
	if len(p.workersPools) > 0 {
		var all []*worker.Process
		for _, wp := range p.workersPools {
			if wp == nil {
				continue
			}
			all = append(all, wp.Workers()...)
		}
		return all
	}

	if p.workersPool != nil {
		return p.workersPool.Workers()
	}

	return nil
}
