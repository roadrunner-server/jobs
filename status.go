package jobs

import (
	stderrors "errors"
	"net/http"

	"github.com/roadrunner-server/api-plugins/v6/status"
	"github.com/roadrunner-server/errors"
	"github.com/roadrunner-server/pool/v2/worker"
)

type driverStatusChecker interface {
	Status() (*status.Status, error)
}

// Status returns the health status of the jobs plugin and any drivers that
// expose a status check.
func (p *Plugin) Status() (*status.Status, error) {
	if !p.hasActiveWorker() {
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

// Ready returns readiness status of the particular plugin.
func (p *Plugin) Ready() (*status.Status, error) {
	return p.Status()
}

func (p *Plugin) hasActiveWorker() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()

	allWorkers := p.allPoolWorkers()
	for i := range allWorkers {
		if allWorkers[i].State().IsActive() {
			return true
		}
	}

	return false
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
