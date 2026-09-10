//go:build windows

package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/windows/svc"
	"golang.org/x/sys/windows/svc/mgr"
)

// stopProgress is how often the service tells Windows it is still stopping.
//
// This is the trap that is specific to this program. The Service Control
// Manager gives a service a limited time to stop and then kills it, and a
// clean shutdown here waits for every connection in flight to finish — which
// happens when Timing & Scoring closes one or when the idle watchdog fires,
// three minutes by default. Left to itself the process would be killed long
// before that, in the middle of storing a passing.
//
// A service is allowed as long as it likes provided it keeps saying so: each
// update carries a checkpoint that must increase and a hint at how long the
// next step will take. So the handler reports progress while the relay drains,
// and Windows waits.
const stopProgress = 2 * time.Second

// stopHint is what each update tells Windows to expect. Comfortably more than
// stopProgress, because a hint that expires before the next update arrives is
// a service the SCM decides has hung.
const stopHint = 10 * time.Second

func runningAsService() bool {
	is, err := svc.IsWindowsService()
	if err != nil {
		// Reported as "not a service" rather than fatal: getting this wrong in
		// the other direction would make a foreground run try to talk to the
		// Service Control Manager and fail at a venue.
		return false
	}
	return is
}

// handler adapts the relay to what Windows expects a service to do.
type handler struct {
	relay func(context.Context) error
	errCh chan error
}

func (h *handler) Execute(args []string, r <-chan svc.ChangeRequest, s chan<- svc.Status) (bool, uint32) {
	const accepted = svc.AcceptStop | svc.AcceptShutdown

	s <- svc.Status{State: svc.StartPending, WaitHint: uint32(stopHint / time.Millisecond)}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() { h.errCh <- h.relay(ctx) }()

	s <- svc.Status{State: svc.Running, Accepts: accepted}

	for {
		select {
		case err := <-h.errCh:
			// The relay stopped on its own, which is a failure: nothing asked
			// it to. Windows restarts the service on a non-zero exit if it has
			// been told to, and either way this is the exit code an operator
			// sees in `sc query`.
			s <- svc.Status{State: svc.Stopped}
			if err != nil {
				return false, 1
			}
			return false, 0

		case c := <-r:
			switch c.Cmd {
			case svc.Interrogate:
				s <- c.CurrentStatus

			case svc.Stop, svc.Shutdown:
				return h.drain(cancel, s)

			default:
				// Ignored rather than refused. A command this service did not
				// ask to accept should not reach it, and taking a connection
				// down over one would be the wrong response to a surprise.
			}
		}
	}
}

// drain cancels the relay and keeps Windows informed until it finishes.
//
// The checkpoint has to increase on every update or the Service Control
// Manager stops believing the progress and kills the process — which is the
// whole reason this loop exists rather than a single Stopped message.
func (h *handler) drain(cancel context.CancelFunc, s chan<- svc.Status) (bool, uint32) {
	cancel()

	checkpoint := uint32(1)
	s <- svc.Status{
		State:      svc.StopPending,
		CheckPoint: checkpoint,
		WaitHint:   uint32(stopHint / time.Millisecond),
	}

	t := time.NewTicker(stopProgress)
	defer t.Stop()

	for {
		select {
		case err := <-h.errCh:
			s <- svc.Status{State: svc.Stopped}
			if err != nil {
				return false, 1
			}
			return false, 0

		case <-t.C:
			checkpoint++
			s <- svc.Status{
				State:      svc.StopPending,
				CheckPoint: checkpoint,
				WaitHint:   uint32(stopHint / time.Millisecond),
			}
		}
	}
}

func runService(ctx context.Context, name string, relay func(context.Context) error) error {
	return svc.Run(name, &handler{relay: relay, errCh: make(chan error, 1)})
}

// serviceInstall registers the service, told exactly which binary and which
// configuration file to use.
func serviceInstall(name, display, desc, configPath string) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("finding this executable: %w", err)
	}

	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connecting to the Service Control Manager "+
			"(this needs an elevated prompt): %w", err)
	}
	defer m.Disconnect()

	if s, err := m.OpenService(name); err == nil {
		s.Close()
		return fmt.Errorf("%s is already installed; remove it first:\n"+
			"  alumia-relay-agent service remove", name)
	}

	s, err := m.CreateService(name, exe, mgr.Config{
		DisplayName: display,
		Description: desc,
		// Automatic, because the machine it runs on is a timing PC that gets
		// switched on in the morning and nobody logs in to start anything.
		StartType: mgr.StartAutomatic,
	}, "run", "-config", configPath)
	if err != nil {
		return fmt.Errorf("creating the service: %w", err)
	}
	defer s.Close()

	return nil
}

func withService(name string, do func(*mgr.Service) error) error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("connecting to the Service Control Manager "+
			"(this needs an elevated prompt): %w", err)
	}
	defer m.Disconnect()

	s, err := m.OpenService(name)
	if err != nil {
		return fmt.Errorf("%s is not installed: %w", name, err)
	}
	defer s.Close()

	return do(s)
}

func serviceStart(name string) error {
	return withService(name, func(s *mgr.Service) error {
		if err := s.Start(); err != nil {
			return fmt.Errorf("starting %s: %w", name, err)
		}
		return nil
	})
}

func serviceStop(name string) error {
	return withService(name, func(s *mgr.Service) error {
		st, err := s.Control(svc.Stop)
		if err != nil {
			return fmt.Errorf("stopping %s: %w", name, err)
		}

		// Waited for rather than assumed. `service stop` returning while the
		// service is still stopping would make the next command in a script —
		// remove, or a fresh start — fail for a reason that has nothing to do
		// with it.
		deadline := time.Now().Add(90 * time.Second)
		for st.State != svc.Stopped {
			if time.Now().After(deadline) {
				return fmt.Errorf("%s did not stop within 90s; it is %s", name, stateName(st.State))
			}
			time.Sleep(300 * time.Millisecond)
			if st, err = s.Query(); err != nil {
				return fmt.Errorf("asking whether %s stopped: %w", name, err)
			}
		}
		return nil
	})
}

func serviceRemove(name string) error {
	return withService(name, func(s *mgr.Service) error {
		if err := s.Delete(); err != nil {
			return fmt.Errorf("removing %s: %w", name, err)
		}
		return nil
	})
}

func serviceStatus(name string) (string, error) {
	var state string
	err := withService(name, func(s *mgr.Service) error {
		st, err := s.Query()
		if err != nil {
			return fmt.Errorf("asking about %s: %w", name, err)
		}
		state = stateName(st.State)
		return nil
	})
	return state, err
}

// stateName turns the Service Control Manager's numbers into the words an
// operator sees in the Services window, so that what this prints and what
// Windows shows are the same word.
func stateName(s svc.State) string {
	switch s {
	case svc.Stopped:
		return "stopped"
	case svc.StartPending:
		return "starting"
	case svc.StopPending:
		return "stopping"
	case svc.Running:
		return "running"
	case svc.ContinuePending:
		return "resuming"
	case svc.PausePending:
		return "pausing"
	case svc.Paused:
		return "paused"
	default:
		return fmt.Sprintf("state %d", s)
	}
}
