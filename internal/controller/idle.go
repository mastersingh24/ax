// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/google/ax/internal/metadata"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

// Reasons recorded on the Ready condition by automatic suspension.
const (
	// ReasonIdleSuspended: no requests for spec.idle.suspendAfter.
	ReasonIdleSuspended = "IdleSuspended"
	// ReasonCompletedSuspended: the command exited and spec.onCompletion is Suspend.
	ReasonCompletedSuspended = "CompletedSuspended"
	// ReasonResumedByRequest: Agent Substrate's router resumed a suspended task
	// to deliver a request.
	ReasonResumedByRequest = "ResumedByRequest"
	// ReasonActorSuspended: the actor was suspended by something other than AX.
	ReasonActorSuspended = "ActorSuspended"

	// runnerStatusTimeout bounds a status read, which includes the runner's
	// own call to spec.idle.busyPath.
	runnerStatusTimeout = 5 * time.Second

	// directStatusTimeout bounds the read straight from the worker pod, which
	// should answer in milliseconds when it is reachable at all.
	directStatusTimeout = 1 * time.Second
	runnerBodyLimit     = 64 << 10

	// completedWakeGrace is how long a task with spec.onCompletion: Suspend
	// that was woken after its command exited may go without requests before
	// it is suspended again, when it has no spec.idle.suspendAfter.
	completedWakeGrace = 5 * time.Minute
)

// idleDecision is what CheckIdle concluded about a running task.
type idleDecision struct {
	suspend bool
	reason  string
	message string
}

// decideIdle applies the task's spec.idle and spec.onCompletion to what its
// runner reported. runningFor is how long the control plane has seen the
// actor running without a break; idleness never exceeds it, so a task that
// was just resumed is not suspended on the strength of a runner clock that
// comes from an old snapshot.
func decideIdle(spec *v1alpha1.TaskSpec, st metadata.RunnerStatus, runningFor time.Duration) idleDecision {
	if st.Exited && spec.SuspendOnCompletion() {
		if !st.ResumedAfterExit {
			return idleDecision{
				suspend: true,
				reason:  ReasonCompletedSuspended,
				message: fmt.Sprintf("Task command exited with code %d; suspended because spec.onCompletion is Suspend", st.ExitCode),
			}
		}
		// The task was woken after its command had exited. With full
		// snapshots the command does not run again, so whoever woke it (a
		// request, ax resume, ax ssh) wants what it left behind. Suspending
		// on the spot would cut them off; wait until it is idle instead.
		grace := spec.IdleSuspendAfter()
		if grace <= 0 {
			grace = completedWakeGrace
		}
		idle, ok := idleFor(st, runningFor, grace)
		if !ok {
			return idleDecision{}
		}
		return idleDecision{
			suspend: true,
			reason:  ReasonCompletedSuspended,
			message: fmt.Sprintf("Task command had exited with code %d before the task was woken; suspended again after %s without requests because spec.onCompletion is Suspend", st.ExitCode, idle.Truncate(time.Second)),
		}
	}
	after := spec.IdleSuspendAfter()
	if after <= 0 {
		return idleDecision{}
	}
	idle, ok := idleFor(st, runningFor, after)
	if !ok {
		return idleDecision{}
	}
	return idleDecision{
		suspend: true,
		reason:  ReasonIdleSuspended,
		message: fmt.Sprintf("No requests for %s; suspended because spec.idle.suspendAfter is %s. The next request through the router resumes it.", idle.Truncate(time.Second), after),
	}
}

// ConditionAutoSuspended records that AX suspended the task on its own
// (spec.idle, spec.onCompletion). Unlike Ready, which is derived from the
// actor on every read, AX owns this condition, so the store keeps it. It turns
// False with ReasonResumedByRequest once the actor is seen running again.
const ConditionAutoSuspended = "AutoSuspended"

// idleFor returns how long the task has been idle, capped by how long the
// control plane has seen it running, and whether that reaches after with no
// request open and the task not busy.
func idleFor(st metadata.RunnerStatus, runningFor, after time.Duration) (time.Duration, bool) {
	if st.InFlight > 0 || st.Busy {
		return 0, false
	}
	idle := time.Duration(st.IdleSeconds) * time.Second
	if runningFor < idle {
		idle = runningFor
	}
	return idle, idle >= after
}

// CheckIdle suspends the task if its spec.idle or spec.onCompletion policy
// says so. It returns the task and whether its stored status changed.
//
// The actor's state comes from the Substrate control API, which never wakes
// an actor. The runner is only asked for its status when the actor is
// running, so a suspended task stays suspended. Phase, worker address and
// Ready are not recorded here: they are read from the actor whenever the task
// is read.
func (r *TaskReconciler) CheckIdle(ctx context.Context, task *v1alpha1.Task) (*v1alpha1.Task, bool, error) {
	spec := task.GetSpec()
	if !spec.AutoSuspends() || task.GetMetadata() == nil {
		return task, false, nil
	}
	if v1alpha1.IsAXPhase(task.GetStatus().GetPhase()) {
		return task, false, nil
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	atespace := task.Metadata.Atespace
	if atespace == "" {
		atespace = "default"
	}
	name := task.Metadata.Name
	key := atespace + "/" + name

	actor, err := r.client.GetActor(ctx, atespace, name)
	if err != nil {
		return task, false, fmt.Errorf("getting actor %s: %w", key, err)
	}
	now := r.Now()

	switch actor.GetStatus().GetState() {
	case ateapipb.ActorState_ACTOR_STATE_RUNNING:
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED, ateapipb.ActorState_ACTOR_STATE_SUSPENDING:
		r.forgetRunning(key)
		return task, false, nil
	default:
		// Resuming, crashed, reverting, deleting and so on: leave it to the
		// next pass or to an explicit reconcile.
		return task, false, nil
	}

	since := r.markRunning(key, now)
	workerIP := substrate.WorkerIP(actor)
	changed := false
	if conditionTrue(task, ConditionAutoSuspended) {
		setCondition(task, ConditionAutoSuspended, "False", ReasonResumedByRequest, "Agent Substrate resumed the task to deliver a request", now)
		changed = true
		slog.Info("task was resumed by a request", "task", key)
	}

	st, err := r.runnerStatus(ctx, atespace, name, workerIP)
	if err != nil {
		// Runners built before the status endpoint, or one that is still
		// starting: nothing to decide on.
		slog.Warn("could not read runner status; idle suspend skipped this pass", "task", key, "error", err)
		return task, changed, nil
	}

	d := decideIdle(spec, st, now.Sub(since))
	if !d.suspend {
		return task, changed, nil
	}
	slog.Info("suspending task automatically", "task", key, "reason", d.reason, "idleSeconds", st.IdleSeconds, "exited", st.Exited)
	// Wait for the snapshot to reach durable storage. An asynchronous suspend
	// returns while the upload is still running on the node, and if the node
	// is drained before it finishes, the snapshot is lost and the task cannot
	// be resumed (agent-substrate/substrate#4170). Nobody waits on this pass,
	// so the few extra seconds cost nothing.
	if err := r.client.SuspendActorSynchronous(ctx, atespace, name); err != nil {
		return task, changed, fmt.Errorf("suspending actor %s: %w", key, err)
	}
	r.forgetRunning(key)
	setCondition(task, ConditionAutoSuspended, "True", d.reason, d.message, now)
	return task, true, nil
}

// runnerStatus reads the runner's status endpoint, directly from the worker
// when it can be reached and otherwise through Agent Substrate's router. The
// caller has just seen the actor running, so the router does not have to wake
// it to answer.
func (r *TaskReconciler) runnerStatus(ctx context.Context, atespace, name, workerIP string) (metadata.RunnerStatus, error) {
	var errs []error
	if workerIP != "" {
		host, port := workerIP, "80"
		if h, p, err := net.SplitHostPort(workerIP); err == nil {
			host, port = h, p
		}
		// Each attempt gets its own deadline. Where network policy drops
		// traffic to worker pods instead of refusing it, the direct read
		// hangs, and sharing one deadline left the router fallback with
		// none.
		dctx, cancel := context.WithTimeout(ctx, directStatusTimeout)
		st, err := r.getRunnerStatus(dctx, r.statusClient, fmt.Sprintf("http://%s%s", net.JoinHostPort(host, port), metadata.StatusPath), "")
		cancel()
		if err == nil {
			return st, nil
		}
		errs = append(errs, err)
	}
	if r.RouterAddr != "" {
		rctx, cancel := context.WithTimeout(ctx, runnerStatusTimeout)
		// Through the router with the same mTLS client and URL rules as the
		// workspace readiness check: Agent Substrate's router accepts only
		// mTLS from v0.6, and ATENET_ROUTER_ADDR is usually an https URL.
		st, err := r.getRunnerStatus(rctx, r.httpClient, routerURL(r.RouterAddr, metadata.StatusPath), atespace+"/"+name)
		cancel()
		if err == nil {
			return st, nil
		}
		errs = append(errs, err)
	}
	if len(errs) == 0 {
		return metadata.RunnerStatus{}, fmt.Errorf("actor has no worker address and no router is configured")
	}
	return metadata.RunnerStatus{}, fmt.Errorf("reading runner status: %v", errs)
}

// routerURL joins path to the router address, adding a scheme the way
// the workspace readiness check does: https for an address on port 443,
// http otherwise, and none when the address already has one.
func routerURL(addr, path string) string {
	if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
		if strings.HasSuffix(addr, ":443") {
			addr = "https://" + addr
		} else {
			addr = "http://" + addr
		}
	}
	return strings.TrimRight(addr, "/") + path
}

func (r *TaskReconciler) getRunnerStatus(ctx context.Context, client *http.Client, url, targetActor string) (metadata.RunnerStatus, error) {
	var st metadata.RunnerStatus
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return st, err
	}
	if targetActor != "" {
		req.Header.Set("ate-target-actor", targetActor)
	}
	resp, err := client.Do(req)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return st, fmt.Errorf("%s returned %s", url, resp.Status)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, runnerBodyLimit)).Decode(&st); err != nil {
		return st, fmt.Errorf("decoding runner status from %s: %w", url, err)
	}
	return st, nil
}

// markRunning records that the actor is running and returns since when the
// control plane has seen it running without a break.
func (r *TaskReconciler) markRunning(key string, now time.Time) time.Time {
	r.runningMu.Lock()
	defer r.runningMu.Unlock()
	if since, ok := r.runningSince[key]; ok {
		return since
	}
	r.runningSince[key] = now
	return now
}

// resetRunning restarts the running clock, for an explicit resume.
func (r *TaskReconciler) resetRunning(key string, now time.Time) {
	r.runningMu.Lock()
	defer r.runningMu.Unlock()
	r.runningSince[key] = now
}

func (r *TaskReconciler) forgetRunning(key string) {
	r.runningMu.Lock()
	defer r.runningMu.Unlock()
	delete(r.runningSince, key)
}
