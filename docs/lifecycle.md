# Lifecycle of Workers and Pipelines

A worker thread is a persistent, core-pinned execution loop. Pipelines assigned to
it are run-to-completion workloads that read their operational state from an
`ArcSwap<HotPipelineConfig>` snapshot. Pipeline state changes are published by the
control plane or reconciled from a live `apply`; workers do not receive a separate
thread per pipeline state.

## Worker lifecycle

1. **Startup.** The worker pins itself to its configured CPU core, applies the
   configured CPU frequency policy (`turbo = true` restores hardware frequency
   limits; `turbo = false` locks the core to its base frequency), attempts to set
   `SCHED_FIFO` at priority 50 for its own thread, initializes its thread-local
   `FrameRegistry`, installs the registry pointer in thread-local storage, and
   prepares each pipeline runner. `SCHED_FIFO` failure is logged and the worker
   continues with its existing scheduling policy.
2. **Execution loop.** The worker runs its assigned pipelines synchronously on a
   `spawn_blocking` thread. On each loop it checks the global shutdown signal,
   optionally checks one-shot generator completion, drains incoming control events,
   and schedules each non-retired pipeline. One-shot mode ends a worker when it has
   at least one generator, all generators have finished, and no runner has a
   pending retry node.
3. **Teardown.** On shutdown, the worker clears the thread-local registry pointer
   before dropping its runners (which releases socket resources), sleeps 50 ms to
   let the driver's asynchronous AF_XDP cleanup run, drops the `FrameRegistry`,
   restores `SCHED_OTHER` on its thread, and increments `workers_completed`.

## Pipeline lifecycle

`PipelineLifecycle` is the typed `desired_state` value: `Running { delay_ms }`,
`Paused`, or `Stopping`. The pipeline-level `desired_state` is published in
`HotPipelineConfig`; `poll_frequency` is sampled at timer boundaries.

* **Running.** `PipelineRunner::run_iteration()` performs the normal data-plane
  pass: it polls entry-point source nodes, routes batches through the DAG, retries
  a blocked TX node at the start of an iteration when one is pending, polls timers
  and control events at timer boundaries, and updates runner statistics.
* **Paused.** A paused runner returns `(0, 0, false)` immediately. It does not
  poll timers or drain its control queue, drain completion rings, or process
  return items. If the paused configuration carries `startup_delay_ms`, the runner
  schedules `delayed_start_at` once, and transitions itself to
  `Running { delay_ms: None }` with both delay fields cleared when the deadline
  passes. A `Running { delay_ms: Some(ms) }` target is represented during startup
  and live reconciliation as `Paused` with `startup_delay_ms`; a plain `Paused`
  target has no deadline. Without a deadline, the runner remains paused until a
  new configuration changes it.
* **Stopping.** The pipeline runner does not treat `Stopping` differently from a
  normal iteration in `run_iteration()`. Stopping a pipeline instance is requested
  explicitly through a `StopPipeline` control event targeting that instance or by
  a WasmEngine guest stop flag checked at a timer boundary. The pipeline-level
  `Stopping` state is also mapped to node operational-state payload `0` during
  startup/live reconciliation, where node `desired_state` maps `Running` to
  payload `1` and `Paused`/`Stopping` to payload `0`.

### Retirement

A stop request is drained at a timer boundary inside `run_iteration()`. On the
next worker-loop iteration, `stop_requested()` causes the runner to be marked
retired:

* Its statistics are reported once to the pipeline-stop aggregator; the worker
  does not print them again at shutdown.
* For each WasmEngine node, the worker flushes the plugin's latest telemetry
  counters into shared atomic telemetry and sets its telemetry active flag to
  false. This makes the retired runner's final cumulative counters (for example
  `packets_inspected`) visible and prevents stale active-run metrics afterward.
* The retired runner is skipped by all later scheduling iterations and is excluded
  from the final shutdown statistics collection.

### Frame returns and completions

The worker loop does not call `frame_registry.process_returns()` unconditionally
on every iteration. Frame return processing occurs through two paths:

* `BatchRxNode` calls `process_returns()` every 256 receive calls, or sooner when
  any active partition's free stash falls below its `reserve`.
* After a pipeline returns a full batch, the worker's greedy-drain path calls
  `process_returns()` before rerunning the pipeline.

TX completion draining is performed by TX node code during its own iteration. A
paused runner therefore does not service its completion ring or return queue while
paused; active RX/TX paths and the greedy-drain path perform the returns that are
needed by the running work.

## Scheduling and idle behavior

The worker loop schedules pipelines as follows:

* **Control forwarding.** At the start of each loop the worker drains its control
  receiver with `try_recv()` and clones each event into every runner's bounded
  control sender. Runners drain their own queue only at timer boundaries.
* **Greedy drain.** When a pipeline processes packets or timer work, its idle
  streak and skip counter reset. If it returned a full batch, the worker reruns it
  up to `MAX_CONSECUTIVE_BURSTS = 8` total bursts, calling
  `process_returns()` between bursts. This reduces hardware drops without waiting
  for the next outer-loop iteration.
* **Timer pipelines.** A pipeline with timer nodes resets its idle streak and skip
  counter even when no timer is due, and emits a `spin_loop()` hint. Timer
  pipelines remain eligible on every loop so their next deadline is observed
  without exponential scheduling jitter.
* **Empty pipelines.** A non-timer pipeline with no work increments its idle
  streak and receives an exponential skip penalty of
  `1 << min(idle_streak, 9)`, capped at `MAX_SKIP_PENALTY = 512` iterations. The
  worker decrements that skip counter and skips the runner until it reaches zero.
* **Backoff.** The worker uses per-pipeline skip counters and `spin_loop()` hints.
  The older global CPU-backoff block (spin/yield phases) is commented out and is
  not active. There is no micro-sleep or `XDP_USE_NEED_WAKEUP` poll/block path in
  this worker loop.
* **Retirement check.** Before scheduling a runner, the worker checks
  `stop_requested()` and retires it as described above.

## Scheduling policy and CPU frequency

Workers attempt `SCHED_FIFO` priority 50 after pinning to their core, keeping that
priority below kernel/IRQ real-time priorities. At teardown, the worker restores
`SCHED_OTHER` so reused blocking-pool threads do not inherit a real-time policy.
The core frequency setting is applied at startup: `turbo = false` sets the core's
minimum and maximum scaling frequency to its base frequency; `turbo = true`
restores the limits from the CPU's `cpuinfo_min_freq` and `cpuinfo_max_freq`.
