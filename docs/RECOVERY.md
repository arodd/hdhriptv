# Stall Recovery Subsystem

The recovery subsystem detects upstream source failures, manages automatic failover between sources, and keeps DVR clients connected during recovery windows by emitting keepalive filler data.

## Overview

DVR clients like Channels DVR disconnect from a stream when they stop receiving data for approximately 6 seconds. Without recovery, any upstream source interruption (network stall, provider outage, source EOF) would immediately terminate every subscriber's recording or live viewing session.

The recovery subsystem addresses this by:

1. Detecting a soft no-publish gap via a watchdog timer
2. Starting subscriber filler while leaving the current producer and FFmpeg reconnect alive
3. Returning to live through a serialized boundary when bytes resume, or escalating once to hard source recovery when the grace expires
4. Selecting an alternate or restarted source within a configurable deadline after hard escalation

All recovery logic lives in the shared session layer (`shared_session.go`). Each `sharedRuntimeSession` runs a main loop (`run()`) that calls `runCycle()` per source. A self-recovered soft gap does not end the cycle. EOF, explicit producer error, manual recovery, or grace expiry enters hard recovery.

## Stall Detection

The stall watchdog runs inside `runCycle()` as a polling ticker. It checks `pump.Stats().LastPublishAt` against wall-clock time.

**Detection logic:**

- A ticker fires every 250ms. Short `STALL_DETECT` values reduce it to
  `stallDetect/2` with a 50ms floor; a still-shorter
  `STALL_FAILOVER_GRACE` reduces it again to `grace/2` with a 25ms floor.
- At `STALL_DETECT` (default 4s), the session enters `SOFT_GAP`, starts filler, and keeps the pump/FFmpeg process alive.
- Filler onset is two-tier. At detection the session starts the decoder-neutral grace filler (`RECOVERY_FILLER_GRACE_MODE`, default `null`; `none` restores immediate full-filler onset). NULL/PSI packets keep client sockets fed without touching real-PID continuity counters or decoder state, and no `live_to_keepalive` boundary is published, so a gap that self-heals within grace resumes live output transparently. On grace expiry (or manual/EOF escalation into hard recovery) the grace filler is promoted to the full `RECOVERY_FILLER_MODE` filler with the standard transition boundary.
- A live publisher that returns before `STALL_FAILOVER_GRACE` expires drains filler, emits the existing `keepalive_to_live` continuity boundary (full tier only), then publishes live data under one coordinator lock.
- At `STALL_DETECT + STALL_FAILOVER_GRACE` (8s by default), either the timer or a concurrently arriving live packet wins exactly once. Timer victory increments `stall_count`, cancels the pump, and enters hard recovery without restarting filler.
- EOF, producer errors, and manual recovery bypass the grace. Detection only protects sessions with a subscriber; filler is stopped when subscriber count reaches zero.

`stall_count` retains hard-stall semantics. Soft gaps instead increment
`stream_soft_gaps_total{outcome="self_recovered|escalated|ended"}` and expose
per-session soft-gap counters.

## Quality Floors

Quality floors demote and fail over sources whose measured quality is below
configured minimums. There is no rules engine: three numeric thresholds with
simple inheritance.

**Configuration levels** (each field optional; omitted inherits the next
level up; explicit `0` disables at that level):

1. Global: `QUALITY_FLOOR_MIN_BITRATE_BPS`, `QUALITY_FLOOR_MIN_RESOLUTION`
   (video height in pixels), `QUALITY_FLOOR_MIN_FPS` (all default `0` =
   disabled).
2. Channel: `quality_floor` on `PATCH /api/channels/{channelID}`.
3. Dynamic block: `quality_floor` on dynamic channel queries, propagated to
   generated channels by dynamic sync.

**Enforcement points:**

- Post-graduation profile probe (`recovery_reason=quality_floor` from
  resolution/fps/probed-bitrate violations; unknown probe metrics are
  skipped).
- Live watchdog tick: the lifetime-average bitrate estimate of a graduated
  source (`estimateCurrentBitrateBPS`) against the bitrate floor. A trickling
  stream that never fully stalls is caught here. Checks are skipped while a
  soft gap is active so stall handling owns those windows.
- Violations log `shared session quality floor violated` with
  `metric`/`measured`/`floor`/`evaluation_source` and trigger recovery through
  the manual-recovery path. Unlike UI-triggered recovery, quality-floor
  recovery is treated as a real source failure: the failure is recorded in
  source health so failover reselection ranks the offending source lower.

## Recovery Policies

The `STALL_POLICY` setting determines the recovery strategy. Three modes are supported:

### `failover_source` (default)

Tries alternate sources first, preferring sources that are not currently on cooldown. Sources are ordered by availability (ready sources before cooling-down sources), recent failure history, fail count, success count, operator priority, and source ID.

Startup-eligible alternates are candidates with a non-empty stream URL, no
active source cooldown, and source-pool tuner availability. Source-pool
availability is preemption-aware: a full pool remains startup-eligible when
it has reclaimable preemptible leases (probe or idle-client) in that same
pool.

When no alternate sources are startup-eligible (for example all alternates are
cooling, missing URLs, or in non-reclaimable full pools), `failover_source`
automatically **downgrades to `restart_same`** behavior, retrying the current
source. This is logged with reason `no_alternate_sources` and a
`restart_same_fallback` tag.

Short-lived recovery penalties are tracked per-source. Sources that repeatedly fail quickly during recovery receive transient cooldown penalties (base 1s, max 12s, reset window 45s, state TTL 2m) to avoid thrashing.

### `restart_same`

Always retries the current source. No alternate source selection occurs.

### `close_session`

Immediately closes the session on any source failure. No recovery is attempted. All subscribers are disconnected.

## Recovery Cycle Budget

Each burst of rapid recovery cycles is tracked by a budget system that prevents infinite recovery loops from consuming resources.

**Budget calculation:**
- `limit = clamp((stallMaxFailoversPerStall + 1) * 8, 12, 48)`
  - With the default `STALL_MAX_FAILOVERS_PER_STALL=3`: limit = clamp((3+1)*8, 12, 48) = 32
- `resetWindow = clamp(stallDetect*2 + startupTimeout, 4s, 20s)`
  - With defaults (4s + 6s = 14s): resetWindow = 14s
- `paceWindow = clamp(min(250ms, stallDetect?, startupTimeout?), 50ms, 1s)`
  - `stallDetect` and `startupTimeout` are only included in the min comparison when their value is > 0; if either is zero or unset, it is excluded and does not pull the window down
  - With defaults (both > 0): paceWindow = min(250ms, 4s, 6s) = 250ms

**How it works:**
- The burst counter increments on each recovery cycle
- If `sinceLastSourceSelect >= resetWindow`, the burst counter resets to 1
- Budget accounting is time-aware: `budgetCount = min(burstCount, elapsed/paceWindow + 1)`
- When `budgetCount > limit`, the session closes with "recovery cycle budget exhausted"

This prevents rapid-fire recovery loops while still allowing a generous number of retries over time.

## Burst Pacing (Source-EOF Backoff)

When recovery reason is `source_eof` and the same source is reselected, an exponential backoff delay is applied before the next recovery attempt:

| Attempt | Backoff  |
|---------|----------|
| 1       | 250ms    |
| 2       | 500ms    |
| 3       | 1s       |
| 4+      | 2s (cap) |

The backoff is calculated by `recoveryRetryBackoff()` and applied via `waitForRecoveryCyclePacing()`. Time already spent since the last source selection is subtracted from the target delay, so fast re-EOFs wait longer while slow failures may skip the wait entirely.

**Log coalescing:** Repeated recovery trigger logs for the same source and reason within a 1-second window are coalesced. The suppressed count is emitted on the next distinct log entry.

## Hard Deadline

The `STALL_HARD_DEADLINE` (default 32s) sets the maximum wall-clock time allowed for a single recovery attempt. When recovery begins:

```go
recoverCtx, cancel = context.WithTimeout(s.ctx, stallHardDeadline)
```

If the deadline expires before a new source is established, the recovery context is canceled. The failover total timeout is also capped to this deadline during stall recovery.

When the hard deadline is exceeded, the session is closed and all subscribers are disconnected.

## Recovery Filler / Keepalive

When `RECOVERY_FILLER_ENABLED=true` (default), keepalive data is emitted to subscribers during the recovery window to prevent DVR client timeouts.

### Keepalive Modes

#### `null`

Emits PID 0x1FFF null MPEG-TS packets at the configured interval. These are padding packets that MPEG-TS demuxers discard. Minimal CPU and bandwidth overhead.

#### `psi`

Emits PAT (Program Association Table) and PMT (Program Map Table) packets at the configured interval. These signal-level packets maintain the MPEG-TS program structure without contributing decodable media. Slightly more useful than null packets for keeping demuxers synchronized.

PAT/PMT continuity counters and version numbers are tracked per-session to ensure correct incrementing across recovery windows.

#### `slate_av` (default)

Generates a full decodable H.264 video + AAC audio MPEG-TS stream via an ffmpeg subprocess. The video shows a configurable text overlay (default: "Channel recovering...") and the audio is silent.

**Profile normalization:** The slate matches the current source's resolution, frame rate, and audio parameters. Odd-dimension values are rounded to even numbers (H.264 encoding requires even dimensions). If no profile is known, defaults to 1280x720 @ 29.97fps, 48kHz stereo audio.

**Guardrails:** The keepalive output rate is monitored against the expected bitrate:
- Expected rate = `profileBitrateBPS / 8` bytes per second when the probed profile bitrate is available, falling back to `1.5 Mbps / 8` when unavailable
- After a 750ms warmup period, if the output rate exceeds `expectedRate * 2.5` for a sustained 1500ms, the keepalive is terminated with `errRecoveryKeepaliveOverproduction`
- This prevents runaway ffmpeg processes from flooding subscribers with data faster than realtime

**Startup and restart:** The slate AV producer is allowed one automatic restart if it exits unexpectedly. After two failures, it falls through the fallback chain.

### Fallback Chain

If the configured mode fails, keepalive degrades through a chain:

```
slate_av  -->  psi  -->  null
```

If `psi` is configured and fails:

```
psi  -->  null
```

If `null` is configured, it runs directly with no fallback.

Each fallback is logged and tracked in telemetry (`recovery_keepalive_fallback_count`, `recovery_keepalive_fallback_reason`).

### Filler Interval

For `null` and `psi` modes, the `RECOVERY_FILLER_INTERVAL` (default 200ms) controls the ticker period between keepalive chunk emissions. The `slate_av` mode uses its own ffmpeg-paced output instead.

### Transition Boundaries

When switching between live and keepalive (and back), transition boundary markers are published to the ring buffer:
- `live_to_keepalive`: emitted when recovery keepalive starts
- `keepalive_to_live`: emitted when keepalive stops for a successful source establishment or a soft-gap self-recovery. Terminal recovery paths suppress this boundary, so consumers do not receive a false live-transition signal when no replacement source is ready.

### Timeline Continuity Across `live -> keepalive -> live`

Recovery now carries one timeline anchor across the full failover path instead of starting independent timestamp epochs per phase:

1. The session continuously tracks the latest observed PCR while publishing live packets.
2. On `live_to_keepalive`, a transition boundary chunk is emitted with discontinuity signaling, continuity-counter progression, PSI version progression, and PCR anchoring.
3. In `slate_av`, filler ffmpeg applies `setpts`/`asetpts` using the current recovery timeline offset, so filler PTS/DTS starts from the outgoing live timeline.
4. When a replacement source starts during recovery, ffmpeg startup receives `-output_ts_offset` derived from the same recovery timeline offset, so resumed live output continues from the outgoing keepalive timeline.

For `ffmpeg-copy`, this compounds with `FFMPEG_COPY_REGENERATE_TIMESTAMPS=true` (`-fflags +genpts`) so regenerated timestamps are still rebased to the outgoing recovery timeline.

### Continuity Behavior by Mode Combination

| Stream Mode | Recovery Filler Mode | Runtime Continuity Characteristics |
|---|---|---|
| `ffmpeg-copy` | `slate_av` | Strongest continuity profile. Filler timeline is anchored (`setpts`/`asetpts`), recovery startup is rebased (`-output_ts_offset`), and copy-mode timestamp regeneration (`+genpts`) is preserved while aligned to outgoing timeline. |
| `ffmpeg-transcode` | `slate_av` | Strong continuity. Filler and resumed transcode output are both timeline-anchored via shared recovery offset and `-output_ts_offset`. |
| `direct` | `slate_av` | Partial continuity. Filler is anchored, but resumed direct-source output does not use ffmpeg `-output_ts_offset`; continuity after cutback depends on upstream source timestamps. |
| `ffmpeg-copy` or `ffmpeg-transcode` | `psi` or `null` | Moderate continuity. Transition boundary PCR/discontinuity signaling remains, and resumed ffmpeg output is rebased, but keepalive window does not contain decodable A/V media. Some players can still show temporary runtime instability during the outage window. |
| `direct` | `psi` or `null` | Weakest continuity. Only packet-level transition signaling is available; resumed source timing is entirely upstream-defined. |

### Recommended Combination for DVR Timeline Stability

For recorded failover streams where monotonic runtime continuity is the priority, use:

- `STREAM_MODE=ffmpeg-copy`
- `FFMPEG_COPY_REGENERATE_TIMESTAMPS=true`
- `RECOVERY_FILLER_ENABLED=true`
- `RECOVERY_FILLER_MODE=slate_av`
- `RECOVERY_FILLER_ENABLE_AUDIO=true`

This combination provides the most robust live-to-filler-to-live timestamp continuity for downstream DVR duration estimation and player runtime reporting.

### Validation Harness (Strict Continuity)

Use the end-to-end harness to validate failover continuity with strict checks:

```bash
cd project
STRICT_CONTINUITY=1 KEEP_RUN_DIR=1 ./deploy/testing/recovery-slate-av-ffmpeg-copy-ffplay.sh
```

With `STRICT_CONTINUITY=1`, the run fails on ffplay continuity/decode warnings and on recorded TS monotonic timestamp backtracks (DTS-preferred, PTS fallback).

## Comprehensive Timer Reference

| Timer / Constant | Default | Config Flag / Env Var | Purpose |
|---|---|---|---|
| `STALL_DETECT` | 4s | `--stall-detect` / `STALL_DETECT` | No-publish duration before soft-gap filler starts; producer remains alive |
| `STALL_FAILOVER_GRACE` | 4s | `--stall-failover-grace` / `STALL_FAILOVER_GRACE` | Additional producer-resume grace before hard recovery; 0 restores legacy behavior |
| `STALL_HARD_DEADLINE` | 32s | `--stall-hard-deadline` / `STALL_HARD_DEADLINE` | Maximum time for entire recovery attempt before session close |
| `STARTUP_TIMEOUT` | 12s | `--startup-timeout` / `STARTUP_TIMEOUT` | Per-source startup timeout (connecting + probe bytes) |
| `FAILOVER_TOTAL_TIMEOUT` | 32s | `--failover-total-timeout` / `FAILOVER_TOTAL_TIMEOUT` | Total budget for iterating through source candidates during startup/recovery |
| `MAX_FAILOVERS` | 3 | `--max-failovers` / `MAX_FAILOVERS` | Maximum fallback source attempts after primary (0 = try all) |
| `STALL_MAX_FAILOVERS_PER_STALL` | 3 | `--stall-max-failovers-per-stall` / `STALL_MAX_FAILOVERS_PER_STALL` | Maximum failover attempts per detected stall event |
| `CYCLE_FAILURE_MIN_HEALTH` | 20s | `--cycle-failure-min-health` / `CYCLE_FAILURE_MIN_HEALTH` | Continuous publication before source success is recorded for initial or recovery selections |
| `SOURCE_PROFILE_FRESHNESS` | 24h | `--source-profile-freshness` / `SOURCE_PROFILE_FRESHNESS` | Fresh persisted profiles suppress a redundant post-graduation probe |
| `RECOVERY_FILLER_INTERVAL` | 200ms | `--recovery-filler-interval` / `RECOVERY_FILLER_INTERVAL` | Interval between null/psi keepalive chunk emissions |
| `RECOVERY_FILLER_ENABLED` | true | `--recovery-filler-enabled` / `RECOVERY_FILLER_ENABLED` | Enable keepalive filler during recovery |
| `RECOVERY_FILLER_MODE` | `slate_av` | `--recovery-filler-mode` / `RECOVERY_FILLER_MODE` | Keepalive mode: `null`, `psi`, or `slate_av` |
| `RECOVERY_FILLER_GRACE_MODE` | `null` | `--recovery-filler-grace-mode` / `RECOVERY_FILLER_GRACE_MODE` | Decoder-neutral filler during the stall-failover grace window (`null`, `psi`, or `none` to start the full filler immediately) |
| `RECOVERY_FILLER_TEXT` | "Channel recovering..." | `--recovery-filler-text` / `RECOVERY_FILLER_TEXT` | Text overlay for slate_av filler |
| `RECOVERY_FILLER_ENABLE_AUDIO` | true | `--recovery-filler-enable-audio` / `RECOVERY_FILLER_ENABLE_AUDIO` | Include silent AAC audio in slate_av filler |
| `UPSTREAM_OVERLIMIT_COOLDOWN` | 3s | `--upstream-overlimit-cooldown` / `UPSTREAM_OVERLIMIT_COOLDOWN` | Per-provider-scope cooldown after HTTP 429 upstream failures |
| `SESSION_IDLE_TIMEOUT` | 5s | `--session-idle-timeout` / `SESSION_IDLE_TIMEOUT` | Session teardown delay after last subscriber leaves |
| `SUBSCRIBER_MAX_BLOCKED_WRITE` | 6s | `--subscriber-max-blocked-write` / `SUBSCRIBER_MAX_BLOCKED_WRITE` | Max blocked write duration per chunk for slow subscribers |
| `TUNE_BACKOFF_MAX_TUNES` | 8 | `--tune-backoff-max-tunes` / `TUNE_BACKOFF_MAX_TUNES` | Per-channel startup failure threshold before cooldown (0 disables) |
| `TUNE_BACKOFF_INTERVAL` | 1m | `--tune-backoff-interval` / `TUNE_BACKOFF_INTERVAL` | Rolling window for counting per-channel startup failures |
| `TUNE_BACKOFF_COOLDOWN` | 20s | `--tune-backoff-cooldown` / `TUNE_BACKOFF_COOLDOWN` | Cooldown duration applied when tune backoff threshold is exceeded |
| `PREEMPT_SETTLE_DELAY` | 500ms | `--preempt-settle-delay` / `PREEMPT_SETTLE_DELAY` | Delay before reusing preempted tuner slots |
| `STARTUP_RANDOM_ACCESS_RECOVERY_ONLY` | false | `--startup-random-access-recovery-only` / `STARTUP_RANDOM_ACCESS_RECOVERY_ONLY` | `false` gives initial/recovery random-access parity; `true` is the initial-startup compatibility rollback |

### Hardcoded Timing Constants

| Constant | Value | Location | Purpose |
|---|---|---|---|
| Stall check ticker | 250ms | `shared_session.go` `runCycle` | Polling interval for the watchdog: reduced to `stallDetect/2` when smaller (50ms floor), then to `stallFailoverGrace/2` when still smaller (25ms floor) |
| `recoveryRetryBackoff` base | 250ms | `shared_session.go` | Initial backoff for source-EOF same-source recovery pacing |
| `recoveryRetryBackoff` cap | 2s | `shared_session.go` | Maximum backoff for source-EOF same-source recovery pacing |
| `recoveryCycleBudgetMultiplier` | 8 | `shared_session.go` | Multiplier applied to per-stall attempt limit for burst budget |
| `recoveryCycleBudgetMin` | 12 | `shared_session.go` | Minimum recovery cycle burst budget |
| `recoveryCycleBudgetMax` | 48 | `shared_session.go` | Maximum recovery cycle burst budget |
| `recoveryCycleBudgetResetMinWindow` | 4s | `shared_session.go` | Minimum window before burst counter resets |
| `recoveryCycleBudgetResetMaxWindow` | 20s | `shared_session.go` | Maximum window before burst counter resets |
| `recoveryCycleBudgetPaceMinWindow` | 50ms | `shared_session.go` | Minimum time-aware pacing window for budget counting |
| `recoveryCycleBudgetPaceMaxWindow` | 1s | `shared_session.go` | Maximum time-aware pacing window for budget counting |
| `recoveryTriggerLogCoalesceWindow` | 1s | `shared_session.go` | Window for coalescing repeated recovery trigger log entries |
| `recoveryKeepaliveExpectedBitrateMin` | 1.5 Mbps | `shared_session.go` | Fallback expected bitrate when probed profile bitrate is unavailable |
| `recoveryKeepaliveGuardrailMultiplier` | 2.5x | `shared_session.go` | Rate multiplier threshold before guardrail triggers |
| `recoveryKeepaliveGuardrailWarmup` | 750ms | `shared_session.go` | Warmup period before guardrail monitoring activates |
| `recoveryKeepaliveGuardrailSustain` | 1500ms | `shared_session.go` | Sustained overrate duration required before guardrail fires |
| `recoverySubscriberGuardPollInterval` | 50ms | `shared_session.go` | Polling interval for subscriber-count guard during recovery waits |
| `recoveryAlternateMinAttemptWindow` | 3s | `shared_session.go` | Minimum time window allocated to try an alternate source |
| `recoveryAlternateMaxAttemptWindow` | 8s | `shared_session.go` | Maximum time window allocated to try an alternate source |
| `recoveryAlternateFallbackReserve` | 500ms | `shared_session.go` | Time reserved for falling back to current source after alternate attempts |
| `recoveryAlternateMinStartupAttempts` | 3 | `shared_session.go` | Minimum alternate sources to attempt during failover recovery |
| `recoveryTransientPenaltyBase` | 1s | `shared_session.go` | Base cooldown for short-lived recovery failure penalty |
| `recoveryTransientPenaltyMax` | 12s | `shared_session.go` | Maximum cooldown for short-lived recovery failure penalty |
| `recoveryTransientPenaltyResetWindow` | 45s | `shared_session.go` | Window after which short-lived penalty counter resets |
| `recoveryTransientPenaltyStateTTL` | 2m | `shared_session.go` | TTL for short-lived penalty tracking state per source |
| `sameSourceReselectAlertThreshold` | 3 | `shared_session.go` | Reselect count before churn alert appears in tuner status |
| `clientPreemptWait` | 2s | `tuners.go` | Timeout waiting for preempted tuner to release |
| Default filler resolution | 1280x720 | `recovery_filler.go` | Default slate_av resolution when no source profile is known |
| Default filler frame rate | 29.97 fps | `recovery_filler.go` | Default slate_av frame rate |
| Default filler audio | 48kHz stereo | `recovery_filler.go` | Default slate_av audio parameters |

## State Transitions

```
                         +-----------+
                         |  NORMAL   |
                         | (pumping) |
                         +-----+-----+
                               |
             stall detected /  |  \ source EOF / error /
             manual trigger    |   \ no subscribers
                               |    \
                               |     +---> [session closes gracefully]
                               |
                      +--------v---------+
                      | STALL DETECTED   |
                      | (pump canceled)  |
                      +--------+---------+
                               |
          policy check         |
          +--------------------+--------------------+
          |                    |                    |
  close_session         failover_source      restart_same
     |                     |                    |
     v                     v                    v
  [session          +------+-------+    +-------+------+
   closes]          | RECOVERING   |    | RECOVERING   |
                    | (failover)   |    | (restart)    |
                    +------+-------+    +-------+------+
                           |                    |
          keepalive filler | (concurrent)       | keepalive filler
          emitting during  |                    | emitting during
          source startup   |                    | source startup
                           |                    |
             +-------------+--------------------+
             |                                  |
      success (new source)            failure / deadline exceeded
             |                                  |
             v                                  v
      +------+------+                  +--------+--------+
      |   NORMAL    |                  | budget exceeded  |
      |  (pumping)  |                  | or hard deadline |
      +-------------+                  +--------+--------+
                                                |
                                                v
                                        [session closes]
```

**Within the RECOVERING state:**

```
  RECOVERING
      |
      +---> begin recovery cycle (increment counter)
      |
      +---> check stall policy
      |         |
      |    failover_source:
      |         +---> order candidates by availability
      |         +---> apply short-lived recovery penalties
      |         +---> try alternates (within attempt window)
      |         +---> if no alternates: fallback to restart_same
      |
      +---> start keepalive heartbeat (concurrent)
      |         |
      |         +---> slate_av / psi / null (with fallback chain)
      |
      +---> wait for recovery cycle pacing (if source_eof + same source)
      |
      +---> track recovery burst budget
      |         |
      |         +---> if budget exceeded: close session
      |
      +---> apply hard deadline context timeout
      |
      +---> start recovery source (with failover budget)
      |
      +---> stop keepalive heartbeat
      |
      +---> if success: return to NORMAL with new reader
      +---> if failure: close session
```

## Manual Recovery Trigger

A manual recovery can be triggered via the admin API:

```
POST /api/admin/tuners/recovery
```

**Requirements:**
- The session must be active with at least one connected subscriber
- No recovery must already be pending (the manual recovery channel is buffered with size 1)
- If the session is idle/absent (for example, no active subscribers), `ErrSessionNotFound` is returned

**Behavior:**
- The reason string is normalized to lowercase with spaces replaced by underscores
- For `POST /api/admin/tuners/recovery`, an empty reason defaults to `ui_manual_trigger`
  (the lower-level session helper defaults to `manual_trigger` when invoked directly)
- The trigger is delivered via `manualRecoveryCh` and detected in the `runCycle` select loop
- A manual trigger increments the stall counter and cancels the pump, just like a real stall
- Manual recovery does **not** mark the current source as failed (it is a synthetic signal)

The recovery reason in telemetry will show the normalized reason string (e.g., `ui_manual_trigger`).

## Source Health Probation

`CYCLE_FAILURE_MIN_HEALTH` (default 20s) is the continuous-publication
probation window for every initial and recovery source selection. Passing the
startup probe no longer records source success by itself.

- Each selection receives a monotonically increasing generation and captures
  pump byte/chunk baselines.
- Graduation requires the same generation, at least one live chunk and byte,
  no unresolved soft gap, a live session context, and continuous healthy time
  through the configured threshold.
- A self-recovered soft gap restarts the continuous-health clock at the first
  resumed live packet.
- Graduation stages exactly one success event for that generation and only
  then clears historical failure/cooldown state.
- When the last subscriber remains absent through clean idle teardown, a
  still-publishing probationary source records `clean_idle` success after
  `max(min(CYCLE_FAILURE_MIN_HEALTH, SESSION_IDLE_TIMEOUT),
  ceil(CYCLE_FAILURE_MIN_HEALTH/2))` for a positive idle timeout. With defaults
  the threshold is therefore 10 seconds, not the five-second idle window. This
  lets healthy shorter sessions clear stale state without allowing a very
  brief surf session to erase repeated early-failure history. A disabled idle
  timeout uses the full probation window.
- Stall escalation, EOF, or producer error before graduation persists
  `startup_passed_unstable_stall`, `_eof`, or `_error` without an intervening
  success. Repeated early failures can therefore accumulate normal backoff.
- Session/manual cancellation terminates probation without marking a synthetic
  manual source failure.
- Setting the value to `0` is the emergency rollback to immediate success
  recording.

Out-of-band profile probing also waits for graduation, so a probationary live
source does not compete with a second ffprobe provider connection. Profiles
newer than `SOURCE_PROFILE_FRESHNESS` skip the probe; remaining probes are
exact-URL singleflight and provider-host serialized. The provider-scope
semaphore cache is capped at 256 entries, pruning idle least-recently-used
scopes in O(1). When all cached scopes are active, provider scopes are assigned
across 16 deterministic bounded overflow shards rather than one global
semaphore. `stream_profile_probe_scope_overflow_total` exposes entry into this
degraded-capacity path.

## Telemetry and Observability

### Recovery Fields in Tuner Status (`/api/admin/tuners`)

| Field | Description |
|---|---|
| `session_id` | Stable runtime/history ID for correlating every session lifecycle event |
| `source_selection_generation` | Monotonic source selection generation within the session |
| `stall_count` | Total stall detections for this session |
| `soft_gap_active` | Whether filler currently protects a recoverable live gap |
| `soft_gap_generation` | Monotonic soft-gap generation |
| `soft_gap_self_recovered_count` | Gaps that returned to the same producer inside grace |
| `soft_gap_escalated_count` | Gaps that crossed the hard-failover threshold |
| `source_probationary` | Whether the current selection still awaits health graduation |
| `source_probation_outcome` | `probationary`, `graduated`, `clean_idle`, `stall`, `eof`, `error`, or `canceled` |
| `recovery_cycle` | Current/last recovery cycle number |
| `recovery_reason` | Reason for current/last recovery (`stall`, `source_eof`, `ui_manual_trigger`, `upstream_429`, etc.) |
| `recovery_transition_mode` | Configured transition strategy |
| `recovery_transition_effective_mode` | Actual transition strategy in use (may differ after fallback) |
| `recovery_transition_signals_applied` | Comma-separated signals applied during transition |
| `recovery_transition_signal_skips` | Comma-separated signals skipped during transition |
| `recovery_transition_fallback_count` | Number of transition strategy fallbacks |
| `recovery_transition_fallback_reason` | Reason for last transition fallback |
| `recovery_transition_stitch_applied` | Whether PCR/continuity stitching was applied at transition |
| `recovery_keepalive_mode` | Active keepalive mode (`null`, `psi`, `slate_av`, or empty) |
| `recovery_keepalive_fallback_count` | Number of keepalive mode fallbacks |
| `recovery_keepalive_fallback_reason` | Reason for last keepalive fallback |
| `recovery_keepalive_started_at` | When keepalive emission began |
| `recovery_keepalive_stopped_at` | When keepalive emission ended |
| `recovery_keepalive_duration` | Duration of keepalive window |
| `recovery_keepalive_bytes` | Total keepalive bytes emitted |
| `recovery_keepalive_chunks` | Total keepalive chunks emitted |
| `recovery_keepalive_rate_bytes_per_second` | Observed output rate |
| `recovery_keepalive_expected_rate_bytes_per_second` | Expected output rate (`profile_bitrate_bps / 8`, or `1.5 Mbps / 8` fallback) |
| `recovery_keepalive_realtime_multiplier` | Ratio of observed to expected rate |
| `recovery_keepalive_guardrail_count` | Number of guardrail triggers |
| `recovery_keepalive_guardrail_reason` | Reason for last guardrail trigger |
| `source_select_count` | Total source selections for this session |
| `same_source_reselect_count` | Consecutive times the same source was reselected |
| `last_source_selected_at` | Timestamp of last source selection |
| `last_source_select_reason` | Reason for last source selection (e.g., `recovery_cycle_1:stall`) |

### Churn Summary (aggregated across sessions)

| Field | Description |
|---|---|
| `recovering_session_count` | Sessions that have entered recovery in the current runtime (`recovery_cycle > 0` or non-empty `recovery_reason`) |
| `sessions_with_reselect_count` | Sessions with any same-source reselections |
| `sessions_over_reselect_threshold` | Sessions exceeding the reselect alert threshold (3) |
| `total_recovery_cycles` | Sum of recovery cycles across all sessions |
| `total_same_source_reselect_count` | Sum of same-source reselections across all sessions |

### Prometheus recovery metrics

| Metric | Bounded labels / meaning |
|---|---|
| `stream_soft_gaps_total` | `outcome=self_recovered|escalated|ended` |
| `stream_soft_gap_seconds` | Completed soft-gap duration histogram |
| `stream_hard_recoveries_total` | `phase=early` only for the first hard recovery less than 60 seconds after initial source selection; later or slower cycles are `steady`. `reason` is bounded. |
| `stream_source_probation_total` / `stream_source_probation_seconds` | `graduated`, `clean_idle`, and bounded failure/cancellation outcomes plus duration |
| `stream_startup_admission_total` / `stream_startup_admission_seconds` | Initial/recovery phase, random-access requirement, bounded outcome, and latency |
| `stream_profile_probe_total` / `stream_profile_probe_seconds` | Bounded post-graduation probe result and duration |
| `stream_profile_probe_scope_overflow_total` | Probes assigned to the fixed overflow shard set because all 256 cached provider scopes were active |
| `stream_subscriber_disconnects_total` | `phase=live|soft_gap|hard_recovery` and bounded disconnect reason |

Channel, source, guide, URL, selection-generation, and session identifiers are
intentionally excluded from metric labels. Use the structured log correlation
fields for per-session investigation.

### Key Log Events

| Log Message | Level | When |
|---|---|---|
| `shared session soft gap started` | WARN | Filler starts while the existing producer remains alive |
| `shared session soft gap recovered` | WARN | Same producer resumes inside grace; no hard recovery |
| `shared session soft gap escalated` | WARN | Grace expires and hard recovery wins |
| `shared session soft gap ended` | WARN | The source/session ends during a soft gap without a grace expiry |
| `shared session source probation started` | INFO | A selected source begins continuous-health probation |
| `shared session source graduated healthy` | INFO | One success is staged after continuous healthy publication |
| `shared session source probation completed on clean idle` | INFO | A still-healthy short session stages success at clean idle teardown |
| `shared session source probation failed` | WARN / INFO | Selection ends before graduation |
| `shared session profile probe started` | INFO | A post-graduation profile probe begins |
| `shared session profile probe finished` | INFO | Probe ends with a bounded result class and sanitized URL |
| `shared session recovery triggered` | WARN | Recovery cycle begins |
| `shared session recovery cycle budget exhausted` | WARN | Burst budget exceeded, session closing |
| `shared session recovery keepalive started` | INFO | Keepalive filler begins emitting |
| `shared session recovery keepalive stopped` | INFO | Keepalive filler ends (includes rate/duration stats) |
| `shared session recovery keepalive fallback` | WARN | Keepalive mode degraded (e.g., slate_av to psi) |
| `shared session slate AV keepalive exited; restarting once` | WARN | Slate AV process exited unexpectedly, attempting restart |
| `shared session slate AV close error` | WARN / DEBUG | Bounded close result for slate_av keepalive reader shutdown. Timeout/actionable failures remain WARN; cancellation-adjacent benign FontConfig signatures are downgraded to DEBUG (`close_error_type=non_timeout_benign_fontconfig_canceled`). |
| `shared session manual recovery requested` | INFO | Manual trigger received via API |
| `shared session skipped recovery while idle without subscribers` | INFO | Recovery skipped because no subscribers are connected |
| `shared session recovery keepalive overproduction guardrail triggered` | WARN | Output rate exceeded guardrail threshold |
| `shared session recovery transition fallback` | WARN | Transition strategy fallback applied |

`shared session slate AV close error` `close_error_type` values:
- `timeout`: bounded close timed out.
- `non_timeout`: close returned a non-timeout error that should be treated as actionable.
- `non_timeout_benign_fontconfig_canceled`: close returned a known cancellation-adjacent benign FontConfig signature and is intentionally downgraded to DEBUG.

## Known Limitations

> Last validated: 2026-03-04

This document no longer carries a static "active remediation" list. Recovery
follow-up work is tracked in internal coordination TODO artifacts and reflected
in `CHANGELOG.md` when delivered. For current behavior, rely on the recovery
telemetry and troubleshooting guidance in this document.

## Troubleshooting

### Diagnosing Recovery Churn

Recovery churn occurs when a session repeatedly cycles through recovery without establishing a stable source. Signs to look for:

**In logs:**
- Repeated `shared session recovery triggered` WARN entries in rapid succession for the same channel
- `shared session recovery cycle budget exhausted` indicates the session hit the burst limit and was closed
- High `stall_count` values accumulating over a short period
- `shared session recovery keepalive fallback` entries showing keepalive mode degradation (e.g., `slate_av` falling back to `psi` or `null`)

**In `/api/admin/tuners`:**
- `same_source_reselect_count` exceeding 3 (the `sameSourceReselectAlertThreshold`) signals thrashing on one source
- `sessions_over_reselect_threshold` in the churn summary indicates system-wide churn
- `recovery_cycle` values climbing rapidly relative to `stall_count` — each stall should ideally produce only a few recovery cycles
- `recovery_keepalive_guardrail_count > 0` may indicate the keepalive itself is misbehaving

### Safe Timer Defaults Under Load

The default timer values are tuned for typical single-tuner residential setups. Under higher load (many concurrent sessions, shared upstream providers), consider:

| Timer | Default | Under Load Guidance |
|---|---|---|
| `STALL_DETECT` | 4s | Keep near the downstream no-data protection target; raising it delays filler. Use soft-gap outcomes before changing it. |
| `STALL_FAILOVER_GRACE` | 4s | Increase when normal FFmpeg reconnects regularly escalate; decrease for faster abandonment of truly dead sources. Keep the combined threshold above the bounded FFmpeg timeout/reconnect budget. |
| `STALL_HARD_DEADLINE` | 32s | Generally safe as-is. Reduce to 16–20s only if fast session teardown is preferred over prolonged recovery attempts. |
| `STARTUP_TIMEOUT` | 12s | Increase to 15–20s if upstream sources are slow to respond (e.g., remote/CDN sources). |
| `FAILOVER_TOTAL_TIMEOUT` | 32s | Keep aligned with or below `STALL_HARD_DEADLINE`. Reducing this limits how many alternate sources can be tried. |
| `SESSION_IDLE_TIMEOUT` | 5s | Increase to 10–15s under load to reduce session teardown/recreation churn when subscribers briefly disconnect. |
| `UPSTREAM_OVERLIMIT_COOLDOWN` | 3s | Increase to 5–10s if providers enforce strict rate limits (HTTP 429). |

### When to Adjust STALL_DETECT vs STALL_FAILOVER_GRACE vs STALL_HARD_DEADLINE

**Adjust `STALL_DETECT` when:**
- Filler begins too late and subscribers cross their no-data tolerance — decrease it cautiously
- Normal bitrate/publish cadence itself crosses the soft threshold — increase it, accepting later filler

**Adjust `STALL_FAILOVER_GRACE` when:**
- `stream_soft_gaps_total{outcome="escalated"}` is high but FFmpeg reconnects soon afterward — increase grace
- Dead sources remain on filler longer than desired — decrease grace
- Startup warns that the combined hard threshold preempts the generated FFmpeg timeout/reconnect budget — increase grace or reduce the FFmpeg budget

**Adjust `STALL_HARD_DEADLINE` when:**
- Recovery takes too long and subscribers give up waiting — decrease to fail fast
- Sources are slow to start (remote CDNs, cold caches) and recovery is closing sessions that would have recovered — increase to allow more time
- Keep it long enough for the configured startup/failover candidate budget after hard escalation

**Adjust recovery filler mode when:**
- `slate_av` is consuming too much CPU — switch to `psi` or `null` for lower overhead
- DVR clients are disconnecting during recovery despite keepalive being active — try `slate_av` which provides decodable frames that keep clients more reliably connected
- Slate AV is failing to start (check ffmpeg availability/path/permissions and filter errors) — `psi` is a reliable lightweight fallback
- On any platform/build where ffmpeg emits FontConfig diagnostics, cancellation-driven slate_av shutdown may emit benign close diagnostics at DEBUG level (`close_error_type=non_timeout_benign_fontconfig_canceled`); treat WARN-level `shared session slate AV close error` entries as actionable.
- You need minimal resource usage and clients tolerate brief gaps — use `null` mode

### Telemetry-to-Action Mapping

Use this table to map observed telemetry signals to the appropriate configuration adjustment:

| Signal (field or log event) | Indicates | Config Knob to Adjust |
|---|---|---|
| High self-recovered soft-gap rate with low escalation | Grace is working; upstream pauses are recoverable | No hard-recovery change needed; investigate provider only if subscriber impact remains |
| High soft-gap escalation followed by immediate same-source recovery | Combined hard threshold is shorter than reconnect envelope | Increase `STALL_FAILOVER_GRACE` or reduce FFmpeg timeout/retry delay |
| `recovery_cycle` climbing much faster than `stall_count` | Rapid recovery churn within each stall | Check source availability; consider increasing `STALL_HARD_DEADLINE` or `STARTUP_TIMEOUT` |
| `same_source_reselect_count` climbing | No viable alternates or `failover_source` keeps falling back to same source | Add more sources to the channel lineup; consider `failover_source` policy if only one source exists |
| `recovery_keepalive_guardrail_count > 0` | Keepalive output rate exceeded expected bitrate threshold | Check source profile bitrate accuracy; if slate_av is overproducing, switch to `psi` or `null` filler mode |
| `recovery_keepalive_fallback_count > 0` | Configured keepalive mode failed and degraded | Check `recovery_keepalive_fallback_reason`; for `slate_av` failures, verify ffmpeg availability/path and process stderr context (dimensions are normalized automatically) |
| `sessions_over_reselect_threshold` rising | System-wide source churn across multiple sessions | Review upstream provider stability; increase `UPSTREAM_OVERLIMIT_COOLDOWN` if 429s are involved |
| `shared session recovery cycle budget exhausted` log | Session hit burst limit and was terminated | Upstream source is unstable; inspect probation failures and alternate availability |
| High `stream_source_probation_total{outcome!~"graduated|clean_idle"}` | Sources pass startup but fail before a healthy completion | Investigate source quality; do not set `CYCLE_FAILURE_MIN_HEALTH=0` except as rollback |

### Escalation Decision Tree: Choosing a Stall Policy

Use this decision tree to choose between `failover_source`, `restart_same`, and `close_session` based on your environment:

```
Is the channel backed by multiple independent sources?
├── YES: Use `failover_source` (default)
│   │
│   ├── Are upstream sources generally reliable (rare stalls)?
│   │   └── YES: Default settings work well.
│   │       Tune STALL_DETECT up (6–8s) only if false stalls appear.
│   │
│   └── Are upstream sources unreliable (frequent stalls/EOFs)?
│       └── YES: Keep `failover_source`. Consider:
│           - Increase STALL_HARD_DEADLINE to allow more failover time
│           - Increase STARTUP_TIMEOUT if sources are slow to respond
│           - Monitor `same_source_reselect_count` — if high,
│             add more sources or check source health
│
└── NO (single source per channel):
    │
    ├── Is the source generally reliable (rare, transient failures)?
    │   └── YES: Use `restart_same`
    │       - `failover_source` also works (auto-downgrades to
    │         restart_same when no alternates exist), but
    │         `restart_same` avoids the alternate-search overhead
    │
    ├── Is the source unreliable (frequent failures)?
    │   └── Consider whether clients can tolerate disconnects:
    │       ├── NO (recordings must not break):
    │       │   └── Use `restart_same` with generous timeouts
    │       │       - Increase STALL_HARD_DEADLINE (e.g., 45–60s)
    │       │       - Enable slate_av filler to keep clients connected
    │       └── YES (live viewing, brief gaps acceptable):
    │           └── Use `close_session` for fast cleanup
    │               - Avoids prolonged recovery that wastes resources
    │               - Clients reconnect and get a fresh session
    │
    └── Do you want immediate teardown on any failure?
        └── YES: Use `close_session`
            - No recovery attempted; all subscribers disconnected
            - Appropriate when upstream issues require manual
              intervention and automatic retry would only mask problems
```

**Key considerations:**
- `failover_source` is the safest default — it tries alternates first and automatically falls back to `restart_same` when no alternates are available
- `restart_same` is preferred for single-source channels where the source is expected to recover quickly (transient network issues, brief provider interruptions)
- `close_session` is appropriate when recovery is not useful (upstream requires manual intervention, or fast teardown is preferred over prolonged filler emission)
