# Internals

For people who change SynTasks. How it behaves from the outside is in the
[guides](../README.md).

## Rules the code relies on

- **Redis time.** Local clocks drift, so due times, leases and expiries are
  compared with Redis `TIME`: Lua scripts call `now_ms()` from the prelude,
  Python uses `ClusterClock`.
- **`ARGV[1]` is reserved** in every script for a forced "now" used by tests
  (`syntasks.cluster.clock.frozen_time`); arguments start at `ARGV[2]`.
- **Leases are fenced.** A lease holds `<owner>:<token>` and the token only
  grows, so scripts can reject writes from a stale owner.
- **Control events are hints.** Pub/sub loses messages during reconnects, so
  every consumer also re-checks state periodically.
- **Semaphore slots expire.** Holders are scored by lease expiry, so a crashed
  holder's slot frees itself; the janitor frees those of dead nodes sooner.
  Waiters block on a wake list instead of polling.
- **A fire is enqueued once.** The dispatcher commits the task messages and the
  schedule's next due time in one script.
- **A callback is sent once.** Its task id comes from the parent's, and a
  one-time key deduplicates the send.

## Redis keys

All keys are under `syntasks:{<app>}:`.

### Queues

| Key | Holds |
| --- | --- |
| `q:index` | SET of queue names |
| `q:<queue>:p<N>` | STREAM per priority level (0 = highest) |
| `q:<queue>:t:<task>` | STREAM of one task that is gated (cluster concurrency, per-machine concurrency, rate limit) or routed by tags |
| `q:<queue>:streams` | SET of the queue's stream keys |
| `q:<queue>:delayed` | ZSET of delayed messages, scored by due time |
| `q:<queue>:dlq` | STREAM of dead letters |
| `q:<queue>:meta` | HASH (`paused`) |
| `q:uniq:<hash>` | dedupe key for `unique_for` |
| `q:park:<task>:<key>` | LIST of messages waiting for a per-key slot |
| `q:<queue>:fair:<task>` | LIST: rotation of keys with waiting messages |
| `q:<queue>:fair:<task>:active` | SET of those keys |
| `q:<queue>:fair:<task>:k:<key>` | LIST of one key's waiting messages (fair) |
| `q:deb:<task>:<key>` | the waiting debounced message of a key |
| `q:throttle:<task>:<key>` | first task id of a key's throttle window |
| `lim:rate:key:<task>:<key>` | per-key rate limit state |
| `lim:sem:task:<task>` | cluster concurrency slots of a task |
| `lim:wake:task:<task>` | wake list of a gated task (kick / slot release) |

Every stream uses the consumer group `workers`; a worker process is a consumer
named by its node id. Processed entries are acknowledged and deleted, so a
stream's length is its backlog.

### Schedules

Under `sched:`. None has a Redis TTL: runtime schedules expire logically.

| Key | Holds |
| --- | --- |
| `def:<id>` | HASH: spec JSON + runtime state |
| `due:<shard>` | ZSET: id → next dispatch time (active schedules only) |
| `expiry` | ZSET: id → expiry time (dynamic schedules with a TTL) |
| `seq` | STRING: creation counter (index scores, in creation order) |
| `ids` | ZSET: id → creation number (listing) |
| `dynamic` | SET: ids of runtime schedules (quota) |
| `by-task:<task>` | ZSET: id → creation number, per task (template) |
| `owner:<owner>` | ZSET: id → creation number, per owner (runtime schedules) |
| `tag:<tag>` | ZSET: id → creation number, per tag (runtime schedules) |
| `templates` | SET: tasks that have runtime schedules |
| `finished` | ZSET: id → delete time, finished runtime schedules kept a while |
| `static` | HASH: id → fingerprint of declared schedules |
| `static:meta` | HASH: revision, fingerprint, synced_at, synced_by |
| `runs:<id>` | LIST: recent runs (JSON), newest first |

### Groups and batches

| Key | Holds |
| --- | --- |
| `res:grp:<id>:bar` | HASH: total, ok, failed, then, fired (fan-in) |
| `res:grp:<id>:seen` | SET of finished member task ids |
| `batch:<id>` | HASH: state, owner, total, sent, done, failed, cancelled, sealed, then, fired, created |
| `batch:<id>:seen` | SET of finished member task ids |
| `batch:<id>:parked` | LIST of members taken while paused |

### Channels

Under `ch:`.

| Key | Holds |
| --- | --- |
| `<name>:out` | broadcast stream |
| `<name>:in` | inbox stream, consumer group `handler` |
| `<name>:state` | state the handler saved |
| `<name>:presence` | connected readers |
| `<name>:meta` | channel metadata |
| `<name>:owner` | lease of the running handler |
| `active` | name → last activity |
| `activate` | activation requests |
| `handlers` | registered handler patterns |

### Feeds

| Key | Holds |
| --- | --- |
| `feed:<kind>:<shard>:watched` | ZSET key → expiry; a watcher refreshes it every `linger / 3` (the feed's demand) |
| `feed:<kind>:last:<key>` | the last snapshot, kept `keep_last` |
| `feed:<kind>:state` | HASH shard → `live` / `degraded` / ... |
| `watch:<identity>` | HASH group → saved channels |

The data of `kind:key` flows on the ordinary channel of that name, so one Redis
read per process serves every watcher there.
