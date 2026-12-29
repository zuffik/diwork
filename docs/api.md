# The socket API

The coordinator of diwork listens on a unix socket. Everything the `diwork` command
shows comes from there, and any other program may use the same socket: to show what
runs and why something waits, to read output, or to start and cancel runs.

This is version 1 of the API. [`examples/watch.rs`](../examples/watch.rs) is a small
client in about a hundred lines.

- [Connecting](#connecting)
- [Messages](#messages)
- [The state: `status`](#the-state-status)
- [Events: `subscribe`](#events-subscribe)
- [Output: `logs`](#output-logs)
- [Running commands: `submit`, `why`, `attach`, `cancel`, `priority`, `copied`, `nest`,
  `nest_end`](#running-commands)
- [Runners: `drain`, `hold`, `forget`](#runners-drain-hold-and-forget)
- [Old runs: `history`](#old-runs-history)
- [Old output: `cleanup`](#old-output-cleanup)
- [Errors](#errors)
- [Compatibility](#compatibility)
- [What is not public](#what-is-not-public)

## Connecting

The socket is `diwork.sock` in the state directory:

- `$DIWORK_STATE_DIR/diwork.sock` if that variable is set and not empty,
- otherwise `~/.local/state/diwork/diwork.sock`.

**Whoever can open the socket can run any command as the user who owns it.** There is
no other check. The socket has the mode 0600 and its directory 0700, so by default
that is only the user (and root). Do not loosen this, and do not forward the socket to
a place that others can reach.

If there is no such file, or the connection is refused, the coordinator is not running.
It may be restarting: try again, for example every second.

To look at it by hand (`cat` keeps the connection open, end it with Ctrl+C):

```sh
(echo '{"api":1,"type":"subscribe"}'; cat) | nc -U ~/.local/state/diwork/diwork.sock
```

`diwork status --json` and `diwork events --json` print the same messages.

## Messages

Each message is one JSON object on one line, in UTF-8, ended by a newline (`\n`). A
newline inside of a text is written as `\n` in JSON, so a line is always a whole
message. **Examples here are sometimes broken into several lines to be readable. On
the socket they are not.**

A line may have at most 16 MiB (16,777,216 bytes) without its newline. This holds in
both directions. A longer request is answered with the error `bad_request`.

A request has a `type` and should have `api`, the version it was written for. Without
`api` it counts as version 1.

A connection takes one request after another. Send the next one when the answer to the
last one is complete:

| Request | Its answer is complete after |
|---|---|
| `status`, `why`, `cancel`, `copied`, `drain`, `hold`, `forget`, `cleanup`, `nest`, `nest_end` | one message |
| `submit` with `detach` | one message |
| `submit` without `detach`, `attach` | the last `run`, or an `error` instead of the first message |
| `logs` | `log_end` or `error` |
| `subscribe` | never |

Sending anything during a longer answer ends the connection, and so does closing your
side of it for writing. That is also how to stop such an answer: close the connection.

Times are RFC 3339 in UTC with whole seconds, like `2026-01-01T17:40:03Z`. A field that
does not apply is left out, unless this page says that it is null.

## The state: `status`

```json request
{"api":1,"type":"status"}
```

The answer is a snapshot:

```json response
{"type":"snapshot","api":1,"version":"0.1.0","seq":811,
 "runners":[
   {"name":"mac","online":true,"version":"0.1.0","slots":8,"used":7,"blocked":null,
    "capabilities":["node","xcode"],
    "external":[{"name":"editor","slots":3,"block_from":4,"locks":["studio"]}]},
   {"name":"attic","online":false,"draining":true,"slots":4,"used":0,"blocked":"draining",
    "external":[]}],
 "runs":[
   {"run":"r-91bc04d2","project":"shop","dir":"/work/shop","id":"ios","kind":"build",
    "command":"make ios","agent":"codex",
    "agent_session":"0199c2f4-7d1e","state":"running","runner":"mac","weight":4,"locks":["simulator"],
    "submitted_at":"2026-01-01T17:35:48Z","started_at":"2026-01-01T17:35:50Z"},
   {"run":"r-0c5e77a1","project":"game","dir":"/work/game","id":"build","kind":"build",
    "command":"./build.sh","state":"queued","weight":4,"submitted_at":"2026-01-01T17:36:10Z",
    "waiting_for":"mac: waiting for editor to close"}]}
```

`version` is the version of diwork that the coordinator is. A coordinator of the first
versions leaves it out. `seq` is the number of the last event that is already part of this
snapshot.

`runners` has every machine that has ever connected:

| Field | Meaning |
|---|---|
| `name` | its name, which identifies it |
| `online` | whether it is connected. If not, `slots`, `used`, `capabilities` and `external` are as they were last known |
| `version` | the version of diwork that it runs, while it is connected, and also while it tries to connect and is turned away because of that version. Left out otherwise |
| `remote` | true when it is on another machine than the coordinator. Left out when false |
| `draining` | true when nothing new may start there, see [`drain`](#runners-drain-hold-and-forget). Left out when false |
| `slots` | how many slots it has |
| `used` | how many are taken, by runs and by programs outside of diwork. May be more than `slots` |
| `blocked` | why nothing new starts there, apart from full slots, or null. For example `draining`, `memory is low`, `memory is critically low`, `load is too high`. A text for people |
| `capabilities` | what it offers to runs that need something. Left out when empty |
| `external` | programs outside of diwork that take slots now: `name`, `slots`, `block_from`, the weight from which runs do not start beside it, and `locks`, which it holds against runs that need them. The last two are left out when there are none |

`runs` has the runs that wait (oldest first), the active ones, and those that have
ended within the last minute, in the order they were submitted. To show the queue, sort
those with the state `queued` by `priority`, the highest first, and keep this order among
equals:

| Field | Meaning |
|---|---|
| `run` | its id: `r-` and 8 hexadecimal digits |
| `project`, `id` | names for people: the project and the task or label |
| `dir` | the directory of the command |
| `kind` | `test`, `e2e`, `build`, `check` or `other` |
| `command` | what was submitted. Of a very long one only the first 8 KiB, with `…` at the end. **It can contain a password or a token that somebody has typed into it**, so think before you store it, send it on or show it to others. Left out by the first coordinators |
| `agent` | the coding agent that has started it: `claude`, `codex`, `opencode`, `gemini`, `copilot`, `cursor` or the name of another one. Only a hint, see [below](#who-has-started-it). Left out when diwork knows of none, so most likely a person has started it |
| `agent_session` | the id of the session of that agent, to find all runs of one conversation or to open it. From `claude`, `codex` and `opencode`, left out for others |
| `state` | see below |
| `runner` | where it was assigned. Not there while it waits |
| `runner_offline` | true when that runner is not connected, so nothing is known about how the run goes. Left out when false |
| `weight` | how many slots it takes |
| `locks` | the locks that it needs, and holds while it is active. Left out when empty. It may hold more because of a program that runs in it; that is seen only in the `waiting_for` of others |
| `priority` | runs with a higher one leave the queue first. Left out when 0 |
| `submitted_at`, `started_at` | times. `started_at` only once the command has started |
| `waiting_for` | why a queued run has not started. A text for people |
| `exit_code` | the code of the command, only when `state` is `finished`. 128+n when signal n ended it |
| `duration_s` | how many seconds the command ran, as a decimal number |
| `copy_to` | where to copy the directory to, or the outputs from, see [`copied`](#copied). Only while the `state` is `syncing` or `pulling` |
| `reason` | why it was cancelled or lost. With an `exit_code`: what else went wrong. A text for people |

The states:

| State | Meaning |
|---|---|
| `queued` | waits |
| `syncing` | has its slots on another machine. Its owner copies the directory there |
| `assigned` | has its slots, the command is about to start |
| `running` | the command runs |
| `pulling` | the command has ended on another machine. Its owner copies the outputs back. It takes no slots any more |
| `finished` | the command ended by itself, with any exit code |
| `cancelled` | it was cancelled, ran out of time, or could not be started |
| `lost` | its runner came back without it, or what was stored about it is damaged. How it ended is not known, or whether it ever started |

The last three are final. A `syncing` or `assigned` run can go back to `queued`.

### Who has started it

`diwork` looks for `agent` when it submits a run. The nearest agent among the processes above
it counts. If there is none, it goes by the variables that agents set for their commands:
`AI_AGENT`, which has the name of any agent, `CLAUDECODE`, `CODEX_THREAD_ID`, `CODEX_CI`,
`OPENCODE`, `GEMINI_CLI` and `CURSOR_AGENT`.

`agent_session` is what the agent says in `CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID` or
`OPENCODE_SESSION_ID`, always that of the agent in `agent`. An agent that works for another one
in the same program, like a subagent of `claude`, may have the same session.

Do not rely on it for anything but showing it. An agent that does neither is not recognised,
and when a person works in a terminal that an agent has opened, that counts as the agent.
Nothing is found out about runs that another program submits: it can set `agent` itself.

## Events: `subscribe`

```json request
{"api":1,"type":"subscribe"}
```

First comes a snapshot like the one above, then an event for every change as it
happens. A program that applies the events to the snapshot has at any time what a new
snapshot would say, with the few exceptions in
[What events do not tell](#what-events-do-not-tell). There is no need to ask again and
again.

All events have `seq`, `ts` and `type`. `ts` is when the coordinator learned of it. That
is later than it happened if the runner was away. When the command started is in
`started_at`.

### Runs

Each of them has all that a snapshot has about the run, except for `state`, which
follows from the type of the event, `runner_offline`, see [Runners](#runners), and `copy_to`,
which is only for the owner. So replace what you know about the run: a field that is not there
no longer applies.

| Event | `state` |
|---|---|
| `run.queued` | `queued` |
| `run.syncing` | `syncing` |
| `run.assigned` | `assigned` |
| `run.started` | `running` |
| `run.pulling` | `pulling` |
| `run.finished` | `finished` |
| `run.cancelled` | `cancelled` |
| `run.lost` | `lost` |

**Do not expect every state in turn.** A run can end from any state that is not final,
so `run.finished` can come without `run.started`, for example when the runner was away
in between. `run.assigned` and `run.queued` can alternate.

`run.queued`: a run waits. It is sent again when the reason in `waiting_for` changes, at
most every 5 seconds for one run, and at once when its `priority` changes; the reason may then still be the old one for up to
5 seconds. It may also mean
that a runner gave the run back, which is then in `runner`. The run waits again and belongs
to no runner: this is the only event in which `runner` is not the runner of the run.

```json event
{"seq":812,"ts":"2026-01-01T17:36:10Z","type":"run.queued","run":"r-0c5e77a1",
 "project":"game","dir":"/work/game","id":"build","kind":"build","weight":4,"priority":10,
 "submitted_at":"2026-01-01T17:36:10Z","waiting_for":"mac: waiting for editor to close"}
```

`run.assigned`: it got a runner. Its slots are taken from now on.

```json event
{"seq":813,"ts":"2026-01-01T17:38:00Z","type":"run.assigned","run":"r-0c5e77a1",
 "project":"game","dir":"/work/game","id":"build","kind":"build","runner":"mac","weight":4,
 "submitted_at":"2026-01-01T17:36:10Z"}
```

`run.syncing`: it got a runner on another machine. Its slots are taken from now on, and it
starts there once its owner has copied the directory. `run.assigned` follows then.

```json event
{"seq":813,"ts":"2026-01-01T17:38:00Z","type":"run.syncing","run":"r-5a1c03ee",
 "project":"shop","dir":"/work/shop","id":"tests","kind":"test","runner":"attic","weight":1,
 "submitted_at":"2026-01-01T17:37:59Z"}
```

`run.started`: the command runs.

```json event
{"seq":814,"ts":"2026-01-01T17:38:00Z","type":"run.started","run":"r-0c5e77a1",
 "project":"game","dir":"/work/game","id":"build","kind":"build","runner":"mac","weight":4,
 "submitted_at":"2026-01-01T17:36:10Z","started_at":"2026-01-01T17:38:00Z"}
```

`run.finished`: the command ended by itself.

```json event
{"seq":815,"ts":"2026-01-01T17:40:03Z","type":"run.finished","run":"r-91bc04d2",
 "project":"shop","dir":"/work/shop","id":"ios","kind":"build","runner":"mac","weight":4,
 "submitted_at":"2026-01-01T17:35:48Z","started_at":"2026-01-01T17:35:50Z",
 "exit_code":0,"duration_s":253.1}
```

`run.pulling`: the command has ended on another machine, and its owner copies the outputs
back. `run.finished` follows with the exit code.

```json event
{"seq":815,"ts":"2026-01-01T17:39:00Z","type":"run.pulling","run":"r-5a1c03ee",
 "project":"shop","dir":"/work/shop","id":"tests","kind":"test","runner":"attic","weight":1,
 "submitted_at":"2026-01-01T17:37:59Z","started_at":"2026-01-01T17:38:02Z"}
```

`run.cancelled`: it was ended, or never started. `reason` says why.

```json event
{"seq":816,"ts":"2026-01-01T17:41:00Z","type":"run.cancelled","run":"r-0c5e77a1",
 "project":"game","dir":"/work/game","id":"build","kind":"build","runner":"mac","weight":4,
 "submitted_at":"2026-01-01T17:36:10Z","started_at":"2026-01-01T17:38:00Z",
 "duration_s":180.0,"reason":"timeout"}
```

`run.lost`: its runner came back without it. Perhaps it had not even started; then
`started_at` is not there. It is never started again by itself.

```json event
{"seq":817,"ts":"2026-01-01T17:42:00Z","type":"run.lost","run":"r-5d20aa3f",
 "project":"shop","dir":"/work/shop","id":"unit","kind":"test","runner":"mac","weight":1,
 "submitted_at":"2026-01-01T17:41:10Z","started_at":"2026-01-01T17:41:10Z",
 "reason":"mac came back without it"}
```

### Runners

`runner.online`: a runner has connected, perhaps for the first time, or with other
settings. The event has all that a snapshot has about it (its name is in `runner`).
Replace what you knew.

```json event
{"seq":818,"ts":"2026-01-01T17:43:00Z","type":"runner.online","runner":"mac",
 "version":"0.1.0","slots":8,"used":3,"blocked":null,"capabilities":["node","xcode"],
 "external":[{"name":"editor","slots":3,"block_from":4,"locks":["studio"]}]}
```

`runner.offline`: it is no longer connected. `version` no longer applies, and `blocked` is
null from now on; if there is still a reason, `runner.blocked` follows.

```json event
{"seq":819,"ts":"2026-01-01T17:44:00Z","type":"runner.offline","runner":"mac"}
```

Its runs stay assigned to it while it is away. `runner_offline` of every run that is
`assigned` or `running` is true from `runner.offline` to `runner.online` of its runner.

`runner.blocked`: nothing new starts there, or the reason has changed. The `reason` is
the new value of `blocked` in the snapshot.

```json event
{"seq":820,"ts":"2026-01-01T17:45:00Z","type":"runner.blocked","runner":"mac",
 "reason":"memory is low"}
```

`runner.free`: that is over, `blocked` is null again.

```json event
{"seq":821,"ts":"2026-01-01T17:46:00Z","type":"runner.free","runner":"mac"}
```

`runner.draining` and `runner.resumed`: `draining` is true, or false again. An event
`runner.blocked` or `runner.free` follows when that changes `blocked` too.

```json event
{"seq":822,"ts":"2026-01-01T17:46:30Z","type":"runner.draining","runner":"mac"}
```

```json event
{"seq":823,"ts":"2026-01-01T17:46:40Z","type":"runner.resumed","runner":"mac"}
```

`runner.forgotten`: somebody has [removed](#runners-drain-hold-and-forget) it. Forget it as well.

```json event
{"seq":823,"ts":"2026-01-01T17:46:50Z","type":"runner.forgotten","runner":"attic"}
```

### Programs outside of diwork

`external.started`: such a program takes slots now. It is sent again when `slots`,
`block_from` or `locks` changes; there is only one program of each name on a runner.

```json event
{"seq":824,"ts":"2026-01-01T17:47:00Z","type":"external.started","runner":"mac",
 "name":"editor","slots":3,"block_from":4,"locks":["studio"]}
```

`external.stopped`: it no longer takes any.

```json event
{"seq":825,"ts":"2026-01-01T17:48:00Z","type":"external.stopped","runner":"mac",
 "name":"editor","slots":3,"block_from":4,"locks":["studio"]}
```

### What events do not tell

This is the whole list:

- `used` has no event of its own. It is the sum of `slots` of the programs on the runner
  and `weight` of its runs that are `assigned` or `running`.
- A run that is seen to take more slots than expected gets a higher `weight`, and may get
  a lower one again. No event says so, and `used` changes with it. The next event of the
  run has the `weight` of that moment.
- `version` of a runner that was turned away because of it. `runner.blocked` says so in words, and `runner.free` follows when it stops trying.
- An ended run disappears from snapshots after a minute, and is then only in the
  [history](#old-runs-history). Nothing says so: forget it when
  you like.

If you need the exact numbers, ask for `status` on another connection. Compare `seq`: a
snapshot with a lower one than your last event is older than what you already know.

### Less than everything

`project`, `runner` and `run` limit both the snapshot and the events. Together they all
have to match.

```json request
{"api":1,"type":"subscribe","project":"shop"}
```

```json request
{"api":1,"type":"subscribe","runner":"mac"}
```

```json request
{"api":1,"type":"subscribe","run":"r-91bc04d2"}
```

With `project` or `run`, the snapshot has no runners, and of the events about runners
and programs only `runner.online` and `runner.offline` come. They are there for
`runner_offline` of your runs, and come for every runner.

With `runner`, everything is about that runner only, and a run is left out as long as it
has no runner. **When `run.queued` comes there, the runner has given the run back: drop
it.** What happens to it later does not come, unless it returns to this runner.

A `run` that does not exist, or that ended more than a minute ago, is no error here: the
snapshot has no runs, and no event about it will come. To learn how a certain run
ended, whenever that was, use [`attach`](#attach).

### Coming back: `seq` and `since`

`seq` only ever grows, also over restarts of the coordinator. Numbers may be skipped:
because of a filter, and after a restart. A gap does not mean that something was lost.

When the connection has ended, connect again and send the highest `seq` that you have
seen, from an event or from a snapshot:

```json request
{"api":1,"type":"subscribe","since":825}
```

- If all later events are still known, only they come, without a snapshot. If there
  were none, nothing comes until something happens.
- Otherwise a snapshot comes first. It replaces everything you knew. This is always so
  after a restart of the coordinator, and when more than 10,000 events were missed.

So handle a snapshot at any time as "forget the old state, this is the new one". It
already contains every event up to its `seq`: ignore an event whose `seq` is not above it.

### Slow readers

A program that does not read holds up nobody. At most 1024 events wait for it; then
the connection is closed, perhaps in the middle of a line. Ignore a last line that is
not complete, and come back with `since`.

## Output: `logs`

```json request
{"api":1,"type":"logs","run":"r-91bc04d2","offset":0,"follow":false}
```

`offset`, `follow` and `run` are all required. The answer is the output there is, in
pieces, and then `log_end`. With `"follow":true` it goes on to the end of the run. This
works for any run whose runner still has its log. A runner deletes logs that nobody has
written to for 30 days, and stops writing to one that reaches `max_log` of its
`runner.toml`: the run then has a `reason`, and some of its output is missing.

```json response
{"type":"log","offset":0,"next":39,"stream":"out","data_b64":"aGVsbG8K"}
```

```json response
{"type":"log","offset":39,"next":82,"stream":"err","data_b64":"d2FybmluZwo="}
```

```json response
{"type":"log_end"}
```

- `stream` is `out` or `err`. The pieces come in the order in which they were read from
  the command.
- `data_b64` is Base64 (the standard alphabet, with padding) of the raw bytes. They may
  be anything: not text at all, or a UTF-8 character that is cut between two pieces of
  the same stream. Join the bytes before you decode them as text. A piece has at most
  64 KiB of them.
- `offset` and `next` are places in the log, not numbers of bytes of output. To go on
  after a lost connection, use `next` of the last piece you have as `offset`. Any other
  number except 0 is an error. `offset` of each piece is `next` of the one before it.

If something cannot be read, an `error` comes instead of `log_end`: `log` or
`runner_offline`.

The output is only fetched as fast as you read it. A slow reader is not disconnected
here, and the command does not wait for it.

## Running commands

### `submit`

```json request
{"api":1,"type":"submit","origin":"mac","dir":"/work/shop","project":"shop",
 "command":"make ios","detach":true,
 "env":{"PATH":"/usr/local/bin:/usr/bin:/bin","LANG":"en_US.UTF-8"},
 "task":{"id":"ios","kind":"build","weight":4,"timeout_s":3600,"described":false}}
```

| Field | Meaning |
|---|---|
| `origin` | the name of the machine that `dir` is on, as in its `runner.toml` |
| `dir` | an absolute path, without symbolic links: two runs never share a directory, and the paths are compared as they are |
| `project` | a name for people and for filters |
| `command` | what `bash -c` runs |
| `agent` | the coding agent that it is for, only to show it. Optional |
| `agent_session` | the id of its session. Optional |
| `env` | the variables of the command, `PATH` too. The runner adds those from its own `runner.toml`, which win. Optional: without it, the command has only those and what bash sets by itself, nothing from the environment of the runner. In any case it gets `DIWORK_RUN`, the id of the run |
| `detach` | true: the run does not depend on this connection. Default false |
| `force` | true: start it without regard to slots, load and what other programs take. Locks still count. Default false |
| `max_wait_s` | cancel it if it has not started after this many seconds. Time in which the machine of the coordinator sleeps does not count, except when the coordinator restarts meanwhile. Default: wait forever |
| `copy` | how the directory gets to another machine, see [`copied`](#copied). Optional: without it, the run stays on the machine `origin`. Leave it out, together with `detach` in any case, unless you do the copying |
| `task` | see below |

The task:

| Field | Meaning |
|---|---|
| `id` | the name of the task, or any label |
| `kind` | `test`, `e2e`, `build`, `check` or `other` |
| `weight` | how many slots it takes, at least 1 |
| `timeout_s` | end it after it has run for this many seconds |
| `described` | false: it may run only on the machine `origin`. True, and there is a `copy`: on any that has what it `needs` |
| `weight_on` | another weight on some runners, like `{"attic":2}`. Optional |
| `needs` | capabilities that the runner must have. Optional |
| `prefer` | names of runners to wait for, as long as one of them is online. Optional |
| `on` | the name of the only runner that may take it. Optional |
| `locks` | names. Two runs with the same lock never run on one runner at the same time. Optional |
| `priority` | a whole number from -2147483648 to 2147483647. Among the waiting runs, a higher one starts first, and smaller runs with a lower one do not take the slots that it waits for. Default 0 |
| `keep_children` | true: do not end the processes that the command leaves behind. Default false |

`diwork` reads `diwork.toml` before it submits. The socket does not: `task` is used as
it is.

`submit` always queues. It is the program `diwork` that runs a command directly when it is
called inside of a run. The socket hears of that command only with
[`nest`](#nest-and-nest_end).

The variables in `env` never appear in a snapshot, an event or an answer. The
coordinator keeps them on its disk until the command starts.

The answer has the id of the run:

```json response
{"type":"accepted","run":"r-91bc04d2"}
```

If the connection ends before this answer, it is not known whether the command was
queued. Do not simply submit it again, or it may run twice. `status` shows what is there.

Without `detach`, this connection **owns** the run: when it closes, the run is
cancelled. After `accepted`, the run is followed on it to its end. These messages may
come:

`run`, when something about the run has changed, with the same fields as in a snapshot.
It always has the latest state, not each one in turn: when much happens at once, states
are skipped, and a final one may follow any other, also as the very first:

```json response
{"type":"run","run":"r-91bc04d2","project":"shop","dir":"/work/shop","id":"ios",
 "kind":"build","state":"running","runner":"mac","weight":4,
 "submitted_at":"2026-01-01T17:35:48Z","started_at":"2026-01-01T17:35:50Z"}
```

`log`, as for `logs`, and at the end `log_end` and a last `run` with the result:

```json response
{"type":"run","run":"r-91bc04d2","project":"shop","dir":"/work/shop","id":"ios",
 "kind":"build","state":"finished","runner":"mac","weight":4,
 "submitted_at":"2026-01-01T17:35:48Z","started_at":"2026-01-01T17:35:50Z",
 "exit_code":0,"duration_s":253.1}
```

Two things to know when output is late or missing:

- An `error` with the code `log` before `log_end` means that some of the output is
  missing. The result still follows. `diwork` itself does not treat such a run as a
  success.
- A `run` in a final state that has `"runner_offline":true` is not the last message. It
  has the result, but the rest of the output waits for the runner to come back. That
  may take any time, so decide yourself how long to wait.

### `attach`

Follows a run that exists, like the connection that submitted it:

```json request
{"api":1,"type":"attach","run":"r-91bc04d2","owner":false,"offset":39}
```

- `owner`: true makes this connection the owner of the run, in place of the one before.
  Use this only to come back to your own run after a lost connection. After a restart of
  the coordinator, an owner has 60 seconds to do so, or the run is cancelled. For a run
  submitted with `detach` it has no effect. **With false, closing the connection never
  harms the run.**
- `offset`: where the output goes on, as for `logs`. Default 0, all of it.

### `cancel`

```json request
{"api":1,"type":"cancel","run":"r-91bc04d2"}
```

```json response
{"type":"ok"}
```

This only means that it was asked for. It is also the answer when the runner is offline:
the run is then ended when the runner comes back. A command that runs gets SIGTERM, and
SIGKILL after 10 seconds. The event `run.cancelled` says when it is over. If the command ends by
itself in that moment, it is `run.finished`.

### `copied`

For a run whose `submit` had a `copy`, and only from its owner. When the run becomes
`syncing`, copy the `root` to the machine in `copy_to`, for example with rsync:

| Field of `copy` | Meaning |
|---|---|
| `root` | the directory to copy: `dir`, or one that it is in |
| `git` | true: the copy becomes a git repository with one commit. Default false |
| `exclude` | what you do not copy. Only for people. Optional |
| `prepare` | shell code that runs in the copy of `root` before the command. Optional |
| `outputs` | paths in `dir`. If there are any, the run becomes `pulling` after the command, and you copy them back |
| `env` | names. Only these variables from `env` go to another machine. Optional |

| Field of `copy_to` | Meaning |
|---|---|
| `ssh` | the machine, as `ssh` takes it |
| `path` | the copy of `root` there. It may not exist yet, or have an older state |
| `id` | tells this copy from an earlier one for the same run |

Then say that it is done, on another connection. With `error`, a text, the run ends:
`cancelled` if it was `syncing`, or `finished` with that in its `reason`.

```json request
{"api":1,"type":"copied","run":"r-5a1c03ee","id":813}
```

The answer is `ok`, or the error `not_copying` if the run has moved on. Stop copying when the
run is no longer in that state, or `copy_to` has another `id`.

### `priority`

Changes the `priority` of a run that waits:

```json request
{"api":1,"type":"priority","run":"r-0c5e77a1","priority":10}
```

The answer is `ok`, also when it had that priority already. It counts at once, and is kept
over a restart of the coordinator. If it was another one, `run.queued` tells of the new one.
For a run that no longer waits, the answer is the error `not_waiting` or `run_ended`.

A coordinator from before this request answers `bad_request`, and ignores the field
`priority` of a task.

### `why`

Has the fields of `submit`, and answers what would happen to it now. Nothing is queued.

```json request
{"api":1,"type":"why","origin":"mac","dir":"/work/game","project":"game",
 "command":"make","task":{"id":"build","kind":"build","weight":4,"timeout_s":3600,
 "described":true,"needs":["node"]}}
```

It would start at once:

```json response
{"type":"why","runner":"mac","reason":"mac: can start now with 4 slots"}
```

It would not:

```json response
{"type":"why","reason":"mac: 1 of 4 slots free"}
```

### `nest` and `nest_end`

For a program that starts a command as a part of the active run it belongs to itself, as
`diwork` does inside of a run. It asks before it uses a directory that is not the one of
that run:

```json request
{"api":1,"type":"nest","run":"r-91bc04d2","id":"5f0c7a1be2d94836","origin":"mac",
 "dir":"/work/engine"}
```

`id` is any text that is different for each command. `origin` is the machine that `dir` is
on. With `"why":true` it only asks, and nothing changes. The answer never waits:

- `ok`: the directory counts as used by that run, and no other run starts there. Several
  commands of the run may use it at once. The same request again changes nothing.
- The error `directory_in_use`: another run uses it, so do not start the command. Do not
  wait for it inside of the run either: two runs that wait for the directories of each
  other would never end.

When the command **and all processes that belong to it** have ended, say so:

```json request
{"api":1,"type":"nest_end","run":"r-91bc04d2","id":"5f0c7a1be2d94836"}
```

The answer is always `ok`, also when there is nothing to end, so send it again if the
connection ended before the answer. The directory is free after the last command there.

Without `nest_end`, the directory stays in use until the run itself ends in any way.
**Closing the connection frees nothing**, and neither does a restart of the coordinator: a
client that was killed cannot say whether its command goes on.

For the directory of the run itself the answer is `ok` and nothing changes. The command
does not appear in `status`, only as the reason why another run waits.

A coordinator from before these requests answers `bad_request`. `diwork` then ends with
125 instead of running a nested command in another directory, until the coordinator is
restarted with the new version.

## Runners: `drain`, `hold` and `forget`

Nothing new starts on a runner that drains; what runs there goes on. This is remembered
over restarts. `"on":false` ends it.

```json request
{"api":1,"type":"drain","runner":"mac","on":true}
```

The answer is `ok`, also when nothing has changed.

`hold` is what `diwork` uses while it updates or removes a runner. Nothing new starts on these
runners until the connection that asked for it closes. It is not remembered, `draining` does
not change, and `blocked` says why nothing starts. A runner that is not known yet is held
from the moment it connects. What runs there goes on, and may still ask for a directory with
[`nest`](#nest-and-nest_end), as that starts nothing new on the runner.

```json request
{"api":1,"type":"hold","runners":["mac"]}
```

A runner that has connected once stays in every snapshot, with `online` false while it is away.
`forget` removes one that does not come back, for example because it has another name now:

```json request
{"api":1,"type":"forget","runner":"attic"}
```

The answer is `ok`, or the error `runner_in_use` while it is connected or has a run that is
active. A run that waits only for this runner (`on`) is refused then, unless no other
runner is left. Old runs keep its name. If it
connects again, it is there again, as if for the first time. A coordinator from before this
request answers `bad_request` and closes the connection.

## Old runs: `history`

A snapshot has only runs that wait, that are active or that have just ended. This is for all
others. They are kept for good, also over restarts:

```json request
{"api":1,"type":"history","limit":2}
```

```json response
{"type":"history","next":"r-91bc04d2","runs":[
   {"run":"r-0c5e77a1","project":"game","dir":"/work/game","id":"build","kind":"build",
    "command":"./build.sh","state":"cancelled","runner":"mac","weight":4,
    "submitted_at":"2026-01-01T17:36:10Z","started_at":"2026-01-01T17:38:00Z",
    "duration_s":180.0,"reason":"timeout"},
   {"run":"r-91bc04d2","project":"shop","dir":"/work/shop","id":"ios","kind":"build",
    "command":"make ios","state":"finished","runner":"mac","weight":4,
    "submitted_at":"2026-01-01T17:35:48Z","started_at":"2026-01-01T17:35:50Z",
    "exit_code":0,"duration_s":253.1}]}
```

The run that ended last comes first. Each has the same fields as in a snapshot, and only runs
that have ended are there. So a run that has just ended is in both: tell them apart by `run`.

All fields of the request are optional:

| Field | Meaning |
|---|---|
| `limit` | how many runs at most, 50 without it, and never more than 200 |
| `before` | only runs that ended before this one. Take `next` of the answer before. The error `unknown_run` if there never was such a run |
| `project` | only runs with this `project` |
| `dir` | only runs in this directory or below it, an absolute path without symbolic links |

`next` is there when there may be older ones. **Decide by that, not by the number of runs:**
with `project` or `dir`, one answer looks only at the last 1000 runs before `before`, so it can
have few runs or none although there are more.

For the output use [`logs`](#output-logs). It may have been deleted long before. A run is left
out when what was stored about it cannot be read.

A coordinator from before this request answers `bad_request` and closes the connection.

## Old output: `cleanup`

Every connected runner deletes the output of runs that nobody has written to for that many
seconds, and copies of directories that nobody has used for so long. With `"dry_run":true` it only says what it would delete. Output of runs that are
active, or that ended in about the last ten minutes, is always kept.

```json request
{"api":1,"type":"cleanup","older_than_s":604800,"dry_run":true}
```

The answer names all runners. `logs` is the number of runs that lose their output, `copies` the
number of directories, left out when 0, and `bytes` the size of both. With `error` there may be more to delete, for example because the runner is
not connected. An answer may take up to 60 seconds.

```json response
{"type":"cleanup","runners":[
   {"runner":"mac","logs":54,"bytes":81400000},
   {"runner":"shed","logs":3,"copies":1,"bytes":52400000},
   {"runner":"attic","logs":0,"bytes":0,"error":"not connected"}]}
```

## Errors

```json response
{"type":"error","code":"unknown_run","message":"there is no run r-00000000"}
```

Decide by `code`. The `message` is for people and may change.

| Code | Meaning | The connection |
|---|---|---|
| `bad_request` | not JSON, too long, an unknown `type` or `kind`, or a field is missing or has a wrong type | is closed |
| `unsupported_api` | the coordinator does not speak the version in `api` | is closed |
| `invalid_submit` | a weight of 0, or `dir` is not an absolute path | stays |
| `unknown_run` | there never was such a run | stays |
| `damaged_run` | the run has ended, but what was stored about it cannot be read | stays |
| `run_ended` | `cancel` or `priority` for a run that has already ended | stays |
| `not_waiting` | `priority` for a run that has a runner already | stays |
| `unknown_runner` | `drain` or `forget` for a runner that has never connected | stays |
| `runner_in_use` | `forget` for a runner that is connected or has active runs | stays |
| `not_copying` | `copied`: the run does not wait for this copy | stays |
| `not_running` | `nest`: the run waits or has already ended | stays |
| `directory_in_use` | `nest`: another run uses the directory | stays |
| `runner_offline` | `logs`: the runner that has the output is not connected | stays |
| `log` | some of the output cannot be read, was not stored, or did not come within 60 seconds. For `logs` this is the end of the answer, after `submit` and `attach` the result follows | stays |
| `runner_protocol` | only for runners: its version does not fit | is closed |
| `runner_name` | only for runners: one with this name is connected | is closed |
| `runner_config` | only for runners: its settings do not fit | is closed |
| `runners_only` | on an address in the network: only runners may connect there | is closed |

When the coordinator ends, connections are closed without an error.

## Compatibility

Within version 1, fields, events, types of messages, error codes, states and kinds are
only ever added. What is there keeps its name and meaning. So:

- Ignore fields that you do not know.
- Ignore events and messages with a `type` that you do not know, but remember their `seq`.
- Show a state or a kind that you do not know as it is, and treat such a state as not
  final.
- Do not take texts for people apart: `message`, `reason`, `waiting_for`, `blocked`.
- Do not rely on the order of fields.

A change that breaks this gets a new number in `api`. A coordinator that does not speak
yours says `unsupported_api`.

## What is not public

Runners use the same socket. They begin with a request of the type `runner_hello`, and
what follows is internal: it has a version of its own and may change at any time. Do not
send it. A connection that does counts as a runner, and would be given commands to run.

The addresses in `coordinator.toml`, where runners of other machines connect, are only for
them. Nothing can be submitted there, and no run can be seen.

The files in the state directory, the database among them, are internal as well.
