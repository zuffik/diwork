# Configuration

There are four files, all in [TOML](https://toml.io) and all with their own purpose:

| File | What it describes | When a change takes effect |
|---|---|---|
| `~/.config/diwork/runner.toml` | [this machine](#runnertoml) | after `diwork runner install` |
| `~/.config/diwork/coordinator.toml` | [where other machines connect](#other-machines) | after `diwork coordinator install` |
| `diwork.toml` in a project | [the commands of the project](#diworktoml-and-configtoml) | with the next command |
| `~/.config/diwork/config.toml` | commands in any project, with the same keys | with the next command |

Only `runner.toml` is required, on every machine with a runner. `diwork runner install`
creates it. In one that exists, it sets only `coordinator`, and only if you choose another
one. Without that key, the coordinator is the one on this machine, and nothing is asked. Running it again checks the file and restarts the runner. It refuses while something
runs, unless you add `--force`, which ends those runs.

**diwork does not set up machines.** Compilers, SDKs, Node, Docker, logins and environment
variables must be in place on every machine that runs commands. `capabilities` is what the
owner of the machine claims about it. diwork adds the system and the processor, and checks
nothing else.

A key that diwork does not know is an error that names the file and the key.

- [Installing and updating the services](#installing-and-updating-the-services)
- [`runner.toml`](#runnertoml)
- [Other machines](#other-machines)
- [Programs outside of diwork](#programs-outside-of-diwork)
- [`diwork.toml` and `config.toml`](#diworktoml-and-configtoml)
- [Which task a command gets](#which-task-a-command-gets)
- [Environment variables](#environment-variables)
- [diwork inside of diwork](#diwork-inside-of-diwork)
- [Exit codes](#exit-codes)
- [Waiting](#waiting)
- [In the background and with `nohup`](#in-the-background-and-with-nohup)
- [When the coordinator or the runner is away](#when-the-coordinator-or-the-runner-is-away)
- [Folders that macOS protects](#folders-that-macos-protects)
- [Logs](#logs)

## Installing and updating the services

The coordinator and the runner are installed on their own, each as a service of your
user, a LaunchAgent on macOS and a unit of `systemd --user` on Linux:

| Command | What it does |
|---|---|
| `diwork coordinator install` | installs or updates the coordinator and restarts it. Runs go on, and each `diwork` that waits for one connects again |
| `diwork runner install` | installs or updates the runner and restarts it |
| `diwork coordinator uninstall` | removes the coordinator. Refuses while something runs, as nobody would hear how it ends |
| `diwork runner uninstall` | removes the runner. Refuses while something runs, as that would be ended |

`--force` goes on although something runs. Uninstalling leaves the configuration, the state
and the logs.

**Which coordinator.** A runner is installed only if its coordinator answers. The first
time, `diwork runner install` lists those that it finds and asks. Later it keeps
`coordinator` from `runner.toml`. `--coordinator local` chooses the one on this machine without
asking, and `--coordinator 192.0.2.1` the one at that address. One of the two is needed in a
script the first time, as nobody can be asked there. See [Other machines](#other-machines).

**On Linux** the services should run while you are not logged in. The installation asks
systemd for that (`loginctl enable-linger`), and tells you the command if it is not allowed to.

**Which program.** The services run the program where it is, for example
`~/.cargo/bin/diwork`. With Homebrew they use the link in `bin`, which stays the same over
updates. Only a program from a build directory of cargo is copied, to
`~/.local/bin/diwork`. A file there that diwork has not made is never replaced or removed.

**Updating.** Both services should have the same version. If an installation finds the other
service on this machine with an older version, or replaces the copy that it uses, it restarts
that one too and says so. If that would end runs, `diwork coordinator install` leaves the
runner as it is and says that `diwork runner install` is still to be done; with `--force` it
does not wait. The same holds if a coordinator hangs, so that nobody knows what runs. When a
service has another version than the `diwork` that you call, that is said on stderr, together
with the command that solves it. Calls inside of a run do not repeat it. If the other service
is newer, the installation refuses, as an older program may not understand what a newer one
has stored. A newer runner that is found only afterwards, because no coordinator could tell
its version before, is reported and not refused.

While a runner is installed or removed, nothing new starts there. What waits starts
afterwards. Commands [inside of an active run](#diwork-inside-of-diwork) still start, as they
are a part of it. If the coordinator is on another machine, a command can start in the last
moment, and is ended then. `diwork runner drain` is a separate thing and stays as you have set it.

**Another name, or a machine that is gone.** The coordinator remembers every machine that has
connected once. After you have changed `name` in `runner.toml`, or do not use a machine any more,
remove the old one: `diwork runner forget <name>`. Otherwise `--on` with the old name waits
for it, instead of failing at once. Also change the name in `weight_on` and `prefer` of your tasks.

Ctrl+C or Esc cancels an installation until the first change. After that it is completed,
as stopping half way would leave no service running. If it is killed nevertheless, install
either service again: that restarts whatever still has to. It also starts the other service
if that is installed but stopped.

## `runner.toml`

```toml runner
name = "mac"
slots = 8
capabilities = ["xcode", "node"]
nice = 5
start_on_memory_warning = false
max_load_per_core = 3.0
setup = 'export PATH="/opt/example/bin:$PATH"'
max_log = "1GB"
coordinator = "unix"
priority = 0
ssh = "user@mac.example"

[env]
EXAMPLE = "1"

[[external]]
name = "editor"
process = ["ExampleEditor"]
slots = 3
block_from = 4
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | The name of this machine in `diwork status` and for `--on` |
| `slots` | whole number, at least 1 | required | How much may run at once. A new file gets half of the processor cores, but at least 4, so that a `build` fits. A command that needs more slots than this is refused, unless it is started with `--force` |
| `capabilities` | list of strings | `[]` | What a task can ask for with `needs`. Any names you like. The system (`macos`) and the processor (`arm64`, `x86_64`) are always added |
| `nice` | whole number | `0` | How much commands give way to other programs, up to 20. A negative value has no effect without the right to it |
| `start_on_memory_warning` | true or false | `false` | Whether to start something new while the system reports that memory is getting low. When it is critically low, nothing starts in any case |
| `max_load_per_core` | number above 0 | none | Nothing new starts while the load average of the last minute, divided by the number of cores, is above this. Without it the load does not matter, only the slots do. The load average also counts what waits, so it can be high while the processor is nearly idle, above all on a Mac |
| `setup` | string | none | Shell code for `bash`, run before every command in the same shell. If it fails, the command runs all the same |
| `env` | table of strings | empty | Variables for every command. They win over those of whoever starts it |
| `external` | list of tables | empty | [Programs outside of diwork](#programs-outside-of-diwork) |
| `shared` | list of strings | `[]` | Programs that never belong to a run, see [below](#programs-that-others-use-too) |
| `max_log` | string: a number and `KB`, `MB`, `GB` or `TB`, at least `1MB` | `"1GB"` | The most that the log of one run may have, see [Logs](#logs) |
| `coordinator` | string | `"unix"` | Where the coordinator is, as chosen by `diwork runner install`. `"unix"` is this machine, anything else an address with a port |
| `priority` | whole number | `0` | Among the machines that can run a command now, one with the highest is chosen |
| `ssh` | string | none | How the machine with the coordinator reaches this one with `ssh`. Needed if that is another machine. `diwork runner install` fills it in when the file is new |

The new file contains `macos` or `linux` in `capabilities`, and `xcode` if `xcodebuild -version`
works, which needs more than the command line tools. When you install Xcode later, add it
yourself.

## Other machines

A runner on another machine takes commands from the same queue. The commands are given on the
machine with the coordinator, never on the other one.

**What has to be there.** diwork installs nothing on the other machine but itself, and only
when you do it there:

- everything that the commands need, in the same way as for a shell without a terminal. What
  your shell sets up only when you log in goes into `setup` or `env` in `runner.toml`,
- `rsync` on both machines, and `git` on the other one if you copy repositories,
- an `ssh` server, which the machine with the coordinator can log in to without a password or a
  question. Try it: `ssh user@192.0.2.7 true`.

**Installing.** First let the coordinator listen on an address of its machine, which the other
one can reach:

```sh
diwork coordinator install --listen 192.0.2.1
```

It is kept in `coordinator.toml` as `listen`, a list of addresses with a port, 7420 if you name
none. Without that file, nobody can connect from elsewhere. If the address is not there yet,
because its network starts later, the coordinator tries again.

> **Nobody has to prove who they are at that address, and nothing is encrypted.** Whoever
> can reach it can pretend to be a runner, and then gets your commands, their output, and
> copies of the directories. Use an address in a network where you trust every machine, such as
> [Tailscale](https://tailscale.com), which encrypts as well. `0.0.0.0`, everybody, is
> refused. Nobody can start commands there or see what runs.

Then, on the other machine:

```sh
diwork runner install
```

It looks for coordinators on this machine and on those of its Tailscale network, and asks
which one to use. In any other network name it: `--coordinator 192.0.2.1`. If none answers,
nothing is installed. Look at `ssh` in the new `runner.toml`. Each machine needs a `name`
of its own.

**Which commands go there.** Only those that say what they need: with a
[task](#a-task), `--needs` or `--on`. Anything else runs on the machine where you give it, and
so does whatever has `--detach`, as nobody would be left to copy. **Check your tasks before you
add a machine:** each one may then run on any machine that has its `needs`, also when you count on what it
leaves in the directory. Give such a task `needs` or `outputs`, or use `--on`.

**What happens then:**

1. The run gets its slots. The directory is copied with `rsync`, together with the git
   repository that it is in, also what you have not committed. What is not there any more is
   deleted in the copy. See [Copy](#copy) for what is left out.
2. If it is a repository, the copy becomes one of its own, with everything in one commit, as
   many tools ask git for files. It does not have your history or your branches. A repository
   that has your home directory in it is never copied, only the directory of the command.
3. `prepare` runs. If it fails, the exit code is 125.
4. The command runs in the copy. It gets the variables of its own machine, and of yours only
   those named with `--env NAME`.
5. `outputs` are copied back, also when the command has failed. Before the command, those of an
   earlier run are deleted in the copy. If one is missing, that is said (not if
   the other machine is a Mac with the `rsync` of Apple). If
   they cannot be copied, the exit code is 125.

If the other machine goes away while its command runs, the command goes on there, and `diwork` waits
for it to come back. The copies are in `~/.local/state/diwork/work`, one for each directory, so
the next run copies only what has changed. One that nobody has used for 14 days is deleted, and
`diwork cleanup` deletes them earlier.

A script on the other machine may call `diwork` as well: its command runs at once, as a part of
the outer run.

## Programs outside of diwork

An `[[external]]` rule describes a program that takes slots although diwork did not start
it. diwork looks at the processes of your user every 2 seconds and before each start. A rule
never makes it end or pause a program.

```toml external
# An editor. While it is open, nothing with 4 or more slots starts.
[[external]]
name = "editor"
process = ["ExampleEditor"]
slots = 3
block_from = 4

# Only one of these at a time, whether diwork starts it or somebody else.
[[external]]
name = "emulator"
process = ["example-emulator"]
slots = 2
locks = ["emulator"]

# Builds of a game that somebody starts without diwork.
[[external]]
name = "game build"
process = ["java", "example-compiler"]
args_contain = "game-builder"
slots = 4

# Counts only while it works, and each one separately.
[[external]]
name = "video export"
process = ["example-export"]
slots = 2
when = "busy"
per_instance = true
```

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | string | required | What `diwork status` calls it. Rules with the same name are shown as one, with the slots added up, the lowest `block_from` and the locks of all of them |
| `process` | list of strings, at least one | required | File names of executables. Any one of them is enough. Compared exactly, with upper and lower case |
| `args_contain` | string | none | Only processes whose command line contains this text |
| `slots` | whole number, at least 1 | required | How many slots it takes |
| `when` | `"running"` or `"busy"` | `"running"` | `running`: as long as there is such a process. `busy`: only after it and its child processes have used more than half a core for 10 seconds |
| `per_instance` | true or false | `false` | false: takes the slots once, however many processes there are. true: takes them for each process, except for those started by another one that matches |
| `block_from` | whole number, at least 1 | none | While the program takes slots, runs that need this many or more wait, even if there is room. Without it the rule only takes slots |
| `locks` | list of strings | `[]` | Locks that the program holds on this machine while it takes slots, see [below](#locks-of-programs) |

- The slots are free again 15 seconds after the program was last seen, so they do not
  come and go between the steps of a build.
- Programs can take more slots than there are. Then nothing new starts, and what runs goes
  on.
- Processes that belong to a run do not count as outside programs. But if a run contains
  processes that match rules, it takes at least the slots of those rules: a build that was
  submitted as a `test` counts with its real size.

### Locks of programs

With `locks`, a program that diwork did not start keeps out the runs that need the same
lock, as if it were a run itself. With the rule for the `emulator` above, a task with
`locks = ["emulator"]`, or a command with `--lock emulator`, does not start while somebody
has the emulator open. `diwork status` then says `mac: lock emulator held by emulator`.

- `--force` waits too, as for the lock of another run.
- The program holds its locks exactly as long as its slots: with `when = "busy"` only while
  it works, and for 15 seconds after it was last seen.
- If processes of a run match the rule, that run holds the locks as long as they are there,
  also if its task does not name them. So an emulator in a script without a task keeps the
  others out as well. Name the lock in the task all the same. Otherwise the script starts
  while another emulator is open, and a `diwork` inside of it
  [cannot use the lock](#diwork-inside-of-diwork).
- A run that only opens the program and ends gives its lock back at once. If the program is not
  there yet, another run can start in between. So let the command wait until the process of
  the program exists, and use `when = "running"` for it.
- **diwork cannot keep you from opening the program** while a run holds the lock. Then both
  are open.

### Programs that others use too

Some commands start a helper that goes on in the background and serves others as well, for
example a cache server for builds. If it was not running yet, the run started it, so diwork
ends it with the run, although an open editor may be using it by then. Name such programs
in `shared`, above the first `[table]` of the file:

```toml external
shared = ["example-cache-server"]
```

- The names are file names of executables, compared exactly, as in `process` of a rule.
- Processes with these names, and all that they start, never belong to a run. diwork sends
  them no signal: not at the end of a command, after `diwork cancel` or the time limit,
  when the runner stops, or when it cleans up after a crash.
- They take slots only if a rule matches them, like any program outside of diwork.
- Nobody but you ends them. A program that should end with its command must not be here.
- If the command itself is or becomes such a program, `diwork cancel` and the time limit
  end the run, but not the program.
- A new process has the name of the one that started it for a moment. If the run is ended
  just then, the program may not start.
- Let such a program write to a file of its own. What it writes to the output of the command
  is thrown away after the end, and it may end by itself when the runner stops, because
  nobody reads its output any more.
- `bash` is refused, because every command runs in it.

Without `shared` it depends on how the program detaches. diwork finds the processes of a
run by their process group and by who started them. A program that leaves the group and its
parent between two looks is not seen as a part of the run. It goes on after the end of the
run, and counts as a program outside of diwork. Neither is certain: name a program in
`shared` if it has to survive.

### Finding the name of a process

Start the program, and look for it:

```sh
ps -axo pid,comm | grep -i editor
```

The name is the last part of the path, without the directories. `ps` shows the path as it
was used to start the program, which may be a link with another name. This shows the real
file for a process, here with the number 1234:

```sh
lsof -a -p 1234 -d txt -Fn | sed -n 's/^n//p' | head -1
```

Of `/Applications/Example.app/Contents/MacOS/ExampleEditor`, the name for `process` is
`ExampleEditor`. A script is run by its interpreter, so its process is for example `java`,
`node` or `bash`. Use `args_contain` to tell it from others. To see the command lines:

```sh
ps -axww -o pid,command | grep -i editor
```

After `diwork runner install`, `diwork status` shows the program while it takes slots.

## `diwork.toml` and `config.toml`

Both have tasks. A task says how to treat a command: how many slots it takes, how long it
may run and so on. `diwork.toml` belongs to a project, and `config.toml` holds for any
directory.

diwork uses the nearest `diwork.toml`, from the directory of the command up to the root of
its git repository. Outside of a repository it looks only in the directory itself.

```toml project
[tasks.app]
match = "make app*"
kind = "build"
weight = 5
weight_on = { mac = 4 }
needs = ["xcode"]
prefer = ["mac"]
locks = ["simulator"]
priority = 10
timeout = "90m"
keep_children = false
outputs = ["build/app"]

[tasks.unit]
match = "make test*"
kind = "test"

[copy]
exclude = ["*.pem"]
prepare = "make deps"
```

At the top:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `tasks` | table of tasks | empty | `[tasks.NAME]` for each one. The name is shown by `diwork status`, and `--id NAME` picks the task |
| `copy` | table | empty | How the directory gets to another machine, see [below](#copy) |

### A task

| Key | Type | Default | Meaning |
|---|---|---|---|
| `match` | string | none | The commands that the task is for, see [below](#which-task-a-command-gets). Without it the task is used only with `--id` |
| `kind` | `"test"`, `"e2e"`, `"build"`, `"check"` or `"other"` | `"other"` | What it is. Decides about the slots if there is no `weight`: `test` 1, `e2e` 2, `build` 4, `check` 2, `other` 1 |
| `weight` | whole number, at least 1 | by `kind` | How many slots it takes |
| `weight_on` | table of whole numbers, at least 1 | empty | Another weight on machines with these names |
| `needs` | list of strings | `[]` | `capabilities` that the machine must have. A command that no machine can take is refused |
| `locks` | list of strings | `[]` | Two runs with a lock of the same name never run at the same time, whatever their directories. A [program outside of diwork](#locks-of-programs) can hold one as well |
| `priority` | whole number, may be negative | `0` | Its place in the queue, see [below](#priority) |
| `timeout` | string: a number and `s`, `m` or `h` | `"60m"` | The run is ended when the command has run for this long. Waiting does not count |
| `keep_children` | true or false | `false` | false: processes that the command leaves behind are ended with it. true: they go on, and count as programs outside of diwork |
| `prefer` | list of strings | `[]` | Names of machines to wait for as long as one of them is connected, even if another one is free |
| `outputs` | list of paths inside of the directory | `[]` | What is copied back after the command has run on another machine. `--output` adds more |

### Priority

Waiting runs with a higher `priority` start first. Among equals the oldest is first.

- A run that waits only for slots keeps those that become free, and smaller runs with a
  **lower** priority do not start in the meantime. It does not matter how long it has waited.
- Nothing changes among runs of the same priority: a smaller one may start before a larger
  one, until the larger one has waited for 5 minutes. Then the slots are held for it. Both
  rules work side by side.
- No slots are held for a run that waits for something else as well, such as a lock or a
  program with `block_from`, or if the programs outside of diwork leave too little room for
  it.
- What already runs is neither ended nor slowed down. `--force` starts a run whatever is
  held for others.
- As long as runs with a higher priority keep coming, one with a lower priority may never
  start.

`diwork priority <run> <N>` changes a run that waits, at once. `diwork status` lists the
waiting runs in the order of the queue, and shows a priority that is not 0. The `priority`
in `runner.toml` is something else: it is about machines.

### Copy

For commands that run on [another machine](#other-machines). Both files count: what one of
them excludes is not copied, and `prepare` of the project wins.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `exclude` | list of strings | `[]` | Files that are neither copied nor deleted there, as patterns of `rsync`. `.git`, `node_modules` and `target` are always left out |
| `prepare` | string | none | Shell code that runs in the copy before every command, in the root of the repository. For example to install packages: it should take no time when there is nothing to do. It says something only if it fails |

### For all projects

`~/.config/diwork/config.toml` is the place for commands that you use everywhere:

```toml config
[tasks.make]
match = "make*"
kind = "build"

[tasks.lint]
match = "* lint*"
kind = "check"
```

## Which task a command gets

1. With `--id NAME`, the task of that name: first in the project, then in `config.toml`.
   Its `match` does not matter. If there is no such task, the name is only a label for
   `diwork status`, and the search goes on.
2. Otherwise the first task in `diwork.toml` whose `match` fits the command.
3. Otherwise the first one in `config.toml`.
4. Otherwise there is no task: the kind is `other`, with 1 slot.

The first one is the first in the order in which they are written, not the one that fits
best. Write special tasks before general ones.

**A command gets one task, never a mixture.** A matching task of the project hides a
matching one in `config.toml` completely. For example with these two files:

```toml config
[tasks.make]
match = "make*"
weight = 6
locks = ["simulator"]
```

```toml project
[tasks.app]
match = "make app*"
kind = "build"
```

`make app` takes 4 slots, which is the default of a `build`, and has no lock. Neither
`weight` nor `locks` come from `config.toml`. `make docs` takes 6 slots and has the lock.

Options win over the task, each for its own setting: `--kind`, `--weight`, `--needs`,
`--lock`, `--priority` and `--timeout` replace what the task says about it. `--weight` also replaces
`weight_on`. Note that `--kind` does not change a `weight` that the task has.

`match` must fit the whole command as you wrote it:

| Pattern | Fits |
|---|---|
| `*` | any text, also none, also with spaces and `/` |
| `?` | any one character |
| `[ab]` | one of these characters |
| `{test,check}` | one of these texts |

`make*` fits `make` and `make app`, but not `cd app && make`. `*make*` fits all three.
Upper and lower case are different.

`diwork --why . "make app"` says whether a command could start now and with how many
slots, without running it.

## Environment variables

These change what diwork itself does. An empty one counts as not set:

| Variable | Meaning |
|---|---|
| `DIWORK_CONFIG_DIR` | the directory of `runner.toml` and `config.toml`, instead of `~/.config/diwork`. An absolute path |
| `DIWORK_STATE_DIR` | the directory of the socket, the database and the logs, instead of `~/.local/state/diwork`. An absolute path |

They are for a second, separate diwork that you start yourself with
`diwork daemon coordinator` and `diwork daemon runner`. The installed services always use
the default directories, so installing and uninstalling them is refused while one of the two
is set.

A command gets the variables of the terminal in which you called `diwork`, also `PATH`,
and those from `env` in `runner.toml`, which win. It gets nothing from the environment of
the services. Variables that are not valid UTF-8 are left out with a message.

diwork adds `DIWORK_RUN`, the id of the run. It wins over both. `DIWORK_SCOPE` is for
diwork itself.

## diwork inside of diwork

A script that runs with diwork may call `diwork` itself. If that one waited in the queue,
the two would wait for each other. So a `diwork` that finds the id of an active run of this
machine in `DIWORK_RUN` does not queue its command. It runs it at once, as a part of the
outer run, and says so on stderr:

```text
diwork: running inside r-91bc02aa, no slots of its own
```

- The settings of its task apply: `setup`, `env`, the time limit, `keep_children` and the
  exit codes. The time limit of the outer run holds as well.
- It takes no slots, because those of the outer run count already. If its weight is higher
  than that of the outer run, the message says so. Give the outer command the weight of
  the largest one inside.
- The outer run must hold every lock that the inner command needs. If one is missing,
  `diwork` ends with 125 and names it: waiting for it could take forever. The same holds for
  `needs` that this machine does not have. Give the outer command these locks. Only the
  locks of its task and of `--lock` count here, not those that it holds because of
  [a program in it](#locks-of-programs).
- In another directory, the inner command keeps other runs out until it and its processes
  have ended. If its `diwork` is killed with `kill -9`, or if processes may be left, as with
  `keep_children`, that lasts until the outer run ends. If another run is active there,
  `diwork` ends with 125 and names it instead of waiting.
- After an update, `diwork` also ends with 125 in another directory, until the coordinator
  is restarted with the new version.
- If the coordinator does not run, the inner `diwork` waits about 30 seconds for it, as it
  may just be restarting during an update. Then it ends with 125. The same holds if the
  coordinator runs but does not answer.
- Between commands inside of the same outer run there is no protection, neither by the
  directory nor by a lock: the outer run holds both for all of them.
- The processes of the inner command belong to the outer run, and end with it at the
  latest, also with `keep_children = true`. What the inner command leaves behind ends with
  it, but diwork looks only every 2 seconds: something that a very short command left may
  stay until the outer run ends.
- That is different for a program that is not part of the run but has its `DIWORK_RUN`: a
  `shared` one, or one that has detached itself unseen. While the run is active, a command
  that such a program starts with `diwork` runs inside of it too, but does not end with it.
- A signal that a script sends to its whole process group, as with `kill 0`, reaches the
  inner command twice, because the inner `diwork` passes it on as well.
- `diwork status` and `diwork logs` show only the outer run, whose output has everything.
- `--detach` puts the command into the queue as usual. Do not wait for it inside of the
  outer run. `--max-wait` and a priority have no effect inside, as nothing
  waits.
- `--why` says what would happen.
- The id of a run that has ended is ignored. Processes that were kept with
  `keep_children` still have it.

## Exit codes

`diwork <dir> "command"` ends with the exit code of the command. These have another
meaning:

| Code | Meaning |
|---|---|
| 125 | diwork itself failed, or it ended the command: wrong options or configuration, no coordinator, the time limit, `--max-wait`, `diwork cancel`, a lost run, or output that is missing although the command ended with 0. A message on stderr begins with `diwork: ` and says which |
| 128 + n | the command was ended by the signal n, or `diwork` was |
| 130 | Ctrl+C |
| 141 | nobody reads the output any more, as with `diwork … \| head -1` |

A command may end with one of these codes by itself. For 125 the message on stderr tells
the difference. For 128 + n, 130 and 141 there may be no message, as with any program that
is ended by a signal.

`diwork wait` gives the code of the run in the same way. `diwork logs` ends with 0 when
the output is complete, whatever the code of the run. The other commands end with 0 or
125.

## Waiting

While a command waits, `diwork` prints the reason on stderr, and again when it changes. If
only numbers in it change, it does so at most once a minute. `diwork status` always has the
latest one.

`--max-wait 30m` gives up when the command has not started by then: `diwork` ends with 125,
and the command does not run. Time in which the machine sleeps does not count, and neither
does a change of its clock. Only if the coordinator restarts while the command waits, the
time before that is taken from the clock, with sleep.

## In the background and with `nohup`

A command belongs to the `diwork` that started it. When that one ends, the coordinator has
the command ended too: SIGTERM first, and SIGKILL after 10 seconds. If the command still
waits, it is taken out of the queue. This needs a coordinator, see
[below](#when-the-coordinator-or-the-runner-is-away). So:

- **Ctrl+C** ends the command. A second one does not wait for its end.
- **Closing the terminal** ends the command as well, also after `diwork … &`.
- **`nohup diwork … &`** goes on when the terminal is closed. Signals that are ignored when
  `diwork` starts stay ignored.
- **`diwork --detach …`** is the better way to leave a command alone. It prints the id of
  the run and ends at once. The run belongs to nobody then: `diwork status` shows it,
  `diwork logs -f`, `diwork wait` and `diwork cancel` work from any terminal.

The command never has a terminal or an input to read from, also in the foreground. A
program that asks a question gets the end of the input as the answer.

Processes that the command leaves in the background are ended when it ends, as far as
diwork can tell that they belong to it. A program that detaches quickly may not be seen and
goes on. Those that are named in [`shared`](#programs-that-others-use-too) are never ended,
and with `keep_children = true` in the task none are.

## When the coordinator or the runner is away

- **There is no coordinator when you start `diwork`:** it asks launchd or systemd to start it. If that
  does not help within 5 seconds, it ends with 125 and the command does not run. The
  message has the last line of `coordinator.log`, or says that nothing is installed.
- **The coordinator goes away later:** the command goes on, and `diwork` tries to connect
  again. After a restart nothing is lost, also not the output. After 10 minutes without a
  coordinator, `diwork` gives up and ends with 125. **The command may then still be
  running.** The same holds when the runner is not connected for 10
  minutes; the command is then ended when the runner is back.
- **You end `diwork` while the coordinator is away**, with Ctrl+C or another signal: it tries
  for 10 seconds to tell the coordinator. Then it ends with 128 + n and says that **the
  command may still be running**.

Without a coordinator, the command runs until it ends by itself or reaches its time limit. If the
coordinator comes back before that, it ends the command 60 seconds later, because nobody
has come back for it. This does not hold for `--detach`: such a run goes on.

A run does not survive the end of the runner, for example when you log out. A runner that
crashed ends what is left of its runs when it starts again, and they are `lost`.

## Folders that macOS protects

macOS protects some places, such as Desktop, Documents, Downloads and external disks. A
command that diwork runs is started by a service and not by your terminal, so the
permissions of the terminal may not hold for it. macOS may ask whether diwork may use such
a folder, or deny it without asking. The command then fails, for example with "Operation
not permitted", although it works without diwork. In that case look in System Settings
under Privacy & Security, or keep the project in another folder.

## Logs

The services write to `coordinator.log` and `runner.log` in the state directory. A log
that is over 10 MB when its service starts is renamed to end with `.1`, in place of the
one before. 
The output of each run is in a file of its own in `logs` there.

- A file grows up to `max_log` of `runner.toml`. In the file, output takes about a third
  more than by itself. When the limit is reached, the command goes on, but the rest of its
  output is thrown away, and `diwork` says so at the end. A command that would have ended
  with 0 then ends with 125, any other code stays.
- Files that nobody has written to for 30 days are deleted, when the runner starts and once
  a day. `diwork cleanup` does it at once on all connected runners for those older than 7 days,
  `diwork cleanup 2` for 2 days, and `--dry-run` only shows how much it would be. Output of
  runs that ended in about the last ten minutes stays.
- After that, `diwork logs` says that there is no output any more. The files of
  runs that are still active are kept, and also files with other names.
