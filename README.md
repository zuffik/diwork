# diwork

diwork queues builds, tests and other commands on your own machines.

One build can use the whole machine. Two or three at once, started from several
terminals, scripts or coding agents, can use up the memory and freeze it. diwork gives
the machine a number of slots. Every command takes some of them, and a command that does
not fit waits until it does.

Programs that you open yourself count too. You can say that your editor takes 3 slots,
and that no large build starts while it is open.

You put `diwork <dir>` in front of a command. Its output, its exit code and Ctrl+C work as
if you had started it directly, only later if there is no room now. The command has no
terminal and no input, so it cannot ask you anything. If diwork's own service is away for
long, a command may outlive the `diwork` that started it, see
[here](docs/configuration.md#when-the-coordinator-or-the-runner-is-away).

## Example

An editor is open on a machine with 8 slots, and the tests of a web shop are running.
Now somebody builds a game:

```console
$ diwork --kind build ~/work/game "make"
diwork: waiting: mac: waiting for editor to close
```

In another terminal:

```console
$ diwork status
mac  4/8   editor (outside diwork) 3 · web-shop tests (test, 3s) 1
waiting    game make (build, 4) · mac: waiting for editor to close
```

Four slots are free, but the settings of this machine say that nothing with 4 or more
slots starts beside the editor. The build starts by itself after the editor is closed.

## Installing

diwork runs on macOS and on Linux with systemd. There are no releases yet, so you build it
from source. You need [Rust](https://www.rust-lang.org/tools/install) 1.89 or newer and a C
compiler: on a Mac the command line tools of Xcode (`xcode-select --install`).

> **diwork does not set up your machine.** Compilers, SDKs, Node, Docker, logins and
> environment variables must be in place on every machine that runs commands. You install
> and update them yourself. What a machine can do, its
> [`capabilities`](docs/configuration.md#runnertoml), is your claim: diwork does not check it.

diwork has two services. The coordinator has the queue. The runner runs the commands of a
machine and belongs to a coordinator. They are installed one after the other:

```sh
git clone https://github.com/zuffik/diwork
cd diwork
cargo build --release
./target/release/diwork coordinator install
./target/release/diwork runner install
```

The second one looks for coordinators and asks which one to use. With one machine, Enter is
enough:

```text
┌  diwork runner install
│
◇  found 1 coordinator
│
◆  Which coordinator does this runner belong to?
│  ● mac, this machine (unix)
└
```

Then it shows what it does, and ends with:

```text
◇  the files are in place
│
◇  the runner mac is online with 8 slots
│
●  the settings of this machine are new, have a look at /Users/me/.config/diwork/runner.toml
│
●  the logs are in /Users/me/.local/state/diwork
│
●  /Users/me/.local/bin is not on your PATH. Add this line to the file that your shell reads at its start, for zsh ~/.zshrc: export PATH="$HOME/.local/bin:$PATH"
│
└  the runner of diwork 0.1.0 is installed
```

The line about `PATH` is left out if the directory is there already.

If it finds no coordinator, it installs nothing. In a script, name the coordinator:
`diwork runner install --coordinator local`.

Both services are started by launchd or systemd, now and at every login. Because this program comes
from a build directory, it is copied to `~/.local/bin/diwork`. The settings of the machine go
to `~/.config/diwork/runner.toml`, unless you have that file already.

**To update,** run `git pull` and the last three commands again. The choice of the coordinator is
kept. A new runner ends the runs that are active, so it refuses to start while there are
any, unless you add `--force`. A new coordinator lets them go on.

**To remove it,** run `diwork runner uninstall` and `diwork coordinator uninstall`. The copy of
the program goes with the last of the two. Your configuration and the state
(`~/.local/state/diwork`) stay.

Homebrew, `cargo install` from crates.io and a `.deb` package are planned, but do not exist
yet.

## More than one machine

Commands that you allow can run on another machine, for example the tests of a web shop on a
Linux box, while your Mac builds. diwork copies the directory there with rsync over SSH, also
what you have not committed, and the output, the exit code and the files that you name come
back:

```sh
diwork coordinator install --listen 192.0.2.1  # an address of this machine
diwork runner install                          # on the other machine
```

**Anybody who can reach that address can pretend to be one of your machines**, as nobody has
to prove who they are: use it only in a network where you trust every machine, like Tailscale. Read
[Other machines](docs/configuration.md#other-machines) first.

## First run

```sh
diwork . "echo hello"               # runs in this directory
diwork --kind build . "make"        # takes 4 slots
diwork --why --kind build . "make"  # only says whether it would start now
diwork --detach . "make"            # prints the id of the run and returns
diwork status                       # what runs, and why something waits
diwork logs -f r-91bc               # the output of a run
diwork cancel r-91bc
diwork priority r-91bc 10           # moves a waiting run ahead of the others
diwork cleanup --dry-run            # how much output of old runs there is to delete
diwork --version                    # the version of this program
```

A command may call `diwork` itself: the inner command then runs inside the outer run, without
slots of its own.

`diwork --help` lists all commands and options.

## Configuration

`~/.config/diwork/runner.toml` describes the machine. Run `diwork runner install` after a
change.

```toml runner
name = "mac"
slots = 8

[[external]]
name = "editor"
process = ["ExampleEditor"]   # the exact name of its executable file
slots = 3                     # what it takes while it is open
block_from = 4                # runs with 4 or more slots wait until it is closed
```

A project can have a `diwork.toml` that describes its commands, so nobody has to give the
options each time:

```toml project
[tasks.app]
match = "make app*"
kind = "build"
timeout = "30m"

[tasks.unit]
match = "make test*"
kind = "test"
```

[docs/configuration.md](docs/configuration.md) has every setting.

## How it decides

- A `test` takes 1 slot, `check` and `e2e` 2, a `build` 4, anything else 1. Options and
  `diwork.toml` can change that.
- A run starts when enough slots are free. Smaller runs may overtake a larger one. When
  the larger one has waited for 5 minutes only for slots, they are held for it.
- Runs with a higher `--priority` start first. While one waits only for slots, smaller runs
  with a lower priority do not overtake it. `diwork priority` changes a run that waits.
- There is one run at a time in a directory.
- Runs that need the same lock never run at the same time. A program that you start without
  diwork can hold a lock too, for example so that there is only one emulator on the machine.
- Nothing new starts while the system reports that memory is low. The load does not matter,
  unless you set a limit for it: the slots decide.
- What already runs is never paused. A run is ended after its time limit, 60 minutes by
  default.
- `--force` starts a run without regard to slots, memory, load and what other programs take. It
  still waits for its directory and its locks.

## For other programs

The coordinator listens on a unix socket with JSON messages, one on each line. A program
can show what runs, follow events, read output, and start or cancel runs. This asks for
the current state:

```sh
echo '{"api":1,"type":"status"}' | nc -U ~/.local/state/diwork/diwork.sock
```

The answer is one line, here broken into several:

```json response
{"type":"snapshot","api":1,"version":"0.1.0","seq":5,
 "runners":[{"name":"mac","online":true,"version":"0.1.0","slots":8,"used":1,"blocked":null,
   "capabilities":["arm64","macos"],"external":[]}],
 "runs":[{"run":"r-e202977e","project":"web-shop","dir":"/work/web-shop","id":"tests",
   "kind":"test","state":"running","runner":"mac","weight":1,
   "submitted_at":"2026-01-01T17:35:48Z","started_at":"2026-01-01T17:35:48Z"}]}
```

[docs/api.md](docs/api.md) describes it, and [examples/watch.rs](examples/watch.rs) is a
small client.

## Limits

- **macOS and Linux with systemd.** Other systems are not supported. Linux is new and has been
  used less.
- **All commands come from the machine with the coordinator.** Other machines only run them.
- A run with `--detach` never goes to another machine.
- **Slots are a promise, not a limit.** diwork decides when a command starts. It does not
  restrict how much processor time or memory the command then uses.
- It cannot hold back what is started without it. It can only count it.
- **Whoever can open the socket can run commands as you.** By default that is only your
  own user (and root). There is no other check.
- macOS may ask for permission, or deny it, when a command uses Desktop, Documents,
  Downloads or an external disk, because a service starts it and not your terminal. See
  [docs/configuration.md](docs/configuration.md#folders-that-macos-protects).
- The output of a run is deleted after 30 days, or earlier with `diwork cleanup`. The history of old runs is not deleted yet.
  Both are in `~/.local/state/diwork`.

## Similar tools

- [rr](https://github.com/rileyhilliard/rr) copies your working tree to other machines over
  SSH, runs a command on one that is free, and streams the output back. It locks a machine
  for each run, so that others wait or go elsewhere. It is the better choice if you do not want
  to install a service on the other machines.
- [jobd](https://github.com/musharna/jobd) has one queue for several machines and gives each
  job to a worker with enough free graphics memory, memory and processors. It is the better
  choice for GPU jobs on machines with Linux. Its README calls the worker tested on Linux
  and degraded on macOS.
- [Pueue](https://github.com/Nukesor/pueue) keeps a queue of shell commands on one machine,
  and you decide how many run at once. You can pause and reorder them, make one depend on
  another, and send them input. It is the better choice for a list of long tasks that you
  manage by hand, and it also runs on Linux and Windows.

## Licence

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), whichever you prefer.
