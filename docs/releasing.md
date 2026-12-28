# Releasing

For whoever owns the repository. Nothing here is needed to use diwork.

- [How a release is made](#how-a-release-is-made)
- [What starts a release, and what does not](#what-starts-a-release-and-what-does-not)
- [Setting it up once](#setting-it-up-once)
- [The first release](#the-first-release)
- [When something fails](#when-something-fails)
- [Undoing a bad release](#undoing-a-bad-release)
- [Linux](#linux)
- [Building the packages here](#building-the-packages-here)

## How a release is made

1. Commits on `main` begin with `feat: `, `fix: ` or something else like `docs: `. A `!`
   before the colon marks a change that breaks something: `feat!: `.
2. After every push, [release-pr.yml](../.github/workflows/release-pr.yml) opens or updates
   one pull request with the next version and `CHANGELOG.md`. release-plz writes both from
   the commits. Without a `feat`, a `fix` or a `!` since the last release there is none.
3. GitHub holds back the checks of a pull request that a workflow has opened. Press
   **Approve workflows to run** in it.
4. [Check the pull request](#before-you-merge) and merge it. **The merge is the release.**
5. [release.yml](../.github/workflows/release.yml) runs all checks again, builds the packages,
   and then creates the tag and the GitHub release. After that it publishes to crates.io and
   pushes the formula to the Homebrew tap.

| Commit | Below 1.0.0 | From 1.0.0 |
|---|---|---|
| `fix: ` | 0.1.0 → 0.1.1 | 1.0.0 → 1.0.1 |
| `feat: ` | 0.1.0 → 0.2.0 | 1.0.0 → 1.1.0 |
| with `!` | 0.1.0 → 0.2.0 | 1.0.0 → 2.0.0 |

To choose another version or other words in the changelog, edit the branch of the pull
request just before the merge. The next push to `main` closes a pull request that somebody has
edited, and opens a new one without those changes.

What the parts do:

| Tool | For |
|---|---|
| release-plz | only the pull request. It never publishes or makes tags here |
| dist | the archives and their checksums. Its own workflow is not used: it starts with a tag, and has no switch like `RELEASES_ENABLED` |
| cargo-about | `THIRD-PARTY-LICENSES.md`, which is in every package but not in the repository. A crate with a licence that is not in `about.toml` stops the build |
| `packaging/homebrew/diwork.rb.in` | the formula. The one that dist generates cannot say which commands come next |
| cargo-deb | the `.deb` packages, see [Linux](#linux) |

### Before you merge

Anybody can open a pull request with the same title from a fork. Merge only if all of this
holds:

- The author is `github-actions[bot]`.
- The branch is `release-plz-…` in `zuffik/diwork`: the line under the title says "from
  `release-plz-…`", without another owner before the name.
- **Files changed** lists only `Cargo.toml`, `Cargo.lock` and `CHANGELOG.md`, and otherwise only
  what you have changed there in `README.md` yourself.

release-plz recognises its pull request only by the name of the branch, and would take one from
a fork for its own. So `Release pull request` fails while such a one is open. Do not merge it,
close it, and run the workflow again. `Release` releases nothing from a fork, and nothing if a
branch `release-plz-…` changed other files.

## What starts a release, and what does not

Every job that opens the pull request, releases or publishes runs only if the repository
variable `RELEASES_ENABLED` is `true`. GitHub also starts the first job for `TRUE`, but its first
step takes only exactly `true`, and nothing else happens without it. Without the variable:

| Event | What happens |
|---|---|
| the first push, or any other push to `main` | only the checks of `ci.yml` |
| the checks fail because GitHub had no machine for a job | `retry.yml` runs those jobs again, at most 7 times |
| a pull request | only the checks, without secrets |
| a tag pushed by hand | nothing |
| **Run workflow** on `Release pull request` | the job is skipped |
| **Re-run jobs** on an old run | the jobs are skipped |

With the variable, a push to `main` still releases only if its last commit is the merge of a
pull request from a branch `release-plz-…` or `release-fix-…` of this repository. A tag
pushed by hand still starts nothing. If it has the name of the next version, the release stops
with an error before anything is published.

`Cargo.toml` has no `publish = false`, because release-plz and `cargo publish` would refuse to
work with it. The variable protects against the workflows. `cargo publish` on your own machine
is protected only by the fact that it needs a login to crates.io.

## Setting it up once

Do the variable last.

crates.io needs an account before the first `cargo publish`: log in there with GitHub, and enter and
confirm an email address under Account Settings.

**1. The tap.** Create the public repository `zuffik/homebrew-tap` on GitHub, with a README, so
that it has a branch.

**2. A key that can write only to the tap.** Create one without a passphrase, outside of any
repository:

```sh
ssh-keygen -t ed25519 -N "" -C "diwork releases" -f tap-key
```

In `homebrew-tap`: Settings → Deploy keys → Add deploy key. Paste `tap-key.pub` and tick
**Allow write access**.

**3. The environment.** In `diwork`: Settings → Environments → New environment, with the name
`release`.

- Deployment branches and tags → Selected branches and tags → add `main`.
- Environment secrets → Add: name `HOMEBREW_TAP_DEPLOY_KEY`, value: the whole file `tap-key`.
- Optional: with **Required reviewers**, crates.io and Homebrew wait for a click of yours.

Then delete both files of the key.

**4. The pull request.** In `diwork`: Settings → Actions → General → Workflow permissions. Leave
**Read repository contents and packages permissions** and tick **Allow GitHub Actions to
create and approve pull requests**.

**5. The switch.** In `diwork`: Settings → Secrets and variables → Actions → Variables → New
repository variable: `RELEASES_ENABLED` with the value `true`. To stop all releases, set it to
`false`.

There is no secret for crates.io. The workflow proves with OIDC who it is and gets a token for
30 minutes, see [trusted publishing](https://crates.io/docs/trusted-publishing). crates.io
allows that only for a crate that exists, so the first version is published by hand.

| Name | Kind | Where | What it can do |
|---|---|---|---|
| `RELEASES_ENABLED` | variable | repository | turns releasing on |
| `HOMEBREW_TAP_DEPLOY_KEY` | secret | environment `release` | write to `homebrew-tap`, nothing else |
| `LINUX_PACKAGES` | variable | repository | not yet, see [Linux](#linux) |

## The first release

1. Actions → Release pull request → Run workflow. The pull request is for the version that
   `Cargo.toml` already has, 0.1.0, and fills `CHANGELOG.md` from all commits so far, also with
   fixes of things that nobody outside has seen.
2. In the branch of this pull request, and as the last thing before the merge, shorten the
   changelog as you like and change the [README](#the-readme-of-the-first-release). crates.io and
   the archive show the README as it is at the merge.
3. Merge it. The GitHub release and the Homebrew formula are made. The job `crates.io` fails
   and says that the first version has to be published by hand.
4. On crates.io: Account Settings → API Tokens → New Token, with the scope `publish-new`, only
   for the crate `diwork`, and the shortest time. Then:

   ```sh
   git fetch --tags
   git switch --detach v0.1.0
   cargo login
   cargo publish --locked
   cargo logout
   git switch main
   ```

   Revoke the token on the same page.
5. On crates.io: `diwork` → Settings → Trusted Publishing → Add → GitHub. Repository owner
   `zuffik`, repository name `diwork`, workflow filename `release.yml`, environment `release`.
   Also turn on that new versions need trusted publishing, so that no token can publish.
6. In the failed run, within 30 days: Re-run failed jobs. It finds the version on crates.io and
   ends well.
7. Try `brew install zuffik/tap/diwork` and `cargo install diwork`.

Until step 4 is done, `Release pull request` fails with a message that the package is not in
the registry.

### The README of the first release

Only the chapter "Installing" speaks of releases. Its beginning, up to the warning about setting
up the machine, becomes:

> diwork runs on macOS and on Linux with systemd. On a Mac with Apple silicon, install it with [Homebrew](https://brew.sh):
> `brew install zuffik/tap/diwork`. On any Mac you can build it with
> [Rust](https://www.rust-lang.org/tools/install) 1.89 or newer and the command line tools of
> Xcode (`xcode-select --install`): `cargo install diwork`.

- Of the commands below it, only `diwork coordinator install` and `diwork runner install` remain.
- The services run the program where Homebrew or cargo has put it. That it is copied to
  `~/.local/bin/diwork` holds only for a build directory, and so does the hint about `PATH`.
- To update: `brew upgrade diwork` or `cargo install diwork`, and then the same two commands. To
  remove it: the two `uninstall` commands first, then `brew uninstall diwork` or
  `cargo uninstall diwork`.
- The last sentence becomes: "A `.deb` package is planned, but does not exist yet."

## When something fails

Use **Re-run failed jobs**, not *Re-run all jobs*, unless it says so below: once the tag exists, a
run from the start stops. GitHub allows a re-run only for 30 days. After that, a new version is
the way out.

- **`Release` is green after the merge, but "nothing to release":** GitHub did not know the
  pull request of the commit yet, although the job asks for 15 seconds. Use Re-run all jobs.
  After an ordinary push this message is right. The warning that the version has no tag yet
  comes with every push before the first release, and later only if a release is unfinished.
- **"does not say which pull request":** GitHub gave an error or an empty answer. Re-run failed
  jobs.
- **"also changed …":** the pull request changed files that do not belong to a release. Nothing is
  released. Look at them. If they are right, merge any small change from a branch
  `release-fix-…`, see the next point.
- **A check, or the build:** nothing is released yet. If it was chance, or a job
  "was not acquired by Runner" (GitHub had no Mac free), use Re-run failed jobs: `retry.yml`
  does that only for `CI`, not for `Release`.
  Otherwise fix it on a branch with a name like `release-fix-build` in this repository and
  merge its pull request. That merge releases the version in `Cargo.toml`, whatever files it
  changes, so nobody but you should have such a branch.
- **"There is a tag v… already":** harmless if that version is released: somebody has used Re-run
  all jobs, or merged a branch `release-fix-…` although the version was out. If there is no
  release with this tag on GitHub and the version is neither on crates.io nor in the tap, the tag
  is a stray one. Only then may you delete it, with `git push origin --delete v0.2.0`, and use
  Re-run failed jobs.
- **`GitHub release`, "The tag v… is on another commit":** never harmless, as this commit is not
  released. If the other commit was never released, checked as above, delete the tag and use
  Re-run failed jobs. If it was, leave the tag alone and make a new version.
- **`GitHub release`, "Resource not accessible by integration" or "Not Found":** a workflow may not
  make a tag on a commit when files in `.github/workflows` have changed, for example when it is
  run again after such a change on `main`. Make the tag yourself. The commit is in the run:

  ```sh
  git fetch origin
  git tag v0.2.0 COMMIT
  git push origin v0.2.0
  ```

  Then Re-run failed jobs. If it is refused still, download the `package-…` artifacts of the run,
  make the release for this tag on the GitHub website with all files in them, and use Re-run
  failed jobs once more: it goes on if every file is there with the right checksum.
- **`GitHub release`, any other error:** delete a draft that it may have left, then Re-run failed
  jobs. If the release was published before the job failed, the job notices and goes on.
- **`GitHub release`, "missing or different":** delete the release on GitHub, but not the tag, then
  Re-run failed jobs.
- **`crates.io` or `Homebrew`:** Re-run failed jobs. What is done already is not done twice, and an
  older formula never replaces a newer one. Pre-releases like 1.0.0-rc.1 are not supported there:
  the comparison takes them for newer than 1.0.0.

## Undoing a bad release

A published version cannot be replaced, neither on crates.io nor for those who have it. The
way out is nearly always a new version with a `fix: `. Until it is there:

1. **Homebrew:** revert the commit in `homebrew-tap` with `git revert` and push it. New
   installations get the version before. For the first release there is none: the revert removes
   the formula, and `brew install` finds nothing until the next version.
2. **crates.io:** the button **Yank** on the page of the version. `cargo install diwork` then takes
   the version before, and fails if there is none. The same button takes it back. `cargo yank`
   does the same, but needs a login with a token that has the scope `yank`.
3. **GitHub:** edit the release, write on top what is wrong, and tick **Set as a pre-release**,
   so that it is not the latest one. Do not delete the release or its files while the formula
   points to them, and never move the tag.

If a secret has got into a release, revoke the secret first. Removing files does not help
against copies.

## Linux

The Linux archives and the `.deb` packages for amd64 and arm64 are prepared but not built
yet. To have them:

1. Set the repository variable `LINUX_PACKAGES` to `true`. `ci.yml` then builds them for every
   push and pull request, and the next release has them. Do this before a release, and look at
   the packages of a normal run first: Actions → CI → the run → Artifacts.
2. Add the Linux archives to `packaging/homebrew/diwork.rb.in` if Homebrew on Linux should have
   them, and say in the README how to install the `.deb`.

They are built on Ubuntu 22.04, so they need glibc 2.35 or newer. The `.deb` holds the
program, the licences and the documentation. It has no scripts and no systemd unit, so it
starts nothing.

Intel Macs would need one more entry in the matrix of `ci.yml`, one more target in
`dist-workspace.toml`, and a second address in the formula.

## Building the packages here

```sh
.github/scripts/install-tools.sh /tmp/diwork-tools
export PATH="/tmp/diwork-tools:$PATH"
cargo about generate --locked --fail about.hbs -o THIRD-PARTY-LICENSES.md
dist build --artifacts=local --target=aarch64-apple-darwin
cargo package --list
```

The archive is in `target/distrib`. Nothing is uploaded.
