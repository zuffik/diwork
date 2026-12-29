//! Runners of other machines: what the coordinator lets them do, and what becomes of a
//! run while its client copies.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use diwork::config::{CopySpec, Kind, TaskSpec};
use diwork::coordinator::server::serve_until;
use diwork::coordinator::state::Timing;
use diwork::proto::*;
use diwork::wire::{Lines, send};
use diwork::workdir::copy_name;
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::net::{TcpStream, UnixStream};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

const PATIENCE: Duration = Duration::from_secs(20);
const MOMENT: Duration = Duration::from_millis(200);

struct Place {
    dir: tempfile::TempDir,
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
}

type Reader = Box<dyn AsyncRead + Send + Unpin>;
type Writer = Box<dyn AsyncWrite + Send + Unpin>;

struct Peer {
    lines: Lines<BufReader<Reader>>,
    writer: Writer,
}

impl Place {
    async fn new() -> Place {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free.local_addr().unwrap();
        drop(free);
        let mut place = Place {
            dir: tempfile::tempdir_in("/tmp").unwrap(),
            address,
            stop: None,
            task: None,
        };
        place.start().await;
        place
    }

    async fn start(&mut self) {
        let (stop, stopped) = oneshot::channel::<()>();
        let (dir, address) = (self.dir.path().to_path_buf(), self.address);
        let timing = Timing {
            tick: Duration::from_millis(20),
            ..Timing::default()
        };
        self.task = Some(tokio::spawn(async move {
            serve_until(&dir, timing, vec![address], async {
                let _ = stopped.await;
            })
            .await
        }));
        self.stop = Some(stop);
        timeout(PATIENCE, async {
            while TcpStream::connect(address).await.is_err() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("nobody listens");
    }

    async fn end(&mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.task.take().unwrap().await.unwrap().unwrap();
    }

    async fn near(&self) -> Peer {
        let path = self.dir.path().join("diwork.sock");
        let (r, w) = UnixStream::connect(path).await.unwrap().into_split();
        Peer {
            lines: Lines::new(BufReader::new(Box::new(r))),
            writer: Box::new(w),
        }
    }

    async fn far(&self) -> Peer {
        let (r, w) = TcpStream::connect(self.address).await.unwrap().into_split();
        Peer {
            lines: Lines::new(BufReader::new(Box::new(r))),
            writer: Box::new(w),
        }
    }

    /// A runner of another machine that is there and has nothing to do.
    async fn runner(&self, name: &str) -> Peer {
        let mut peer = self.far().await;
        peer.send(&ClientRequest::from(Request::RunnerHello(hello(name))))
            .await;
        let answer: Response = peer.recv().await;
        assert!(matches!(answer, Response::Ok), "{answer:?}");
        peer.send(&FromRunner::State(calm())).await;
        peer
    }

    async fn ask(&self, request: Request) -> Response {
        let mut peer = self.near().await;
        peer.send(&ClientRequest::from(request)).await;
        peer.recv().await
    }

    async fn run(&self, run: &str) -> RunInfo {
        match self.ask(Request::Status).await {
            Response::Snapshot(s) => s.runs.into_iter().find(|r| r.run == run).unwrap(),
            other => panic!("{other:?}"),
        }
    }

    async fn until(&self, run: &str, state: RunState) -> RunInfo {
        for _ in 0..1000 {
            let now = self.run(run).await;
            if now.state == state {
                return now;
            }
            sleep(Duration::from_millis(10)).await;
        }
        panic!("never {state:?}: {:?}", self.run(run).await);
    }

    /// The connection of the owner, and its run.
    async fn submit(&self, submit: Submit) -> (Peer, RunId) {
        let mut peer = self.near().await;
        peer.send(&ClientRequest::from(Request::Submit(Box::new(submit))))
            .await;
        match peer.recv().await {
            Response::Accepted { run } => (peer, run),
            other => panic!("{other:?}"),
        }
    }

    async fn copied(&self, run: &str, id: u64, error: Option<&str>) -> Response {
        self.ask(Request::Copied {
            run: run.into(),
            id,
            error: error.map(Into::into),
        })
        .await
    }
}

impl Peer {
    async fn send(&mut self, message: &impl Serialize) {
        send(&mut self.writer, message).await.unwrap();
    }

    async fn recv<T: DeserializeOwned>(&mut self) -> T {
        let message = timeout(PATIENCE, self.lines.next()).await;
        message.expect("nothing came").unwrap().expect("closed")
    }

    /// The next message for a runner that is not a ping.
    async fn order(&mut self) -> ToRunner {
        loop {
            match self.recv().await {
                ToRunner::Ping => {}
                order => return order,
            }
        }
    }

    async fn no_order(&mut self) {
        let order = timeout(MOMENT, self.order()).await;
        assert!(order.is_err(), "{order:?}");
    }

    async fn finished(&mut self, run: &str, exit_code: i32) {
        self.send(&FromRunner::Finished {
            run: run.into(),
            exit_code: Some(exit_code),
            reason: None,
            duration_s: 1.0,
            incomplete: false,
        })
        .await;
    }
}

fn calm() -> RunnerReport {
    RunnerReport {
        external: Vec::new(),
        observed: BTreeMap::new(),
        run_locks: BTreeMap::new(),
        pressure: Pressure::Normal,
        load_high: false,
    }
}

fn hello(name: &str) -> RunnerHello {
    RunnerHello {
        protocol: RUNNER_PROTOCOL,
        version: "0.1.0".into(),
        config: RunnerPublic {
            name: name.into(),
            coordinator: "192.0.2.1:7420".into(),
            slots: 8,
            priority: 0,
            capabilities: BTreeSet::new(),
            nice: 0,
            start_on_memory_warning: false,
            max_load_per_core: Some(1.5),
            external: Vec::new(),
            ssh: Some("user@far.example".into()),
            work: Some("/home/user/work".into()),
        },
        active: Vec::new(),
        finished: Vec::new(),
    }
}

fn job(name: &str) -> Submit {
    let env = [("SECRET", "hidden"), ("CI", "1")];
    let env = env.map(|(k, v)| (k.to_string(), v.to_string()));
    Submit {
        origin: "box".into(),
        dir: format!("/work/{name}/app").into(),
        project: name.into(),
        command: "make".into(),
        agent: None,
        agent_session: None,
        task: TaskSpec {
            id: name.into(),
            kind: Kind::Other,
            weight: 5,
            weight_on: BTreeMap::new(),
            needs: BTreeSet::new(),
            prefer: Vec::new(),
            on: None,
            locks: Vec::new(),
            priority: 0,
            timeout: Duration::from_secs(60),
            keep_children: false,
            described: true,
        },
        env: BTreeMap::from(env),
        detach: false,
        force: false,
        max_wait_s: None,
        copy: Some(CopySpec {
            root: format!("/work/{name}").into(),
            env: vec!["CI".into()],
            ..CopySpec::default()
        }),
    }
}

fn with_outputs(name: &str) -> Submit {
    let mut job = job(name);
    job.copy.as_mut().unwrap().outputs = vec!["report".into()];
    job
}

#[tokio::test]
async fn a_run_starts_elsewhere_once_its_directory_is_there() {
    let place = Place::new().await;
    let mut far = place.runner("far").await;
    let (_owner, run) = place.submit(job("app")).await;
    let info = place.until(&run, RunState::Syncing).await;
    let to = info.copy_to.unwrap();
    assert_eq!(to.ssh, "user@far.example");
    let name = copy_name(&job("app")).unwrap();
    assert_eq!(to.path, format!("/home/user/work/{name}"));
    far.no_order().await;
    // An answer about an older copy changes nothing.
    let answer = place.copied(&run, to.id + 1, None).await;
    assert!(matches!(answer, Response::Error { .. }), "{answer:?}");
    far.no_order().await;

    let answer = place.copied(&run, to.id, None).await;
    assert!(matches!(answer, Response::Ok), "{answer:?}");
    let ToRunner::Start {
        run: started,
        submit,
        weight: 5,
    } = far.order().await
    else {
        panic!("not a start");
    };
    assert_eq!(started, run);
    // What the environment has goes only by name.
    assert_eq!(submit.env, BTreeMap::from([("CI".into(), "1".into())]));
    assert!(place.run(&run).await.copy_to.is_none());
    far.finished(&run, 3).await;
    assert_eq!(
        place.until(&run, RunState::Finished).await.exit_code,
        Some(3)
    );
}

#[tokio::test]
async fn a_run_without_a_copy_waits_for_its_own_machine() {
    let place = Place::new().await;
    let mut far = place.runner("far").await;
    // It says it comes from there, but only this machine can say so.
    for (name, origin) in [("app", "box"), ("web", "far")] {
        let submit = Submit {
            copy: None,
            origin: origin.into(),
            ..job(name)
        };
        let (_owner, run) = place.submit(submit).await;
        far.no_order().await;
        assert_eq!(place.run(&run).await.state, RunState::Queued);
    }
}

#[tokio::test]
async fn outputs_come_back_before_the_end() {
    let place = Place::new().await;
    let mut far = place.runner("far").await;
    for problem in [None, Some("no route")] {
        let (_owner, run) = place.submit(with_outputs("app")).await;
        let there = place.until(&run, RunState::Syncing).await.copy_to.unwrap();
        place.copied(&run, there.id, None).await;
        far.order().await;
        far.finished(&run, 4).await;
        let back = place.until(&run, RunState::Pulling).await.copy_to.unwrap();
        // The slots are free meanwhile, but not the directory.
        let (other, waits) = place.submit(with_outputs("app")).await;
        let (next, goes) = place.submit(job("web")).await;
        place.until(&goes, RunState::Syncing).await;
        assert_eq!(place.run(&waits).await.state, RunState::Queued);
        for (peer, run) in [(other, waits), (next, goes)] {
            place.ask(Request::Cancel { run: run.clone() }).await;
            place.until(&run, RunState::Cancelled).await;
            drop(peer);
        }

        place.copied(&run, back.id, problem).await;
        let end = place.until(&run, RunState::Finished).await;
        assert_eq!(end.exit_code, Some(4));
        assert_eq!(end.reason.is_some(), problem.is_some(), "{end:?}");
    }
}

#[tokio::test]
async fn a_failed_copy_ends_the_run() {
    let place = Place::new().await;
    let mut far = place.runner("far").await;
    let (_owner, run) = place.submit(job("app")).await;
    let to = place.until(&run, RunState::Syncing).await.copy_to.unwrap();
    place.copied(&run, to.id, Some("no space")).await;
    let end = place.until(&run, RunState::Cancelled).await;
    let reason = end.reason.unwrap();
    assert!(reason.contains("copied to far: no space"), "{reason}");
    // At most a question for output, which there is none of.
    if let Ok(order) = timeout(MOMENT, far.order()).await {
        assert!(matches!(order, ToRunner::ReadLog { .. }), "{order:?}");
    }
}

#[tokio::test]
async fn a_run_goes_back_when_its_runner_goes_during_the_copy() {
    let place = Place::new().await;
    let far = place.runner("far").await;
    let (_owner, run) = place.submit(job("app")).await;
    let first = place.until(&run, RunState::Syncing).await.copy_to.unwrap();
    drop(far);
    place.until(&run, RunState::Queued).await;
    let mut far = place.runner("far").await;
    let second = place.until(&run, RunState::Syncing).await.copy_to.unwrap();
    assert_ne!(first.id, second.id);
    let late = place.copied(&run, first.id, None).await;
    assert!(matches!(late, Response::Error { .. }), "{late:?}");
    place.copied(&run, second.id, None).await;
    assert!(matches!(far.order().await, ToRunner::Start { .. }));
}

#[tokio::test]
async fn nothing_waits_for_a_client_that_is_gone() {
    let place = Place::new().await;
    let mut far = place.runner("far").await;
    let (owner, run) = place.submit(job("app")).await;
    place.until(&run, RunState::Syncing).await;
    drop(owner);
    place.until(&run, RunState::Cancelled).await;
    far.no_order().await;

    let (owner, run) = place.submit(with_outputs("app")).await;
    let to = place.until(&run, RunState::Syncing).await.copy_to.unwrap();
    place.copied(&run, to.id, None).await;
    far.order().await;
    far.finished(&run, 0).await;
    place.until(&run, RunState::Pulling).await;
    drop(owner);
    let end = place.until(&run, RunState::Finished).await;
    assert_eq!(end.exit_code, Some(0));
    assert!(end.reason.unwrap().contains("not copied back"));
}

#[tokio::test]
async fn a_new_coordinator_goes_on_with_copies() {
    let mut place = Place::new().await;
    let mut far = place.runner("far").await;
    let (_a, there) = place.submit(job("app")).await;
    place.until(&there, RunState::Syncing).await;
    place.end().await;
    place.start().await;
    // It has to be there again first.
    assert_eq!(place.run(&there).await.state, RunState::Queued);
    let closed = timeout(PATIENCE, async {
        while let Ok(Some(_)) = far.lines.next::<ToRunner>().await {}
    });
    closed.await.expect("still connected");
}

#[tokio::test]
async fn only_runners_can_do_something_over_the_network() {
    let place = Place::new().await;
    let refused = |answer: Response, expected: &str| match answer {
        Response::Error { code, .. } => assert_eq!(code, expected),
        other => panic!("{other:?}"),
    };
    let submit = Request::Submit(Box::new(job("app")));
    let events = Request::Subscribe {
        since: None,
        project: None,
        runner: None,
        run: None,
    };
    for request in [submit, events, Request::Hold { runners: vec![] }] {
        let mut guest = place.far().await;
        guest.send(&ClientRequest::from(request)).await;
        refused(guest.recv().await, "runners_only");
        let end = timeout(PATIENCE, guest.lines.next::<Response>()).await;
        assert!(matches!(end, Ok(Ok(None))), "still connected");
    }
    // Who asks which diwork it is hears nothing about runs.
    let (_owner, _run) = place.submit(job("app")).await;
    let mut guest = place.far().await;
    guest.send(&ClientRequest::from(Request::Status)).await;
    let Response::Snapshot(snapshot) = guest.recv().await else {
        panic!("not a snapshot");
    };
    assert!(snapshot.runs.is_empty() && snapshot.runners.is_empty());

    type Change = fn(&mut RunnerPublic);
    let wrong: [Change; 4] = [
        |c| c.coordinator = "unix".into(),
        |c| c.ssh = Some("-oProxyCommand=x".into()),
        |c| c.ssh = None,
        |c| c.work = Some("/tmp/$(x)".into()),
    ];
    for change in wrong {
        let mut hello = hello("far");
        change(&mut hello.config);
        let mut guest = place.far().await;
        guest
            .send(&ClientRequest::from(Request::RunnerHello(hello)))
            .await;
        refused(guest.recv().await, "runner_config");
    }
}

#[tokio::test]
async fn nobody_in_the_network_takes_the_name_of_our_own_runner() {
    let place = Place::new().await;
    let mut own = place.near().await;
    let mut ours = hello("box");
    ours.config.coordinator = "unix".into();
    (ours.config.ssh, ours.config.work) = (None, None);
    own.send(&ClientRequest::from(Request::RunnerHello(ours)))
        .await;
    assert!(matches!(own.recv().await, Response::Ok));
    drop(own);
    // Also while it is not connected.
    let mut guest = place.far().await;
    guest
        .send(&ClientRequest::from(Request::RunnerHello(hello("box"))))
        .await;
    let answer: Response = guest.recv().await;
    assert!(matches!(answer, Response::Error { .. }), "{answer:?}");
}

#[tokio::test]
async fn a_cleanup_leaves_the_copies_in_use() {
    let place = Place::new().await;
    let mut far = place.runner("far").await;
    let (_owner, run) = place.submit(job("app")).await;
    place.until(&run, RunState::Syncing).await;
    let mut client = place.near().await;
    let request = Request::Cleanup {
        older_than_s: 0,
        dry_run: false,
    };
    client.send(&ClientRequest::from(request)).await;
    let ToRunner::Cleanup { keep, .. } = far.order().await else {
        panic!("not a cleanup");
    };
    assert_eq!(keep, [copy_name(&job("app")).unwrap()]);
}

#[tokio::test]
async fn an_impossible_duration_ends_only_the_run() {
    for duration_s in [1e10, 1e300, -5.0] {
        let place = Place::new().await;
        let mut far = place.runner("far").await;
        let (_owner, run) = place.submit(job("app")).await;
        let to = place.until(&run, RunState::Syncing).await.copy_to.unwrap();
        place.copied(&run, to.id, None).await;
        assert!(matches!(far.order().await, ToRunner::Start { .. }));
        far.send(&FromRunner::Finished {
            run: run.clone(),
            exit_code: Some(0),
            reason: None,
            duration_s,
            incomplete: false,
        })
        .await;
        place.until(&run, RunState::Finished).await;
    }
}
