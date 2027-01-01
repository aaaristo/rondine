//! Creates clusters at the fake APIs in `fake`, up to the point where somebody has to look inside one. tests/hosted_kind.rs goes on
//! from there with a real cluster.
#![cfg(feature = "provision")]

#[allow(dead_code)]
mod fake;

use fake::{Fake, TOKEN};
use rondine_k8s::provision::{Change, ClusterSpec, Hosted, On, Plan};
use serde_json::json;

fn log(line: String) {
    eprintln!("    {line}");
}

fn spec(on: On) -> ClusterSpec {
    ClusterSpec { name: "own".into(), on: Some(on), ..Default::default() }
}

fn digitalocean() -> On {
    On { provider: "digitalocean".into(), region: "fra1".into(), ..Default::default() }
}

fn infomaniak() -> On {
    On { provider: "infomaniak".into(), region: "dc4-a".into(), project: Some("Shop".into()), ..Default::default() }
}

async fn hosted(fake: &Fake, spec: ClusterSpec) -> Result<Hosted, String> {
    Hosted::connect(spec, Some(TOKEN), fake.endpoints()).await
}

async fn plan(fake: &Fake, spec: ClusterSpec) -> Result<Plan, String> {
    hosted(fake, spec).await?.plan().await
}

/// Until the kubeconfig, which leads nowhere here.
async fn up(fake: &Fake, spec: ClusterSpec) -> String {
    let h = hosted(fake, spec).await.unwrap();
    // it would try for 45 minutes to reach the cluster
    match tokio::time::timeout(std::time::Duration::from_secs(3), h.apply(false, log)).await {
        Ok(Ok(_)) => panic!("there is no cluster to install into"),
        Ok(Err(e)) => e,
        Err(_) => String::new(),
    }
}

#[tokio::test]
async fn a_plan_says_everything_and_changes_nothing() {
    let fake = Fake::start(None).await;
    let p = plan(&fake, spec(digitalocean())).await.unwrap();
    let text: Vec<String> = p.steps.iter().map(|s| format!("{} {} {}: {}", s.kind, s.logical, s.physical, s.change)).collect();
    eprintln!("{text:#?}\n{}\n{}", p.costs, p.survives);
    assert!(p.steps.iter().any(|s| s.kind == "cluster" && s.logical.contains("1.37.1-do.0") && s.change == Change::Create));
    assert!(p.steps.iter().any(|s| s.kind == "nodes" && s.physical == "3 to 6 × s-2vcpu-4gb"));
    // 3 × 24 + 40 + 15 + 3 × 20 × 0.10 + 5
    assert!(p.costs.contains("About $138 a month") && p.costs.contains("$210"), "{}", p.costs);
    assert!(p.survives.contains("one data centre"));

    let p = plan(&fake, spec(infomaniak())).await.unwrap();
    assert_eq!(p.steps.iter().filter(|s| s.kind == "nodes").map(|s| s.logical.as_str()).collect::<Vec<_>>(), ["rondine-az-1", "rondine-az-2", "rondine-az-3"]);
    assert!(p.costs.contains("doesn't know the prices"));
    assert!(fake.writes().is_empty() && fake.bill().is_empty());
}

#[tokio::test]
async fn orders_once_and_finds_it_again() {
    for (on, pools) in [(digitalocean(), 1), (infomaniak(), 3)] {
        let fake = Fake::start(None).await;
        fake.state.lock().unwrap().slow = 2;
        let e = up(&fake, spec(on.clone())).await;
        assert!(e.is_empty(), "{e}");
        assert_eq!(fake.bill().len(), 1 + pools, "{:?}", fake.bill());
        fake.writes();
        // nothing was saved here, and still nothing is ordered twice
        up(&fake, spec(on)).await;
        assert!(fake.writes().is_empty());
    }
}

#[tokio::test]
async fn goes_on_after_an_interruption() {
    let fake = Fake::start(None).await;
    fake.state.lock().unwrap().pool_ends = Some(("FailedQuota", "not enough cores"));
    let e = up(&fake, spec(infomaniak())).await;
    assert!(e.contains("FailedQuota not enough cores"), "{e}");
    fake.state.lock().unwrap().clusters[0]["node_pools"][0]["status"] = json!("Active");
    up(&fake, spec(infomaniak())).await;
    assert_eq!(fake.bill().len(), 4, "{:?}", fake.bill());
}

#[tokio::test]
async fn changes_what_can_be_changed() {
    let fake = Fake::start(None).await;
    let on = |v: &str| On { kubernetes: Some(v.into()), single_control_plane: true, ..digitalocean() };
    up(&fake, spec(on("1.35"))).await;
    fake.writes();
    // somebody else's label on the nodes, and nodes of their own
    fake.state.lock().unwrap().clusters[0]["node_pools"][0]["labels"] = json!({ "team": "a" });
    let mut own = fake.state.lock().unwrap().clusters[0]["node_pools"][0].clone();
    (own["name"], own["id"]) = (json!("gpu"), json!("theirs"));
    fake.state.lock().unwrap().clusters[0]["node_pools"].as_array_mut().unwrap().push(own);

    up(&fake, spec(On { kubernetes: Some("1.37".into()), nodes: Some((4, 8)), ..digitalocean() })).await;
    let c = fake.state.lock().unwrap().clusters[0].clone();
    assert_eq!((&c["version"], &c["ha"]), (&json!("1.37.1-do.0"), &json!(true)));
    let pool = &c["node_pools"][0];
    assert_eq!((&pool["min_nodes"], &pool["max_nodes"], &pool["count"], &pool["labels"]["team"]), (&json!(4), &json!(8), &json!(4), &json!("a")));
    assert_eq!(c["node_pools"].as_array().unwrap().len(), 2);
    assert_eq!(fake.writes().iter().filter(|w| w.ends_with("/upgrade")).count(), 2, "one minor version after the other");

    for (on, why) in [
        (On { single_control_plane: true, ..digitalocean() }, "can't take that back"),
        (On { kubernetes: Some("1.36".into()), ..digitalocean() }, "can't go back"),
        (On { machine: Some("s-4vcpu-8gb".into()), ..digitalocean() }, "size can't be changed"),
    ] {
        let e = plan(&fake, spec(on)).await.unwrap_err();
        assert!(e.contains(why), "{e}");
    }
    assert!(fake.writes().is_empty());
}

#[tokio::test]
async fn refuses_before_it_orders_anything() {
    let fake = Fake::start(None).await;
    let zones = |z: &[&str], on: On| ClusterSpec { zones: Some(z.iter().map(|z| (*z).to_owned()).collect()), ..spec(on) };
    for (spec, why) in [
        (spec(On { region: "ams3".into(), ..digitalocean() }), "it has: fra1, nyc1"),
        (spec(On { machine: Some("m-big".into()), ..digitalocean() }), "no machine `m-big`"),
        (spec(On { kubernetes: Some("1.34".into()), ..digitalocean() }), "supports Kubernetes 1.35 to 1.37"),
        (spec(On { backups_in: Some("mars".into()), ..digitalocean() }), "no Spaces in the region `mars`"),
        (zones(&["a"], digitalocean()), "leave `.zones(..)` out"),
        (zones(&["az-9"], infomaniak()), "no zone `az-9`"),
        (spec(On { project: None, ..infomaniak() }), "several projects"),
        (spec(On { project: Some("Nope".into()), ..infomaniak() }), "Other (PCP-OTHER)"),
        (spec(On { provider: "elsewhere".into(), ..digitalocean() }), "elsewhere"),
    ] {
        let e = match hosted(&fake, spec).await {
            Ok(h) => h.apply(false, log).await.err().expect("an error"),
            Err(e) => e,
        };
        assert!(e.contains(why), "{e}\nhas no: {why}");
    }
    for on in [digitalocean(), infomaniak()] {
        let e = match Hosted::connect(spec(on), Some("wrong"), fake.endpoints()).await {
            Ok(h) => h.plan().await.err().expect("an error"),
            Err(e) => e,
        };
        assert!(e.contains("token") && !e.contains("wrong"), "{e}");
    }
    assert!(fake.writes().is_empty());
}

#[tokio::test]
async fn an_order_that_got_no_answer_is_not_repeated() {
    let fake = Fake::start(None).await;
    let h = hosted(&fake, spec(digitalocean())).await.unwrap();
    // reading is tried again
    fake.state.lock().unwrap().trouble = vec![(503, ""), (429, "slow down")];
    h.plan().await.unwrap();
    fake.state.lock().unwrap().lose_answer = true;
    let e = up(&fake, spec(digitalocean())).await;
    assert!(e.contains("502"), "{e}");
    up(&fake, spec(digitalocean())).await;
    assert_eq!(fake.writes(), ["POST /v2/kubernetes/clusters"]);
    // a second cluster with the same name would cost money without being seen
    let twin = fake.state.lock().unwrap().clusters[0].clone();
    fake.state.lock().unwrap().clusters.push(twin);
    assert!(h.plan().await.unwrap_err().contains("several clusters"));
    assert!(h.down(true, log).await.unwrap_err().contains("several clusters"));
}

#[tokio::test]
async fn a_broken_cluster_can_be_deleted() {
    let fake = Fake::start(None).await;
    up(&fake, spec(digitalocean())).await;
    {
        let mut s = fake.state.lock().unwrap();
        s.clusters[0]["status"] = json!({ "state": "error", "message": "no capacity" });
        s.disks.insert("left".into());
        s.balancers.insert("left".into());
    }
    let h = hosted(&fake, spec(digitalocean())).await.unwrap();
    assert!(h.plan().await.unwrap_err().contains("error no capacity"));
    assert!(h.plan_down(false).await.unwrap().steps.iter().any(|s| s.kind == "disk" && s.change == Change::Delete));
    h.down(false, log).await.unwrap();
    assert!(fake.bill().is_empty(), "{:?}", fake.bill());
    // and nothing happens the second time
    fake.writes();
    h.down(true, log).await.unwrap();
    assert!(fake.writes().is_empty());
}
