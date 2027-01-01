//! `up` for several apps: in which order, what happens where apps call each other, and what is said after an error.
//!
//! There is no record of an `up`. It plans from what is in the clouds, so the next one skips what is done and goes on
//! with the rest.

use crate::solution::order;

/// How far one app on one target got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum State {
    NotStarted,
    /// There was nothing to do.
    Same,
    Created,
    Updated,
    /// It runs, but can't call these apps yet.
    Partly(Vec<usize>),
    Failed(String),
}

/// What [`bring_up`] does to the clouds. Apps and targets are numbers.
pub(super) trait Cloud {
    /// Whether `up` has anything to do for the app there, now that the apps it calls are done.
    async fn has_work(&mut self, app: usize, target: usize) -> Result<bool, String>;
    async fn is_deployed(&mut self, app: usize, target: usize) -> Result<bool, String>;
    /// Deploys it; `without` are apps it calls that don't exist yet. `again`: it was just deployed without some.
    async fn apply(&mut self, app: usize, target: usize, without: &[usize], again: bool) -> Result<(), String>;
}

/// Deploys `apps`, called ones first and each on all `targets`, and stops at the first error. The clouds store the right
/// to call an app on that app, so where apps call each other, they are first deployed without the calls that have no other
/// end yet, and then again with them.
pub(super) async fn bring_up(cloud: &mut impl Cloud, apps: &[usize], calls: &[Vec<usize>], targets: &[usize]) -> Vec<Vec<State>> {
    let mut states = vec![vec![State::NotStarted; targets.len()]; calls.len()];
    for group in order(calls) {
        let group: Vec<usize> = group.into_iter().filter(|a| apps.contains(a)).collect();
        let mut again = Vec::new();
        for (i, app) in group.iter().enumerate() {
            for (at, target) in targets.iter().enumerate() {
                let later: Vec<usize> = calls[*app].iter().copied().filter(|c| group[i..].contains(c)).collect();
                match one(cloud, *app, *target, &later).await {
                    Ok(state) => {
                        if matches!(state, State::Partly(_)) {
                            again.push((*app, at));
                        }
                        states[*app][at] = state;
                    }
                    Err(e) => {
                        states[*app][at] = State::Failed(e);
                        return states;
                    }
                }
            }
        }
        for (app, at) in again {
            if let Err(e) = cloud.apply(app, targets[at], &[], true).await {
                states[app][at] = State::Failed(e);
                return states;
            }
            states[app][at] = State::Created;
        }
    }
    states
}

async fn one(cloud: &mut impl Cloud, app: usize, target: usize, later: &[usize]) -> Result<State, String> {
    if !cloud.has_work(app, target).await? {
        return Ok(State::Same);
    }
    let there = cloud.is_deployed(app, target).await?;
    let mut without = Vec::new();
    for c in later {
        if !cloud.is_deployed(*c, target).await? {
            without.push(*c);
        }
    }
    cloud.apply(app, target, &without, false).await?;
    Ok(match (without.is_empty(), there) {
        (false, _) => State::Partly(without),
        (true, false) => State::Created,
        (true, true) => State::Updated,
    })
}

/// What a person needs to know after an error: how far every app got, and how to go on. Nothing if all went well.
pub(super) fn report(states: &[Vec<State>], apps: &[usize], names: &[&str], targets: &[&str], env: &str, go_on: &str) -> Vec<String> {
    let of = |f: &dyn Fn(&State) -> bool| -> Vec<&str> { apps.iter().filter(|a| states[**a].iter().any(f)).map(|a| names[*a]).collect() };
    if of(&|s| matches!(s, State::Failed(_))).is_empty() {
        return Vec::new();
    }
    let (wide, wide_target) = (names.iter().map(|n| n.len()).max().unwrap_or(0), targets.iter().map(|n| n.len()).max().unwrap_or(0));
    let mut out = vec![String::new()];
    for a in apps {
        for (state, target) in states[*a].iter().zip(targets) {
            let text = match state {
                State::NotStarted => "not started".to_owned(),
                State::Same => "no changes".to_owned(),
                State::Created => "done (created)".to_owned(),
                State::Updated => "done (updated)".to_owned(),
                State::Partly(missing) => format!("runs, but can't call {} yet", crate::solution::list(missing.iter().map(|m| names[*m]))),
                State::Failed(e) => format!("failed: {e}"),
            };
            out.push(format!("{:<wide$}  {target:<wide_target$}  {text}", names[*a]));
        }
    }
    let complete = |a: &&usize| states[**a].iter().all(|s| matches!(s, State::Same | State::Created | State::Updated));
    let (ready, not): (Vec<&usize>, Vec<&usize>) = apps.iter().partition(complete);
    let some = |v: Vec<&usize>| crate::solution::list(v.iter().map(|a| names[**a]));
    out.push(String::new());
    out.push(match ready.is_empty() {
        true => format!("`{env}` doesn't have all of the new version for any app yet."),
        false => format!("`{env}` has the new version of {}, but not (all of it) of {}.", some(ready), some(not)),
    });
    out.push(format!("Fix the problem, then continue with: {go_on}"));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    /// Clouds that remember which app runs where, and with which calls. Like the real ones, they refuse a call to an app
    /// that isn't there.
    #[derive(Default)]
    struct Fake {
        calls: Vec<Vec<usize>>,
        /// (app, target) → (version, calls that work).
        running: BTreeMap<(usize, usize), (u32, BTreeSet<usize>)>,
        version: u32,
        did: Vec<String>,
        fail_at: Option<usize>,
    }

    impl Cloud for Fake {
        async fn has_work(&mut self, app: usize, target: usize) -> Result<bool, String> {
            let want = (self.version, self.calls[app].iter().copied().collect());
            Ok(self.running.get(&(app, target)) != Some(&want))
        }
        async fn is_deployed(&mut self, app: usize, target: usize) -> Result<bool, String> {
            Ok(self.running.contains_key(&(app, target)))
        }
        async fn apply(&mut self, app: usize, target: usize, without: &[usize], again: bool) -> Result<(), String> {
            if self.fail_at == Some(self.did.len()) {
                return Err("AccessDenied".into());
            }
            let with: BTreeSet<usize> = self.calls[app].iter().copied().filter(|c| !without.contains(c)).collect();
            for c in &with {
                assert!(self.running.contains_key(&(*c, target)), "{app} calls {c}, which isn't on {target}: {:?}", self.did);
            }
            self.did.push(format!("{app}@{target}{}{}", if without.is_empty() { "" } else { " partly" }, if again { " again" } else { "" }));
            self.running.insert((app, target), (self.version, with));
            Ok(())
        }
    }

    fn fake(calls: &[&[usize]]) -> Fake {
        Fake { calls: calls.iter().map(|c| c.to_vec()).collect(), ..Default::default() }
    }

    async fn up(f: &mut Fake, apps: &[usize], targets: &[usize]) -> Vec<Vec<State>> {
        f.did.clear();
        let calls = f.calls.clone();
        bring_up(f, apps, &calls, targets).await
    }

    #[tokio::test]
    async fn called_apps_first_each_on_every_target() {
        let mut f = fake(&[&[1], &[], &[0]]);
        let states = up(&mut f, &[0, 1, 2], &[0, 1]).await;
        assert_eq!(f.did, ["1@0", "1@1", "0@0", "0@1", "2@0", "2@1"]);
        assert!(states.iter().flatten().all(|s| *s == State::Created));
        let states = up(&mut f, &[0, 1, 2], &[0, 1]).await;
        assert!(f.did.is_empty() && states.iter().flatten().all(|s| *s == State::Same));
        f.version = 2;
        assert_eq!(up(&mut f, &[1], &[0]).await[1], [State::Updated]);
        assert_eq!(f.did, ["1@0"]);
    }

    #[tokio::test]
    async fn apps_that_call_each_other_are_created_first_and_connected_then() {
        let mut f = fake(&[&[1], &[0], &[0]]);
        let states = up(&mut f, &[0, 1, 2], &[0]).await;
        assert_eq!(f.did, ["0@0 partly", "1@0", "0@0 again", "2@0"]);
        assert!(states.iter().flatten().all(|s| *s == State::Created));
        // all exist now, so an update takes one step
        f.version = 2;
        up(&mut f, &[0, 1, 2], &[0]).await;
        assert_eq!(f.did, ["0@0", "1@0", "2@0"]);
    }

    #[tokio::test]
    async fn after_an_error_the_next_up_continues() {
        for calls in [&[&[1][..], &[], &[0]], &[&[1][..], &[0, 2], &[0]]] {
            let mut whole = fake(calls);
            up(&mut whole, &[0, 1, 2], &[0, 1]).await;
            for fail_at in 0..whole.did.len() {
                let mut f = fake(calls);
                f.fail_at = Some(fail_at);
                let states = up(&mut f, &[0, 1, 2], &[0, 1]).await;
                let before = f.did.clone();
                assert_eq!(before, whole.did[..fail_at], "nothing is started after the error");
                assert_eq!(states.iter().flatten().filter(|s| matches!(s, State::Failed(_))).count(), 1);
                f.fail_at = None;
                up(&mut f, &[0, 1, 2], &[0, 1]).await;
                assert_eq!(f.running, whole.running, "failed at {fail_at} of {:?}", whole.did);
                let complete = |s: &&String| !s.contains("partly");
                assert!(before.iter().filter(complete).all(|d| !f.did.contains(d)), "done twice: {before:?} then {:?}", f.did);
            }
        }
    }

    #[tokio::test]
    async fn the_report_says_how_to_go_on() {
        let mut f = fake(&[&[1], &[], &[0]]);
        f.fail_at = Some(1);
        let states = up(&mut f, &[1, 0, 2], &[0]).await;
        assert_eq!(
            report(&states, &[1, 0, 2], &["shop", "billing", "mail"], &["aws-test"], "test", "rondine up test --artifact 3f9c"),
            [
                "",
                "billing  aws-test  done (created)",
                "shop     aws-test  failed: AccessDenied",
                "mail     aws-test  not started",
                "",
                "`test` has the new version of `billing`, but not (all of it) of `shop` and `mail`.",
                "Fix the problem, then continue with: rondine up test --artifact 3f9c",
            ]
        );
        let mut f = fake(&[&[1], &[0]]);
        f.fail_at = Some(1);
        let states = up(&mut f, &[0, 1], &[0]).await;
        let lines = report(&states, &[0, 1], &["shop", "billing"], &["aws"], "test", "x");
        assert_eq!(lines[1], "shop     aws  runs, but can't call `billing` yet");
        assert!(lines[4].contains("for any app yet"));
        assert!(report(&[vec![State::Same]], &[0], &["a"], &["t"], "test", "x").is_empty());
    }
}
