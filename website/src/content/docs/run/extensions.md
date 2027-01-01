---
title: Extensions
description: "Set up in a cloud what Rondine does not."
---

When an app needs something Rondine doesn't set up, add it yourself in the deploy crate. An
extension is part of `rondine preview`, `up` and `down`:

```rust
impl Extension for LogRetention {
    fn name(&self) -> &str { "log-retention" }
    fn plan(&self, cx: &ExtensionCtx) -> ExtensionResult<Vec<Step>> { /* what would change */ }
    fn apply(&self, cx: &ExtensionCtx) -> ExtensionResult<()> { /* create or update it */ }
    fn down(&self, cx: &ExtensionCtx, delete_data: bool) -> ExtensionResult<()> { /* remove it */ }
}

aws::target("aws").account("..").region("eu-north-1").extension(LogRetention::days(30))
```

`cx` knows the real names (`cx.table::<Order>()?`, `cx.function()?`) and runs `aws`, `az` or `gcloud`
for the right account and region: `cx.cloud(&["logs", "describe-log-groups"])?`. `fn vars` gives the
app values it reads with `ctx.var(..)`. The complete example is in
[`extensions.rs`](https://github.com/aaaristo/rondine/blob/main/examples/orders-deploy/src/extensions.rs).

## Rules for an extension

`plan` must not change anything, `apply` must accept what already exists, and `down` must keep data unless
`delete_data` is set. Get names from `cx` (`cx.table::<T>()?`, `cx.function()?`, `cx.identity()?`,
`cx.name("topic")` for your own resources). For a value the app needs, declare `.var("TOPIC_ARN")` in the app and
return it from `vars`. Remove an extension's resources with `down` before deleting its code: afterwards Rondine no
longer knows about them. On AWS, remove extra policies you put on the app's role in `down`, or the role can't be
deleted.
