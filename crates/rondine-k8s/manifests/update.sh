#!/usr/bin/env bash
# Fetches the releases that `rondine cluster up` installs, as they were published. After a change, run the cluster tests
# (tests/cluster.rs): they also update a cluster. Knative supports going up by one minor version at a time.
set -euo pipefail
knative=v1.24.2
cloudnative_pg=1.31.0

cd "$(dirname "$0")"
get() { curl -fsSL "https://github.com/$1" -o "$2"; }
get "knative/serving/releases/download/knative-$knative/serving-crds.yaml" knative-crds.yaml
get "knative/serving/releases/download/knative-$knative/serving-core.yaml" knative.yaml
get "knative-extensions/net-kourier/releases/download/knative-$knative/kourier.yaml" kourier.yaml
get "cloudnative-pg/cloudnative-pg/releases/download/v$cloudnative_pg/cnpg-$cloudnative_pg.yaml" cloudnative-pg.yaml
