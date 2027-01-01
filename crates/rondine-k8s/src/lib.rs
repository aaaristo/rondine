//! # rondine-k8s
//!
//! Kubernetes for rondine. With the feature `provision` it installs what all apps of a cluster share: Knative with its
//! gateway, and PostgreSQL with CloudNativePG. At some providers it creates the cluster too. The `rondine cluster` commands use it.

#[cfg(feature = "provision")]
pub mod provision;
