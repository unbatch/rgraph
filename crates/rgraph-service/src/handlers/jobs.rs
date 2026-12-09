//! Async cross-product job HTTP handlers (`/jobs/cross`, `/jobs`, `/jobs/{id}`).
//!
//! The persistent job store, worker scheduler, and execution engine live in [`crate::jobs`];
//! this module exposes their Axum handlers to [`super::router`].

pub(super) use crate::jobs::{delete_job, get_job, list_jobs, submit_cross, submit_cross_graph};
