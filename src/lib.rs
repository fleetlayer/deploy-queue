//! Deploy Queue: branches take turns on a shared environment (staging), claims on shared infrastructure, and a page
//! that shows where every branch is. Built on Fleetlayer; runs on its own too.

// First, so the others can use its `text_enum!` macro
#[macro_use]
pub mod queue;

pub mod auth;
pub mod claims;
pub mod compare;
pub mod config;
pub mod fleet;
pub mod github;
pub mod github_app;
pub mod glob;
pub mod page;
pub mod pause;
pub mod pipeline;
pub mod routes;
pub mod slack;
pub mod state;
pub mod steps;
pub mod time;
pub mod tool;
pub mod webhook;
