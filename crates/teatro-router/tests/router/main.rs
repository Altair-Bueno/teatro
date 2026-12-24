//! Scenarios of the border router: peers outside the domain reach counters
//! inside it only as their credentials allow.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]
#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

mod attributes;
mod beyond;
mod border;
mod borders;
mod certificates;
mod drain;
mod edges;
mod grpc;
mod http;
mod person;
mod person_model;
mod reports;
mod revoke;
mod vouched;

use teatro_router_fixtures::far;
use teatro_router_fixtures::plugs;
use teatro_router_fixtures::silo;
