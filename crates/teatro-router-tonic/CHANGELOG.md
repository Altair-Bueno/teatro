# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/Altair-Bueno/teatro/releases/tag/teatro-router-tonic-v0.1.0) - 2026-12-25

### Added

- *(teatro-router-http,teatro-router-tonic)* [**breaking**] serve a border by a handle that counts
- *(teatro-silo)* [**breaking**] let a silo name the flavour of its tasks
- *(teatro-core)* [**breaking**] say whether a call was refused for want of room

### Other

- *(teatro-router-axum)* [**breaking**] name the crate after the library it is on
- order the dependencies, and say why dev-dependencies name paths
- [**breaking**] call the silo's handle SiloHandle
- *(teatro-router-http,teatro-router-tonic)* serve borders by a handle
- give each crate a version, changelog and tag of its own
- make twenty crates publishable to crates.io
- *(teatro-router)* write the certificate and tonic pages with silo!
- [**breaking**] give the Local traits the plain names
- *(teatro-router)* [**breaking**] write each handler once, with the Local traits
- *(teatro-router)* name the grains of silos written by hand
- *(router)* share the running silo with a drain that borrows it
- mend what the review of the crate pages found
- *(teatro-router-tonic)* open a border on the crate page
- *(teatro-router)* [**breaking**] put the items in modules named after their use
- *(teatro-router)* [**breaking**] move the gRPC border binding into teatro-router-tonic
