# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/Altair-Bueno/teatro/releases/tag/teatro-router-certificate-v0.1.0) - 2026-12-25

### Added

- *(teatro-silo)* [**breaking**] let a silo name the flavour of its tasks

### Fixed

- make the stack of the local handler traits compile

### Other

- *(teatro-router-jsonwebtoken)* [**breaking**] name the crate after the library it is on
- order the dependencies, and say why dev-dependencies name paths
- [**breaking**] a handle in place of the leaked silo in the engine
- give each crate a version, changelog and tag of its own
- make twenty crates publishable to crates.io
- *(teatro-router)* write the certificate and tonic pages with silo!
- [**breaking**] give the Local traits the plain names
- *(teatro-router)* [**breaking**] write each handler once, with the Local traits
- *(teatro-router)* name the grains of silos written by hand
- *(teatro-router-certificate)* say what a peer presents on the crate page
- *(teatro)* [**breaking**] show the modules of teatro-core and the macros
- *(teatro-router)* [**breaking**] put the items in modules named after their use
- *(teatro-router)* [**breaking**] move the certificate plug into teatro-router-certificate
