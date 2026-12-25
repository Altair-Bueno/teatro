# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0]

The first release.

### Known limits

- On a silo without a network, an item published to a topic just before a drain
  may stay undelivered, although `publish` answered `Ok`. The drain then takes
  up to `response_timeout`, 30 seconds by default, and reports in `Drained` that
  it was cut short and how much is unfinished.
- A stopped silo keeps about 11 kB of memory until the process ends. A later
  version will give it back.
