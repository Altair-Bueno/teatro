#!/usr/bin/env bash
# Prints the matrix of CI's test jobs. A runner cannot build the tests of the
# whole workspace at once, so each job takes some of its packages. The last
# group takes every member that no other group names, so a new package is
# never left out.
#
# `save` marks the jobs that save their build cache: a repository has 10 GB.
set -euo pipefail

cargo metadata --no-deps --format-version 1 | jq -c '
  . as $workspace
  | [.packages[] | {name, example: (.manifest_path | startswith($workspace.workspace_root + "/examples/"))}]
  | map(. + {group: (
      if .name == "teatro-tokio" then "tokio"
      elif .name == "teatro-embassy" then "embassy"
      elif .name | IN("teatro-nats", "teatro-bench") then "nats"
      elif .name | IN("teatro-etcd", "teatro-tonic", "teatro-turso") then "stores"
      elif .name | startswith("teatro-router") then "router"
      elif .name | startswith("cloud-to-things") then "cloud-to-things"
      elif .example then "examples"
      else "rest"
      end)})
  | {include: (group_by(.group) | map({
      group: .[0].group,
      packages: (map(.name) | join(" ")),
      save: (.[0].group | IN("tokio", "nats", "router"))
    }))}
'
