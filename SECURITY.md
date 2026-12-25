# Security

teatro is experimental and has had no security audit.

Report a vulnerability through GitHub's [private vulnerability reporting](https://github.com/Altair-Bueno/teatro/security/advisories/new), not in a public issue. Only the tip of `master` gets mends.

Known, and not a vulnerability: the silos of a cluster trust each other. The border against peers you do not trust is [teatro-router](crates/teatro-router/src/lib.rs).
