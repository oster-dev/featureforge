# Security

FeatureForge is a local reference implementation. It runs on Docker Compose with synthetic data and
makes no production claim.

## What is not covered

- The feature service has no authentication, TLS or rate limiting (see
  [STATUS.md](STATUS.md), out of scope).
- The credentials in `docker-compose.yml` (for example the S3-compatible storage of the `ml`
  profile) are local development values. They protect nothing, and the ports bind to `127.0.0.1`.
- AWS is documented as a design only. No cloud resources are provisioned by this repository.

## Reporting a problem

Use the private vulnerability reporting of GitHub (Security tab of this repository, "Report a
vulnerability"). Please do not open a public issue for a vulnerability. A report should name the
affected file or service, the steps to reproduce and the impact you expect.
