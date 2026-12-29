# Security Policy

## Supported versions

Security fixes apply to `main` and the minor version line of the [latest tagged release](https://github.com/ul0gic/swift-mitm/releases/latest). Earlier minor lines no longer receive fixes. See the [changelog](CHANGELOG.md) for individual versions.

## Reporting a vulnerability

Report vulnerabilities through [GitHub private vulnerability reporting](https://github.com/ul0gic/swift-mitm/security/advisories/new). Do not include exploit details, private keys, credentials, captured payloads, or other sensitive material in a public issue.

If private reporting is unavailable, open a public issue containing no vulnerability details and request a private contact channel. A maintainer will coordinate validation, remediation, and disclosure timing with the reporter.

Identify the affected revision, prerequisites and impact. Include a minimal reproduction with synthetic data. Report failures of trust or egress checks, private-key exposure, remotely triggered crashes, unbounded allocation or channels that remain active after shutdown.

## Scope

Your app manages authorization, CA installation and key storage, client settings, listener access and captured data. Report any failure by swift-mitm to enforce its [documented boundaries](Sources/SwiftMITM.docc/SecurityModel.md).
