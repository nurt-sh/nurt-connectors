# Security

## Reporting a vulnerability

Report vulnerabilities privately through GitHub: open the repository's **Security** tab and choose
**Report a vulnerability**. Do not open a public issue.

## Trust model

A connector is untrusted code to the engine that runs it: nurt confines a connector, it does not
vouch for it. The model, and what the engine guarantees whatever a connector sends, is the
engine's [trust model](https://github.com/nurt-sh/nurt/blob/02dd9ebd9fad91128e14946cdbf2ecd315868ce5/SECURITY.md#trust-model),
at the commit this repository pins.

Within that model, a connector here holds credentials for the system it connects to, and
must not leak them: no credential appears in an error, a log, a span or a report.
