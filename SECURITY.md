# Security policy

## Supported versions

fabric-utils is on `0.y.z`. Only the latest release gets fixes; there are no backports to earlier `0.y` lines.

## Reporting a vulnerability

Report it privately through GitHub: on the repository page open **Security**, then **Report a vulnerability**. Do not
open a public issue for a suspected vulnerability.

Include the version (`fabric_utils.__version__`), the Fabric runtime, what you did, what happened, and why you think
it is a security problem. Remove tokens, secrets, tenant ids and workspace ids from logs before you attach them.

You can expect a first answer within a week. A confirmed vulnerability is fixed in a new release and described in
`CHANGELOG.md` under `Security`.

## What is in scope

- The package under `src/fabric_utils`: for example a secret or access token that reaches a log, a `repr` or an
  exception message, or SQL built from an unescaped identifier or value.
- The delivery scripts and workflows under `scripts/` and `.github/`.

Out of scope: vulnerabilities in Microsoft Fabric, Apache Spark, Delta Lake or the other dependencies. Report those to
their maintainers.
