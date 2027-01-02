# fabric-utils documentation

fabric-utils is a Python library of helpers for data engineering notebooks on **Microsoft Fabric Runtime 2.0**
(Spark 4.1, Delta Lake 4.2, Python 3.13). It ships as a wheel that you install into a Fabric **Environment** item and
use from notebooks.

## Start here

1. [Install the wheel](../README.md#install-in-fabric) in a Fabric Environment.
2. Run the [quick start](../README.md#quick-start) in a notebook attached to that Environment.
3. Read [Concepts](concepts.md) to learn how the layers, metadata columns, keys and checksums fit together.
4. Look up the helper for your task in [Which helper do I use?](../README.md#which-helper-do-i-use)

The [reference notebooks](../reference-notebooks/README.md) are complete examples that you can import into a workspace.

## Guides

| Page | Read it to |
| --- | --- |
| [Concepts](concepts.md) | understand the layers, the metadata columns, and how a key differs from a checksum |
| [Result](result.md) | handle the `Result` that helpers return instead of raising an exception |
| [Delta table maintenance](maintenance.md) | compact, clean and cluster Delta tables safely |
| [Delivery](delivery.md) | build, release and deploy the wheel, and set up a workspace |

## Reference

| Page | Read it to |
| --- | --- |
| [Troubleshooting](troubleshooting.md) | find the cause and the fix for an error message or a symptom |
| [Glossary](glossary.md) | look up a Fabric, Delta or fabric-utils term |
| [Verification status](verification.md) | see what has been tested in a Fabric workspace and what has not |

## Design

These pages are for contributors and for anyone who wants to know how the library works inside.

| Page | Read it to |
| --- | --- |
| [Architecture](../specs/architecture.md) | see the modules, their dependencies and the deployment model |
| [Metadata conventions](../specs/conventions.md) | look up every `MetadataConfig` field and the hashing rules |
| [Testing](../specs/testing.md) | run the test suites and write new tests |
| [Roadmap](../specs/roadmap.md) | see the known gaps and what is planned |

## Versions

These pages describe the `main` branch, which can be ahead of the latest release. The
[changelog](../CHANGELOG.md) lists what each release contains and what is not released yet.

## Get help

Check [Troubleshooting](troubleshooting.md) first, then [open an issue](https://github.com/sjohansson/fabric-utils/issues).
Report a security problem as described in the [security policy](../SECURITY.md), not in a public issue.
