# SDK release readiness

[简体中文](RELEASE_READINESS.zh-CN.md)

The scope of a Python SDK release is the source, resources, notices, and
portable tests. Game projects, native binaries, asset packs, logs, run evidence and any
private development history are outside this scope.

Before publishing:

- Review all included source, tests, resources and Git history for credentials,
  private material and redistribution rights. Bounded scans are not sufficient
  by themselves. Retain the Apache-2.0 license and applicable notices.
- Confirm public package and maintainer metadata, choose a release version and
  a security-reporting contact, and document how to obtain a compatible runtime
  and task artifact with verified identities.
- Build wheel and sdist in a clean environment. Run `python tools/release_gate.py --public-release dist/*`
  and install each artifact outside the source directory.
- Run the portable test suite and separately validate any claimed runtime
  profiles. An offline check is not real-provider or full-platform coverage.
- Publish only after explicit authorization.
