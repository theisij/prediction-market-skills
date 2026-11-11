# Security

Report vulnerabilities privately through the repository's **Security → Report a vulnerability** feature. Include the affected code, reproduction steps, and potential impact. Do not open a public issue for a vulnerability.

The project supports the latest code on `main`. Relevant reports include credential exposure in code, logs, jobs, or published data; publication that bypasses validation; unintended access to the Polygon node's RPC or data on a shared cluster; and dependency or CI compromise. See [polygon_node/README.md](polygon_node/README.md) for the node's shared-host exposure.

Incorrect classifications, PnL, or counts should be reported in a public issue so data users can see them. This research project has no guaranteed response time; maintainers review private reports and fix accepted issues on `main` as available.
