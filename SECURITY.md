# Security

## Reporting a vulnerability

Report a vulnerability privately through GitHub: the repository's **Security** tab, **Report a
vulnerability** ([GitHub's guide](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability)).
Please do not open a public issue for it. Say what is affected, how to reproduce it, and what
an attacker could do with it.

This is a research project maintained in the authors' time, so there is no guaranteed response
time; reports are acknowledged and fixed on `main` as soon as we can.

## What is in scope

Only the latest code on `main` is supported. Reports we want:

- The code or the job scripts leaking a secret (`HF_TOKEN`, a Hugging Face login) into a file,
  a log or the published dataset.
- `pmskills publish` uploading files that did not pass `pmskills validate`.
- The Slurm jobs in `slurm/` or the node setup in `polygon_node/` exposing the node's RPC or
  data to other users of a shared cluster beyond what `polygon_node/README.md` states.
- A dependency or CI workflow issue that lets someone change what the pipeline runs.

An error in the classification itself (a wrong label, PnL or count) is not a security issue:
open an ordinary issue, so other users of the data see it.
