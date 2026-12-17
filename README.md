# Mythveil-Pub

Temporary public GitHub Actions runner entrypoint for the private Mythveil project.

- The only persistent project-specific content here is the hosted workflow definition under `.github/workflows/`.
- Private Mythveil source and a one-time private render request are checked out at run time using the `MYTHVEIL_PRIVATE_TOKEN` repository secret. Public workflow inputs contain only a job ID and branch names, never scripts or dialogue.
- Pinned renderer source and temporary job inputs are fetched only inside an ephemeral hosted runner.
- Generated MP4s, contact sheets, source bundles and reports are transferred to private Mythveil Releases after verification. They are never committed here and are not uploaded as public Actions artifacts.
- The runner workspace is discarded by GitHub after each job. Failed jobs remain available in Actions logs until the hosted runner is destroyed; no success cleanup runs before private receipt verification.

See the private Mythveil repository's `docs/GITHUB_HOSTED_RENDERERS.md` for credentials, job contracts and current readiness gates.
