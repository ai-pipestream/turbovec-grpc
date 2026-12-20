# AGENTS.md

## Development line

- `main` is the development line. The `thin-coordinator` branch was merged into
  it (PR #1) and the transitional `Documents` service was subsequently removed;
  git history preserves that implementation as migration material for
  `turbovec-search`.

## Remotes and push policy

- Push **`forgejo` FIRST** (`git.rokkon.com/ai-pipestream/turbovec-grpc`), then
  **`origin` SECOND** (`github.com/ai-pipestream/turbovec-grpc`). Forgejo is
  authoritative; verify matching `main` SHAs across both remotes after pushing.
- Workspace-wide policy and the per-repo remote table live in the
  workspace-root `../AGENTS.md` — read it before pushing anywhere.
