# Agent guidance

## Working agreements

- Check the current branch and `git status`, and preserve unrelated changes.
- Keep changes focused on the requested scope.
- Do not commit, push, or open a pull request unless explicitly asked.
- Before publishing, verify the remote and the authenticated destination. This repository owns the `fungi` binary for GNX Lab; publish this component only to `https://github.com/gnx-lab/gnx-hybrid`. Never redirect work to `gnx-node`, sibling repositories, an upstream fork, or an upstream distribution channel.
- Build the binary from the GNX Hybrid commit being shipped, with the locked dependencies and the product's existing default features. Do not substitute an upstream download or distribute an out-of-tree patch build as GNX Hybrid.
- Keep the release and acceptance record in `docs/release.html`. Update it when a finding changes the scope or evidence; Markdown is navigation and agent guidance, not a parallel status record.
- Report build, packaged artifact, draft, public release, and downstream acceptance separately. A local pilot or CI artifact is not a public release; this repository does not close Quetzalcóatl's B3 acceptance.

## Verification

Run checks relevant to the changed code:

```bash
cargo fmt --all -- --check
cargo build
cargo test --all
```

## Commits

Use Conventional Commits in English:

```text
<type>(<optional-scope>): <imperative summary>
```

## AI attribution

For non-trivial AI-assisted commits, add:

```text
Assisted-by: <agent>
```

Include the model only when it is explicitly known:

```text
Assisted-by: <agent>:<model>
```

## Pull requests

Before drafting or creating a pull request, read
`.github/PULL_REQUEST_TEMPLATE.md` and use it as a reference.
