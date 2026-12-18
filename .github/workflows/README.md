## Workflow actions lockfile

`actions.lock` records the commit of every action these workflows use, and GitHub runs that commit. After adding a workflow or changing a `uses:` line, regenerate it at the repository root with the [gh actions-lock](https://docs.github.com/en/actions/how-tos/secure-your-work/lock-workflow-dependencies) extension and commit it with the change:

```shell
gh extension install github/gh-actions-lock  # once
gh actions-lock
```
