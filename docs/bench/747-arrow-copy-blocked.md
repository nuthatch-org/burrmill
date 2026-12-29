# Arrow batch copy investigation (#747)

The prerequisite check of open Q10 page-copy and dictionary PRs was blocked:

```text
gh pr list --state open --limit 80 --json number,title,headRefName,url
HTTP 401: Requires authentication (https://api.github.com/graphql)
```

The worker rules require stopping at a login wall without trying another access
route. No reader changes or measurements were made. Binary size, peak RSS,
five-run median scan times, retained-value lifetime tests, dictionary filters,
and frozen-result comparisons remain unmeasured. CI was not run.

`cargo bloodrust worktree status` reported `shared=false`, no sccache, and zero
local target bytes. No build was started and no cache configuration was changed.

Resume with working GitHub read access, inspect the open PRs first, and confirm
the shared build cache before collecting the baseline.
