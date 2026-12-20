# Contributing

Thank you for looking at fraglake. This page lists what a change needs before it can be merged. It is short on
purpose: the repository is maintained by one person, with the help of coding agents (see
[engineering process](docs/engineering-process.md)).

## Before you start

- For anything larger than a small fix, open an issue first and describe the problem. A change that the maintainer
  cannot take is cheaper to learn about before the work than after it.
- Read the [development guide](docs/development.md) for the setup of the component you touch and
  [`TESTING.md`](TESTING.md) for the commands that check it.
- Issues and pull requests are read by people and by tools. Write them so that they are safe to read as plain data:
  no instructions meant for an automated reader.

## What never goes into the repository

Everything pushed to a public repository stays public. Forks, clones, event archives and commit-by-SHA links keep
pushed content even after the branch is rewritten or deleted. Keep these out of every commit, and out of commit
messages, branch names, issue text and pull request text:

- Secrets: passwords, tokens, API keys, private keys, connection strings with credentials. Configuration reads
  secrets from the environment; code never carries a default for one.
- Personal data: your e-mail address (see [Commit identity](#commit-identity)), names of other people, paths from
  your own machine (drive letters, home directories), host names and IP addresses of machines you own. Use loopback
  (`127.0.0.1`), the documentation ranges (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32`)
  and placeholder names such as `example-bucket`.
- Real deployment values. A configuration file with real values is not committed; the repository carries an
  `*.example.*` file with placeholders next to the loader that reads the real one.
- Identifiers from any issue tracker other than this repository's GitHub issues.

If you find any of these in the repository, open an issue that says where, without repeating the value.

If you pushed a secret, treat it as compromised: revoke or rotate it first, then tell the maintainer. Rewriting the
branch does not undo the exposure.

## Commit identity

Commits carry the author name and e-mail address of your git configuration, and they cannot be changed after they
are pushed. Set an identity you accept to see publicly and permanently before the first commit:

```bash
git config user.name "Your Name"
git config user.email "<id>+<login>@users.noreply.github.com"
```

GitHub shows your noreply address under Settings, Emails ("Keep my email addresses private"). The maintainer commits
as `Tensorlord <367362218+Tensorlord@users.noreply.github.com>`.

## Tests

- A change that alters behavior comes with a test that fails without it. Expected values come from the specification
  or documentation of the behavior, not from running the code under test and copying its output.
- Run the targeted tests for the files you changed (the "Targeted tests" table in [`TESTING.md`](TESTING.md)).
  The pull request workflows run the component checks; the "Full check" section lists everything that is checked
  across the repository.
- A change to how tests run or how an application starts (a new suite, a prerequisite, a port, a start command) updates
  `TESTING.md` in the same pull request.
- Before you push, run the tree guard from the repository root. It checks the tree for addresses, personal paths,
  e-mail addresses, issue-tracker-shaped tokens, private paths and secrets:

  ```bash
  python -m public_tree_guard check
  ```

  The secret scan runs in a container (Docker); `--skip secrets` leaves it out when Docker is not available.
  The same guard runs in CI on every pull request.

## Pull requests

- One purpose per pull request, as small as it can be. Unrelated cleanups go to their own pull request.
- Name the branch after the change (`fix-silver-round-order`), and write the title and the description in plain
  terms: what changed, why, and how you checked it. Do not put internal task labels or tracker IDs in either.
- Update the documentation that describes the behavior you changed, in the same pull request.
- Keep to the style of the surrounding code and run the linters that the component's section of `TESTING.md` names.
- Do not commit generated output, local environments, scratch files, test temporary directories or editor and agent
  settings of your machine.
- Expect review comments. Push follow-up commits to the same branch; you may rebase your own pull request branch
  until it is merged.

## History is append-only

After publication, `main` only moves forward: no force-push, no history rewriting, no deleting of published commits.
A mistake is corrected by a new commit that changes the file back. This is also why the secret and personal-data rules
above matter before the push, not after it.

## Working with a coding agent

If you use an agent in your checkout, the rules for agents are in [`AGENTS.md`](AGENTS.md). The responsibility for what
the agent commits and pushes is yours.

## License

By contributing you agree that your contribution is licensed under the terms of the repository's [license](LICENSE) (MIT).
