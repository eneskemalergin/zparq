# Contributing to zparq

Bug reports, fixes, tests, documentation, and ideas are all welcome.

Report security problems privately, as [SECURITY.md](SECURITY.md) describes, not in a public issue.

## Issues

A useful bug report says what you ran, what happened, and what you expected, with the zparq and Zig versions. For a file that zparq reads wrong or refuses, the file itself helps most. If you cannot share it, say which program wrote it, and add its schema and the encodings of the column, as `examples inspect FILE` or PyArrow prints them.

## Pull requests

For anything larger than a small fix, open an issue first, so we can agree on the direction before you spend time on it.

A change is ready to merge when:

- `zig build test --summary all` passes and `zig build fmt` reports nothing;
- a fix or a new feature comes with a test that shows it;
- damaged input still cannot crash zparq: lengths, offsets, and counts are checked before use, and a failure returns a named error;
- written files are still standard Parquet that other readers accept.

You need no other tools for this. CI runs the tests with both versions of Zig on x86-64, and on ARM64, so you do not have to. I run the long checks against other readers and real files before merging; [validation/README.md](validation/README.md) describes them if you want to run them too.

If a change is meant to make zparq faster, include the output of `python3 bench/compare.py main` from your machine.

Commit messages and how you split commits are up to you. I may squash or reword them when merging.

## Conventions in the code

- Tests are named `[type] - [target]: behavior`, for example `test "[failure] - [Arrow IPC]: a stream without the continuation marker is refused"`.
- Tests of public behavior live in `tests/`. Tests of internals live beside the code in `src/`.
- Each file explains itself once, in the `//!` overview at its top. The only other comments are the dividers between its parts.
- zparq has no size limits of its own. It refuses what the format or an integer type cannot hold, and otherwise lets the caller's allocator decide.

[For contributors](https://github.com/eneskemalergin/zparq/wiki/For-Contributors) in the wiki explains the folders and how to measure a change.

## License

By contributing, you agree that your contribution is licensed under the [Apache License, Version 2.0](LICENSE), as section 5 of the license provides.
