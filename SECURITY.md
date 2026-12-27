# Security

zparq reads files that come from other programs and other people. A damaged or malicious file must not be able to crash a program that uses zparq or corrupt its memory. If you find one that does, please report it privately.

## Supported versions

Until 1.0, only the latest release receives security fixes.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: open the repository's **Security** tab and choose **Report a vulnerability**. Please do not open a public issue or pull request about it.

A file that triggers the problem is enough to start with. If you have them, the zparq and Zig versions, the build mode, and what happens (a crash, a hang, memory growth, wrong values) help me reproduce it faster.

## What to expect

- A first response within 14 days.
- An update at least every 14 days until the report is resolved.
- A fix in a new release, and an advisory that credits you unless you prefer not to be named.

## Scope

In scope: anything in `src/` that input can drive into a crash, undefined behavior, an out-of-bounds access, a leak, or silently wrong values, when the caller uses the API as documented.

Memory use is a special case. zparq sets no limit of its own, and a small valid file can hold a lot of data, such as one value repeated a billion times. A program that opens files from strangers should pass an allocator with a limit, as [Memory and limits](https://github.com/eneskemalergin/zparq/wiki/Memory-and-Limits) shows. Memory that grows far beyond what the file states is a bug, so please report it.

The programs in `examples/`, `validation/`, `bench/`, and `tools/` are not meant for untrusted input. A problem in them is an ordinary bug, unless the cause is in `src/`.
