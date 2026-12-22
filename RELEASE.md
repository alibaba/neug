# SDK release verification checklist

The SDK workflow pins in `.github/workflows/release.yml` define the SDK sources
for a core release. Keep the SDK versions in lockstep for v0.4.1.

1. Freeze the core release commit and all three SDK workflow pins. Use immutable
   merge commits on each SDK's main branch. Changing any pin requires a fresh
   dry-run; do not rely on results produced before the change.
2. Dispatch `package.yml` on the frozen core branch with `platforms=all` and
   `python_versions=all`. Do not select `c_api_only`. Require the `complete` gate
   to pass. Node.js and Rust check out the release workflow pins and test against
   the full/Lite SDK artifacts built by this same run, rather than old releases.
3. In `neug-ai/neug-dart`, dispatch its existing release dry-run with
   `core_ref=<frozen core branch>`. Require it to pass for that exact core commit
   and the frozen Dart source pin. Confirm the branch and SDK revision did not
   advance during the run. The core package run does not cover Dart.
4. Starting with v0.4.1, manually create a lightweight `vX.Y.Z` tag at the frozen
   workflow pin in each SDK repository, after all dry-runs pass and before
   creating the core Release. Check an existing tag points to that same commit;
   never move published tags. Cross-repository tagging requires authorized
   credentials and is not automated by the core workflow.
5. Obtain explicit human confirmation before publishing the core Release. Do not
   republish assets or rerun publication jobs without explicit authorization.
6. After publication, require `verify_published` to succeed: Rust must build and
   run a fresh crates.io consumer, and the full C SDK must compile/link/run a
   consumer and load the planned extensions on each release platform. Dart must
   download the published archive and checksum and pass `package_mobile.py verify`
   using the published core tag and its pinned Dart sources, in addition
   to the existing wheel, npm, Java and Lite C SDK checks.

For manual post-publish verification, enable `verify_crate` and `verify_mobile`
for releases starting at v0.4.1. They default off to allow verification of older
releases that did not publish these SDKs. Mobile structural validation does not
replace the Android/iOS runtime smoke tests required by the Dart dry-run.

## One-time v0.4.1 SDK publication recovery

The original v0.4.1 release reused its successful package dry-run, but skipped
the npm, Rust and mobile SDK publication jobs and final verification. Rerunning
that frozen Release does not load workflow fixes from main. Do not move its tag
or repeat successful wheel, Java, extension or C SDK publication.

After explicit human authorization, use the one-time recovery entry point from
the merged recovery workflow revision:

```sh
gh workflow run recover-v041.yml --repo alibaba/neug --ref main -f publish=true
```

The entry point validates the public core tag, all three SDK tags, and the
successful original core and Dart dry-runs. It uses the full original plan,
the frozen SDK commits and published C SDKs. The npm recovery workflow is a
local port of the pinned SDK workflow because its release-event-only guard
cannot be used from a manual recovery run. It retains the platform build,
addon tests and installed-package/extension tests on Node 20, 22 and 24.
Its only build adjustments are Bash 3.2-compatible empty-array expansion and
an isolated npm packaging cache.

Rust retains the pinned workflow's tests, examples and package validation. The
mobile job validates and uploads the exact archive from successful Dart run
51009221266, refusing to replace conflicting existing assets. The artifact must
still be within its seven-day retention period. Dart distribution here means
the mobile SDK archive on the core GitHub Release; it does not publish to
pub.dev (`publish_to: none` in the pinned package).

Only missing SDK publications are attempted. Existing npm/crate versions are
accepted only when their publication scripts confirm identical content. The
final published-package verification enables both Rust consumers and mobile
verification; the completion gate rejects any skipped or unsuccessful job.
Any further retry, publication or upload still requires explicit authorization.
Keep the one-time workflow pinned to v0.4.1; do not repurpose it for later
versions or update SDK pins without a new release validation plan.
