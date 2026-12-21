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
