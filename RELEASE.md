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

## Recover missing SDK publications

The existing `release.yml` also accepts a manual dispatch for an already public
release. Obtain explicit publication authorization first, then run from the
reviewed main revision containing the recovery entry point:

```sh
gh workflow run release.yml --repo alibaba/neug --ref main \
  -f version=v0.4.1 -f package_run=51009191148 \
  -f mobile_run=51009221266 -f confirm_publish=true
```

This path publishes missing npm/Rust packages and the mobile SDK archive, then
runs full published-package verification. It never republishes wheels, Java,
extensions or C SDKs, changes existing download URLs, or moves release tags.
Existing npm/crate versions must have identical content; conflicting mobile
assets are rejected rather than overwritten. Dart distribution here is one
mobile SDK archive and its checksum on the core Release, not pub.dev.

The dispatcher resolves the frozen core tag and SDK pins from that version's
release workflow, checks the matching SDK tags and successful original dry-runs,
and requires the original full-platform/all-Python plan. The mobile archive is
validated against both frozen source checkouts before upload. Original artifacts
must remain available within their retention period. The completion gate fails
on skipped or unsuccessful recovery jobs. Further retries require fresh human
authorization.

Recovery jobs port the pinned Node.js/Rust publisher steps into the existing
core workflow because those SDK workflow callers require a release-published
event. The Node.js port preserves platform addon tests and installed-package
extension tests on Node 20/22/24. Update these recovery steps deliberately if
future SDK publisher contracts change; immutable pins remain authoritative for
SDK source code. Name public Releases consistently as `NeuG vX.Y.Z`.
