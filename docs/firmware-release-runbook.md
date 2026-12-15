# Ariadne Lite Firmware Release Runbook

Firmware for Ariadne Lite is built and released by the public fork
`antonpogrebenko-public/PX4-Autopilot` (branch `th3seus/v1.16`), not from this
repository. Its GitHub Actions publish each release to the th3seus API release
channel: playground automatically on every release tag, production only when
`promote.yml` is run by hand. The website prerenders the firmware page from the
**production** API at build time, on both sites, so it changes only after a
promote **and** a site rebuild.

The daemon equivalent is [release-runbook.md](release-runbook.md). Design
record: openspec change `firmware-release-channel` (D6 token and IAM, D8
promotion) and change `ariadne-firmware-fork` (the workflows).

| | Playground | Production |
|---|---|---|
| API | `https://playground-api.th3seus.net` | `https://api.th3seus.net` |
| Lambda | `th3seus-api-playground` | `th3seus-api` |
| Publish token (SSM SecureString) | `/th3seus/playground/firmware-release-token` | `/th3seus/prod/firmware-release-token` |
| Fork GitHub environment | `release-playground` | `release-prod` (owner approval) |
| Who publishes | `ariadne-release.yml`, on every tag push | `promote.yml`, dispatched by hand |
| Infra deploy workflow (th3seus-infra) | `deploy-staging.yml` on `main` | `deploy-production.yml` on `stable` |

The fork's three workflows:

| Workflow | Trigger | Does |
|---|---|---|
| `ariadne-build.yml` ("Ariadne Lite build") | push to `th3seus/**`, pull requests | builds, checks; no secrets, publishes nothing |
| `ariadne-release.yml` ("Ariadne Lite release") | push of a `v*.*.*-*` tag | validates the tag and CHANGELOG, builds, creates the GitHub Release with three assets, publishes those Release bytes to playground |
| `promote.yml` ("Promote to production") | `workflow_dispatch` from a tag ref, no inputs | re-checks the Release files against `SHA256SUMS`, refuses unless playground lists the version with identical SHA-256 values, waits for `release-prod` approval, publishes the same bytes to production |

Every release has exactly three files: `ariadne-lite-<version>.px4`,
`ariadne-lite-bootloader-<version>.bin` and `SHA256SUMS`, where `<version>` is
the vendor version including any `-rcN` (tag `v1.16.1-1.0.0-rc1` gives
`ariadne-lite-1.0.0-rc1.px4`).

## Prerequisites

Check these before the first release and after any change to tokens or
environments.

1. Both SSM tokens exist and each stage's API was deployed after its token was
   created. Presence only, never the value:

   ```bash
   aws lambda get-function-configuration --function-name th3seus-api-playground \
     --query "contains(keys(Environment.Variables), 'FIRMWARE_RELEASE_TOKEN')"
   aws lambda get-function-configuration --function-name th3seus-api \
     --query "contains(keys(Environment.Variables), 'FIRMWARE_RELEASE_TOKEN')"
   ```

   Both must print `true`. `false` means the API answers 503 on the publish
   routes; see [First-time setup](#first-time-setup).

2. The fork's environments hold the matching secrets and URLs (names only are
   listed, never values):

   ```bash
   gh secret list --env release-playground --repo antonpogrebenko-public/PX4-Autopilot
   gh secret list --env release-prod --repo antonpogrebenko-public/PX4-Autopilot
   gh variable list --env release-playground --repo antonpogrebenko-public/PX4-Autopilot
   gh variable list --env release-prod --repo antonpogrebenko-public/PX4-Autopilot
   ```

   Each environment needs secret `FIRMWARE_RELEASE_TOKEN` and variable
   `FIRMWARE_API_URL`.

3. th3seus-web deploys can run. Both deploy workflows take their runner from
   `DEPLOY_RUNNER` once change `th3seus-ci-runner-fallback` is on the branch
   being deployed; until it reaches `stable`, `deploy-production.yml` there
   still asks for a hosted runner and fails when the month's hosted minutes are
   spent.

## Releasing

Only `-rc` tags until the fork's `boards/th3seus/ariadne-lite/VALIDATION.md`
holds a passing bench and flight record for the PX4 base. A tag must point at a
commit on a `th3seus/*` branch, and `boards/th3seus/ariadne-lite/CHANGELOG.md`
must have a section for the version (an `-rc` may use the section of the
version it precedes, e.g. `## [1.0.0]`). The release workflow refuses anything
else.

### 1. Release candidate

In a checkout of the fork, on `th3seus/v1.16`:

```bash
git tag -a v1.16.1-1.0.0-rc1 -m "Ariadne Lite firmware 1.0.0-rc1"
git push origin v1.16.1-1.0.0-rc1
gh run list --repo antonpogrebenko-public/PX4-Autopilot --workflow ariadne-release.yml --limit 1
gh run watch <run-id> --repo antonpogrebenko-public/PX4-Autopilot
```

A green run is **not** proof of a playground publish: without a playground
token the publish step logs `skipped: FIRMWARE_RELEASE_TOKEN is not set,
nothing published` and exits 0. The log of a real publish ends with
`published ariadne-lite 1.0.0-rc1`. Check the playground listing (pending
releases never appear in it):

```bash
curl -fsS https://playground-api.th3seus.net/api/firmware/ariadne-lite/releases | python3 -m json.tool
```

Then compare the listing with the GitHub Release byte for byte, using the
fork's own checker (from the fork checkout):

```bash
gh release download v1.16.1-1.0.0-rc1 --repo antonpogrebenko-public/PX4-Autopilot --dir dl-rc1
python3 .github/scripts/publish_firmware.py check-playground \
  --dir dl-rc1 --tag v1.16.1-1.0.0-rc1 --listing-url https://playground-api.th3seus.net
```

And download through the API's redirect, the way a buyer will:

```bash
API=https://playground-api.th3seus.net
V=1.0.0-rc1
mkdir -p check-$V && cd check-$V
for f in ariadne-lite-$V.px4 ariadne-lite-bootloader-$V.bin SHA256SUMS; do
  curl -fsSL -o "$f" "$API/api/firmware/ariadne-lite/releases/$V/assets/$f"
done
shasum -a 256 -c SHA256SUMS
```

**Bench-flash** the `.px4` with QGroundControl (Vehicle Setup, Firmware, PX4
Pro, Advanced settings, Custom firmware file) and work through the bench
checklist in `VALIDATION.md`; record the results there.

**Optional: offer the rc to buyers.** Promote it exactly like a stable release
(step 3 below, from the rc tag ref). Production declares it with
`is_prerelease: true`, so `GET /api/firmware/ariadne-lite/releases/latest`
(stable only) does not change, and after a site rebuild (step 4) the firmware
page shows it in its own block labelled as a release candidate, bench-tested
with flight validation pending. Skip this if the rc is only for the bench.

Found a problem? Fix it on `th3seus/v1.16` and tag `v1.16.1-1.0.0-rc2`. Never
move or recreate `-rc1` (see [Never re-tag](#never-re-tag-a-published-version)).

### 2. Stable tag

Once `VALIDATION.md` holds the passing record and `CHANGELOG.md` has the final
`## [1.0.0]` section:

```bash
git tag -a v1.16.1-1.0.0 -m "Ariadne Lite firmware 1.0.0"
git push origin v1.16.1-1.0.0
```

This publishes to playground only. Check it as in step 1 (listing,
`check-playground`, redirect download) with `V=1.0.0` and tag
`v1.16.1-1.0.0`.

### 3. Promote to production

Dispatch `promote.yml` **from the tag ref**. It has no inputs; it reads the tag
from the ref and refuses a branch.

- Web: Actions, **Promote to production**, Run workflow, **Use workflow from:
  Tags, `v1.16.1-1.0.0`**, Run workflow.
- CLI:

  ```bash
  gh workflow run promote.yml --repo antonpogrebenko-public/PX4-Autopilot --ref v1.16.1-1.0.0
  gh run list --repo antonpogrebenko-public/PX4-Autopilot --workflow promote.yml --limit 1
  ```

The `verify` job checks the GitHub Release files against `SHA256SUMS` and
refuses unless `GET /api/firmware/ariadne-lite/releases` on playground (the
repository variable `PLAYGROUND_API_URL`, default
`https://playground-api.th3seus.net`) lists the version with identical SHA-256
values. The `publish-prod` job then waits: open the run, **Review
deployments**, tick `release-prod`, **Approve and deploy**. It fails loudly if
`release-prod` has no token (unlike the playground publish, it never skips).

Confirm production:

```bash
curl -fsS https://api.th3seus.net/api/firmware/ariadne-lite/releases/latest | python3 -m json.tool
python3 .github/scripts/publish_firmware.py check-playground \
  --dir dl-1.0.0 --tag v1.16.1-1.0.0 --listing-url https://api.th3seus.net
```

(`check-playground` works against any API base; its message still says
"playground".) For a promoted rc, `/latest` keeps answering the previous stable
release, or 404 if there is none; check `/releases` instead.

### 4. Rebuild both websites by hand

A promote does not rebuild the site (`WEB_REBUILD_TOKEN` is unset). Both sites
prerender the firmware page from the production API, so run both:

```bash
gh workflow run deploy-production.yml --repo antonpogrebenko-public/th3seus-web --ref stable
gh workflow run deploy-staging.yml --repo antonpogrebenko-public/th3seus-web --ref main
```

Then open `https://th3seus.net/store/ariadne-lite/firmware` and
`https://playground.th3seus.net/store/ariadne-lite/firmware`, download the
`.px4`, and check its SHA-256 matches the page and the GitHub Release.

A playground-only release never shows on the playground website; that is
intended (same as the daemon releases page). Use the playground API listing to
check playground.

## Recovering a stuck pending release

A release is pending from its declaration until `complete` verifies every file
in S3. Pending releases are invisible to readers, and re-declaring a pending
version replaces it and issues fresh upload URLs, so recovery is always "run
the publish again". The publish script always sends the files downloaded from
the GitHub Release, so a retry sends the same bytes.

| Symptom in the run log | Cause | Do |
|---|---|---|
| `publish` job red, e.g. `HTTP 5xx`, connection error, `PUT ... failed` | API or S3 unavailable, interrupted run | `gh run rerun <run-id> --failed --repo antonpogrebenko-public/PX4-Autopilot` |
| `publish` green but logs `skipped: FIRMWARE_RELEASE_TOKEN is not set` | `release-playground` has no secret | set it ([First-time setup](#first-time-setup)), then `gh run rerun <run-id> --repo antonpogrebenko-public/PX4-Autopilot`. The build and release jobs skip because the GitHub Release already has its assets; `publish` runs again |
| `HTTP 403` on `POST /api/firmware/releases` | GitHub secret and the stage's SSM/Lambda token differ | [Token rotation](#token-rotation) for that stage, then rerun |
| `HTTP 503` on `POST /api/firmware/releases` | the Lambda has no `FIRMWARE_RELEASE_TOKEN` | create the SSM parameter and redeploy the API stack ([First-time setup](#first-time-setup)), then rerun |
| `HTTP 409` on `POST /api/firmware/releases` | that version is already published there | nothing to recover; check the listing |
| `HTTP 409` on `.../complete`, naming a file | an object is missing or its size/SHA-256 differs from the declaration | rerun once (re-declares and re-uploads); if it repeats, stop and investigate the API and bucket before anything else |
| `promote.yml` refused in `verify` | Release files differ from `SHA256SUMS`, or playground does not list the version with identical digests | fix playground first (rows above); never edit Release assets |
| `promote.yml` failed in `publish-prod` | as the rows above, against production | dispatch `promote.yml` again from the same tag ref |

GitHub re-runs a workflow run only within 30 days of it, and
`ariadne-release.yml` has no manual trigger. A playground publish left pending
for longer than that is finished by tagging a new candidate number or vendor
version, never by re-pushing the tag. (`promote.yml` has no such limit: it is
dispatched afresh each time.)

Stale pending rows are harmless and nothing sweeps them. To see them, query the
stage's database (credentials in Secrets Manager under
`/th3seus/<stage>/db/nhost`; read them through `asm-exec`, never print them):

```sql
SELECT board, version, created_at
FROM firmware_releases
WHERE state = 'pending'
ORDER BY created_at;
```

Do not delete or edit rows by hand: re-declaring the version replaces a pending
row, and a published row must never change.

## Never re-tag a published version

- Do not delete, move or recreate a release tag, and do not replace assets on a
  GitHub Release. Re-running `ariadne-release.yml` for a tag whose Release
  already has assets leaves them unchanged and republishes those same bytes.
- The release channel refuses a version that is already published (409), in
  each stage separately.
- A bad release is fixed by a new vendor version (`1.0.1`) or a new candidate
  number (`-rc2`), never by replacing files.

## Token rotation

One token per stage; the same value lives in SSM (read at deploy time into the
API Lambda) and in the fork's matching GitHub environment. Rotate one stage at
a time, when no release run is in flight for it. Publishes to that stage fail
with 403 between steps 1 and 3; that is expected.

```bash
STAGE=playground          # or prod
GH_ENV=release-playground # or release-prod
FN=th3seus-api-playground # or th3seus-api
```

1. **New value into SSM.** The value stays in a shell variable and is never
   echoed; the command prints only the parameter version:

   ```bash
   TOKEN="$(openssl rand -hex 32)"
   aws ssm put-parameter --name "/th3seus/$STAGE/firmware-release-token" \
     --type SecureString --value "$TOKEN" --overwrite --query Version --output text
   ```

2. **Redeploy the API stack for that stage**, so `app.py` reads the new value
   into the Lambda. Either re-run the stage's latest th3seus-infra deploy (it
   must be the head of the branch):

   ```bash
   gh run list --repo antonpogrebenko-public/th3seus-infra --workflow deploy-staging.yml --branch main --limit 1
   # prod: --workflow deploy-production.yml --branch stable
   gh run rerun <run-id> --repo antonpogrebenko-public/th3seus-infra
   ```

   or deploy only that stack from a th3seus-infra checkout of the stage's
   branch:

   ```bash
   DEPLOY_STAGE=playground cdk deploy Th3SeusApiLambda-Playground --exclusively
   # prod: DEPLOY_STAGE=prod cdk deploy Th3SeusApiLambda --exclusively
   ```

3. **Update the GitHub environment secret** from the same shell (`gh` reads the
   value from stdin), then drop the variable:

   ```bash
   printf '%s' "$TOKEN" | gh secret set FIRMWARE_RELEASE_TOKEN \
     --env "$GH_ENV" --repo antonpogrebenko-public/PX4-Autopilot
   unset TOKEN
   ```

4. **Check** the Lambda holds the SSM value, comparing hashes only:

   ```bash
   diff <(aws ssm get-parameter --name "/th3seus/$STAGE/firmware-release-token" \
            --with-decryption --query Parameter.Value --output text | shasum -a 256) \
        <(aws lambda get-function-configuration --function-name "$FN" \
            --query Environment.Variables.FIRMWARE_RELEASE_TOKEN --output text | shasum -a 256) \
     && echo "Lambda matches SSM"
   ```

If the token has leaked, rotate first, then read the listing
(`GET /api/firmware/ariadne-lite/releases` on that stage) for any version you
did not publish. A leaked token can only publish new versions, never overwrite
one.

## Storage-side checksum check

The design relies on S3 itself refusing an upload whose bytes do not match the
SHA-256 declared for it (the presigned PUT is signed with `ChecksumSHA256`).
The API's tests prove it against moto; this section records the one-off check
against real S3 on playground (task 6.2 of change `firmware-release-channel`).

**Run 2026-12-15 on playground**, API commit `7edb6b8` (th3seus-api PR #11),
botocore 1.42.89:

- Declared `0.0.3-rc1` (tag `v1.16.1-0.0.3-rc1`, never pushed) with the real
  `1.0.0-rc1` files renamed, through `publish_firmware.py`'s own
  `build_declaration` and `put_file`. Declare answered 201.
- PUT `ariadne-lite-0.0.3-rc1.px4` to its presigned URL with exactly the
  returned headers and the same length, one byte flipped in the middle.
- S3 answered **HTTP 400 `BadDigest`**; nothing was stored.
- `POST /api/firmware/releases/ariadne-lite/0.0.3-rc1/complete` answered 409:
  `ariadne-lite 0.0.3-rc1 stays pending: ... ariadne-lite-0.0.3-rc1.px4: not
  found in storage` (and the same for the two files never uploaded).
- The listing showed only `1.0.0-rc1`. `0.0.3-rc1` is left as a stale pending
  row, which is harmless ([above](#recovering-a-stuck-pending-release)); the
  vendor version `0.0.3` is never to be used for a real release.

The same day `v1.16.1-1.0.0-rc1` went through the whole path (fork run
49558198647): the playground listing's SHA-256 and size for all three files
equal the GitHub Release's `SHA256SUMS`, and each file downloaded through
`/api/firmware/ariadne-lite/releases/1.0.0-rc1/assets/<file>` (302 to S3) has
the same SHA-256.

## First-time setup

Done once per stage. The playground token is created before the infra change
is deployed to playground; the production token after `stable` is
fast-forwarded and before (or followed by) the production infra deploy.

1. **Create the token in SSM and in the fork's environment**, in one shell,
   without ever echoing it. Without `--overwrite`, `put-parameter` refuses to
   replace an existing token by accident:

   ```bash
   STAGE=playground; GH_ENV=release-playground   # prod: STAGE=prod; GH_ENV=release-prod
   TOKEN="$(openssl rand -hex 32)"
   aws ssm put-parameter --name "/th3seus/$STAGE/firmware-release-token" \
     --type SecureString --value "$TOKEN" --query Version --output text
   printf '%s' "$TOKEN" | gh secret set FIRMWARE_RELEASE_TOKEN \
     --env "$GH_ENV" --repo antonpogrebenko-public/PX4-Autopilot
   unset TOKEN
   ```

   The two parameters are `/th3seus/playground/firmware-release-token` and
   `/th3seus/prod/firmware-release-token`.

2. **Deploy the API stack for that stage** (step 2 of
   [Token rotation](#token-rotation)) and run the presence check under
   [Prerequisites](#prerequisites).

3. **Fork environments and variables** (change `ariadne-firmware-fork`, task
   5.8): environments `release-playground` and `release-prod`, both limited to
   tags `v*.*.*-*`, `release-prod` with the owner as required reviewer.

   ```bash
   gh variable set FIRMWARE_API_URL --env release-playground \
     --body https://playground-api.th3seus.net --repo antonpogrebenko-public/PX4-Autopilot
   gh variable set FIRMWARE_API_URL --env release-prod \
     --body https://api.th3seus.net --repo antonpogrebenko-public/PX4-Autopilot
   # Optional: promote.yml defaults to this when unset.
   gh variable set PLAYGROUND_API_URL \
     --body https://playground-api.th3seus.net --repo antonpogrebenko-public/PX4-Autopilot
   gh api repos/antonpogrebenko-public/PX4-Autopilot/environments --jq '.environments[].name'
   ```

4. **Production answers before the first release:**

   ```bash
   curl -s -o /dev/null -w '%{http_code}\n' https://api.th3seus.net/api/firmware/ariadne-lite/releases/latest
   ```

   Expect `404` (no stable release yet), not a 5xx.
