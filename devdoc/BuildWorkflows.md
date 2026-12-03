# HPCC Systems Build Workflows

## Overview

This document outlines the build workflows of the HPCC Platform. They run on GitHub Actions and are split into **entry points** (one per kind of trigger) and **reusable workflows** that hold the shared build and test logic.

| Entry point | Workflow name | Trigger | Purpose |
| --- | --- | --- | --- |
| `build-vcpkg.yml` | PR Build and Test | Pull requests to `master` and `candidate-*` | Validate changes. Which builds and tests run depends on the files changed. |
| `build-tag.yml` | Tag Validation Build | Push of a `community_*` tag | Build and test the tagged commit on every supported platform. |
| `build-nightly.yml` | Nightly Build | Schedule (00:00 UTC; only fires on the default branch) | Build the platforms that are not part of every pull request, and the nightly ECL Watch. |
| `build-dispatch.yml` | Manual Build | Manual run, with an operating system, an optional smoke test and a `nightly` option | Build one package on demand, or run the nightly job set. |
| `build-assets.yml` | Tagged Build | Push of a version tag | Create the release and build, package and publish the release assets. |

Manual nightly runs publish the shared `eclwatch-nightly` artifact only from the default branch. Runs from other refs use a unique `eclwatch-manual-<run_id>` artifact name so they cannot replace the ECL Watch files used by package builds.

## Platforms built

- Ubuntu 24.04, 22.04 and 20.04 (20.04 on older release lines only), x86_64 and arm
- Rocky Linux 8
- CentOS 7 (older release lines only)
- Windows 2022 and 2025 (client tools only)
- macOS 15, Intel and Apple Silicon (client tools only)
- wasm32-emscripten

The exact set differs between release lines. Each line's workflow files are the reference.

## Purpose

Pull request, tag and nightly builds (`build-vcpkg.yml`, `build-tag.yml`, `build-nightly.yml`):

- Validate code changes, ensuring new contributions do not break the platform.
- Ensure the platform compiles and passes tests on the supported operating systems and architectures.
- Run the test suites (unit, smoke, regression, bundle and ECL Watch tests).

Release build (`build-assets.yml`):

- Automate the release when a version tag is pushed.
- Compile the platform with the production configuration for each operating system.
- Bundle the output into installable packages and Docker images.
- Publish the artifacts, and notify the relevant users and systems.

## Shared workflows

`build-test-set.yml` is called by the pull request, tag and nightly entry points. It holds every build and test job and takes two inputs:

- `impacts`: a JSON object of flags (`platform`, `unittests`, `regression-suite`, `roxie`, `thor`, `hthor`, `esp`, `eclwatch`, `docs`, ...) that decide which jobs run.
- `extended`: when true, also runs the builds that are not gated on impacts (Rocky Linux 8, the native Ubuntu 22.04 and Windows 2025 builds, and Ubuntu 20.04 where supported).

| Caller | `impacts` | `extended` |
| --- | --- | --- |
| Pull request | Computed from the changed files by the `analyze-changes` job | false |
| Tag | Everything true (a new tag has nothing to diff against) | true |
| Nightly | None | true |

The build jobs call `build-docker.yml` (Linux and wasm packages) or `build-gh_runner.yml` (native Windows and macOS builds). The tests call `test-smoke-gh_runner.yml`, `test-unit-gh_runner.yml`, `test-eclwatch.yml`, `bundleTest-thor.yml`, `test-regression-suite-k8s.yml` and `test-documentation.yml`.

## Steps

### 1. Trigger

See the entry point table above.

### 2. Pull request gating (`build-vcpkg.yml` only)

- `clear-ready-to-test` removes the `ready-to-test` label when the PR head changes.
- `wait-for-copilot-review` waits for the Copilot review and reads its findings.
- `analyze-changes` works out which parts of the platform the PR changes.
- `triage` blocks the builds when the review has High, Critical or Medium findings, unless the `ready-to-test` label is present. Its outputs feed `build-test-set.yml`. `triage-label.yml` reruns it when the label changes.

### 3. Compile

The platform is compiled for each selected operating system and architecture.

### 4. Tests

The tests check that the platform behaves as expected and that no change has disrupted it. They include smoke, unit, ECL Watch, regression and bundle tests.

### 5. Generate and upload artifacts

- The compiled output is packaged as installable packages, Docker images and client tools.
- In `build-assets.yml`, the `preamble` job first publishes the GitHub release. `build-docker-community.yml` then builds a package for each operating system, container and architecture combination, plus the Docker image. Separate jobs build the documentation, the macOS and Windows client tools, ECLIDE and the changelogs. On the `hpcc-systems` repository it also deploys the website and starts the Azure validation of the published image.
- The artifacts are uploaded to the release and to the known destinations.

### 6. Notification

`notify-build.yml` posts to Teams when a tagged build or nightly build finishes. Configure these GitHub Actions secrets with the Teams webhook URLs for their destination channels:

- `BUILD_WEBHOOK_URL` receives successful tagged-build notifications.
- `CICD_WEBHOOK_URL` receives successful nightly-build notifications.
- `CICD_FAILURE_WEBHOOK_URL` receives failed tagged-build and nightly-build notifications.

`pr-tag-reviewers.yml` syncs the requested reviewers when the PR build completes.

## Workflow diagram

```mermaid
flowchart TD
    PR([Pull request]) --> VCPKG["build-vcpkg.yml<br/>PR Build and Test"]
    TAG([community_* tag]) --> BTAG["build-tag.yml<br/>Tag Validation Build"]
    TAG --> ASSETS["build-assets.yml<br/>Tagged Build"]
    CRON([Schedule]) --> NIGHT["build-nightly.yml<br/>Nightly Build"]
    MANUAL([Manual run]) --> DISP["build-dispatch.yml<br/>Manual Build"]

    VCPKG --> GATE["clear-ready-to-test<br/>wait-for-copilot-review<br/>analyze-changes"]
    GATE --> TRIAGE[triage]
    TRIAGE -->|impacts| SET
    BTAG -->|fixed impacts, extended| SET
    NIGHT -->|extended| SET
    NIGHT --> ECLW[build-eclwatch.yml]

    SET["build-test-set.yml<br/>(reusable)"] --> BDOCKER[build-docker.yml]
    SET --> BRUNNER[build-gh_runner.yml]
    SET --> TESTS["test-smoke / test-unit /<br/>test-eclwatch / bundleTest-thor /<br/>test-documentation"]
    SET --> K8S[test-regression-suite-k8s.yml]
    K8S --> BDOCKER
    DISP --> BDOCKER
    DISP -.->|smoke test option| TESTS

    ASSETS --> REL[Publish release]
    REL --> BDC[build-docker-community.yml]
    REL --> BDOC[build-documentation.yml]
    REL --> CT["build-clienttools-macos-15.yml<br/>build-clienttools-windows-2022.yml"]
    REL --> CHG[build-changelogs.yml]
    CT --> ECLIDE[build-eclide.yml]
    BDOC --> ECLIDE
    BDC --> WP["wordpress_automation.yml<br/>Azure validation"]

    BTAG -.->|completed| NOTIFY[notify-build.yml]
    NIGHT -.->|completed| NOTIFY
    ASSETS -.->|completed| NOTIFY
    VCPKG -.->|completed| REVIEWERS[pr-tag-reviewers.yml]
    LABEL[triage-label.yml] -.->|reruns| TRIAGE
```
