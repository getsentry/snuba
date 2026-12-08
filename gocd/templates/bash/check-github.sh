#!/bin/bash

checks-githubactions-checkruns2 \
  --timeout-mins 60 \
  getsentry/snuba \
  ${GO_REVISION_SNUBA_REPO} \
  "Required checks" \
  "Build and push production image" \
  "Dataset Config Validation"
