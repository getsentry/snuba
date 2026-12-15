#!/bin/sh
set -eu

env_vars=$(regions-project-env-vars --region="${SENTRY_REGION}")
eval "${env_vars}"

IMAGE="us-docker.pkg.dev/sentryio/snuba-mr/image:${GO_REVISION_SNUBA_REPO}"

/devinfra/scripts/get-cluster-credentials

# Containers of the Deployments that every code deploy updates.
set -- \
  --container-name="snuba" \
  --container-name="eap-items-subscriptions-executor" \
  --container-name="eap-items-subscriptions-scheduler" \
  --container-name="errors-replacer" \
  --container-name="events-subscriptions-executor" \
  --container-name="events-subscriptions-scheduler" \
  --container-name="group-attributes-consumer" \
  --container-name="lw-deletions-eap-items-consumer" \
  --container-name="lw-deletions-search-issues-consumer" \
  --container-name="metrics-counters-subscriptions-scheduler" \
  --container-name="metrics-sets-subscriptions-scheduler" \
  --container-name="metrics-subscriptions-executor" \
  --container-name="search-issues-consumer" \
  --container-name="snuba-admin" \
  --container-name="transactions-subscriptions-executor" \
  --container-name="transactions-subscriptions-scheduler" \
  --container-name="consumer" \
  --container-name="eap-accepted-outcomes-consumer" \
  --container-name="eap-items-consumer" \
  --container-name="eap-items-dlq-replay-consumer" \
  --container-name="llm-proxy-cost-consumer" \
  --container-name="loadbalancer-outcomes-consumer" \
  --container-name="metrics-consumer" \
  --container-name="outcomes-billing-consumer" \
  --container-name="outcomes-consumer" \
  --container-name="profile-chunks-consumer" \
  --container-name="profiles-consumer" \
  --container-name="profiling-functions-consumer" \
  --container-name="querylog-consumer" \
  --container-name="replays-consumer" \
  --container-name="transactions-consumer-new" \
  --container-name="uptime-results-consumer"

deploy() {
  k8s-deploy --label-selector="${LABEL_SELECTOR}" --image="${IMAGE}" "$@"
}

deploy_cronjobs() {
  deploy --type="cronjob" --container-name="optimize" --container-name="cleanup" "$@"
}

if [ "${ARGOCD_ONLY:-}" = "true" ]; then
# k8s-deploy commits the image to materialized-ops and waits for ArgoCD.
# ARGOCD_ONLY can't deploy Rollouts, so the api goes out through the
# snuba-api-production Deployment that the Rollout's workloadRef points at,
# and Argo Rollouts runs its canary steps from there. The two waits add up to
# 35 minutes, inside the 2400 deploy-primary job timeout.
  : "${DEPLOY_CRONJOBS:?}"
  deploy --wait-timeout-mins=25 "$@" --container-name="api"
# A selector that matches nothing fails in ARGOCD_ONLY, so the pipeline
# sets DEPLOY_CRONJOBS=false where no CronJob matches.
  if [ "${DEPLOY_CRONJOBS}" = "true" ]; then
    deploy_cronjobs --wait-timeout-mins=10
  fi
else
  deploy "$@"
  deploy_cronjobs
  deploy --type="rollout" --container-name="api"
fi
