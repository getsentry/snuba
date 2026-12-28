#!/bin/bash

eval $(regions-project-env-vars --region="${SENTRY_REGION}")

IMAGE_TAG="${GO_REVISION_SNUBA_REPO}"

if [ "${ARGOCD_ONLY:-}" = "true" ]; then
  ## ARGOCD_ONLY can't deploy Rollouts, so api ships with its workloadRef Deployment.
  /devinfra/scripts/get-cluster-credentials \
  && k8s-deploy \
    --label-selector="${LABEL_SELECTOR}" \
    --image="us-docker.pkg.dev/sentryio/snuba-mr/image:${IMAGE_TAG}" \
    --wait-timeout-mins="${ARGOCD_WAIT_TIMEOUT_MINS:?}" \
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
    --container-name="uptime-results-consumer" \
    --container-name="api" \
  || exit
  ## An empty selector fails in ARGOCD_ONLY.
  if [ "${DEPLOY_CRONJOBS:?}" = "true" ]; then
    k8s-deploy \
      --label-selector="${LABEL_SELECTOR}" \
      --image="us-docker.pkg.dev/sentryio/snuba-mr/image:${IMAGE_TAG}" \
      --wait-timeout-mins=10 \
      --type="cronjob" \
      --container-name="optimize" \
      --container-name="cleanup"
  fi
  exit
fi

/devinfra/scripts/get-cluster-credentials \
&& k8s-deploy \
  --label-selector="${LABEL_SELECTOR}" \
  --image="us-docker.pkg.dev/sentryio/snuba-mr/image:${IMAGE_TAG}" \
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
  --container-name="uptime-results-consumer" \
&& k8s-deploy \
  --label-selector="${LABEL_SELECTOR}" \
  --image="us-docker.pkg.dev/sentryio/snuba-mr/image:${IMAGE_TAG}" \
  --type="cronjob" \
  --container-name="optimize" \
  --container-name="cleanup" \
&& k8s-deploy \
  --label-selector="${LABEL_SELECTOR}" \
  --image="us-docker.pkg.dev/sentryio/snuba-mr/image:${IMAGE_TAG}" \
  --type="rollout" \
  --container-name="api"
