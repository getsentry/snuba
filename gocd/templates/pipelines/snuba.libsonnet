local getsentry = import 'github.com/getsentry/gocd-jsonnet/libs/getsentry.libsonnet';
local gocdtasks = import 'github.com/getsentry/gocd-jsonnet/libs/gocd-tasks.libsonnet';

// The return value of this function is the body of a GoCD pipeline.
// More information on gocd-flavor YAML this is producing can be found here:
// - https://github.com/tomzo/gocd-yaml-config-plugin#pipeline
// - https://www.notion.so/sentry/GoCD-New-Service-Quickstart-6d8db7a6964049b3b0e78b8a4b52e25d

local migrate_stage(stage_name, region) = [
  {
    [stage_name]: {
      fetch_materials: true,
      jobs: {
        migrate: {
          timeout: 1200,
          elastic_profile_id: 'snuba',
          environment_variables: {
            // Use snuba-admin pod spec for running migrations
            SNUBA_SERVICE_NAME: 'snuba-admin',
          },
          tasks: [
            if getsentry.is_st(region) then
              gocdtasks.script(importstr '../bash/migrate-st.sh')
            else
              gocdtasks.script(importstr '../bash/migrate.sh'),
            {
              plugin: {
                options: gocdtasks.script(importstr '../bash/migrate-reverse.sh'),
                run_if: 'failed',
                configuration: {
                  id: 'script-executor',
                  version: 1,
                },
              },
            },
          ],
        },
      },
    },
  },
];

// Code deploys in these regions commit the image to materialized-ops and wait
// for ArgoCD instead of patching the cluster. Turn on ArgoCD auto-sync for the
// region's snuba app before adding a region here. DEPLOY_CRONJOBS is false
// where no CronJob matches the job's label selector, since ARGOCD_ONLY fails a
// selector that matches nothing.
local argocd_env(region, deploy_cronjobs) =
  if region == 's4s2' then
    {
      ARGOCD_ONLY: 'true',
      ARGOCD_SERVICE: 'snuba',
      DEPLOY_CRONJOBS: if deploy_cronjobs then 'true' else 'false',
    }
  else
    {};

local saas_datadog_monitor_ids = {
  us: '311884335 311884334',
  de: '311884404 311884405',
  s4s2: '314687721 314687720',
  us2: '',
  'customer-1': '314685652 314685651',
  'customer-2': '314685913 314685914',
  'customer-7': '314685866 314685865',
};

// Snuba deploy to ST is blocked till SaaS deploy is healthy
local saas_health_check(region) =
  if region == 'us' || region == 'de' then
    [
      {
        health_check: {
          jobs: {
            health_check: {
              environment_variables: {
                SENTRY_AUTH_TOKEN: '{{SECRET:[devinfra-sentryio][token]}}',
                DATADOG_API_KEY: '{{SECRET:[devinfra][sentry_datadog_api_key]}}',
                DATADOG_APP_KEY: '{{SECRET:[devinfra][sentry_datadog_app_key]}}',
                DATADOG_MONITOR_IDS: saas_datadog_monitor_ids[region],
                LABEL_SELECTOR: 'service=snuba',
                SENTRY_ENVIRONMENT: region,
              },
              elastic_profile_id: 'snuba',
              tasks: [
                gocdtasks.script(importstr '../bash/saas-sentry-health-check.sh'),
                gocdtasks.script(importstr '../bash/saas-sentry-error-check.sh'),
                gocdtasks.script(importstr '../bash/saas-ddog-health-check.sh'),
              ],
            },
          },
        },
      },
    ]
  else
    [];

// Snuba relies on checks to prevent folks from writing migrations and code
// at the same time, this means there is a requirement that folks MUST deploy
// the migration before merge code changes relying on that migration.
// This doesn't hold true for ST deployments today, so temporarily run an
// early migration stage for ST deployments.
local early_migrate(region) =
  if getsentry.is_st(region) then
    migrate_stage('st_migrate', region)
  else
    [];

local deploy_canary_stage(region) =
  if region == 'us' then
    [
      {
        'deploy-canary': {
          fetch_materials: true,
          jobs: {
            'create-sentry-release': {
              environment_variables: {
                SENTRY_ORG: 'sentry',
                SENTRY_PROJECT: 'snuba',
                SENTRY_AUTH_TOKEN: '{{SECRET:[devinfra-sentryio][token]}}',
              },
              timeout: 300,
              elastic_profile_id: 'snuba',
              tasks: [
                gocdtasks.script(importstr '../bash/sentry-release-canary.sh'),
              ],
            },
            'deploy-canary': {
              timeout: 1200,
              elastic_profile_id: 'snuba',
              environment_variables: {
                SENTRY_AUTH_TOKEN: '{{SECRET:[devinfra-sentryio][token]}}',
                DATADOG_API_KEY: '{{SECRET:[devinfra][sentry_datadog_api_key]}}',
                DATADOG_APP_KEY: '{{SECRET:[devinfra][sentry_datadog_app_key]}}',
                DATADOG_MONITOR_IDS: saas_datadog_monitor_ids[region],
                LABEL_SELECTOR: 'service=snuba,is_canary=true',
              } + argocd_env(region, false),
              tasks: [
                gocdtasks.script(importstr '../bash/deploy-py.sh'),
                gocdtasks.script(importstr '../bash/canary-ddog-health-check.sh'),
              ],
            },
          },
        },
      },
    ]
  else if region == 'de' then
    [
      {
        'deploy-canary': {
          fetch_materials: true,
          jobs: {
            'deploy-canary': {
              timeout: 1200,
              elastic_profile_id: 'snuba',
              environment_variables: {
                SENTRY_AUTH_TOKEN: '{{SECRET:[devinfra-sentryio][token]}}',
                DATADOG_API_KEY: '{{SECRET:[devinfra][sentry_datadog_api_key]}}',
                DATADOG_APP_KEY: '{{SECRET:[devinfra][sentry_datadog_app_key]}}',
                DATADOG_MONITOR_IDS: saas_datadog_monitor_ids[region],
                LABEL_SELECTOR: 'service=snuba,is_canary=true',
              } + argocd_env(region, false),
              tasks: [
                gocdtasks.script(importstr '../bash/deploy-py.sh'),
                gocdtasks.script(importstr '../bash/canary-ddog-health-check.sh'),
              ],
            },
          },
        },
      },
    ]
  else
    [];

function(region) {
  environment_variables: {
    SENTRY_REGION: region,
    // Required for checkruns2.
    GITHUB_APP_ID: '{{SECRET:[devinfra-github][app_id]}}',
    GITHUB_APP_PRIVATE_KEY: '{{SECRET:[devinfra-github][private_key]}}',
    GOCD_ACCESS_TOKEN: '{{SECRET:[devinfra][gocd_access_token]}}',
  },
  lock_behavior: 'unlockWhenFinished',
  materials: {
    snuba_repo: {
      git: 'git@github.com:getsentry/snuba.git',
      shallow_clone: false,
      branch: 'master',
      destination: 'snuba',
    },
  },
  stages: [
            {
              checks: {
                jobs: {
                  checks: {
                    elastic_profile_id: 'snuba',
                    environment_variables: {
                      PIPELINE_FIRST_STEP: 'deploy-snuba-s4s2',
                    },
                    tasks: [
                      gocdtasks.script(importstr '../bash/check-github.sh'),
                      gocdtasks.script(importstr '../bash/check-migrations.sh'),
                    ],
                  },
                },
              },
            },

          ] + early_migrate(region) +
          deploy_canary_stage(region) + [

    {
      'deploy-primary': {
        fetch_materials: true,
        jobs: {
          // NOTE: sentry-release-primary relies on the sentry-release-canary
          // script being run first. So any changes here should account for
          // this and update deploy_canary_stage accordingly
          [if region == 'us' then 'create-sentry-release' else null]: {
            environment_variables: {
              SENTRY_ORG: 'sentry',
              SENTRY_PROJECT: 'snuba',
              SENTRY_AUTH_TOKEN: '{{SECRET:[devinfra-sentryio][token]}}',
            },
            timeout: 300,
            elastic_profile_id: 'snuba',
            tasks: [
              gocdtasks.script(importstr '../bash/sentry-release-primary.sh'),
            ],
          },
          'deploy-primary': {
            // Argo Rollout canary steps and analyses take longer than a
            // plain rolling update.
            timeout: 2400,
            elastic_profile_id: 'snuba',
            environment_variables: {
              LABEL_SELECTOR: 'service=snuba',
            } + argocd_env(region, !getsentry.is_st(region)),
            tasks: [
              gocdtasks.script(importstr '../bash/deploy-py.sh'),
            ],
          },
        },
      },
    },

  ] + migrate_stage('migrate', region) + saas_health_check(region),
}
