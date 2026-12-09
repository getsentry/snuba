# Configuring allocation policies

Allocation policies are configured through **sentry-options**, managed in
**sentry-options-automator**. Two options are involved:

| Option | What it sets |
| --- | --- |
| `allocation_policies` | Which policies run for a resource, their settings, `max_threads`, and load thresholds. |
| `configurable_component_overrides` | Config values for routing strategies. The concurrent-queries and bytes-scanned policies read nothing from it. |

## `allocation_policies`

The option maps a resource to a list of blocks. The resource is the storage key
for SnQL queries (`errors`, `transactions`, ...) and `EAP` for RPC queries.

```yaml
allocation_policies:
  errors:
    - match: {}
      max_threads: 16
      thresholds:
        reject: {cluster_load: 80, concurrent_queries: 200}
      policies:
        - name: ConcurrentQueriesPerOrgPolicy
          enforce: pardon
          limit: 25
        - name: BytesScannedPerOrgRefPolicy
          limit: 4000000000000
          time_window_minutes: 10
    - match:
        organization_id: [123]
      max_threads: 4
      policies:
        - name: ConcurrentQueriesPerOrgPolicy
          limit: 50
    - match:
        referrer: [api.foo]
      remove: [ConcurrentQueriesPerOrgPolicy]
```

### Blocks

A block applies when every key in `match` matches the query's tenant ids.
`match: {}` always applies.

- `match` keys are `organization_id`, `project_id` and `referrer`. Each takes a
  list, and the query's value must be one of the listed values.
- A query that lacks a tenant id named in `match` does not match.

Blocks that apply are processed in file order:

1. `remove` drops policies by name.
2. `policies` adds policies, or replaces a policy of the same name. The whole
   entry is replaced, not merged with the earlier one.

If no policy is left, the resource gets a `PassthroughPolicy`, which allows
every query. A policy name that does not exist is skipped with a warning.

### `max_threads`

`max_threads` is the ClickHouse `max_threads` for queries the block applies to.
It belongs to the block, not to a policy.

- The last block that applies and sets `max_threads` wins.
- The default is 10.
- A block can set `max_threads` without any `policies`.
- A SnQL query that reads several storages gets the lowest value among them.
- For EAP, a routing strategy's `organization_max_threads_override` replaces it.

### Policies

Each entry in `policies` needs a `name`. The other keys are passed to the
policy's constructor.

| Policy | Rejects when | Settings (default) |
| --- | --- | --- |
| `ConcurrentQueriesPerOrgPolicy`, `ConcurrentQueriesPerRefPolicy`, `ConcurrentQueriesPerOrgRefPolicy` | more than `limit` queries are running for the key | `limit` (22), `enforce` (`always`) |
| `BytesScannedPerOrgPolicy`, `BytesScannedPerRefPolicy`, `BytesScannedPerOrgRefPolicy` | the key scanned `limit` bytes within `time_window_minutes` | `limit` (4 TB), `enforce` (`always`), `time_window_minutes` (10), `timeout_penalty` (0.008) |

The key is the organization, the referrer, or both, as the class name says.
Cross-org queries are never counted or rejected.

`enforce` takes one of:

- `always`: a rejection stops the query.
- `pardon`: a rejection stops the query only when the cluster is over
  `thresholds.reject`.
- `never`: the policy runs and reports, but never stops a query.

### `thresholds`

`thresholds` is set on a block and applies to every policy in that block. Each
group maps `cluster_load` and `concurrent_queries` to a ceiling. The cluster is
over a group when any listed value is above its ceiling, or is unknown.

- `reject`: a policy with `enforce: pardon` lets a rejected query run while the
  cluster is not over these ceilings. With no load info the rejection stands.
  SnQL queries only have load info when
  `storage_routing.enable_get_cluster_loadinfo` is on.
- `downsample`: EAP only. When the cluster is over these ceilings, a query that
  allows downsampling is marked as downsampled. It moves one tier coarser only
  when `storage_routing.enable_allocation_policy_downsample` is on.

## `configurable_component_overrides`

This option is a flat `{key: number}` map. Routing strategies read their config
values from it. When a key is absent, the default in code applies.

The concurrent-queries and bytes-scanned policies take all their settings from
`allocation_policies`. `PassthroughPolicy` still reads `is_enforced` and
`is_pardonable` from this option, but it never rejects, so they have no effect.

```
{resource}.{ClassName}.{config}
{resource}.{ClassName}.{config}|{param}:{value}|...
```

- **resource**: the resource the component is attached to. Routing strategies
  use `eap_items` here, not `EAP`.
- **ClassName**: the concrete class, such as `OutcomesBasedRoutingStrategy`.
- **config**: a config the class declares in `_additional_config_definitions`,
  or one its base class declares.
- **params**: for a config that declares `param_types`, every param as
  `param:value`, sorted by name and joined with `|`.

```yaml
configurable_component_overrides:
  eap_items.OutcomesBasedRoutingStrategy.max_items_before_downsampling|organization_id:123: 5000000
  eap_items.OutcomesBasedRoutingStrategy.organization_max_threads_override|organization_id:123: 4
  eap_items.OutcomesFlexTimeRoutingStrategy.max_items_to_query: 50000000
```

The lookup is an exact match on the key. Values are numbers, and are cast to the
config's declared `int` or `float` type when read.
