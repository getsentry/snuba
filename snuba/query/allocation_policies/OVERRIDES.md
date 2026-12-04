# Configuring allocation policies

Which allocation policies run on a resource, and their settings, are set only in
the `allocation_policies` sentry-option, managed centrally in
**sentry-options-automator**. Policies do not read `configurable_component_overrides`.

Each resource (a storage key, or `EAP` for the RPC routing strategies) maps to a
list of blocks. A block applies when, for every `match` key, the query's tenant id
is one of the listed values (`match: {}` always applies). Blocks apply in order:
`remove` drops policies by name, then `policies` adds or replaces them by name.
An absent or empty result falls back to a `PassthroughPolicy`.

```yaml
allocation_policies:
  errors:
    - match: {}
      thresholds:
        reject: {cluster_load: 90, concurrent_queries: 100}
      policies:
        - name: ConcurrentQueriesPerOrgPolicy
          enforce: pardon
          limit: 25
          max_threads: 16
    - match:
        organization_id: [123]
      policies:
        - name: ConcurrentQueriesPerOrgPolicy
          enforce: always
          limit: 50
          max_threads: 16
    - match:
        referrer: [api.foo]
      remove: [ConcurrentQueriesPerOrgPolicy]
```

## Policy settings

Every key on a policy item other than `name` is passed to the policy's constructor.
Unknown keys are ignored.

- `limit` — usage allowed per key (bytes for `BytesScanned*`, running queries for
  `ConcurrentQueries*`).
- `enforce` — `always` (default), `pardon` (a rejection runs anyway while cluster
  load is under `thresholds.reject`), or `never` (record usage, never reject).
- `max_threads` — ClickHouse threads granted when the query runs (default 10).
- `time_window_minutes`, `timeout_penalty` — `BytesScanned*` only.

Block-level `thresholds` (`reject` and `downsample`, keyed by `LoadInfo` field) are
copied onto every policy in the block.

## Routing strategy config overrides

Routing strategies are still `ConfigurableComponent`s and read config values from
the `configurable_component_overrides` option, a flat `{key: number}` map:

```
{resource}.{ClassName}.{config}
{resource}.{ClassName}.{config}|{param}:{value}|...   # parameterized config
```

- **resource** — the resource the component is attached to, `eap_items` for routing strategies.
- **ClassName** — the concrete class, e.g. `OutcomesBasedRoutingStrategy`.
- **config** — a `Configuration` from the component's config definitions.
- **params** — for a parameterized config, its declared `param_types` appended as a
  sorted, `|`-delimited `param:value` suffix, e.g. `|organization_id:123`.

The lookup is an exact match on this key, or the code default when it is absent.
The value is cast to the config's declared `int`/`float` type on read.
