from __future__ import annotations

from snuba.admin.clickhouse.common import PreDefinedQuery
from snuba.datasets.schemas.tables import TableSchema
from snuba.datasets.storages.factory import get_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.utils.registered_class import RegisteredClass

# The queries below say FROM QUERYLOG_TABLE instead of naming a table. The
# querylog table is querylog_dist on a distributed cluster and querylog_local
# on a single node, and regions differ, so to_json() puts in this region's name.
_TABLE_PLACEHOLDER = "QUERYLOG_TABLE"


def _querylog_table_name() -> str:
    schema = get_storage(StorageKey.QUERYLOG).get_schema()
    assert isinstance(schema, TableSchema)
    return schema.get_table_name()


class QuerylogQuery(PreDefinedQuery, metaclass=RegisteredClass):
    @classmethod
    def config_key(cls) -> str:
        return cls.__name__

    @classmethod
    def to_json(cls) -> dict[str, str]:
        payload = super().to_json()
        payload["sql"] = payload["sql"].replace(_TABLE_PLACEHOLDER, _querylog_table_name())
        return payload


class QueryByID(QuerylogQuery):
    """Find a query by its ID"""

    sql = """
    SELECT {{fields}}
    FROM QUERYLOG_TABLE
    WHERE has(clickhouse_queries.query_id, '{{UUID}}')
    AND timestamp > (now() - 60)
    AND timestamp < toDateTime('{{time}}')

    """


class SQLQueriesForRequestID(QuerylogQuery):
    """Get all the Clickhouse SQL queries for a given request ID"""

    sql = """
    SELECT arrayJoin(clickhouse_queries.sql)
    FROM QUERYLOG_TABLE
    WHERE request_id = '{{UUID}}'
    AND timestamp > (now() - 60)
    AND timestamp < now()
    ORDER BY timestamp ASC
    """


class DurationForReferrerByProject(QuerylogQuery):
    """For a given referrer, show the top 5 projects with the highest cumulative request duration over time. This is used to track changes  in usage by project. If one project appears in the top 5 part way through the timeline, or a project drastically increases part way through the timeline, then that is a signal of abuse by a single customer."""

    sql = """
    SELECT time, projects, c
    FROM (
        SELECT
            toStartOfTenMinutes(timestamp) AS time,
            arrayJoin(projects) as projects,
            sum(duration_ms) AS c
        FROM QUERYLOG_TABLE
        WHERE referrer = '{{referrer}}'
        AND time > (now() - (1 * 3600))
        AND time < now()
        GROUP BY
            projects,
            time
        ORDER BY
            time ASC,
            c DESC
        LIMIT 5 BY time
    )
    ORDER BY projects ASC, time ASC
    """


class BytesScannedForReferrerByProject(QuerylogQuery):
    """For a given referrer, show the top 5 projects with the highest cumulative bytes scanned over time. This is used to track changes in usage by project. If one project appears in the top 5 part way through the timeline, or a project drastically increases part way through the timeline, then that is a signal of abuse by a single customer."""

    sql = """
    SELECT time, projects, c
    FROM (
        SELECT
            toStartOfTenMinutes(timestamp) AS time,
            arrayJoin(projects) as projects,
            sum(arraySum(clickhouse_queries.bytes_scanned)) AS c
        FROM QUERYLOG_TABLE
        WHERE referrer = '{{referrer}}'
        AND time > (now() - ({{duration}}))
        AND time < now()
        GROUP BY
            projects,
            time
        ORDER BY
            time ASC,
            c DESC
        LIMIT 5 BY time
    )
    ORDER BY projects ASC, time ASC
    """


class QueryDurationForReferrerByProject(QuerylogQuery):
    """For a given referrer, show the top 5 projects with the highest cumulative query duration over time. This is used to track changes in usage by project. If one project appears in the top 5 part way through the timeline, or a project drastically increases part way through the timeline, then that is a signal of abuse by a single customer."""

    sql = """
    SELECT time, projects, c
    FROM (
        SELECT
            toStartOfTenMinutes(timestamp) AS time,
            arrayJoin(projects) as projects,
            sum(arraySum(clickhouse_queries.duration_ms)) AS c
        FROM QUERYLOG_TABLE
        WHERE referrer = '{{referrer}}'
        AND time > (now() - ({{duration}}))
        AND time < now()
        GROUP BY
            projects,
            time
        ORDER BY
            time ASC,
            c DESC
        LIMIT 5 BY time
    )
    ORDER BY projects ASC, time ASC
    """


class BeforeAfterBytesScannedComparison(QuerylogQuery):
    """Given a certain time that abuse started on a certain cluster, specify a time range before and after the abuse (recommend 30 minutes). This will show the referrers with the largest change in bytes_scanned."""

    sql = """
    SELECT referrer, before_scanned, after_scanned, (after_scanned - ifNull(before_scanned, 0)) as diff, (diff / if(equals(after_scanned, 0), 1, after_scanned))  * 100 as pct_diff
    FROM
    (
        SELECT referrer, sum(arrayReduce('sum', clickhouse_queries.bytes_scanned)) as after_scanned
        FROM QUERYLOG_TABLE
        WHERE timestamp >= toDateTime('{{after_scanned_duration_start}}')
        AND timestamp <= toDateTime('{{after_scanned_duration_end}}')
        AND dataset IN ('{{dataset}}')
        GROUP BY referrer
    ) `after` LEFT OUTER JOIN
    (
        SELECT referrer, sum(arrayReduce('sum', clickhouse_queries.bytes_scanned)) as before_scanned
        FROM QUERYLOG_TABLE
        WHERE timestamp >= toDateTime('{{before_scanned_duration_start}}')
        AND timestamp <= toDateTime('{{before_scanned_duration_end}}')
        AND dataset IN ('{{dataset}}')
        GROUP BY referrer
    ) `before` USING referrer
    ORDER BY pct_diff DESC
    LIMIT 10
    """


class TopBytesScannedByOrg(QuerylogQuery):
    """Top 10 org/project-set pairs by bytes scanned in a date range; an org repeats per distinct project set."""

    sql = """
    SELECT
        organization,
        arrayStringConcat(groupUniqArray(projects), ', '),
        formatReadableSize(
           sum(arraySum(clickhouse_queries.bytes_scanned)) AS total_bytes
         ) AS bytes_scanned
    FROM QUERYLOG_TABLE
    WHERE toDateTime('{{start_timestamp}}', 'Universal') <= timestamp
      AND timestamp <= toDateTime('{{end_timestamp}}', 'Universal')
    GROUP BY organization, projects
    ORDER BY total_bytes DESC
    LIMIT 10
    """


class BeforeAfterDurationComparison(QuerylogQuery):
    """Given a certain time that abuse started on a certain cluster, specify a time range before and after the abuse (recommend 30 minutes). This will show the referrers with the largest change in duration."""

    sql = """
    SELECT referrer, before_duration, after_duration, (after_duration - ifNull(before_duration, 0)) as diff, (diff / if(equals(after_duration, 0), 1, after_duration))  * 100 as pct_diff
    FROM
    (
        SELECT referrer, sum(arrayReduce('sum', clickhouse_queries.duration_ms)) as after_duration
        FROM QUERYLOG_TABLE
        WHERE timestamp >= toDateTime('{{after_duration_start}}')
        AND timestamp <= toDateTime('{{after_duration_end}}')
        AND dataset IN ('{{dataset}}')
        GROUP BY referrer
    ) `after` LEFT OUTER JOIN
    (
        SELECT referrer, sum(arrayReduce('sum', clickhouse_queries.duration_ms)) as before_duration
        FROM QUERYLOG_TABLE
        WHERE timestamp >= toDateTime('{{before_duartion_start}}')
        AND timestamp <= toDateTime('{{before_duartion_end}}')
        AND dataset IN ('{{dataset}}')
        GROUP BY referrer
    ) `before` USING referrer
    ORDER BY pct_diff DESC
    LIMIT 10
    """


class TopNReferrerBytotalByteScannedPercentage(QuerylogQuery):
    """Specify a time period and N. Get the top N referrers with the highest percentage of all bytes scanned."""

    # The total is a subquery in the SELECT list, not WITH (SELECT ...) AS name:
    # the admin's SELECT check (sql_metadata) can't parse that ClickHouse form.
    sql = """
    SELECT
        referrer,
        sum(arrayReduce('sum', clickhouse_queries.bytes_scanned)) AS bytes_scanned,
        (
            SELECT sum(arrayReduce('sum', clickhouse_queries.bytes_scanned))
            FROM QUERYLOG_TABLE
            WHERE (timestamp > ({{from}})) AND (timestamp < {{to}})
            AND dataset IN ('{{dataset}}')
        ) AS all_bytes_scanned,
        round((bytes_scanned / all_bytes_scanned) * 100, 3) AS pct
    FROM QUERYLOG_TABLE
    WHERE (timestamp > ({{from}})) AND (timestamp < {{to}})
    AND dataset IN ('{{dataset}}')
    GROUP BY referrer
    ORDER BY bytes_scanned DESC
    LIMIT {{n}}
    """


class ChangeInTotalByteScannedPercentage(QuerylogQuery):
    """Specify a 2 time periods and an org ID. Get the change in percentage of all bytes scanned that org used between those time periods."""

    # One pass with sumIf, not WITH (SELECT ...) AS name subqueries: the admin's
    # SELECT check (sql_metadata) can't parse that form, and a SELECT without a
    # FROM reads system.one, which the table allowlist rejects.
    sql = """
    SELECT
        sumIf(
            arrayReduce('sum', clickhouse_queries.bytes_scanned),
            organization = {{org}} AND timestamp > ({{t0}}) AND timestamp < {{t0}} + {{delta_t}}
        ) AS bytes_scanned_p0,
        sumIf(
            arrayReduce('sum', clickhouse_queries.bytes_scanned),
            timestamp > ({{t0}}) AND timestamp < {{t0}} + {{delta_t}}
        ) AS all_bytes_scanned_p0,
        round(bytes_scanned_p0 / all_bytes_scanned_p0 * 100, 4) AS pct_bytes_scanned_p0,
        sumIf(
            arrayReduce('sum', clickhouse_queries.bytes_scanned),
            organization = {{org}} AND timestamp > ({{t1}}) AND timestamp < {{t1}} + {{delta_t}}
        ) AS bytes_scanned_p1,
        sumIf(
            arrayReduce('sum', clickhouse_queries.bytes_scanned),
            timestamp > ({{t1}}) AND timestamp < {{t1}} + {{delta_t}}
        ) AS all_bytes_scanned_p1,
        round(bytes_scanned_p1 / all_bytes_scanned_p1 * 100, 4) AS pct_bytes_scanned_p1,
        round(pct_bytes_scanned_p1 - pct_bytes_scanned_p0, 4) AS delta_pct
    FROM QUERYLOG_TABLE
    WHERE dataset IN ('{{dataset}}')
    AND (
        (timestamp > ({{t0}}) AND timestamp < {{t0}} + {{delta_t}})
        OR (timestamp > ({{t1}}) AND timestamp < {{t1}} + {{delta_t}})
    )
    """


class DurationForReferrerByOrganizations(QuerylogQuery):
    """For a given referrer, show the top organizations with the highest cumulative request duration over time."""

    sql = """
    SELECT time, organization, c
    FROM (
        SELECT
            toStartOfTenMinutes(timestamp) AS time,
            sum(duration_ms) AS c,
            organization
        FROM QUERYLOG_TABLE
        WHERE referrer = '{{referrer}}'
        AND time > (now() - ({{duration}}))
        AND time < now()
        GROUP BY
            organization,
            time
        ORDER BY
            time ASC,
            c DESC
        LIMIT 5 BY time
    )
    ORDER BY c DESC
    """


class BytesScannedForReferrerByOrganization(QuerylogQuery):
    """For a given referrer, show the top organizations with the highest cumulative bytes scanned over time. Duration is how many seconds ago to begin."""

    sql = """
    SELECT time, organization, c
    FROM (
        SELECT
            toStartOfTenMinutes(timestamp) AS time,
            sum(arraySum(clickhouse_queries.bytes_scanned)) AS c,
            organization
        FROM QUERYLOG_TABLE
        WHERE referrer = '{{referrer}}'
        AND time > (now() - ({{duration}}))
        AND time < now()
        GROUP BY
            organization,
            time
        ORDER BY
            time ASC,
            c DESC
        LIMIT 5 BY time
    )
    ORDER BY c DESC
    """


class MostThrottledOrgs(QuerylogQuery):
    """Orgs with the highest ratios of throttled queries. This isn't perfect, it just shows how many queries an Allocation Policy has set to
    not 10 max threads (ie throttled to 1 thread) for some reason. How many threads ClickHouse would've run the query with given max 10 threads is still unknown.
    """

    sql = """
    SELECT organization, throttled_queries, total_queries, divide(throttled_queries, total_queries) as ratio
    FROM
    (
        SELECT organization, count(*) as throttled_queries
        FROM QUERYLOG_TABLE
        WHERE
            timestamp > (now() - {{duration}})
            AND JSONExtractRaw(JSONExtractRaw(arrayJoin(clickhouse_queries.stats), 'quota_allowance'), 'explanation') != '{}'
            AND JSONExtractInt(JSONExtractRaw(arrayJoin(clickhouse_queries.stats), 'quota_allowance'), 'max_threads') != 10
            AND timestamp < now()
        GROUP BY organization
    )
    AS throttled_orgs
    INNER JOIN
    (
        SELECT organization, count(*) as total_queries
        FROM QUERYLOG_TABLE
        WHERE
            timestamp > (now() - {{duration}})
            AND arrayJoin(clickhouse_queries.query_id) != 'bad_id_xyz'
            AND timestamp < now()
        GROUP BY organization
    ) AS queries_by_org
    ON throttled_orgs.organization = queries_by_org.organization
    ORDER BY ratio desc
    LIMIT 20
    """


class OrgQueryDurationQuantiles(QuerylogQuery):
    """Returns count, p50, p75, p90, p99 of all queries per Organization over a certain period of time, sorted by descending p99"""

    sql = """
    SELECT
        organization,
        sum(c) as total_queries,
        quantile(0.50)(duration_ms) as p50,
        quantile(0.75)(duration_ms) as p75,
        quantile(0.9)(duration_ms) as p90,
        quantile(0.99)(duration_ms) as p99
    FROM
    (
        SELECT organization, count(*) as c, arrayJoin(clickhouse_queries.duration_ms) as duration_ms
        FROM QUERYLOG_TABLE
        WHERE
            timestamp < now()
            AND arrayJoin(clickhouse_queries.query_id) != 'bad_id_xyz'
            AND timestamp > (now() - {{duration}})
        GROUP BY organization, duration_ms
    )
    GROUP BY organization
    ORDER BY p99 DESC
    LIMIT 20
"""


class TotalBytesScannedByReferrerAndProject(QuerylogQuery):
    """
    Returns the list of top 10 projects causing the most bytes scanned for a specific referrer for a given time window.
    """

    sql = """
    SELECT
        arrayJoin(projects) as projects,
        formatReadableSize(sum(arraySum(clickhouse_queries.bytes_scanned)) AS total_bytes) AS bytes_scanned
    FROM QUERYLOG_TABLE
    WHERE referrer = '{{referrer}}'
    AND timestamp > (now() - ({{duration}}))
    AND timestamp < now()
    GROUP BY
        projects
    ORDER BY
       total_bytes DESC
    LIMIT 10
"""


class StoragesAndPoliciesOfRejectedQueries(QuerylogQuery):
    """
    Returns the storage(s) and polic(ies) of rejected queries, so we know which CapMan threshold to increase
    """

    sql = """
        SELECT
        JSON_QUERY(arrayJoin(clickhouse_queries.stats), '$.quota_allowance.summary.rejection_storage_key')
            AS rejection_storage,
        JSON_QUERY(arrayJoin(clickhouse_queries.stats), '$.quota_allowance.summary.rejected_by.policy')
            AS rejection_policy,
        referrer,
        projects,
        COUNT(*) AS count
        FROM QUERYLOG_TABLE
        WHERE toDateTime('{{start_timestamp}}', 'Universal') <= timestamp
        AND timestamp <= toDateTime('{{end_timestamp}}', 'Universal')
        AND organization={{org_id}}
        AND JSON_QUERY(arrayJoin(clickhouse_queries.stats), '$.quota_allowance.summary.is_rejected') = '[true]'
        GROUP BY rejection_policy, rejection_storage, referrer, projects
        ORDER BY count DESC
    """


class StoragesAndPoliciesOfThrottledQueries(QuerylogQuery):
    """
    Returns the storage(s) and polic(ies) of throttled queries, so we know which CapMan threshold to increase
    """

    sql = """
        SELECT
        JSON_QUERY(arrayJoin(clickhouse_queries.stats), '$.quota_allowance.summary.throttle_storage_key')
            AS throttle_storage,
        JSON_QUERY(arrayJoin(clickhouse_queries.stats), '$.quota_allowance.summary.throttled_by.policy')
            AS throttle_policy,
        referrer,
        projects,
        COUNT(*) AS count
        FROM QUERYLOG_TABLE
        WHERE toDateTime('{{start_timestamp}}', 'Universal') <= timestamp
        AND timestamp <= toDateTime('{{end_timestamp}}', 'Universal')
        AND organization={{org_id}}
        AND JSON_QUERY(arrayJoin(clickhouse_queries.stats), '$.quota_allowance.summary.is_throttled') = '[true]'
        GROUP BY throttle_policy, throttle_storage, referrer, projects
        ORDER BY count DESC
    """
