import React, { useEffect, useState } from "react";
import Client from "SnubaAdmin/api_client";
import { Button } from "@sentry/scraps/button";
import { Flex } from "@sentry/scraps/layout";
import { TextArea } from "@sentry/scraps/textarea";
import { Table } from "SnubaAdmin/table";
import { COLORS } from "SnubaAdmin/theme";
import {
  MigrationData,
  MigrationGroupResult,
  GroupOptions,
  RunMigrationRequest,
  Action,
} from "SnubaAdmin/clickhouse_migrations/types";
import { CustomSelect, getParamFromStorage } from "SnubaAdmin/select";

function ClickhouseMigrations(props: { api: Client }) {
  const [allGroups, setAllGroups] = useState<GroupOptions>({});
  const [groupsError, setGroupsError] = useState<string | null>(null);
  const [migrationGroup, setMigrationGroup] =
    useState<MigrationGroupResult | null>(null);
  const [migrationId, setMigrationId] = useState<string | null>(null);
  const [SQLText, setSQLText] = useState<string | null>(null);

  const [header, setHeader] = useState<string | null>(null);
  const [show_action, setShowAction] = useState<boolean | null>(false);

  const dry_run_header = "Dry run SQL output"
  const real_run_header = "Run log output"

  const [forwards_dry_run, setFowardsDryRun] = useState<string | null>(null);
  const [backwards_dry_run, setBackwardsDryRun] = useState<string | null>(null);

  useEffect(() => {
    props.api.getAllMigrationGroups().then((res) => {
      let options: GroupOptions = {};
      res.sort().forEach(
        (group: MigrationGroupResult) => (options[group.group] = group)
      );
      setAllGroups(options);
      setGroupsError(null);
    }).catch((err: Error) => setGroupsError(err.message));
  }, []);

  function clearBtnState() {
    setBackwardsDryRun(() => null)
    setFowardsDryRun(() => null)
    setSQLText(() => null);
  }

  function selectGroup(groupName: string) {
    const migrationGroup: MigrationGroupResult = allGroups[groupName];
    setMigrationGroup(() => migrationGroup);
    clearBtnState()
    setMigrationId(() => null);
    setShowAction(()=> false)
    refreshStatus(migrationGroup.group);
  }

  function selectMigration(migrationId: string) {
    setMigrationId(() => migrationId);
    clearBtnState()
    setShowAction(()=> false)
  }

  function selectForwards(dry_run_sql: string) {
    setBackwardsDryRun(() => null)
    setFowardsDryRun(() => dry_run_sql)
  }

  function selectBackwards(dry_run_sql: string) {
    setFowardsDryRun(() => null)
    setBackwardsDryRun(() => dry_run_sql)
  }

  function execute(action: Action) {
    let force = false;
    const data = migrationGroup?.migration_ids.find(
      (m) => m.migration_id == migrationId
    );
    if (action == Action.Run && !forwards_dry_run) {
      return alert("Please run a forwards dry run first")
    }
    if (action == Action.Reverse && !backwards_dry_run) {

      return alert("Please run a backwards dry run first: ")
    }
    if (data?.blocking) {
      if (
        window.confirm(
          `Migration ${migrationId} is blocking, are you sure you want to execute?`
        )
      ) {
        force = true;
      }
    }
    if (data?.status !== "not_started" && action === Action.Reverse) {
      if (
        window.confirm(
          `Migration ${migrationId} is ${data?.status}, are you sure you want to reverse?`
        )
      ) {
        force = true;
      }
    }
    executeRealRun(action, force);
  }

  function executeRun(action: Action, dry_run: boolean, force: boolean,
    cb?: (stdout: string, err?: string) => void ) {
    let req = {
      action: action,
      migration_id: migrationId,
      group: migrationGroup?.group,
      dry_run: dry_run,
      force: force,
    };
    props.api
      .runMigration(req as RunMigrationRequest)
      .then((res) => {
        if (action == Action.Run && dry_run) {
          selectForwards(res.stdout)
        }
        if (action == Action.Reverse && dry_run) {
          selectBackwards(res.stdout)
        }
        setSQLText(() => res.stdout);
        if (cb) {
          cb(res.stdout)
        }
      })
      .catch((err) => {
        console.error(err);
        setSQLText(() => JSON.stringify(err));
        if (cb) {
          cb("", JSON.stringify(err))
        }
      });
  }

  function executeDryRun(action: Action) {
    setHeader(()=> dry_run_header)
    executeRun(action, true, false)
    setShowAction(()=> true)
  }

  function executeRealRun(action: Action, force: boolean) {
    clearBtnState()
    setHeader(()=> real_run_header)
    executeRun(action, false, force, (stdout: string, err?: string) => {
      if (stdout.indexOf("migration.completed") > -1) {
        alert(`Migration ${migrationId} ${action} completed successfully`)
      } else {
        alert(`Migration ${migrationId} ${action} didn't complete.` +
              `See run log output. \n\n ${err||""} \n ${stdout}`)
      }
      if (migrationGroup){
        refreshStatus(migrationGroup.group)
      }
    })

    if (migrationGroup){
      refreshStatus(migrationGroup.group)
    }
  }


  function refreshStatus(group: string) {
    props.api.getAllMigrationGroups().then((res) => {
      let options: GroupOptions = {};
      res.sort().forEach(
        (group: MigrationGroupResult) => (options[group.group] = group)
      );
      setAllGroups(options);
      setMigrationGroup(options[group]);
      setGroupsError(null);
    }).catch((err: Error) => setGroupsError(err.message));
  }

  function rowData() {
    if (migrationGroup) {
      let data: any = [];
      allGroups[migrationGroup.group].migration_ids.forEach((migration) => {
        data.push([
          migration.migration_id,
          migration.status,
          migration.blocking.toString(),
        ]);
      });
      return data;
    }
    return null;
  }

  function renderMigrationIds() {
    return (
      <CustomSelect
        disabled={migrationGroup === null}
        value={migrationId || ""}
        onChange={selectMigration}
        name="Migration ID"
        options={
          migrationGroup
            ? allGroups[migrationGroup.group].migration_ids.map((m: MigrationData) => ({
              value: m.migration_id,
              label: `${m.migration_id} - ${m.status}`,
            }))
            : []
        }
      />
    );
  }

  function renderActions() {
    if (!(migrationGroup && migrationId) || !show_action) {
      return null;
    }
    const data = migrationGroup?.migration_ids.find(
      (m) => m.migration_id == migrationId
    );

    return (
      <div>
        {forwards_dry_run && (
          <Button
            key="run"
            id="run"
            variant="danger"
            disabled={!data?.can_run}
            tooltipProps={{ title: !data?.can_run ? data?.run_reason : undefined }}
            onClick={() => execute(Action.Run)}
          >
            Execute run
          </Button>
        )}
        {backwards_dry_run && (
          <Button
            key="reverse"
            id="reverse"
            variant="danger"
            disabled={!data?.can_reverse}
            tooltipProps={{ title: !data?.can_reverse ? data?.reverse_reason : undefined }}
            onClick={() => execute(Action.Reverse)}
          >
            Execute reverse
          </Button>
        )}
        <div>
          {!data?.can_reverse && data?.reverse_reason && backwards_dry_run && (
            <p style={textStyle}>
              ❌ <strong>You cannot reverse this migration: </strong>
              {data?.reverse_reason}
            </p>
          )}
          {!data?.can_run && data?.run_reason && forwards_dry_run && (
            <p style={textStyle}>
              ❌ <strong>You cannot run this migration: </strong>
              {data?.run_reason}
            </p>
          )}
        </div>
      </div>
    );
  }

  return (
    <div style={{ display: "flex", gap: 24, alignItems: "flex-start" }}>
      <form style={{ flex: 1, minWidth: 0 }}>
        <div>
          <h4>Execute a migration</h4>
          {groupsError && (
            <p style={{ ...textStyle, color: COLORS.ERROR }} role="alert">
              ❌ {groupsError}
            </p>
          )}
          <p style={textStyle}>
            Attempt to run or reverse a migration for one of the migration
            groups you have access to
          </p>
          <CustomSelect
            value={migrationGroup?.group || ""}
            onChange={selectGroup}
            name="Migration Group"
            options={Object.keys(allGroups).map((name: string) => (name))}
          />
        </div>

        <div>
          {renderMigrationIds()}
          {migrationGroup && migrationId && (
            <Flex gap="md" style={{ marginTop: 12 }}>
              {/* The dry run you last ran is the one Execute acts on. */}
              <Button
                variant={forwards_dry_run ? "primary" : "secondary"}
                onClick={() => executeDryRun(Action.Run)}
              >
                DRY RUN forwards
              </Button>
              <Button
                variant={backwards_dry_run ? "primary" : "secondary"}
                onClick={() => executeDryRun(Action.Reverse)}
              >
                DRY RUN backwards
              </Button>
            </Flex>
          )}
        </div>
        <p>
        Before executing a migration, do a dry run first. This will generate the raw SQL for running a migration (forwards) or reversing (backwards) a migration so that you can verify it's contents.
        </p>

        {migrationGroup && migrationId && SQLText && (
          <div style={sqlBox}>
            <p style={textStyle}>
              {header}
            </p>
            <TextArea monospace readOnly rows={8} value={SQLText} style={{ marginTop: 10 }} />
          </div>
        )}
        <div style={actionsStyle}>{renderActions()}</div>
      </form>
      {/* As wide as its content, up to half the page. */}
      <div style={{ maxWidth: "50%" }}>
        {migrationGroup && (
          <Table
            headerData={["Migration ID", "Status", "Blocking"]}
            rowData={rowData()}
          />
        )}
      </div>
    </div>
  );
}

export default ClickhouseMigrations;

const sqlBox = {
  width: "90%",
  height: "300px",
};

const actionsStyle = {
  margin: "10px 0px",
  width: "100%",
  padding: "10px 0px",
};

const textStyle = {
  fontSize: 14,
};

const dropDownStyle = {
  padding: "2px 5px",
  marginBottom: "4px",
  marginRight: "10px",
};


