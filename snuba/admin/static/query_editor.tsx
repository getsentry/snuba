import React, { useEffect, useRef, useState, ReactElement } from "react";
import { TextArea } from "@sentry/scraps/textarea";
import { createPortal } from "react-dom";

import { IconClose } from "@sentry/icons/close";
import { Button } from "@sentry/scraps/button";
import { Input } from "@sentry/scraps/input";
import { Flex, Stack } from "@sentry/scraps/layout";
import { SegmentedControl } from "@sentry/scraps/segmentedControl";
import { Select } from "@sentry/scraps/select";
import { Text } from "@sentry/scraps/text";
import { Tooltip } from "@sentry/scraps/tooltip";
import { SQLEditor } from "SnubaAdmin/common/components/sql_editor";
import NumberField from "SnubaAdmin/utils/number_field";
import { COLORS } from "SnubaAdmin/theme";
import { CustomSelect } from "SnubaAdmin/select";
import { splitHash } from "SnubaAdmin/clickhouse_queries/prefill";

type PredefinedQuery = {
  name: string;
  sql: string;
  description: string;
};

type EnumOption = {
  value: string;
  label: string;
};

type QueryParamValues = {
  [key: string]: string;
};

type TimeRangeMode = "relative" | "absolute";
type RelativeTimeUnit = "MINUTE" | "HOUR" | "DAY";

const START_TIME_PARAM = "{{start_time}}";
const END_TIME_PARAM = "{{end_time}}";
const CATEGORY_PARAM = "{{category}}";
const OUTCOME_PARAM = "{{outcome}}";
const ORG_ID_PARAM = "{{org_id}}";
const PROJECT_ID_PARAM = "{{project_id}}";
const LIMIT_PARAM = "{{limit}}";

const DEFAULT_PARAM_VALUES: QueryParamValues = {
  [LIMIT_PARAM]: "100",
};

const NUMERIC_PARAMS = new Set([
  ORG_ID_PARAM,
  PROJECT_ID_PARAM,
  LIMIT_PARAM,
]);

/** @private */
export function formatAbsoluteDateTime(value: Date | null): string {
  if (!value || Number.isNaN(value.getTime())) {
    return "";
  }

  return `toDateTime('${value.toISOString().slice(0, 19).replace("T", " ")}', 'UTC')`;
}

function getRelativeStart(
  end: Date,
  amount: number,
  unit: RelativeTimeUnit
): Date {
  const millisecondsByUnit = {
    MINUTE: 60 * 1000,
    HOUR: 60 * 60 * 1000,
    DAY: 24 * 60 * 60 * 1000,
  };
  return new Date(end.getTime() - amount * millisecondsByUnit[unit]);
}

// The value for a datetime-local input, in local time like the input shows.
function toDateTimeLocal(value: Date | null): string {
  if (!value || Number.isNaN(value.getTime())) {
    return "";
  }
  const local = new Date(value.getTime() - value.getTimezoneOffset() * 60000);
  return local.toISOString().slice(0, 16);
}

function fromDateTimeLocal(value: string): Date | null {
  return value ? new Date(value) : null;
}

/**
 * A date and time shown as "YYYY-MM-DD HH:mm" in local time, like the Mantine
 * picker this replaced. Clicking it (or Enter/Space) opens the browser's
 * calendar, and × clears it.
 */
function DateTimeField(props: {
  label: string;
  value: Date | null;
  onChange: (value: Date | null) => void;
  invalid: boolean;
}) {
  const pickerRef = useRef<HTMLInputElement>(null);
  const local = toDateTimeLocal(props.value);
  // showPicker needs a user gesture and isn't in older browsers or jsdom.
  const openPicker = () => pickerRef.current?.showPicker?.();
  return (
    <Flex gap="xs" align="center" style={{ position: "relative" }}>
      <Input
        readOnly
        aria-label={props.label}
        aria-invalid={props.invalid}
        value={local.replace("T", " ")}
        placeholder="Pick date and time"
        style={{ cursor: "pointer" }}
        onClick={openPicker}
        onKeyDown={(evt) => {
          if (evt.key === "Enter" || evt.key === " ") {
            evt.preventDefault();
            openPicker();
          }
        }}
      />
      {/* The native picker, hidden under the field so its calendar opens there. */}
      <input
        ref={pickerRef}
        type="datetime-local"
        tabIndex={-1}
        aria-hidden
        data-testid={`${props.label} picker`}
        value={local}
        onChange={(evt) => props.onChange(fromDateTimeLocal(evt.target.value))}
        style={hiddenPickerStyle}
      />
      <Button
        size="xs"
        variant="transparent"
        aria-label={`Clear ${props.label.toLowerCase()}`}
        icon={<IconClose size="xs" />}
        disabled={props.value === null}
        onClick={() => props.onChange(null)}
      />
    </Flex>
  );
}

// Values are stored as JSON, like the Mantine hook this replaced, so saved
// queries still load.
function useLocalStorageString(key: string): [string, (value: string) => void] {
  const [value, setValue] = useState<string>(() => {
    const stored = localStorage.getItem(key);
    if (stored === null) {
      return "";
    }
    try {
      return String(JSON.parse(stored));
    } catch {
      return stored;
    }
  });
  function setStoredValue(newValue: string) {
    localStorage.setItem(key, JSON.stringify(newValue));
    setValue(newValue);
  }
  return [value, setStoredValue];
}

/** @private */
export function generateQuery(
  queryTemplate: string,
  queryParamValues: QueryParamValues
) {
  let query = queryTemplate;
  Object.keys(queryParamValues).forEach((param) => {
    if (queryParamValues[param]) {
      query = query.split(param).join(queryParamValues[param]);
    }
  });
  return query;
}

/** @private */
export function mergeQueryParamValues(
  newQueryParams: Set<string>,
  oldQueryParamValues: QueryParamValues
) {
  return Array.from(newQueryParams).reduce((o, paramName) => {
    if (paramName in oldQueryParamValues) {
      return { ...o, [paramName]: oldQueryParamValues[paramName] };
    }
    if (paramName in DEFAULT_PARAM_VALUES) {
      return { ...o, [paramName]: DEFAULT_PARAM_VALUES[paramName] };
    }
    return { ...o, [paramName]: "" };
  }, {});
}

function QueryEditor(props: {
  onQueryUpdate: (query: string) => void;
  predefinedQueryOptions?: Array<PredefinedQuery>;
  categoryOptions?: Array<EnumOption>;
  outcomeOptions?: Array<EnumOption>;
  // Replaces the saved query on mount, e.g. when opened from a link.
  initialQuery?: string;
  // Where to put the predefined query picker instead of above the editor.
  // It's null until that element mounts, and the picker waits for it.
  predefinedQuerySlot?: HTMLElement | null;
  // Replaces the query whenever a new object is passed, e.g. to load a past
  // query back in. The replacement is its own undo step.
  replaceQuery?: { sql: string };
}) {
  const [query, setQuery] = useState<string>("");
  const hash = splitHash(window.location.hash).route;

  // Namespace the storage by the hash, which corresponds to the screen
  // Read on the first render rather than in an effect, so the editor starts
  // with the saved query instead of receiving it as an undoable change.
  const [queryTemplate, setQueryTemplate] = useLocalStorageString(
    `${hash}-query-editor-query`
  );

  const [queryParamValues, setQueryParamValues] = useState<QueryParamValues>(
    {}
  );
  const [selectedPredefinedQuery, setSelectedPredefinedQuery] = useState<
    PredefinedQuery | undefined
  >(undefined);
  const [timeRangeMode, setTimeRangeMode] =
    useState<TimeRangeMode>("relative");
  const [relativeTimeAmount, setRelativeTimeAmount] = useState(24);
  const [relativeTimeUnit, setRelativeTimeUnit] =
    useState<RelativeTimeUnit>("HOUR");
  const [absoluteStartTime, setAbsoluteStartTime] = useState<Date | null>(null);
  const [absoluteEndTime, setAbsoluteEndTime] = useState<Date | null>(null);

  useEffect(() => {
    if (props.initialQuery !== undefined) {
      setQueryTemplate(props.initialQuery);
    }
  }, []);

  useEffect(() => {
    if (props.replaceQuery) {
      setSelectedPredefinedQuery(undefined);
      setQueryTemplate(props.replaceQuery.sql);
    }
  }, [props.replaceQuery]);

  const variableRegex = /{{([a-zA-Z0-9_]+)}}/;
  const hasTimeRangeParams =
    queryTemplate.includes(START_TIME_PARAM) &&
    queryTemplate.includes(END_TIME_PARAM);

  useEffect(() => {
    const newQueryParams = new Set(
      queryTemplate.match(
        new RegExp(variableRegex.source, variableRegex.flags + "g")
      )
    );
    setQueryParamValues((oldQueryParamValues) =>
      mergeQueryParamValues(newQueryParams, oldQueryParamValues)
    );
  }, [queryTemplate]);

  useEffect(() => {
    let values = queryParamValues;
    if (hasTimeRangeParams) {
      const hasValidRelativeRange =
        Number.isInteger(relativeTimeAmount) && relativeTimeAmount > 0;
      const hasValidAbsoluteRange =
        absoluteStartTime !== null &&
        absoluteEndTime !== null &&
        absoluteStartTime < absoluteEndTime;
      const hasValidTimeRange =
        timeRangeMode === "relative"
          ? hasValidRelativeRange
          : hasValidAbsoluteRange;

      if (!hasValidTimeRange) {
        setQuery("");
        props.onQueryUpdate("");
        return;
      }

      values = {
        ...values,
        [START_TIME_PARAM]:
          timeRangeMode === "relative"
            ? `now() - INTERVAL ${relativeTimeAmount} ${relativeTimeUnit}`
            : formatAbsoluteDateTime(absoluteStartTime),
        [END_TIME_PARAM]:
          timeRangeMode === "relative"
            ? "now()"
            : formatAbsoluteDateTime(absoluteEndTime),
      };
    }

    const newQuery = generateQuery(queryTemplate, values);
    setQuery(newQuery);
    props.onQueryUpdate(newQuery);
  }, [
    queryTemplate,
    queryParamValues,
    hasTimeRangeParams,
    timeRangeMode,
    relativeTimeAmount,
    relativeTimeUnit,
    absoluteStartTime,
    absoluteEndTime,
  ]);

  function updateQueryParameter(name: string, value: string) {
    setQueryParamValues((queryParams) => ({ ...queryParams, [name]: value }));
  }

  function renderPredefinedQueriesSelectors() {
    return (
      <div style={predefinedQueryStyle}>
        <Text size="md" bold style={{ whiteSpace: "nowrap" }}>
          Predefined query
        </Text>
        <div style={predefinedQuerySelectStyle}>
          <CustomSelect
            value={selectedPredefinedQuery?.name ?? "undefined"}
            onChange={(value) => {
              let selectedPredefinedQuery = props?.predefinedQueryOptions?.find(
                (predefinedQuery) => predefinedQuery.name == value
              );
              setSelectedPredefinedQuery(selectedPredefinedQuery);
              setQueryTemplate(selectedPredefinedQuery?.sql ?? "");
            }}
            name="predefined query"
            options={
              props.predefinedQueryOptions
                ? props.predefinedQueryOptions.map(
                    (predefinedQuery) => predefinedQuery.name
                  )
                : []
            }
          />
        </div>
      </div>
    );
  }

  function changeTimeRangeMode(value: string) {
    const mode = value as TimeRangeMode;
    if (mode === "absolute") {
      const end = new Date();
      setAbsoluteEndTime(end);
      setAbsoluteStartTime(
        getRelativeStart(end, relativeTimeAmount, relativeTimeUnit)
      );
    }
    setTimeRangeMode(mode);
  }

  function renderTimeRangeSetter() {
    if (!hasTimeRangeParams) {
      return null;
    }

    const absoluteRangeError =
      timeRangeMode === "absolute" &&
      absoluteStartTime !== null &&
      absoluteEndTime !== null &&
      absoluteStartTime >= absoluteEndTime
        ? "Start must be before end"
        : undefined;

    return (
      <fieldset style={timeRangeStyle}>
        <Text as="legend" bold style={{ padding: "0 4px" }}>
          Time range
        </Text>
        <Stack gap="lg">
          <SegmentedControl<TimeRangeMode>
            value={timeRangeMode}
            onChange={changeTimeRangeMode}
          >
            <SegmentedControl.Item key="relative">Relative</SegmentedControl.Item>
            <SegmentedControl.Item key="absolute">Absolute</SegmentedControl.Item>
          </SegmentedControl>
          {timeRangeMode === "relative" ? (
            <Flex gap="xl" align="end">
              <label style={fieldStyle}>
                <Text size="md" bold>Look back</Text>
                <NumberField
                  aria-label="Look back amount"
                  min={1}
                  value={relativeTimeAmount ? String(relativeTimeAmount) : ""}
                  onChange={(text) => {
                    const value = Number(text);
                    setRelativeTimeAmount(
                      text !== "" && Number.isInteger(value) ? value : 0
                    );
                  }}
                />
              </label>
              <div style={fieldStyle}>
                <Text size="md" bold>Unit</Text>
                <Select
                  aria-label="Look back unit"
                  value={relativeTimeUnit}
                  onChange={(option) => setRelativeTimeUnit(option.value)}
                  options={[
                    { label: "Minutes", value: "MINUTE" as RelativeTimeUnit },
                    { label: "Hours", value: "HOUR" as RelativeTimeUnit },
                    { label: "Days", value: "DAY" as RelativeTimeUnit },
                  ]}
                />
              </div>
            </Flex>
          ) : (
            <Stack gap="sm">
              <Flex gap="xl" align="start">
                <div style={fieldStyle}>
                  <Text size="md" bold>Start</Text>
                  <DateTimeField
                    label="Start date and time"
                    value={absoluteStartTime}
                    onChange={setAbsoluteStartTime}
                    invalid={!!absoluteRangeError}
                  />
                </div>
                <div style={fieldStyle}>
                  <Text size="md" bold>End</Text>
                  <DateTimeField
                    label="End date and time"
                    value={absoluteEndTime}
                    onChange={setAbsoluteEndTime}
                    invalid={!!absoluteRangeError}
                  />
                </div>
              </Flex>
              {absoluteRangeError && (
                <Text size="md" variant="danger" role="alert">
                  {absoluteRangeError}
                </Text>
              )}
            </Stack>
          )}
        </Stack>
      </fieldset>
    );
  }

  function renderEnumParameter(
    paramName: string,
    label: string,
    options: Array<{ value: string; label: string }>
  ) {
    return (
      <div key={paramName} style={parameterStyle}>
        <Text size="md" bold>{label}</Text>
        <Select
          aria-label={label}
          placeholder={`Select ${label.toLowerCase()}`}
          searchable
          clearable
          options={options}
          value={queryParamValues[paramName] || null}
          onChange={(option) => updateQueryParameter(paramName, option?.value ?? "")}
        />
      </div>
    );
  }

  function renderNumericParameter(paramName: string, label: string) {
    const rawValue = queryParamValues[paramName];
    const numericValue =
      rawValue && Number.isFinite(Number(rawValue)) ? rawValue : "";

    return (
      <label key={paramName} style={{ ...parameterStyle, display: "block" }}>
        <Text size="md" bold>{label}</Text>
        <NumberField
          aria-label={label}
          min={paramName === LIMIT_PARAM ? 1 : 0}
          value={numericValue}
          placeholder={
            paramName === LIMIT_PARAM ? "e.g. 100" : "e.g. 1"
          }
          onChange={(text) => {
            const value = Number(text);
            updateQueryParameter(
              paramName,
              text !== "" && Number.isInteger(value) ? String(value) : ""
            );
          }}
        />
      </label>
    );
  }

  function renderParameterSetters() {
    let setters: Array<ReactElement> = [];
    Object.keys(queryParamValues)
      .filter(
        (paramName) =>
          paramName !== START_TIME_PARAM && paramName !== END_TIME_PARAM
      )
      .forEach((paramName) => {
        if (paramName === CATEGORY_PARAM && (props.categoryOptions?.length ?? 0) > 0) {
          setters.push(
            renderEnumParameter(
              paramName,
              "Category",
              props.categoryOptions ?? []
            )
          );
          return;
        }
        if (paramName === OUTCOME_PARAM && (props.outcomeOptions?.length ?? 0) > 0) {
          setters.push(
            renderEnumParameter(
              paramName,
              "Outcome",
              props.outcomeOptions ?? []
            )
          );
          return;
        }
        if (NUMERIC_PARAMS.has(paramName)) {
          const label =
            paramName.match(variableRegex)?.[1]?.replace(/_/g, " ") ??
            paramName;
          setters.push(renderNumericParameter(paramName, label));
          return;
        }

        setters.push(
          <label key={paramName} style={{ ...parameterStyle, display: "block" }}>
            <Text size="md" bold>{paramName.match(variableRegex)?.[1]}</Text>
            <TextArea
              rows={2}
              monospace
              value={queryParamValues[paramName]}
              onChange={(evt) => {
                updateQueryParameter(paramName, evt.target.value);
              }}
              data-testid="parameter-value"
            />
          </label>
        );
      });
    return setters;
  }

  const predefinedQueriesSelectors =
    props.predefinedQueryOptions != null && renderPredefinedQueriesSelectors();
  const description = selectedPredefinedQuery?.description;
  // Moved into a toolbar, the picker shows its description on hover rather
  // than as a line of text.
  const inSlot = props.predefinedQuerySlot !== undefined;

  return (
    <form>
      {!inSlot
        ? predefinedQueriesSelectors
        : props.predefinedQuerySlot &&
          createPortal(
            <Tooltip title={description} disabled={!description} maxWidth={320}>
              <div>
                {predefinedQueriesSelectors}
              </div>
            </Tooltip>,
            props.predefinedQuerySlot
          )}
      {!inSlot && description ? (
        <Text as="p" size="md" variant="muted" style={{ marginTop: 4 }}>
          {selectedPredefinedQuery?.description}
        </Text>
      ) : null}

      <div style={{ margin: "16px 0" }}>
        <SQLEditor
          value={queryTemplate}
          onChange={(newValue) => {
            setSelectedPredefinedQuery(undefined);
            setQueryTemplate(newValue);
          }}
        />
      </div>

      {renderTimeRangeSetter()}
      {renderParameterSetters()}
    </form>
  );
}

// Label and picker on one line.
const predefinedQueryStyle = {
  display: "flex",
  alignItems: "center",
  gap: 8,
};

const predefinedQuerySelectStyle = {
  width: "20em",
};

const timeRangeStyle = {
  border: `1px solid ${COLORS.BORDER_GRAY}`,
  borderRadius: 4,
  maxWidth: 640,
  padding: 16,
  marginBottom: 16,
};

// A label above its input, sharing the row with its neighbours.
const fieldStyle = {
  flex: 1,
  display: "flex",
  flexDirection: "column" as const,
  gap: 4,
};

const hiddenPickerStyle = {
  position: "absolute" as const,
  left: 0,
  bottom: 0,
  width: 1,
  height: 1,
  opacity: 0,
  pointerEvents: "none" as const,
};

const parameterStyle = {
  maxWidth: 420,
  marginBottom: 16,
};

export default QueryEditor;
