import React, { createContext, useContext, useState } from "react";
import { Select } from "@sentry/scraps/select";
import { Text } from "@sentry/scraps/text";

export type SelectItem = {
  value: string;
  label?: string;
  description?: string;
};

type SelectProps = {
  value: string;
  name?: string;
  disabled?: boolean;
  onChange: (value: string) => void;
  options: string[] | SelectItem[];
  filter?: (search: string, item: SelectItem) => boolean;
  // The indexes of the label's characters that match the search, to mark
  // them in the dropdown, or null if none do.
  highlight?: (search: string, value: string) => number[] | null;
  // The options in the order to list them for the search.
  sortOptions?: (search: string, options: SelectItem[]) => SelectItem[];
};

type Option = { value: string; label: string; item: SelectItem };

// The search's highlight for an item, by value. The dropdown renders items
// itself, so this reaches them through context.
const HighlightContext = createContext<
  ((value: string) => number[] | null) | null
>(null);

function highlightLabel(label: string, indexes: number[] | null) {
  if (!indexes || indexes.length === 0) {
    return label;
  }
  const marked = new Set(indexes);
  // Consecutive matched characters share one mark.
  const runs: Array<{ text: string; marked: boolean }> = [];
  Array.from(label).forEach((char, idx) => {
    const last = runs[runs.length - 1];
    if (last && last.marked === marked.has(idx)) {
      last.text += char;
    } else {
      runs.push({ text: char, marked: marked.has(idx) });
    }
  });
  return runs.map((run, idx) =>
    run.marked ? <mark key={idx}>{run.text}</mark> : run.text
  );
}

export function getParamFromStorage(key: string) {
  const item = localStorage.getItem(`select-${key}`);
  return item ?? undefined;
}

function OptionLabel({ option }: { option: Option }) {
  const highlight = useContext(HighlightContext);
  return (
    <div data-testid="select-option">
      <Text size="md">
        {highlightLabel(option.label, highlight ? highlight(option.value) : null)}
      </Text>
      {option.item.description && (
        <Text as="div" size="sm" variant="muted">
          {option.item.description}
        </Text>
      )}
    </div>
  );
}

function Value({ option }: { option: Option }) {
  return (
    <span data-testid="select-value" data-value={option.value}>
      {option.label}
    </span>
  );
}

function toItem(option: string | SelectItem): SelectItem {
  return typeof option === "string" ? { value: option } : option;
}

export function CustomSelect(props: SelectProps) {
  const { value, onChange, name, disabled, filter, highlight, sortOptions } =
    props;
  const [search, setSearch] = useState("");
  function updateStorage(value: string) {
    if (name) {
      localStorage.setItem(`select-${name}`, value);
    }
    onChange(value);
  }
  const highlightValue =
    highlight && search
      ? (itemValue: string) => highlight(search, itemValue)
      : null;
  let items = (props.options as Array<string | SelectItem>).map(toItem);
  if (sortOptions) {
    items = sortOptions(search, items);
  } else if (typeof props.options[0] === "string") {
    // Plain string options are listed alphabetically; items keep their order.
    items.sort((a, b) => (a.value < b.value ? -1 : a.value > b.value ? 1 : 0));
  }
  const options: Option[] = items.map((item) => ({
    value: item.value,
    label: item.label ?? item.value,
    item,
  }));
  return (
    <HighlightContext.Provider value={highlightValue}>
      <Select<string, Option>
        placeholder={`Select a ${name}`}
        searchable
        disabled={disabled}
        value={value || null}
        noOptionsMessage={() => `Could not find a matching ${name}`}
        onChange={(option) => updateStorage(option.value)}
        options={options}
        filterOption={
          filter
            ? (option, input) => !input || filter(input, option.item)
            : undefined
        }
        onInputChange={setSearch}
        components={{ OptionLabel, Value }}
        // Tab picks the highlighted option, like Mantine's selectOnBlur did.
        // Scraps turns this react-select prop off and doesn't type it, but
        // passes extra props through.
        {...({ tabSelectsValue: true } as {})}
        // In a flex row the select would shrink to its placeholder's first word.
        styles={{ container: (base) => ({ ...base, minWidth: 220 }) }}
        // react-select doesn't pass test ids through, so put it on its input.
        inputRef={(input) => input?.setAttribute("data-testid", "select")}
      />
    </HighlightContext.Provider>
  );
}
