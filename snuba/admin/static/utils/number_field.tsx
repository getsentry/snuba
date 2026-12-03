import React from "react";
import { IconChevron } from "@sentry/icons/chevron";
import { Input } from "@sentry/scraps/input";
import { COLORS } from "SnubaAdmin/theme";

/**
 * A number input with always-visible up/down steppers, like Mantine's
 * NumberInput. Scraps' Input hides the browser's own. The value is the
 * input's text, so "" means empty.
 */
function NumberField(props: {
  value: string;
  onChange: (value: string) => void;
  "aria-label"?: string;
  placeholder?: string;
  min?: number;
  max?: number;
  step?: number;
}) {
  const { min, max, step = 1 } = props;
  function stepBy(direction: 1 | -1) {
    const current = props.value === "" ? min ?? 0 : Number(props.value);
    let next = current + direction * step;
    if (min !== undefined) next = Math.max(min, next);
    if (max !== undefined) next = Math.min(max, next);
    props.onChange(String(next));
  }
  return (
    <div style={{ position: "relative" }}>
      <Input
        type="number"
        aria-label={props["aria-label"]}
        placeholder={props.placeholder}
        min={min}
        max={max}
        step={step}
        value={props.value}
        onChange={(evt) => props.onChange(evt.target.value)}
        style={{ paddingRight: 28 }}
      />
      <div style={stepperColumnStyle}>
        <button
          type="button"
          tabIndex={-1}
          aria-label="Increase"
          style={stepperStyle}
          onClick={() => stepBy(1)}
        >
          <IconChevron direction="up" size="xs" />
        </button>
        <button
          type="button"
          tabIndex={-1}
          aria-label="Decrease"
          style={{ ...stepperStyle, borderTop: `1px solid ${COLORS.BORDER_GRAY}` }}
          onClick={() => stepBy(-1)}
        >
          <IconChevron direction="down" size="xs" />
        </button>
      </div>
    </div>
  );
}

const stepperColumnStyle = {
  position: "absolute" as const,
  top: 1,
  right: 1,
  bottom: 1,
  width: 22,
  display: "flex",
  flexDirection: "column" as const,
  borderLeft: `1px solid ${COLORS.BORDER_GRAY}`,
};

const stepperStyle = {
  flex: 1,
  display: "flex",
  alignItems: "center",
  justifyContent: "center",
  padding: 0,
  border: "none",
  background: "transparent",
  color: COLORS.TEXT_LIGHTER,
  cursor: "pointer",
};

export default NumberField;
