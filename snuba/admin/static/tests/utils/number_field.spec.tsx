import React, { useState } from "react";
import { it, expect } from "@jest/globals";
import { fireEvent, render, screen } from "@testing-library/react";
import NumberField from "SnubaAdmin/utils/number_field";

function Harness(props: { initial: string }) {
  const [value, setValue] = useState(props.initial);
  return <NumberField aria-label="n" value={value} onChange={setValue} min={1} max={3} />;
}

it("steps within min and max, and starts an empty field at min", () => {
  render(<Harness initial="" />);
  const input = screen.getByLabelText("n") as HTMLInputElement;
  fireEvent.click(screen.getByLabelText("Increase"));
  expect(input.value).toBe("2");
  fireEvent.click(screen.getByLabelText("Increase"));
  fireEvent.click(screen.getByLabelText("Increase"));
  expect(input.value).toBe("3");
  fireEvent.click(screen.getByLabelText("Decrease"));
  fireEvent.click(screen.getByLabelText("Decrease"));
  fireEvent.click(screen.getByLabelText("Decrease"));
  expect(input.value).toBe("1");
  fireEvent.change(input, { target: { value: "2" } });
  expect(input.value).toBe("2");
});
