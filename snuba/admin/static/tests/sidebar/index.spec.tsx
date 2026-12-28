import Sidebar from "SnubaAdmin/sidebar";
import Client from "SnubaAdmin/api_client";
import React from "react";
import { it, expect, jest } from "@jest/globals";
import { render, screen } from "@testing-library/react";
import { AllowedTools } from "SnubaAdmin/types";

function mockClient(tools: string[]) {
  return {
    ...Client(),
    getAllowedTools: jest
      .fn<() => Promise<AllowedTools>>()
      .mockResolvedValue({ tools }),
  };
}

it("lists only the allowed tools, under their sections", async () => {
  render(<Sidebar api={mockClient(["tracing"])} active="overview" />);

  expect(await screen.findByText("ClickHouse Tracing")).toBeTruthy();
  // Shell pages follow their parent page's permission.
  expect(screen.getByText("Tracing Shell")).toBeTruthy();
  expect(screen.getByText("Tracing")).toBeTruthy();
  expect(screen.queryByText("System Queries")).toBeNull();
  expect(screen.queryByText("ClickHouse")).toBeNull();
  expect(screen.getByText("Overview").closest("a")?.getAttribute("href")).toBe(
    "#overview"
  );
});

it("marks the current page", async () => {
  render(<Sidebar api={mockClient(["all"])} active="querylog" />);

  const current = await screen.findByRole("link", { current: "page" });
  expect(current.getAttribute("href")).toBe("#querylog");
  expect(current.textContent).toBe("ClickHouse Querylog");
});

it("collapses to icons, keeping the names as labels", async () => {
  const onToggle = jest.fn();
  render(
    <Sidebar
      api={mockClient(["all"])}
      active="querylog"
      collapsed
      onToggle={onToggle}
    />
  );

  const link = await screen.findByRole("link", { name: "ClickHouse Querylog" });
  expect(link.textContent).toBe("");
  expect(screen.queryByText("ClickHouse")).toBeNull();
  screen.getByRole("button", { name: "Expand sidebar" }).click();
  expect(onToggle).toHaveBeenCalled();
});
