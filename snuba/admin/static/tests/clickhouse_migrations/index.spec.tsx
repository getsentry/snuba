import React from "react";
import { it, expect, jest, afterEach } from "@jest/globals";
import { render, screen } from "@testing-library/react";
import Client from "SnubaAdmin/api_client";
import ClickhouseMigrations from "SnubaAdmin/clickhouse_migrations";

const realFetch = global.fetch;
afterEach(() => {
  global.fetch = realFetch;
});

it("shows the error when the migration groups can't be loaded", async () => {
  // jsdom has no Response, so a minimal stand-in.
  global.fetch = jest.fn(async () => ({
    ok: false,
    status: 500,
    json: async () => ({ error: "boom" }),
  })) as unknown as typeof fetch;

  render(<ClickhouseMigrations api={Client()} />);

  expect((await screen.findByRole("alert")).textContent).toContain("boom");
});
