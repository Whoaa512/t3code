import { expect, it } from "vite-plus/test";

import { BUILT_IN_DRIVERS } from "../builtInDrivers.ts";

it("registers Pi as an explicit opt-in built-in driver", () => {
  const pi = BUILT_IN_DRIVERS.filter((driver) => driver.driverKind === "pi");
  expect(pi).toHaveLength(1);
  expect(pi[0]?.defaultConfig()).toMatchObject({ enabled: false, binaryPath: "pi" });
});
