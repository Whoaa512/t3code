import { describe, expect, it } from "vite-plus/test";

import { ProviderDriverKind } from "@t3tools/contracts";

import { DRIVER_OPTIONS, getDriverOption } from "./providerDriverMeta";

describe("providerDriverMeta", () => {
	it("offers Pi as an explicit provider instance", () => {
		const pi = getDriverOption(ProviderDriverKind.make("pi"));

		expect(pi).toMatchObject({ label: "Pi", badgeLabel: "Early Access" });
		expect(DRIVER_OPTIONS).toContain(pi);
	});
});
