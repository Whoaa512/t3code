import { describe, expect, it } from "vitest";

import { buildAirdevWakeArgs, parseAirdevWorkspaceTarget } from "./airdev.ts";

const AIRDEV_SSH_G = `user cj_winslow
hostname floofnugget.ws
port 22
proxycommand /usr/local/bin/yak ws ssh %h --user cj_winslow --proxy-command --silent --hostname-arg --control-plane-host https://airdevd.a.musta.ch
forwardagent yes
`;

describe("parseAirdevWorkspaceTarget", () => {
	it("detects the yak workspace ProxyCommand", () => {
		expect(parseAirdevWorkspaceTarget(AIRDEV_SSH_G)).toEqual({
			yakPath: "/usr/local/bin/yak",
			username: "cj_winslow",
			controlPlaneHost: "https://airdevd.a.musta.ch",
		});
	});

	it("ignores hosts without a proxycommand", () => {
		expect(parseAirdevWorkspaceTarget("user me\nhostname example.com\nport 22\n")).toBeNull();
	});

	it("ignores unrelated proxycommands", () => {
		expect(parseAirdevWorkspaceTarget("proxycommand ssh -W %h:%p bastion\n")).toBeNull();
		expect(
			parseAirdevWorkspaceTarget("proxycommand /usr/local/bin/yak ws ssh %h --stdio\n"),
		).toBeNull();
	});
});

describe("buildAirdevWakeArgs", () => {
	it("uses the non-proxy ssh path so a paused workspace resumes", () => {
		const target = parseAirdevWorkspaceTarget(AIRDEV_SSH_G)!;
		expect(buildAirdevWakeArgs("floofnugget.ws", target)).toEqual([
			"ws",
			"ssh",
			"floofnugget.ws",
			"--hostname-arg",
			"--silent",
			"--user",
			"cj_winslow",
			"--control-plane-host",
			"https://airdevd.a.musta.ch",
			"--",
			"true",
		]);
	});
});
