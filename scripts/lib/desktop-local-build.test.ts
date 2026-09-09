import { describe, expect, it } from "vite-plus/test";

import {
  DESKTOP_LOCAL_BUILD_ENV,
  resolveDesktopLocalBuildMetadata,
} from "./desktop-local-build.ts";

describe("desktop local build metadata", () => {
  it("preserves ordinary build defaults when absent", () => {
    expect(resolveDesktopLocalBuildMetadata({})).toBeUndefined();
  });

  it("decodes isolated local build identity", () => {
    const metadata = {
      productName: "T3 Code (Pi Dogfood)",
      appId: "com.t3tools.t3code.pi-dogfood",
      protocolScheme: "t3code-pi-dogfood",
      userDataDirName: "t3code-pi-dogfood",
      t3HomeDirName: ".t3-pi-dogfood-desktop",
    };

    expect(
      resolveDesktopLocalBuildMetadata({
        [DESKTOP_LOCAL_BUILD_ENV]: JSON.stringify(metadata),
      }),
    ).toEqual(metadata);
  });
});
