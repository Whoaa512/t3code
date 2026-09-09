import * as Schema from "effect/Schema";

export const DESKTOP_LOCAL_BUILD_ENV = "T3CODE_DESKTOP_LOCAL_BUILD";

export const DesktopLocalBuildMetadata = Schema.Struct({
  productName: Schema.NonEmptyString,
  appId: Schema.NonEmptyString,
  protocolScheme: Schema.NonEmptyString,
  userDataDirName: Schema.NonEmptyString,
  t3HomeDirName: Schema.NonEmptyString,
});
export type DesktopLocalBuildMetadata = typeof DesktopLocalBuildMetadata.Type;

const decodeDesktopLocalBuildMetadata = Schema.decodeUnknownSync(
  Schema.fromJsonString(DesktopLocalBuildMetadata),
);

export function resolveDesktopLocalBuildMetadata(
  env: Readonly<Record<string, string | undefined>>,
): DesktopLocalBuildMetadata | undefined {
  const raw = env[DESKTOP_LOCAL_BUILD_ENV]?.trim();
  return raw ? decodeDesktopLocalBuildMetadata(raw) : undefined;
}
