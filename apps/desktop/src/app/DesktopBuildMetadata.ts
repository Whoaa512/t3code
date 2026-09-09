export interface DesktopLocalBuildMetadata {
  readonly productName: string;
  readonly appId: string;
  readonly protocolScheme: string;
  readonly userDataDirName: string;
  readonly t3HomeDirName: string;
}

declare const __T3CODE_DESKTOP_LOCAL_BUILD_METADATA__: DesktopLocalBuildMetadata | undefined;

export const desktopLocalBuildMetadata =
  typeof __T3CODE_DESKTOP_LOCAL_BUILD_METADATA__ === "undefined"
    ? undefined
    : __T3CODE_DESKTOP_LOCAL_BUILD_METADATA__;
