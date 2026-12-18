// Compiled-in copy of antigravity-cli-distributions.json; antigravity-cli-pins.test.ts
// keeps the two equal. A file read at launch never establishes trust.
export const ANTIGRAVITY_CLI_DISTRIBUTION = {
  version: "1.5.32",
  build: "1.5.32-6473668667244544",
  args: [
    "acp"
  ],
  environment: {
    AGY_CLI_DISABLE_AUTO_UPDATE: "1"
  },
  platforms: {
    "darwin-arm64": {
      executable: "agy",
      closureSha256: "b3decd9dfea3175702b89fcabf5332a1ade00e64e1a8dec9bc9416063b8c4f5c",
      entries: [
        {
          path: "agy",
          sha256: "1eb7aa7b5e2129b4a4996fef0f45466c6e371a3745833c6e1a222c8116b4c2c5",
          size: 287480832,
          executable: true
        }
      ]
    },
    "darwin-x64": {
      executable: "agy",
      closureSha256: "fca5f9050d4fcef904018ad85b3d10b3e21b89e166e57331535fefcb73504215",
      entries: [
        {
          path: "agy",
          sha256: "5f83d858970591da146711de6df21ef4ae14ed92d4ab8cbcf6028121efa1c655",
          size: 301463680,
          executable: true
        }
      ]
    },
    "linux-x64": {
      executable: "agy",
      closureSha256: "3709a9f1ccfae0aafe0f2e45180abc3e55d7f39416a52e4fd370325a0d35f4e9",
      entries: [
        {
          path: "agy",
          sha256: "810cd92324540c2299b72c291ff4fb10c2f688aa7cfbd4291be5ec030aec41a0",
          size: 355177448,
          executable: true
        }
      ]
    },
    "linux-arm64": {
      executable: "agy",
      closureSha256: "6270d2d75a8be9b4ec79889e38e0a6c769673ac4f5f48b1891b11f6874f301b6",
      entries: [
        {
          path: "agy",
          sha256: "b84d0e9ee83d50bb920e4d8358f5027c765229cdf35b52374bb53b736af114fe",
          size: 333992936,
          executable: true
        }
      ]
    }
  }
} as const;

export type AntigravityCliTarget = keyof typeof ANTIGRAVITY_CLI_DISTRIBUTION.platforms;
