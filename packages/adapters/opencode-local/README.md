# OpenCode local adapter

## Runtime configuration

`prepareOpenCodeRuntimeConfig` stages an isolated OpenCode configuration directory
on the host for both local and remote execution targets. It copies the operator
configuration and applies the runtime provider and permission settings. Its
returned `XDG_CONFIG_HOME` points to that host directory.

For a local target, the copied configuration comes from `XDG_CONFIG_HOME` in the
agent's env, else the Paperclip server's own `XDG_CONFIG_HOME` or home directory.
The server's `PAPERCLIP_OPENCODE_PROVIDERS`, `OPENCODE_CONFIG_CONTENT`,
`PAPERCLIP_OPENCODE_SMALL_MODEL` and any `{env:NAME}` in a provider fill what the
agent's env leaves unset.

For a remote target, only the agent's env counts, including the execution
environment's env. The directory is copied only when `XDG_CONFIG_HOME` is bound
there, and none of the settings above is read from the server's environment. Bind
what the remote agent needs in its env.

For remote execution, `execute` and `testEnvironment` pass the staged directory
to `prepareAdapterExecutionTargetRuntime` as the `xdgConfig` asset. They replace
`XDG_CONFIG_HOME` with the asset's remote destination before running OpenCode.
The helper's cleanup function removes the host staging directory.
