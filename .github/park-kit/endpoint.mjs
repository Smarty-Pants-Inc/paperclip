// Two servers: the start script picks the test database's port, and the server wants its address named as a direct endpoint.
process.env = new Proxy(process.env, { set(env, key, value) {
  env[key] = value;
  if (key === "DATABASE_URL") env.PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS = new URL(value).host;
  return true;
} });
