export default {
  schema: "schema.prisma",
  datasource: { url: "file:./demo.db" },
  migrations: { seed: "npx --no-install seedkit seed" },
};
