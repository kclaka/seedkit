export default {
  schema: "schema.prisma",
  datasource: { url: "file:./demo.db" },
  migrations: { seed: "seedkit seed" },
};
