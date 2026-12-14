export default {
  schema: "schema.prisma",
  datasource: { url: "file:./demo.db" },
  migrations: { seed: "prisma db execute --file seed.sql" },
};
