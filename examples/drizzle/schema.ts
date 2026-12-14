import { relations } from "drizzle-orm";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";

export const users = sqliteTable("accounts", {
  id: integer().primaryKey({ autoIncrement: true }),
  email: text("login").notNull().unique(),
  role: text({ enum: ["owner", "member"] }).notNull(),
});

export const posts = sqliteTable("articles", {
  id: integer().primaryKey({ autoIncrement: true }),
  authorId: integer("author_id").notNull(),
  title: text().notNull(),
});

export const comments = sqliteTable("comments", {
  id: integer().primaryKey({ autoIncrement: true }),
  postId: integer("post_id").notNull().references(() => posts.id),
  body: text().notNull(),
});

// The app owns this relationship. There is no SQL constraint on author_id.
export const userRelations = relations(users, ({ many }) => ({
  articles: many(posts),
}));

export const postRelations = relations(posts, ({ one }) => ({
  author: one(users, { fields: [posts.authorId], references: [users.id] }),
}));
