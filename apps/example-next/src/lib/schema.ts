import { boolean, pgTable, serial, text, timestamp } from "drizzle-orm/pg-core";

export const demoOrgs = pgTable("demo_orgs", {
  id: text("id").primaryKey(),
  name: text("name").notNull(),
  darkMode: boolean("dark_mode").notNull().default(false),
  emailAlerts: boolean("email_alerts").notNull().default(true),
  autoAssign: boolean("auto_assign").notNull().default(false),
});

export const demoTasks = pgTable("demo_tasks", {
  id: serial("id").primaryKey(),
  orgId: text("org_id")
    .notNull()
    .references(() => demoOrgs.id, { onDelete: "cascade" }),
  title: text("title").notNull(),
  done: boolean("done").notNull().default(false),
  createdAt: timestamp("created_at", { withTimezone: true, mode: "date" })
    .notNull()
    .defaultNow(),
});

export type DemoOrg = typeof demoOrgs.$inferSelect;
export type DemoTask = typeof demoTasks.$inferSelect;
