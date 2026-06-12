import { Pipeline } from "./src/pipeline";

type User = { id: number; name: string; email: string; age: number };
type CleanUser = { id: number; name: string; email: string; age: number; valid: boolean };

const rawUsers: User[] = [
  { id: 1, name: "  Alice  ", email: "ALICE@EXAMPLE.COM", age: 25 },
  { id: 2, name: "Bob", email: "bob@example.com", age: -5 },
  { id: 3, name: "", email: "charlie@example.com", age: 30 },
  { id: 4, name: "Diana", email: "DIANA@EXAMPLE.COM", age: 28 },
];

const db: CleanUser[] = [];

async function main() {
  const pipeline = new Pipeline<User[] | CleanUser[]>()
    .extract(async (ctx) => {
      ctx.meta.source = "mock-api";
      return rawUsers;
    })
    .transform(async (data) => {
      return (data as User[]).map((u) => ({
        ...u,
        name: u.name.trim(),
        email: u.email.toLowerCase(),
      }));
    })
    .transform(async (data, ctx) => {
      const result = (data as User[]).map((u) => ({
        ...u,
        valid: u.name.length > 0 && u.age > 0,
      }));
      ctx.meta.invalidCount = result.filter((u) => !u.valid).length;
      return result;
    })
    .load(async (data, ctx) => {
      const valid = (data as CleanUser[]).filter((u) => u.valid);
      db.push(...valid);
      ctx.stats.loaded = valid.length;
    })
    .on("start",    ({ ctx }) => console.log(`\n[event] start — runId: ${ctx.runId}`))
    .on("extract",  ({ data }) => console.log(`[event] extract — got ${(data as User[]).length} records`))
    .on("transform",({ data }) => console.log(`[event] transform — ${(data as CleanUser[]).length} records after step`))
    .on("load",     ({ ctx }) => console.log(`[event] load — ${ctx.stats.loaded} records saved`))
    .on("finish",   ({ ctx }) => console.log(`[event] finish — done in ${Date.now() - ctx.startedAt.getTime()}ms`));

  const result = await pipeline.run();

  console.log("\n--- Result ---");
  console.log("success:   ", result.success);
  console.log("runId:     ", result.runId);
  console.log("durationMs:", result.durationMs);
  console.log("stats:     ", result.stats);

  console.log("\n--- DB contents (valid only) ---");
  db.forEach((u) => console.log(` id=${u.id} name="${u.name}" email="${u.email}" age=${u.age}`));

  console.log("\n--- Error path test ---");
  const badResult = await new Pipeline({ silent: true })
    .extract(async () => { throw new Error("Connection refused"); })
    .load(async () => {})
    .run();

  console.log("success:", badResult.success);
  console.log("error:  ", badResult.error?.message);
}

main().catch(console.error);
