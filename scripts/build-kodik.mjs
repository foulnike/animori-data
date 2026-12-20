import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

const key = process.env.KODIK_TOKEN;
if (!key && process.env.KODIK_LOCAL !== "1") throw Error("Set KODIK_TOKEN");
const dir = process.env.KODIK_DIR || ".";
const now = Date.now();
const records = new Map();
let deferred = 0;

async function request(url) {
  url.searchParams.set("token", key);
  const res = await fetch(url, {
    signal: AbortSignal.timeout(90000),
    redirect: "error",
  });
  if (!res.ok) throw Error("HTTP " + res.status);
  return res.json();
}

function put(row) {
  const time = Date.parse(row.updated_at);
  if (!row.id || !Number.isFinite(time)) throw Error("Invalid record");
  // Будущие записи попадут в индекс со следующей полной выгрузкой.
  if (time > now) {
    deferred++;
    return;
  }
  const id = Number(row.shikimori_id);
  const usable =
    Number.isSafeInteger(id) &&
    id > 0 &&
    row.link &&
    !row.blocked_countries?.length &&
    !Object.keys(row.blocked_seasons || {}).length;
  if ((records.get(row.id)?.[1] ?? 0) <= time)
    records.set(row.id, [usable ? id : 0, time]);
}

async function dump(path, type) {
  const rows =
    process.env.KODIK_LOCAL === "1"
      ? JSON.parse(await readFile(join(dir, type + ".json"), "utf8"))
      : await request(
          new URL("https://dumps.kodikres.com/" + path + "/" + type + ".json"),
        );
  if (!Array.isArray(rows) || rows.length < 3000)
    throw Error("Incomplete " + type);
  for (const row of rows) {
    if (row.type !== type) throw Error("Unexpected type");
    put(row);
  }
}

async function build() {
  await dump("films", "anime");
  await dump("serials", "anime-serial");
  const ids = [
    ...new Set([...records.values()].map(([id]) => id).filter(Boolean)),
  ].sort((a, b) => a - b);
  if (ids.length < 5000) throw Error("Incomplete index");
  const text = JSON.stringify({ version: 1, builtAt: now, ids });
  await writeFile(join(dir, "kodik-v1.json"), text);
  console.log({
    deferred,
    records: records.size,
    ids: ids.length,
    bytes: text.length,
  });
}
build().catch((e) => {
  console.error(
    "Kodik build failed:",
    /^(HTTP |Invalid |Incomplete |Unexpected )/.test(e.message)
      ? e.message
      : e.name,
  );
  process.exitCode = 1;
});
