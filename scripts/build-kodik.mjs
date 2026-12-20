import { readFile, writeFile, rename } from "node:fs/promises";
import { join } from "node:path";

const key = process.env.KODIK_TOKEN;
if (!key) throw Error("Set KODIK_TOKEN");
const dir = process.env.KODIK_DIR || ".";
const statePath = join(dir, "kodik-state.json");
const now = Date.now();
const hour = 3600000;
const records = new Map();
let deferred = 0;
const types = ["anime", "anime-serial"];

async function request(url) {
  url.searchParams.set("token", key);
  const res = await fetch(url, {
    signal: AbortSignal.timeout(90000),
    redirect: "error",
  });
  if (!res.ok) throw Error("HTTP " + res.status);
  return res.json();
}

const origins = ["https://v1.kod-api.com", "https://kodik-api.com"];

async function listPage(url) {
  for (const origin of origins) {
    try {
      const page = await request(new URL(origin + url.pathname + url.search));
      if (Array.isArray(page.results) && page.results.length) return page;
    } catch (error) {
      if (/^HTTP 4(?!04|08)/.test(error.message)) throw error;
    }
  }
  throw Error("Empty page");
}

function put(row) {
  const time = Date.parse(row.updated_at);
  if (
    !types.includes(row.type) ||
    !row.id ||
    !Number.isFinite(time)
  )
    throw Error("Invalid record");
  // В выдаче бывают будущие даты. Перечитаем их с начала списка,
  // не сдвигая курсор и не затирая последнюю известную запись.
  if (time > now) {
    deferred++;
    return null;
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
  return time;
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
  const previous = await readFile(statePath, "utf8")
    .then(JSON.parse)
    .catch(() => null);
  const full =
    !previous ||
    now - previous.fullAt >= 24 * hour ||
    process.argv.includes("--full");
  if (full) {
    await dump("films", "anime");
    await dump("serials", "anime-serial");
  } else {
    for (const [k, v] of previous.rows) records.set(k, v);
  }
  // Дампы формируются независимо. Перечитываем границу с запасом, включая совпавшие даты.
  const since = full ? now - 24 * hour : previous.cursor - hour;
  let cursor = 0;
  let pages = 0;
  let next = new URL(
    "https://v1.kod-api.com/list?types=anime,anime-serial&limit=100&sort=updated_at&order=desc",
  );
  while (next) {
    if (
      ++pages > 400 ||
      !origins.includes(next.origin) ||
      next.pathname !== "/list"
    )
      throw Error("Unexpected pagination");
    const page = await listPage(next);
    const times = page.results.map(put).filter((time) => time !== null);
    cursor = Math.max(cursor, ...times);
    if (Math.min(...times) < since) break;
    if (!page.next_page) throw Error("Missing continuation");
    next = new URL(page.next_page);
  }
  if (!cursor) throw Error("Missing valid timestamps");
  const ids = [
    ...new Set([...records.values()].map(([id]) => id).filter(Boolean)),
  ].sort((a, b) => a - b);
  if (ids.length < 5000 || (previous && ids.length < previous.count * 0.9))
    throw Error("Incomplete index");
  const state = {
    fullAt: full ? now : previous.fullAt,
    cursor,
    count: ids.length,
    rows: [...records],
  };
  await writeFile(statePath + ".tmp", JSON.stringify(state));
  await rename(statePath + ".tmp", statePath);
  const text = JSON.stringify({ version: 1, builtAt: now, ids });
  await writeFile(join(dir, "kodik-v1.json"), text);
  console.log({
    full,
    pages,
    deferred,
    records: records.size,
    ids: ids.length,
    bytes: text.length,
  });
}
build().catch((e) => {
  console.error(
    "Kodik build failed:",
    /^(HTTP |Invalid |Incomplete |Unexpected |Empty |Missing )/.test(e.message)
      ? e.message
      : e.name,
  );
  process.exitCode = 1;
});
